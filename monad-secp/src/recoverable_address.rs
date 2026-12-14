// Copyright (C) 2025 Category Labs, Inc.
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

use std::sync::Arc;

use alloy_primitives::{keccak256, Address, Signature, B256};
use monad_transaction::{AuthError, FlexVerifier, TxEnvelope};
use secp256k1::{
    ecdsa::{RecoverableSignature, RecoveryId},
    Message, Secp256k1,
};

use crate::Error;

/// Why a transaction has no authenticated sender.
#[derive(Clone, Debug)]
pub enum SenderError {
    /// The ECDSA signature does not recover to a public key.
    Recovery(Error),
    /// The transaction breaks an authentication rule of universal transactions (0x40): a
    /// high-`s` ECDSA signature, a SENDER that differs from the signer or from the address of
    /// the FLEX_AUTH key, an unknown scheme, a wrong key or signature length, or a FLEX_AUTH
    /// signature that does not verify.
    Auth(AuthError),
}

impl From<Error> for SenderError {
    fn from(value: Error) -> Self {
        Self::Recovery(value)
    }
}

impl From<secp256k1::Error> for SenderError {
    fn from(value: secp256k1::Error) -> Self {
        Self::Recovery(value.into())
    }
}

impl From<AuthError> for SenderError {
    fn from(value: AuthError) -> Self {
        Self::Auth(value)
    }
}

impl std::fmt::Display for SenderError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Recovery(error) => write!(f, "signer recovery failed: {error}"),
            Self::Auth(error) => write!(f, "authentication failed: {error}"),
        }
    }
}

impl std::error::Error for SenderError {}

/// A FLEX_AUTH verifier that threads share. Libraries take one from their caller instead of
/// linking the C++ verifier, so that they also build where it is unavailable, such as for
/// `wasm32`: nodes pass `monad_flex_auth::Verifier`.
#[derive(Clone)]
pub struct SharedFlexVerifier(Arc<dyn FlexVerifier + Send + Sync>);

impl SharedFlexVerifier {
    pub fn new(verifier: impl FlexVerifier + Send + Sync + 'static) -> Self {
        Self(Arc::new(verifier))
    }

    /// A verifier that rejects every FLEX_AUTH signature, for tests and mocks that run without
    /// the shared verifier.
    pub fn reject_all() -> Self {
        Self::new(|_: u8, _: &[u8], _: &[u8; 32], _: &[u8]| false)
    }
}

impl FlexVerifier for SharedFlexVerifier {
    fn verify(&self, scheme_id: u8, pp: &[u8], digest: &[u8; 32], auth_data: &[u8]) -> bool {
        self.0.verify(scheme_id, pp, digest, auth_data)
    }
}

impl std::fmt::Debug for SharedFlexVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SharedFlexVerifier")
    }
}

/// Sender authentication for consensus: ECDSA signers are recovered with libsecp256k1, and
/// FLEX_AUTH signatures are verified by a verifier the caller supplies.
pub trait RecoverableAddress {
    /// The sender, pending verification of a FLEX_AUTH signature.
    ///
    /// An ECDSA signature is recovered with libsecp256k1, which verifies it. A universal
    /// transaction (0x40) also needs a low-`s` signature (EIP-2), and a SENDER it declares
    /// must be the recovered signer. A FLEX_AUTH transaction yields its SENDER once its scheme
    /// is known, its key and signature have that scheme's lengths and SENDER is the key's
    /// address, but its signature is not verified: call [`Self::verify_flex_auth`] before
    /// relying on the sender.
    fn presumed_sender(&self) -> Result<Address, SenderError>;

    /// Verify a FLEX_AUTH signature through `verifier`, with the checks of
    /// [`Self::presumed_sender`]. An ECDSA-signed transaction has nothing left to verify.
    fn verify_flex_auth<V: FlexVerifier + ?Sized>(&self, verifier: &V) -> Result<(), SenderError>;

    /// The authenticated sender: [`Self::presumed_sender`], then [`Self::verify_flex_auth`].
    fn authenticate_sender<V: FlexVerifier + ?Sized>(
        &self,
        verifier: &V,
    ) -> Result<Address, SenderError> {
        let sender = self.presumed_sender()?;
        self.verify_flex_auth(verifier)?;
        Ok(sender)
    }
}

fn secp256k1_recover(signature: &Signature, signature_hash: B256) -> Result<Address, Error> {
    let secp_message = Message::from_digest(*signature_hash.as_ref());

    let secp = Secp256k1::new();

    let signature_bytes = signature.as_bytes();
    let recid = signature.recid().to_byte();

    let recoverable_sig = RecoverableSignature::from_compact(
        &signature_bytes[0..64],
        RecoveryId::try_from(recid as i32)?,
    )?;

    let recovered_pubkey = secp.recover_ecdsa(secp_message, &recoverable_sig)?;
    let recovered_pubkey_bytes = recovered_pubkey.serialize_uncompressed();
    let recovered_hash = keccak256(&recovered_pubkey_bytes[1..]);
    Ok(Address::from_slice(&recovered_hash[12..]))
}

impl RecoverableAddress for TxEnvelope {
    fn presumed_sender(&self) -> Result<Address, SenderError> {
        if let Some(native) = self.as_monad() {
            if let Some(flex_auth) = native.signature().as_flex() {
                return Ok(native.tx().check_flex_sender(flex_auth)?);
            }
        }
        // Only a projected transaction from eth-namespace JSON has neither signature
        let signature = self.signature().ok_or(AuthError::MissingAuthData)?;
        // A recoverable high-s signature is still invalid for native transactions under EIP-2.
        if self.is_monad() && signature.normalize_s().is_some() {
            return Err(AuthError::InvalidSignature.into());
        }
        let recovered = secp256k1_recover(signature, self.signature_hash())?;
        Ok(self.authenticate_recovered(recovered)?)
    }

    fn verify_flex_auth<V: FlexVerifier + ?Sized>(&self, verifier: &V) -> Result<(), SenderError> {
        let Some(native) = self.as_monad() else {
            return Ok(());
        };
        let Some(flex_auth) = native.signature().as_flex() else {
            return Ok(());
        };
        native.tx().authenticate_flex(flex_auth, verifier)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use alloy_consensus::{
        SignableTransaction, Signed, TxEip1559, TxEip2930, TxEip4844, TxEip4844Variant, TxEip7702,
        TxLegacy,
    };
    use alloy_primitives::{Bytes, Signature, U256};
    use alloy_signer::{k256::ecdsa::SigningKey, SignerSync};
    use alloy_signer_local::PrivateKeySigner;
    use rand::{thread_rng, Rng};
    use rstest::rstest;

    use super::*;

    fn generate_random_private_key() -> SigningKey {
        let mut rng = thread_rng();
        SigningKey::random(&mut rng)
    }

    fn generate_random_address() -> Address {
        let mut rng = thread_rng();
        let mut bytes = [0u8; 20];
        rng.fill(&mut bytes);
        Address::from(bytes)
    }

    fn create_legacy_tx() -> TxLegacy {
        TxLegacy {
            chain_id: Some(1),
            nonce: 42,
            gas_price: 20_000_000_000,
            gas_limit: 21_000,
            to: generate_random_address().into(),
            value: U256::from(1_000_000_000_000_000_000u64),
            input: Bytes::from(vec![0x12, 0x34, 0x56, 0x78]),
        }
    }

    fn create_eip2930_tx() -> TxEip2930 {
        TxEip2930 {
            chain_id: 1,
            nonce: 42,
            gas_price: 20_000_000_000,
            gas_limit: 21_000,
            to: generate_random_address().into(),
            value: U256::from(1_000_000_000_000_000_000u64),
            input: Bytes::from(vec![0x12, 0x34, 0x56, 0x78]),
            access_list: Default::default(),
        }
    }

    fn create_eip1559_tx() -> TxEip1559 {
        TxEip1559 {
            chain_id: 1,
            nonce: 42,
            max_priority_fee_per_gas: 1_500_000_000,
            max_fee_per_gas: 30_000_000_000,
            gas_limit: 100_000,
            to: generate_random_address().into(),
            value: U256::from(1_000_000_000_000_000_000u64),
            input: Bytes::from(vec![0x12, 0x34, 0x56, 0x78]),
            access_list: Default::default(),
        }
    }

    fn create_eip4844_tx() -> TxEip4844 {
        TxEip4844 {
            chain_id: 1,
            nonce: 42,
            max_priority_fee_per_gas: 1_500_000_000,
            max_fee_per_gas: 30_000_000_000,
            gas_limit: 100_000,
            to: generate_random_address(),
            value: U256::from(1_000_000_000_000_000_000u64),
            input: Bytes::from(vec![0x12, 0x34, 0x56, 0x78]),
            access_list: Default::default(),
            blob_versioned_hashes: vec![],
            max_fee_per_blob_gas: 1_000_000_000,
        }
    }

    fn create_eip7702_tx() -> TxEip7702 {
        TxEip7702 {
            chain_id: 1,
            nonce: 42,
            max_priority_fee_per_gas: 1_500_000_000,
            max_fee_per_gas: 30_000_000_000,
            gas_limit: 100_000,
            to: generate_random_address(),
            value: U256::from(1_000_000_000_000_000_000u64),
            input: Bytes::from(vec![0x12, 0x34, 0x56, 0x78]),
            access_list: Default::default(),
            authorization_list: vec![],
        }
    }

    enum TestTransaction {
        Legacy(TxLegacy),
        Eip2930(TxEip2930),
        Eip1559(TxEip1559),
        Eip4844(TxEip4844),
        Eip7702(TxEip7702),
    }

    impl TestTransaction {
        fn sign(self, signer: &PrivateKeySigner) -> TxEnvelope {
            fn sign_tx<T: SignableTransaction<Signature>>(
                tx: T,
                signer: &PrivateKeySigner,
            ) -> (T, Signature, alloy_primitives::FixedBytes<32>) {
                let signature_hash = tx.signature_hash();
                let signature = signer.sign_hash_sync(&signature_hash).unwrap();
                (tx, signature, signature_hash)
            }

            match self {
                TestTransaction::Legacy(tx) => {
                    let (tx, sig, hash) = sign_tx(tx, signer);
                    Signed::new_unchecked(tx, sig, hash).into()
                }
                TestTransaction::Eip2930(tx) => {
                    let (tx, sig, hash) = sign_tx(tx, signer);
                    Signed::new_unchecked(tx, sig, hash).into()
                }
                TestTransaction::Eip1559(tx) => {
                    let (tx, sig, hash) = sign_tx(tx, signer);
                    Signed::new_unchecked(tx, sig, hash).into()
                }
                TestTransaction::Eip4844(tx) => {
                    let (tx, sig, hash) = sign_tx(tx, signer);
                    let variant: TxEip4844Variant = TxEip4844Variant::TxEip4844(tx);
                    Signed::new_unchecked(variant, sig, hash).into()
                }
                TestTransaction::Eip7702(tx) => {
                    let (tx, sig, hash) = sign_tx(tx, signer);
                    Signed::new_unchecked(tx, sig, hash).into()
                }
            }
        }
    }

    #[rstest]
    #[case::legacy(TestTransaction::Legacy(create_legacy_tx()))]
    #[case::eip2930(TestTransaction::Eip2930(create_eip2930_tx()))]
    #[case::eip1559(TestTransaction::Eip1559(create_eip1559_tx()))]
    #[case::eip4844(TestTransaction::Eip4844(create_eip4844_tx()))]
    #[case::eip7702(TestTransaction::Eip7702(create_eip7702_tx()))]
    fn test_tx_envelope_recovery(#[case] test_tx: TestTransaction) {
        let pk = generate_random_private_key();
        let signer = PrivateKeySigner::from_signing_key(pk);
        let expected_address = signer.address();

        let signed_tx = test_tx.sign(&signer);

        let recovered_address = signed_tx.presumed_sender().unwrap();
        assert_eq!(recovered_address, expected_address);
    }

    #[test]
    fn native_signature_recovery_enforces_canonical_scalars() {
        let signer = PrivateKeySigner::from_signing_key(generate_random_private_key());
        let tx = monad_transaction::TxMonad {
            chain_id: 1,
            gas_limit: 21_000,
            to: generate_random_address().into(),
            ..Default::default()
        };
        let sig = signer.sign_hash_sync(&tx.signature_hash()).unwrap();
        let recover =
            |signature| TxEnvelope::from(tx.clone().into_signed(signature)).presumed_sender();
        assert_eq!(recover(sig).unwrap(), signer.address());

        let order = U256::from_be_bytes(secp256k1::constants::CURVE_ORDER);
        let high_s = Signature::new(sig.r(), order - sig.s(), !sig.v());
        for invalid in [
            high_s,
            Signature::new(U256::ZERO, sig.s(), sig.v()),
            Signature::new(sig.r(), U256::ZERO, sig.v()),
            Signature::new(order, sig.s(), sig.v()),
            Signature::new(sig.r(), order, sig.v()),
        ] {
            assert!(recover(invalid).is_err());
        }
    }

    #[test]
    fn test_invalid_signature_recovery() {
        let tx = create_legacy_tx();
        let signature_hash = tx.signature_hash();

        let invalid_r = U256::from_be_bytes([
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff,
        ]);
        let invalid_s = U256::from_be_bytes([
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
            0xff, 0xff, 0xff, 0xff,
        ]);

        let invalid_sig = Signature::new(invalid_r, invalid_s, false);
        let signed_tx: TxEnvelope = Signed::new_unchecked(tx, invalid_sig, signature_hash).into();
        assert!(signed_tx.presumed_sender().is_err());
    }
}
