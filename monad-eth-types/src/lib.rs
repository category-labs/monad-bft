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

use std::{fmt::Debug, ops::Deref};

use ::serde::{Deserialize, Serialize};
use alloy_consensus::{transaction::Recovered, Header};
use alloy_eips::{eip7702::RecoveredAuthorization, Decodable2718};
use alloy_primitives::{Address, FixedBytes};
use alloy_rlp::{
    encode_list, BytesMut, Decodable, Encodable, RlpDecodable, RlpDecodableWrapper, RlpEncodable,
    RlpEncodableWrapper,
};
use monad_crypto::NopPubKey;
use monad_transaction::{ReceiptEnvelope, TxEnvelope};
use monad_types::{Balance, ExecutionProtocol, FinalizedHeader, LimitedVec, Nonce, SeqNum};
use serde_with::{serde_as, DisplayFromStr};

pub mod serde;

pub const EMPTY_RLP_TX_LIST: u8 = 0xc0;
pub const MAX_TRANSACTIONS_PER_BLOCK: usize = 10000;
const MAX_OMMERS: usize = 0;
const MAX_WITHDRAWALS: usize = 0;

pub type EthAddress = [u8; 20];
pub type EthStorageKey = [u8; 32];
pub type EthCodeHash = [u8; 32];
pub type EthTxHash = [u8; 32];
pub type EthBlockHash = [u8; 32];
pub type EthStorageSlot = [u8; 32];
pub type EthCode = Vec<u8>;

pub trait ExtractEthAddress {
    fn get_eth_address(&self) -> Address;
}

impl ExtractEthAddress for NopPubKey {
    fn get_eth_address(&self) -> Address {
        Address::new([0_u8; 20])
    }
}

#[derive(Debug, Copy, Clone, Default)]
pub struct EthAccount {
    pub nonce: Nonce,
    pub balance: Balance,
    pub code_hash: Option<EthCodeHash>,
    pub is_delegated: bool,
}

#[serde_as]
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct ProposedEthHeader {
    #[serde_as(as = "serde_with::hex::Hex")]
    pub ommers_hash: [u8; 32],
    pub beneficiary: Address,
    #[serde_as(as = "serde_with::hex::Hex")]
    pub transactions_root: [u8; 32],
    #[serde_as(as = "DisplayFromStr")]
    pub difficulty: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub number: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub gas_limit: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub timestamp: u64,
    #[serde_as(as = "serde_with::hex::Hex")]
    pub extra_data: [u8; 32],
    #[serde_as(as = "serde_with::hex::Hex")]
    pub mix_hash: [u8; 32],
    #[serde_as(as = "serde_with::hex::Hex")]
    pub nonce: [u8; 8],
    #[serde_as(as = "DisplayFromStr")]
    pub base_fee_per_gas: u64,
    #[serde_as(as = "serde_with::hex::Hex")]
    pub withdrawals_root: [u8; 32],
    // cancun
    #[serde_as(as = "DisplayFromStr")]
    pub blob_gas_used: u64,
    #[serde_as(as = "DisplayFromStr")]
    pub excess_blob_gas: u64,
    #[serde_as(as = "serde_with::hex::Hex")]
    pub parent_beacon_block_root: [u8; 32],
    // eip-7685
    #[serde_as(as = "Option<serde_with::hex::Hex>")]
    pub requests_hash: Option<[u8; 32]>,
}

impl ProposedEthHeader {
    fn header_payload_length(&self) -> usize {
        let mut length = 0;
        length += self.ommers_hash.length();
        length += self.beneficiary.length();
        length += self.transactions_root.length();
        length += self.difficulty.length();
        length += self.number.length();
        length += self.gas_limit.length();
        length += self.timestamp.length();
        length += self.extra_data.length();
        length += self.mix_hash.length();
        length += self.nonce.length();
        length += self.base_fee_per_gas.length();
        length += self.withdrawals_root.length();
        length += self.blob_gas_used.length();
        length += self.excess_blob_gas.length();
        length += self.parent_beacon_block_root.length();

        if let Some(requests_hash) = &self.requests_hash {
            length += requests_hash.length();
        }

        length
    }
}

impl Encodable for ProposedEthHeader {
    fn length(&self) -> usize {
        let mut length = 0;
        length += self.header_payload_length();
        length += alloy_rlp::length_of_length(length);
        length
    }

    fn encode(&self, out: &mut dyn alloy_rlp::BufMut) {
        let list_header = alloy_rlp::Header {
            list: true,
            payload_length: self.header_payload_length(),
        };
        list_header.encode(out);
        self.ommers_hash.encode(out);
        self.beneficiary.encode(out);
        self.transactions_root.encode(out);
        self.difficulty.encode(out);
        self.number.encode(out);
        self.gas_limit.encode(out);
        self.timestamp.encode(out);
        self.extra_data.encode(out);
        self.mix_hash.encode(out);
        self.nonce.encode(out);
        self.base_fee_per_gas.encode(out);
        self.withdrawals_root.encode(out);
        self.blob_gas_used.encode(out);
        self.excess_blob_gas.encode(out);
        self.parent_beacon_block_root.encode(out);

        if let Some(requests_hash) = &self.requests_hash {
            requests_hash.encode(out);
        }
    }
}

impl Decodable for ProposedEthHeader {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let rlp_header = alloy_rlp::Header::decode(buf)?;
        if !rlp_header.list {
            return Err(alloy_rlp::Error::UnexpectedString);
        }
        let starting_len = buf.len();
        let mut this = Self {
            ommers_hash: Decodable::decode(buf)?,
            beneficiary: Decodable::decode(buf)?,
            transactions_root: Decodable::decode(buf)?,
            difficulty: Decodable::decode(buf)?,
            number: Decodable::decode(buf)?,
            gas_limit: Decodable::decode(buf)?,
            timestamp: Decodable::decode(buf)?,
            extra_data: Decodable::decode(buf)?,
            mix_hash: Decodable::decode(buf)?,
            nonce: Decodable::decode(buf)?,
            base_fee_per_gas: Decodable::decode(buf)?,
            withdrawals_root: Decodable::decode(buf)?,
            blob_gas_used: Decodable::decode(buf)?,
            excess_blob_gas: Decodable::decode(buf)?,
            parent_beacon_block_root: Decodable::decode(buf)?,
            requests_hash: None,
        };

        if starting_len - buf.len() < rlp_header.payload_length {
            this.requests_hash = Some(Decodable::decode(buf)?);
        }

        let consumed = starting_len - buf.len();
        if consumed != rlp_header.payload_length {
            return Err(alloy_rlp::Error::ListLengthMismatch {
                expected: rlp_header.payload_length,
                got: consumed,
            });
        }

        Ok(this)
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, RlpEncodableWrapper, RlpDecodableWrapper, Serialize, Deserialize,
)]
pub struct EthHeader(pub Header);

impl FinalizedHeader for EthHeader {
    fn seq_num(&self) -> SeqNum {
        SeqNum(self.0.number)
    }
}

#[derive(Clone, PartialEq, Eq, RlpEncodable, RlpDecodable, Serialize, Deserialize, Default)]
pub struct EthBlockBody {
    // TODO consider storing recovered txs inline here
    pub transactions: LimitedVec<TxEnvelope, MAX_TRANSACTIONS_PER_BLOCK>,
    pub ommers: LimitedVec<Ommer, MAX_OMMERS>,
    pub withdrawals: LimitedVec<Withdrawal, MAX_WITHDRAWALS>,
}

#[derive(Clone, Debug, PartialEq, Eq, RlpEncodable, RlpDecodable, Serialize, Deserialize)]
pub struct Ommer {}
#[derive(Clone, Debug, PartialEq, Eq, RlpEncodable, RlpDecodable, Serialize, Deserialize)]
pub struct Withdrawal {}

impl Debug for EthBlockBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EthBlockBody")
            .field("num_txns", &format!("{}", self.transactions.len()))
            .finish_non_exhaustive()
    }
}

#[derive(Clone, PartialEq, Eq, Debug, RlpEncodable, RlpDecodable, Serialize)]
pub struct EthExecutionProtocol;
impl ExecutionProtocol for EthExecutionProtocol {
    type ProposedHeader = ProposedEthHeader;
    type FinalizedHeader = EthHeader;
    type Body = EthBlockBody;
}

#[derive(Clone, Debug)]
pub struct ValidatedTx {
    pub tx: Recovered<TxEnvelope>,
    pub authorizations_7702: Vec<RecoveredAuthorization>,
}

impl Deref for ValidatedTx {
    type Target = Recovered<TxEnvelope>;

    fn deref(&self) -> &Self::Target {
        &self.tx
    }
}

#[derive(Debug, Clone, Default)]
pub struct BlockHeader {
    pub hash: FixedBytes<32>,
    pub header: Header,
}

#[derive(Debug, Clone, Hash, PartialEq, Eq)]
pub struct TransactionLocation {
    pub tx_index: u64,
    pub block_num: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptWithLogIndex {
    pub receipt: ReceiptEnvelope,
    pub starting_log_index: u64,
}

impl Encodable for ReceiptWithLogIndex {
    fn encode(&self, out: &mut dyn alloy_rlp::BufMut) {
        let mut encoded_receipt: BytesMut = BytesMut::new();
        self.receipt.encode(&mut encoded_receipt);
        let enc: [&dyn Encodable; 2] = [&encoded_receipt, &self.starting_log_index];
        encode_list::<_, dyn Encodable>(&enc, out);
    }
}

impl Decodable for ReceiptWithLogIndex {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let (receipt, starting_log_index) =
            decode_stored_record::<_, alloy_consensus::ReceiptEnvelope, u64>(buf)?;
        Ok(ReceiptWithLogIndex {
            receipt,
            starting_log_index,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxEnvelopeWithSender {
    pub tx: TxEnvelope,
    pub sender: Address,
}

impl Encodable for TxEnvelopeWithSender {
    fn encode(&self, out: &mut dyn alloy_rlp::BufMut) {
        let mut encoded_tx: BytesMut = BytesMut::new();
        self.tx.encode(&mut encoded_tx);
        let enc: [&dyn Encodable; 2] = [&encoded_tx, &self.sender];
        encode_list::<_, dyn Encodable>(&enc, out);
    }
}

impl Decodable for TxEnvelopeWithSender {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let (tx, sender) = decode_stored_record::<_, alloy_consensus::TxEnvelope, Address>(buf)?;
        Ok(TxEnvelopeWithSender { tx, sender })
    }
}

/// Ethereum records retain the cursor semantics of the original Alloy reader.
/// Native TrieDB records contain raw EIP-2718 bytes; archives wrap them in RLP.
fn decode_stored_record<T, E, M>(buf: &mut &[u8]) -> alloy_rlp::Result<(T, M)>
where
    T: Decodable2718 + Decodable + From<E>,
    E: Decodable,
    M: Decodable,
{
    use alloy_rlp::Header;
    let mut probe = *buf;
    let headers = (|| {
        let outer = Header::decode(&mut probe)?;
        if !outer.list {
            return Err(alloy_rlp::Error::UnexpectedString);
        }
        let contents = probe;
        let inner = Header::decode(&mut probe)?;
        if inner.list {
            return Err(alloy_rlp::Error::UnexpectedList);
        }
        Ok((outer, contents, inner))
    })();
    let (outer, contents, inner) = headers.inspect_err(|_| *buf = probe)?;
    let (record, rest) = contents.split_at(outer.payload_length);
    let prefix_len = contents.len() - probe.len();
    let after_prefix = record.get(prefix_len..).unwrap_or_default();
    let bytes = &after_prefix[..inner.payload_length.min(after_prefix.len())];
    let native_tag = Some(&monad_transaction::MONAD_TX_TYPE);
    let raw = bytes.first() == native_tag;
    let mut nested = bytes;
    let wrapped = !raw
        && Header::decode_bytes(&mut nested, false)
            .is_ok_and(|payload| payload.first() == native_tag);
    if !raw && !wrapped {
        // Historical Ethereum records use Alloy's stream decoder and cursor semantics.
        *buf = probe;
        return Ok((E::decode(buf)?.into(), M::decode(buf)?));
    }
    let mut metadata = after_prefix
        .get(inner.payload_length..)
        .ok_or(alloy_rlp::Error::InputTooShort)?;
    let envelope = if raw {
        T::decode_2718_exact(bytes)?
    } else {
        alloy_rlp::decode_exact::<T>(bytes)?
    };
    let value = M::decode(&mut metadata)?;
    if !metadata.is_empty() {
        return Err(alloy_rlp::Error::UnexpectedLength);
    }
    *buf = rest;
    Ok((envelope, value))
}

#[cfg(test)]
mod test {
    use alloy_consensus::{
        constants::{EMPTY_TRANSACTIONS, EMPTY_WITHDRAWALS},
        Receipt, Signed, TxEip1559, TxLegacy, EMPTY_OMMER_ROOT_HASH,
    };
    use alloy_eips::Encodable2718;
    use alloy_primitives::{Signature, U256};
    use alloy_rlp::Header as RlpHeader;
    use monad_transaction::{TxMonad, TxType};

    use super::*;

    #[derive(Debug, RlpEncodable, RlpDecodable)]
    struct ProposedEthHeaderCancun {
        pub ommers_hash: [u8; 32],
        pub beneficiary: Address,
        pub transactions_root: [u8; 32],
        pub difficulty: u64,
        pub number: u64,
        pub gas_limit: u64,
        pub timestamp: u64,
        pub extra_data: [u8; 32],
        pub mix_hash: [u8; 32],
        pub nonce: [u8; 8],
        pub base_fee_per_gas: u64,
        pub withdrawals_root: [u8; 32],
        // cancun
        pub blob_gas_used: u64,
        pub excess_blob_gas: u64,
        pub parent_beacon_block_root: [u8; 32],
    }

    #[test]
    fn test_proposed_eth_header_backward_compat() {
        let old_header = ProposedEthHeaderCancun {
            ommers_hash: *EMPTY_OMMER_ROOT_HASH,
            beneficiary: Address::new([0xff_u8; 20]),
            transactions_root: *EMPTY_TRANSACTIONS,
            difficulty: 0,
            number: 72,
            gas_limit: 150_000_000,
            timestamp: 1756656000,
            extra_data: [0_u8; 32],
            mix_hash: [0xff_u8; 32],
            nonce: [0_u8; 8],
            base_fee_per_gas: 100_000_000_000,
            withdrawals_root: *EMPTY_WITHDRAWALS,
            blob_gas_used: 0,
            excess_blob_gas: 0,
            parent_beacon_block_root: [0_u8; 32],
        };

        let encoded = alloy_rlp::encode(&old_header);
        let new_header: ProposedEthHeader = alloy_rlp::decode_exact(&encoded).unwrap();

        assert_eq!(new_header.ommers_hash, old_header.ommers_hash);
        assert_eq!(new_header.beneficiary, old_header.beneficiary);
        assert_eq!(new_header.transactions_root, old_header.transactions_root);
        assert_eq!(new_header.difficulty, old_header.difficulty);
        assert_eq!(new_header.number, old_header.number);
        assert_eq!(new_header.gas_limit, old_header.gas_limit);
        assert_eq!(new_header.timestamp, old_header.timestamp);
        assert_eq!(new_header.extra_data, old_header.extra_data);
        assert_eq!(new_header.mix_hash, old_header.mix_hash);
        assert_eq!(new_header.nonce, old_header.nonce);
        assert_eq!(new_header.base_fee_per_gas, old_header.base_fee_per_gas);
        assert_eq!(new_header.withdrawals_root, old_header.withdrawals_root);
        assert_eq!(new_header.blob_gas_used, old_header.blob_gas_used);
        assert_eq!(new_header.excess_blob_gas, old_header.excess_blob_gas);
        assert_eq!(
            new_header.parent_beacon_block_root,
            old_header.parent_beacon_block_root
        );
        assert_eq!(new_header.requests_hash, None);

        // new encoding with requests_hash == None can be decoded as old header

        let new_header = ProposedEthHeader {
            ommers_hash: *EMPTY_OMMER_ROOT_HASH,
            beneficiary: Address::new([0xff_u8; 20]),
            transactions_root: *EMPTY_TRANSACTIONS,
            difficulty: 0,
            number: 72,
            gas_limit: 150_000_000,
            timestamp: 1756656000,
            extra_data: [0_u8; 32],
            mix_hash: [0xff_u8; 32],
            nonce: [0_u8; 8],
            base_fee_per_gas: 100_000_000_000,
            withdrawals_root: *EMPTY_WITHDRAWALS,
            blob_gas_used: 0,
            excess_blob_gas: 0,
            parent_beacon_block_root: [0_u8; 32],
            requests_hash: None,
        };

        let encoded = alloy_rlp::encode(&new_header);
        let old_header: ProposedEthHeaderCancun = alloy_rlp::decode_exact(&encoded).unwrap();

        assert_eq!(new_header.ommers_hash, old_header.ommers_hash);
        assert_eq!(new_header.beneficiary, old_header.beneficiary);
        assert_eq!(new_header.transactions_root, old_header.transactions_root);
        assert_eq!(new_header.difficulty, old_header.difficulty);
        assert_eq!(new_header.number, old_header.number);
        assert_eq!(new_header.gas_limit, old_header.gas_limit);
        assert_eq!(new_header.timestamp, old_header.timestamp);
        assert_eq!(new_header.extra_data, old_header.extra_data);
        assert_eq!(new_header.mix_hash, old_header.mix_hash);
        assert_eq!(new_header.nonce, old_header.nonce);
        assert_eq!(new_header.base_fee_per_gas, old_header.base_fee_per_gas);
        assert_eq!(new_header.withdrawals_root, old_header.withdrawals_root);
        assert_eq!(new_header.blob_gas_used, old_header.blob_gas_used);
        assert_eq!(new_header.excess_blob_gas, old_header.excess_blob_gas);
        assert_eq!(
            new_header.parent_beacon_block_root,
            old_header.parent_beacon_block_root
        );
    }

    #[test]
    fn test_proposed_eth_header_toml_roundtrip_u64_max() {
        let header = ProposedEthHeader {
            ommers_hash: *EMPTY_OMMER_ROOT_HASH,
            beneficiary: Address::new([0xff_u8; 20]),
            transactions_root: *EMPTY_TRANSACTIONS,
            difficulty: u64::MAX,
            number: u64::MAX,
            gas_limit: u64::MAX,
            timestamp: u64::MAX,
            extra_data: [0_u8; 32],
            mix_hash: [0xff_u8; 32],
            nonce: [0_u8; 8],
            base_fee_per_gas: u64::MAX,
            withdrawals_root: *EMPTY_WITHDRAWALS,
            blob_gas_used: u64::MAX,
            excess_blob_gas: u64::MAX,
            parent_beacon_block_root: [0_u8; 32],
            requests_hash: None,
        };

        let encoded = toml::to_string_pretty(&header).unwrap();
        let decoded: ProposedEthHeader = toml::from_str(&encoded).unwrap();

        let re_encoded = toml::to_string_pretty(&decoded).unwrap();
        assert_eq!(re_encoded, encoded);
        assert_eq!(decoded, header);
    }

    fn frame(list: bool, length: usize, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        RlpHeader {
            list,
            payload_length: length,
        }
        .encode(&mut out);
        out.extend_from_slice(payload);
        out
    }

    fn list(payload: &[u8]) -> Vec<u8> {
        frame(true, payload.len(), payload)
    }

    fn transactions() -> Vec<TxEnvelope> {
        let signature = Signature::new(U256::from(1), U256::from(1), false);
        vec![
            Signed::new_unhashed(TxLegacy::default(), signature).into(),
            Signed::new_unhashed(TxEip1559::default(), signature).into(),
            Signed::new_unhashed(
                TxMonad {
                    chain_id: 20143,
                    gas_limit: 21_000,
                    ..Default::default()
                },
                signature,
            )
            .into(),
        ]
    }

    fn record(payload: &[u8], metadata: &[u8]) -> Vec<u8> {
        list(&[alloy_rlp::encode(payload), metadata.to_vec()].concat())
    }

    fn assert_stored_formats<T: Decodable + Encodable + Debug + PartialEq>(
        value: T,
        raw: &[u8],
        network: &[u8],
        metadata: &[u8],
    ) {
        let archive = record(network, metadata);
        // Preserve the existing archive writer format; no storage version migration.
        assert_eq!(alloy_rlp::encode(&value), archive);
        for encoded in [record(raw, metadata), archive] {
            assert_eq!(alloy_rlp::decode_exact::<T>(&encoded).unwrap(), value);
            let stream = [encoded.clone(), encoded.clone()].concat();
            let mut rest = stream.as_slice();
            assert_eq!(T::decode(&mut rest).unwrap(), value);
            assert_eq!(rest, encoded);
            assert_eq!(T::decode(&mut rest).unwrap(), value);
            assert!(rest.is_empty());
        }
    }

    fn assert_record_bounds<T: Decodable>(raw: &[u8], network: &[u8], metadata: &[u8]) {
        for payload in [raw, network] {
            let field = alloy_rlp::encode(payload);
            let fields = [field.clone(), metadata.to_vec()].concat();
            for length in 0..fields.len() {
                // Metadata is present in the input but outside the record's boundary.
                assert!(T::decode(&mut frame(true, length, &fields).as_slice()).is_err());
            }
            for length in 0..=payload.len() + 1 {
                if length != payload.len() {
                    let malformed_field = frame(false, length, payload);
                    let malformed = list(&[malformed_field, metadata.to_vec()].concat());
                    assert!(T::decode(&mut malformed.as_slice()).is_err());
                }
            }
            let payload_with_suffix = [payload.to_vec(), vec![0x80]].concat();
            assert!(T::decode(&mut record(&payload_with_suffix, metadata).as_slice()).is_err());
            // A recognized native record commits the stream cursor only after its metadata succeeds.
            for invalid in [
                record(payload, &[]),
                record(payload, &[0xc0]),
                record(&payload_with_suffix, metadata),
            ] {
                let stream = [invalid, record(payload, metadata)].concat();
                let mut cursor = stream.as_slice();
                assert!(T::decode(&mut cursor).is_err());
                assert_eq!(cursor, stream);
            }
            let extra_element = list(&[fields, vec![0x80]].concat());
            assert!(T::decode(&mut extra_element.as_slice()).is_err());
            // A list cannot replace the record's byte string field.
            let wrong_kind = list(&[list(payload), metadata.to_vec()].concat());
            assert!(T::decode(&mut wrong_kind.as_slice()).is_err());
        }
        let extra_wrapper = alloy_rlp::encode(network);
        assert!(T::decode(&mut record(&extra_wrapper, metadata).as_slice()).is_err());
    }

    #[test]
    fn transaction_database_and_archive_formats_preserve_identity_and_sender() {
        for tx in transactions() {
            let raw = tx.encoded_2718();
            let network = alloy_rlp::encode(&tx);
            let hash = *tx.hash();
            let digest = tx.signature_hash();
            let value = TxEnvelopeWithSender {
                tx,
                sender: Address::repeat_byte(0x11),
            };
            let metadata = alloy_rlp::encode(value.sender);
            let from_db: TxEnvelopeWithSender =
                alloy_rlp::decode_exact(record(&raw, &metadata)).unwrap();
            assert_eq!(*from_db.tx.hash(), hash);
            assert_eq!(from_db.tx.signature_hash(), digest);
            assert_stored_formats(value, &raw, &network, &metadata);
        }
    }

    #[test]
    fn receipt_database_and_archive_formats_preserve_receipts_and_log_index() {
        for ty in [TxType::Legacy, TxType::Eip1559, TxType::Monad] {
            let receipt =
                ReceiptEnvelope::try_from_typed(ty, Receipt::default().with_bloom()).unwrap();
            let raw = receipt.encoded_2718();
            let network = alloy_rlp::encode(&receipt);
            let value = ReceiptWithLogIndex {
                receipt,
                starting_log_index: 257,
            };
            let metadata = alloy_rlp::encode(value.starting_log_index);
            assert_stored_formats(value, &raw, &network, &metadata);
        }
    }

    // The original record format reads both headers, then the Alloy envelope and metadata.
    fn ethereum_record<E: Decodable, M: Decodable>(buf: &mut &[u8]) -> alloy_rlp::Result<(E, M)> {
        if !RlpHeader::decode(buf)?.list {
            return Err(alloy_rlp::Error::UnexpectedString);
        }
        if RlpHeader::decode(buf)?.list {
            return Err(alloy_rlp::Error::UnexpectedList);
        }
        Ok((E::decode(buf)?, M::decode(buf)?))
    }

    #[test]
    fn ethereum_record_decoders_preserve_the_base_cursor() {
        fn compare<E: Decodable + Encodable, M: Decodable + Encodable, R: Decodable>(
            payload: &[u8],
            metadata: M,
            fields: impl Fn(R) -> (Vec<u8>, Vec<u8>),
        ) {
            let metadata = alloy_rlp::encode(metadata);
            let canonical = record(payload, &metadata);
            let field = alloy_rlp::encode(payload);
            let contents = [field, metadata].concat();
            for entry in [canonical.clone(), frame(true, 1, &contents)] {
                let stream = [entry, canonical.clone()].concat();
                let (mut expected, mut actual) = (stream.as_slice(), stream.as_slice());
                let expected_value = ethereum_record::<E, M>(&mut expected)
                    .ok()
                    .map(|(e, m)| (alloy_rlp::encode(e), alloy_rlp::encode(m)));
                assert_eq!(R::decode(&mut actual).ok().map(&fields), expected_value);
                assert_eq!(actual, expected);
            }
        }
        for tx in transactions().into_iter().filter(|v| !v.is_monad()) {
            for bytes in [tx.encoded_2718(), alloy_rlp::encode(&tx)] {
                compare::<alloy_consensus::TxEnvelope, _, TxEnvelopeWithSender>(
                    &bytes,
                    Address::repeat_byte(1),
                    |r| (alloy_rlp::encode(r.tx), alloy_rlp::encode(r.sender)),
                );
            }
        }
        for ty in [TxType::Legacy, TxType::Eip1559] {
            let r = ReceiptEnvelope::try_from_typed(ty, Receipt::default().with_bloom()).unwrap();
            for bytes in [r.encoded_2718(), alloy_rlp::encode(&r)] {
                compare::<alloy_consensus::ReceiptEnvelope, _, ReceiptWithLogIndex>(
                    &bytes,
                    257u64,
                    |r| {
                        (
                            alloy_rlp::encode(r.receipt),
                            alloy_rlp::encode(r.starting_log_index),
                        )
                    },
                );
            }
        }
    }

    #[test]
    fn empty_stored_field_does_not_read_a_native_tag_from_metadata() {
        let stream = record(&[], &[0x40]);
        let (mut reference, mut actual) = (stream.as_slice(), stream.as_slice());
        assert!(ethereum_record::<alloy_consensus::ReceiptEnvelope, u64>(&mut reference).is_err());
        assert!(ReceiptWithLogIndex::decode(&mut actual).is_err());
        assert_eq!(actual, reference);
    }

    #[test]
    fn native_transaction_database_decoder_bounds_record_and_envelope() {
        for tx in transactions().into_iter().filter(TxEnvelope::is_monad) {
            assert_record_bounds::<TxEnvelopeWithSender>(
                &tx.encoded_2718(),
                &alloy_rlp::encode(tx),
                &alloy_rlp::encode(Address::repeat_byte(0x11)),
            );
        }
    }

    #[test]
    fn native_receipt_stores_four_fields_and_rejects_a_fifth() {
        let receipt = Receipt {
            status: true.into(),
            cumulative_gas_used: 21_000,
            logs: Vec::<alloy_primitives::Log>::new(),
        }
        .with_bloom();
        let raw = [vec![0x40], alloy_rlp::encode(&receipt)].concat();
        let value = ReceiptWithLogIndex {
            receipt: ReceiptEnvelope::try_from_typed(TxType::Monad, receipt).unwrap(),
            starting_log_index: 257,
        };
        let metadata = alloy_rlp::encode(value.starting_log_index);
        assert_eq!(value.receipt.encoded_2718(), raw);
        assert_stored_formats(value, &raw, &alloy_rlp::encode(raw.as_slice()), &metadata);

        let mut fields = &raw[1..];
        let payload = RlpHeader::decode_bytes(&mut fields, true).unwrap();
        assert!(fields.is_empty());
        let five = [vec![0x40], list(&[payload, &[0xc0]].concat())].concat();
        for envelope in [five.clone(), alloy_rlp::encode(five.as_slice())] {
            assert!(
                alloy_rlp::decode_exact::<ReceiptWithLogIndex>(record(&envelope, &metadata))
                    .is_err()
            );
        }
    }

    #[test]
    fn native_receipt_database_decoder_bounds_record_and_envelope() {
        let receipt =
            ReceiptEnvelope::try_from_typed(TxType::Monad, Receipt::default().with_bloom())
                .unwrap();
        assert_record_bounds::<ReceiptWithLogIndex>(
            &receipt.encoded_2718(),
            &alloy_rlp::encode(receipt),
            &alloy_rlp::encode(257u64),
        );
    }

    #[test]
    fn block_body_bounds_native_transactions_and_preserves_mixed_blocks() {
        let txs = transactions();
        let body = EthBlockBody {
            transactions: txs.clone().into(),
            ..Default::default()
        };
        let bytes = alloy_rlp::encode(&body);
        let decoded: EthBlockBody = alloy_rlp::decode_exact(&bytes).unwrap();
        assert_eq!(decoded, body);
        assert_eq!(alloy_rlp::encode(decoded), bytes);

        for tx in txs.into_iter().filter(TxEnvelope::is_monad) {
            let raw = tx.encoded_2718();
            let mut malformed = vec![raw.clone()];
            for length in 0..=raw.len() + 1 {
                if length != raw.len() {
                    malformed.push(frame(false, length, &raw));
                }
            }
            let with_suffix = [raw, vec![0x80]].concat();
            malformed.push(alloy_rlp::encode(with_suffix.as_slice()));
            for item in malformed {
                let tx_list = list(&item);
                let body = list(&[tx_list, vec![0xc0, 0xc0]].concat());
                assert!(alloy_rlp::decode_exact::<EthBlockBody>(body).is_err());
            }
        }
    }
}
