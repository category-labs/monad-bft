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

use std::{
    collections::{BTreeMap, HashSet},
    pin::Pin,
    task::{Context, Poll},
};

use alloy_primitives::{Address, TxHash, U256};
use alloy_rlp::{RlpDecodable, RlpEncodable};
use monad_eth_block_policy::validation::StaticValidationError;
use monad_transaction::TxEnvelope;
use serde::{Deserialize, Serialize};

pub const DEFAULT_TX_PRIORITY: U256 = U256::from_limbs([0xFFFFu64, 0, 0, 0]);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EthTxPoolEvent {
    pub tx_hash: TxHash,
    pub action: EthTxPoolEventType,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EthTxPoolEventType {
    /// The tx was inserted into the txpool.
    Insert {
        address: Address,
        owned: bool,

        #[serde(with = "eth_tx_pool_event_type_tx_serde")]
        tx: TxEnvelope,
    },

    /// The tx was committed and is thus finalized.
    Commit,

    /// The tx was dropped for the attached reason.
    Drop { reason: EthTxPoolDropReason },

    /// The tx timed out and was evicted.
    Evict { reason: EthTxPoolEvictReason },
}

mod eth_tx_pool_event_type_tx_serde {
    use monad_transaction::TxEnvelope;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S>(tx: &TxEnvelope, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let bytes = alloy_rlp::encode(tx);

        <Vec<u8> as Serialize>::serialize(&bytes, serializer)
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<TxEnvelope, D::Error>
    where
        D: Deserializer<'de>,
    {
        let bytes = <Vec<u8> as Deserialize>::deserialize(deserializer)?;

        alloy_rlp::decode_exact(bytes).map_err(<D::Error as serde::de::Error>::custom)
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EthTxPoolDropReason {
    NotWellFormed(StaticValidationError),
    InvalidSignature,
    NonceTooLow,
    FeeTooLow,
    InsufficientBalance,
    ExistingHigherPriority,
    ReplacedByHigherPriority {
        replacement: TxHash,
    },
    PoolFull,
    PoolNotReady,
    Internal(EthTxPoolInternalDropReason),
    /// A universal transaction (0x40) whose SENDER is not its ECDSA signer.
    SenderMismatch,
    /// A universal transaction (0x40) whose SENDER is not the address of its FLEX_AUTH key.
    AuthAddressMismatch,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EthTxPoolInternalDropReason {
    ExecutionStateReadError,
    NotReady,
}

impl EthTxPoolDropReason {
    pub fn as_user_string(&self) -> String {
        match self {
            EthTxPoolDropReason::NotWellFormed(err) => match err {
                StaticValidationError::InvalidChainId { .. } => "Invalid chain ID",
                StaticValidationError::MaxPriorityOverMaxFee { .. } => "Max priority fee too high",
                StaticValidationError::InitCodeLimitExceeded { .. } => {
                    "Init code size limit exceeded"
                }
                StaticValidationError::EncodedLengthLimitExceeded => {
                    "Encoded length limit exceeded"
                }
                StaticValidationError::GasLimitUnderFloorDataGas { .. } => "Gas limit too low",
                StaticValidationError::GasLimitUnderIntrinsicGas { .. } => "Gas limit too low",
                StaticValidationError::GasLimitOverTFMGasLimit { .. } => {
                    "Exceeds transaction gas limit"
                }
                StaticValidationError::GasLimitOverProposalGasLimit { .. } => {
                    "Exceeds transaction gas limit"
                }
                StaticValidationError::NonceExceedsMax => "Nonce exceeds maximum",
                StaticValidationError::InvalidSignature => "Invalid transaction signature",
                StaticValidationError::UnsupportedTransactionType => "Unsupported transaction type",
                StaticValidationError::AuthorizationListEmpty => "EIP7702 authorization list empty",
                StaticValidationError::AuthorizationListLengthLimitExceeded => {
                    "EIP7702 authorization list length limit exceeded"
                }
                StaticValidationError::FeatureNotActive => "Transaction feature not active",
                StaticValidationError::UnknownAuthScheme => "Authentication scheme not active",
                StaticValidationError::InvalidAuthLength => {
                    "Authentication key or signature length does not match its scheme"
                }
            },
            EthTxPoolDropReason::InvalidSignature => "Transaction signature is invalid",
            EthTxPoolDropReason::NonceTooLow => "Transaction nonce too low",
            EthTxPoolDropReason::FeeTooLow => "Transaction fee too low",
            EthTxPoolDropReason::InsufficientBalance => "Signer had insufficient balance",
            EthTxPoolDropReason::PoolFull => "Transaction pool is full",
            EthTxPoolDropReason::ExistingHigherPriority => {
                "An existing transaction had higher priority"
            }
            EthTxPoolDropReason::ReplacedByHigherPriority { .. } => {
                "A newer transaction had higher priority"
            }
            EthTxPoolDropReason::PoolNotReady => "Transaction pool is not ready",
            EthTxPoolDropReason::Internal(_) => "Internal error",
            EthTxPoolDropReason::SenderMismatch => "Transaction sender does not match its signer",
            EthTxPoolDropReason::AuthAddressMismatch => {
                "Transaction sender is not the address of its authentication key"
            }
        }
        .to_owned()
    }
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EthTxPoolEvictReason {
    Expired,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct EthTxPoolSnapshot {
    pub txs: HashSet<TxHash>,
}

#[derive(RlpEncodable, RlpDecodable)]
pub struct EthTxPoolIpcTx {
    pub tx: TxEnvelope,
    pub priority: U256,

    // TODO(andr-dev): Pass extra_data to custom sequencers
    pub extra_data: Vec<u8>,
}

impl EthTxPoolIpcTx {
    pub fn new_with_default_priority(tx: TxEnvelope, extra_data: Vec<u8>) -> Self {
        Self {
            tx,
            priority: DEFAULT_TX_PRIORITY,
            extra_data,
        }
    }
}

pub trait EthTxPoolTxInputStream {
    fn poll_txs(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        generate_snapshot: impl Fn() -> EthTxPoolSnapshot,
    ) -> Poll<Vec<EthTxPoolIpcTx>>;

    fn broadcast_tx_events(self: Pin<&mut Self>, events: BTreeMap<TxHash, EthTxPoolEventType>);
}

#[cfg(test)]
mod tests {
    use alloy_consensus::Signed;
    use alloy_eips::Encodable2718;
    use alloy_primitives::{Address, Signature, U256};
    use alloy_rlp::Header;
    use monad_transaction::{TxEnvelope, TxMonad};
    use serde::Serialize;

    use super::{EthTxPoolEventType, EthTxPoolIpcTx, DEFAULT_TX_PRIORITY};

    #[test]
    fn test_default_tx_priority() {
        assert_eq!(DEFAULT_TX_PRIORITY, U256::from(0xFFFFu64));
    }

    fn transaction() -> TxEnvelope {
        Signed::new_unhashed(
            TxMonad {
                chain_id: 20143,
                gas_limit: 21_000,
                ..Default::default()
            },
            Signature::new(U256::from(1), U256::from(1), false),
        )
        .into()
    }

    fn frame(list: bool, length: usize, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        Header {
            list,
            payload_length: length,
        }
        .encode(&mut out);
        out.extend_from_slice(payload);
        out
    }

    fn malformed_frames(tx: &TxEnvelope) -> Vec<Vec<u8>> {
        let raw = tx.encoded_2718();
        let mut frames = vec![raw.clone()];
        for length in 0..=raw.len() + 1 {
            if length != raw.len() {
                frames.push(frame(false, length, &raw));
            }
        }
        let suffix = [raw, vec![0x80]].concat();
        frames.push(alloy_rlp::encode(suffix.as_slice()));
        frames
    }

    #[test]
    fn ipc_admission_requires_exact_transaction_framing() {
        let tx = transaction();
        let ipc = EthTxPoolIpcTx::new_with_default_priority(tx.clone(), vec![1, 2, 3]);
        let encoded = alloy_rlp::encode(&ipc);
        let decoded: EthTxPoolIpcTx = alloy_rlp::decode_exact(&encoded).unwrap();
        assert_eq!(decoded.tx, tx);
        assert_eq!(decoded.tx.hash(), tx.hash());
        assert_eq!(decoded.tx.signature_hash(), tx.signature_hash());
        assert_eq!(alloy_rlp::encode(&decoded), encoded);

        for malformed in malformed_frames(&tx) {
            let fields = [
                malformed,
                alloy_rlp::encode(ipc.priority),
                alloy_rlp::encode(ipc.extra_data.as_slice()),
            ]
            .concat();
            let encoded = frame(true, fields.len(), &fields);
            assert!(alloy_rlp::decode_exact::<EthTxPoolIpcTx>(encoded).is_err());
        }
    }

    #[test]
    fn ipc_insert_events_reject_raw_and_misframed_transaction_bytes() {
        // The event's transaction field is a byte vector containing network RLP.
        #[derive(Serialize)]
        enum WireEvent {
            Insert {
                address: Address,
                owned: bool,
                tx: Vec<u8>,
            },
        }

        let tx = transaction();
        let address = Address::repeat_byte(0x11);
        let serialize = |bytes| {
            bincode::serialize(&WireEvent::Insert {
                address,
                owned: true,
                tx: bytes,
            })
            .unwrap()
        };
        let expected = EthTxPoolEventType::Insert {
            address,
            owned: true,
            tx: tx.clone(),
        };
        let encoded = serialize(alloy_rlp::encode(&tx));
        assert_eq!(bincode::serialize(&expected).unwrap(), encoded);
        assert_eq!(
            bincode::deserialize::<EthTxPoolEventType>(&encoded).unwrap(),
            expected
        );
        for bytes in malformed_frames(&tx) {
            assert!(bincode::deserialize::<EthTxPoolEventType>(&serialize(bytes)).is_err());
        }
    }

    #[test]
    fn appended_drop_reasons_keep_the_existing_wire_indices() {
        use monad_eth_block_policy::validation::StaticValidationError;

        use super::{EthTxPoolDropReason, EthTxPoolEvent, EthTxPoolInternalDropReason};

        // bincode encodes an enum by variant index, so appending variants keeps the old ones
        let index = |reason: &EthTxPoolDropReason| {
            u32::from_le_bytes(bincode::serialize(reason).unwrap()[..4].try_into().unwrap())
        };
        let not_well_formed = |error| EthTxPoolDropReason::NotWellFormed(error);
        let static_index = |reason: &EthTxPoolDropReason| {
            u32::from_le_bytes(
                bincode::serialize(reason).unwrap()[4..8]
                    .try_into()
                    .unwrap(),
            )
        };
        assert_eq!(
            index(&EthTxPoolDropReason::Internal(
                EthTxPoolInternalDropReason::NotReady
            )),
            9
        );
        assert_eq!(index(&EthTxPoolDropReason::SenderMismatch), 10);
        assert_eq!(index(&EthTxPoolDropReason::AuthAddressMismatch), 11);
        assert_eq!(
            static_index(&not_well_formed(StaticValidationError::NonceExceedsMax)),
            12
        );
        for (error, expected) in [
            (StaticValidationError::FeatureNotActive, 13),
            (StaticValidationError::UnknownAuthScheme, 14),
            (StaticValidationError::InvalidAuthLength, 15),
        ] {
            assert_eq!(static_index(&not_well_formed(error)), expected);
        }

        for reason in [
            EthTxPoolDropReason::SenderMismatch,
            EthTxPoolDropReason::AuthAddressMismatch,
            not_well_formed(StaticValidationError::FeatureNotActive),
            not_well_formed(StaticValidationError::UnknownAuthScheme),
            not_well_formed(StaticValidationError::InvalidAuthLength),
        ] {
            let event = EthTxPoolEvent {
                tx_hash: Default::default(),
                action: EthTxPoolEventType::Drop { reason },
            };
            let decoded: EthTxPoolEvent =
                bincode::deserialize(&bincode::serialize(&event).unwrap()).unwrap();
            assert_eq!(decoded.action, event.action);
            assert!(!reason.as_user_string().is_empty());
        }
    }
}
