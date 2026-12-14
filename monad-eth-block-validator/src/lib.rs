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
    collections::{btree_map::Entry as BTreeMapEntry, VecDeque},
    marker::PhantomData,
};

use alloy_consensus::{
    constants::EMPTY_WITHDRAWALS, proofs::calculate_transaction_root, transaction::Recovered,
    Transaction, EMPTY_OMMER_ROOT_HASH,
};
use alloy_eips::eip7702::{RecoveredAuthority, RecoveredAuthorization};
use alloy_primitives::U256;
use alloy_rlp::Encodable;
use error::{EthBlockValidationError, HeaderError, PayloadError, TxnError};
use monad_chain_config::{
    execution_revision::ExecutionChainParams,
    revision::{ChainParams, ChainRevision},
    ChainConfig,
};
use monad_consensus_types::{
    block::{BlockPolicy, ConsensusBlockHeader, ConsensusFullBlock, TxnFee, TxnFees},
    block_validator::BlockValidator,
    metrics::Metrics,
    payload::ConsensusBlockBody,
};
use monad_crypto::certificate_signature::{
    CertificateSignaturePubKey, CertificateSignatureRecoverable,
};
use monad_eth_block_policy::{
    compute_txn_max_gas_cost,
    flex::SharedFlexVerifier,
    nonce_usage::{NonceUsage, NonceUsageMap},
    timestamp_ns_to_secs,
    validation::{static_validate_native_authentication, static_validate_transaction},
    EthBlockPolicy, EthValidatedBlock,
};
use monad_eth_types::{
    EthBlockBody, EthExecutionProtocol, ExtractEthAddress, ProposedEthHeader, ValidatedTx,
};
use monad_execution_state_read::ExecutionStateRead;
use monad_secp::{RecoverableAddress, SenderError};
use monad_system_calls::{validator::SystemTransactionValidator, SYSTEM_SENDER_ETH_ADDRESS};
use monad_transaction::{FlexVerifier, TxEnvelope};
use monad_types::Balance;
use monad_validator::signature_collection::{SignatureCollection, SignatureCollectionPubKeyType};
use rayon::iter::{IntoParallelIterator, IntoParallelRefIterator, ParallelIterator};
use tracing::{debug, trace, trace_span, warn};

pub mod error;

type SystemTransactions = Vec<ValidatedTx>;
type ValidatedTxns = Vec<ValidatedTx>;

/// Validates transactions as valid Ethereum transactions and also validates that
/// the list of transactions will create a valid Ethereum block
pub struct EthBlockValidator<ST, SCT>
where
    ST: CertificateSignatureRecoverable,
    SCT: SignatureCollection<NodeIdPubKey = CertificateSignaturePubKey<ST>>,
{
    flex_verifier: SharedFlexVerifier,
    _phantom: PhantomData<(ST, SCT)>,
}

impl<ST, SCT> EthBlockValidator<ST, SCT>
where
    ST: CertificateSignatureRecoverable,
    SCT: SignatureCollection<NodeIdPubKey = CertificateSignaturePubKey<ST>>,
{
    /// A validator that verifies FLEX_AUTH signatures with `flex_verifier`. Nodes pass the shared
    /// verifier, `monad_flex_auth::Verifier`.
    pub fn new(flex_verifier: SharedFlexVerifier) -> Self {
        Self {
            flex_verifier,
            _phantom: PhantomData,
        }
    }
}

/// A validator that rejects every FLEX_AUTH transaction, for tests and mocks without the shared
/// verifier. Nodes use [`EthBlockValidator::new`].
impl<ST, SCT> Default for EthBlockValidator<ST, SCT>
where
    ST: CertificateSignatureRecoverable,
    SCT: SignatureCollection<NodeIdPubKey = CertificateSignaturePubKey<ST>>,
{
    fn default() -> Self {
        Self::new(SharedFlexVerifier::reject_all())
    }
}

// FIXME: add specific error returns for the different failures
impl<ST, SCT, ESRT, CCT, CRT>
    BlockValidator<ST, SCT, EthExecutionProtocol, EthBlockPolicy<ST, SCT, CCT, CRT>, ESRT, CCT, CRT>
    for EthBlockValidator<ST, SCT>
where
    ST: CertificateSignatureRecoverable,
    SCT: SignatureCollection<NodeIdPubKey = CertificateSignaturePubKey<ST>>,
    ESRT: ExecutionStateRead<ST, SCT>,
    CertificateSignaturePubKey<ST>: ExtractEthAddress,
    CCT: ChainConfig<CRT>,
    CRT: ChainRevision,
{
    type BlockValidationError = EthBlockValidationError;

    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(seq_num = header.seq_num.as_u64())
    )]
    fn validate(
        &self,
        header: ConsensusBlockHeader<ST, SCT, EthExecutionProtocol>,
        body: ConsensusBlockBody<EthExecutionProtocol>,
        author_pubkey: Option<&SignatureCollectionPubKeyType<SCT>>,
        chain_config: &CCT,
        metrics: &mut Metrics,
    ) -> Result<
        <EthBlockPolicy<ST, SCT, CCT, CRT> as BlockPolicy<
            ST,
            SCT,
            EthExecutionProtocol,
            ESRT,
            CCT,
            CRT,
        >>::ValidatedBlock,
        Self::BlockValidationError,
    > {
        let chain_params = chain_config
            .get_chain_revision(header.block_round)
            .chain_params();
        let execution_chain_params = chain_config
            .get_execution_chain_revision(timestamp_ns_to_secs(header.timestamp_ns))
            .execution_chain_params();

        if let Err(header_error) = Self::validate_block_header(
            &header,
            &body,
            author_pubkey,
            chain_params,
            execution_chain_params,
        ) {
            debug!(?header_error, ?header, "failed block header validation");
            if matches!(header_error, HeaderError::RandaoError) {
                metrics
                    .consensus_events
                    .failed_verify_randao_reveal_sig
                    .inc();
            }

            return Err(EthBlockValidationError::HeaderError(header_error));
        }

        match Self::validate_block_body(&header, &body, chain_config, &self.flex_verifier) {
            Ok((system_txns, validated_txns, nonce_usages, txn_fees)) => {
                let block = ConsensusFullBlock::new(header, body).expect("verified block body id");

                Ok(EthValidatedBlock {
                    block,
                    system_txns,
                    validated_txns,
                    nonce_usages,
                    txn_fees,
                })
            }
            Err(error) => {
                match &error {
                    EthBlockValidationError::PayloadError(payload_err) => {
                        debug!(?payload_err, "EthBlockValidator payload validation failed");
                    }
                    EthBlockValidationError::SystemTxnError(sys_txn_err) => {
                        metrics.consensus_events.failed_txn_validation.inc();
                        debug!(?sys_txn_err, "EthBlockValidator sys txn validation failed");
                    }
                    EthBlockValidationError::TxnError(txn_err) => {
                        metrics.consensus_events.failed_txn_validation.inc();
                        debug!(?txn_err, "EthBlockValidator txn validation failed");
                    }
                    _ => {}
                }

                Err(error)
            }
        }
    }
}

impl<ST, SCT> EthBlockValidator<ST, SCT>
where
    ST: CertificateSignatureRecoverable,
    SCT: SignatureCollection<NodeIdPubKey = CertificateSignaturePubKey<ST>>,
    CertificateSignaturePubKey<ST>: ExtractEthAddress,
{
    /// Set as a public function for fuzzer integration but does not need to be called externally otherwise
    pub fn validate_block_header(
        header: &ConsensusBlockHeader<ST, SCT, EthExecutionProtocol>,
        body: &ConsensusBlockBody<EthExecutionProtocol>,
        author_pubkey: Option<&SignatureCollectionPubKeyType<SCT>>,
        chain_params: &ChainParams,
        execution_chain_params: &ExecutionChainParams,
    ) -> Result<(), HeaderError> {
        if header.block_body_id != body.get_id() {
            // TODO evidence collection: this is malicious behaviour?
            return Err(HeaderError::HeaderPayloadMismatch {
                expected_body_id: body.get_id(),
                actual: header.block_body_id,
            });
        }

        if let Some(author_pubkey) = author_pubkey {
            if let Err(err) = header
                .round_signature
                .verify(header.block_round, author_pubkey)
            {
                warn!(?err, "Invalid randao_reveal signature");
                return Err(HeaderError::RandaoError);
            };
        }

        let ProposedEthHeader {
            ommers_hash,
            beneficiary: _,
            transactions_root,
            withdrawals_root,
            difficulty,
            number,
            gas_limit,
            timestamp,
            mix_hash,
            nonce,
            base_fee_per_gas,
            extra_data,
            blob_gas_used,
            excess_blob_gas,
            parent_beacon_block_root,
            requests_hash,
        } = &header.execution_inputs;

        if ommers_hash != EMPTY_OMMER_ROOT_HASH {
            return Err(HeaderError::NonEmptyOmmersHash(ommers_hash.into()));
        }
        let expected_transactions_root =
            calculate_transaction_root(&body.execution_body.transactions);
        if transactions_root != expected_transactions_root {
            return Err(HeaderError::InvalidTransactionsRoot {
                expected: expected_transactions_root,
                actual: transactions_root.into(),
            });
        }
        if withdrawals_root != EMPTY_WITHDRAWALS {
            return Err(HeaderError::NonEmptyWithdrawalsRoot(
                withdrawals_root.into(),
            ));
        }
        if difficulty != &0 {
            return Err(HeaderError::NonZeroDifficulty(*difficulty));
        }
        if number != &header.seq_num.0 {
            return Err(HeaderError::InvalidHeaderNumber {
                expected: header.seq_num.0,
                actual: *number,
            });
        }
        if gas_limit != &chain_params.proposal_gas_limit {
            return Err(HeaderError::InvalidGasLimit {
                expected: chain_params.proposal_gas_limit,
                actual: *gas_limit,
            });
        }
        if u128::from(*timestamp) != header.timestamp_ns / 1_000_000_000 {
            return Err(HeaderError::InvalidTimestamp {
                consensus_header_timestamp: header.timestamp_ns / 1_000_000_000,
                eth_header_timestamp: u128::from(*timestamp),
            });
        }
        if *mix_hash != header.round_signature.get_hash().0 {
            return Err(HeaderError::InvalidRoundSignatureHash {
                expected: header.round_signature.get_hash().0.into(),
                actual: mix_hash.into(),
            });
        }
        if nonce != &[0_u8; 8] {
            return Err(HeaderError::NonEmptyHeaderNonce(nonce.into()));
        }
        if extra_data != &[0_u8; 32] {
            return Err(HeaderError::NonEmptyExtraData(extra_data.into()));
        }
        if blob_gas_used != &0 {
            return Err(HeaderError::NonZeroBlockGasUsed(*blob_gas_used));
        }
        if excess_blob_gas != &0 {
            return Err(HeaderError::NonZeroExcessBlobGas(*excess_blob_gas));
        }
        if parent_beacon_block_root != &[0_u8; 32] {
            return Err(HeaderError::NonEmptyParentBeaconRoot(
                parent_beacon_block_root.into(),
            ));
        }

        if header.base_fee != *base_fee_per_gas {
            return Err(HeaderError::InvalidBaseFee {
                consensus_header_base_fee: header.base_fee,
                eth_header_base_fee: *base_fee_per_gas,
            });
        }

        // Monad does not use request hashes yet
        // It is set to zero hash for prague compatibility
        let expected_requests_hash = execution_chain_params.prague_enabled.then_some([0_u8; 32]);
        if requests_hash != &expected_requests_hash {
            return Err(HeaderError::InvalidRequestsHash {
                expected: expected_requests_hash,
                actual: *requests_hash,
            });
        }

        Ok(())
    }

    /// Validates the individual transactions in the block body, and block limits such as block gas limits and transaction limits
    /// For each transaction, validate that there is no nonce gap within this block
    /// Actual nonce and balance validation against account state and preceding blocks is done in check_coherency in monad-eth-block-policy
    /// Execution client also validates that transaction sender must be an EOA or delegated EOA (not a smart contract)
    /// However, consensus does not have the latest account state to validate this due to delayed execution
    /// It is deemed acceptable to skip this validation in consensus
    /// As it is impractical for a sender to find a hash collision to deploy code on its own address
    /// Set as a public function for fuzzer integration but does not need to be called externally otherwise
    pub fn validate_block_body<CCT, CRT>(
        header: &ConsensusBlockHeader<ST, SCT, EthExecutionProtocol>,
        body: &ConsensusBlockBody<EthExecutionProtocol>,
        chain_config: &CCT,
        flex_verifier: &(impl FlexVerifier + Sync + ?Sized),
    ) -> Result<(SystemTransactions, ValidatedTxns, NonceUsageMap, TxnFees), EthBlockValidationError>
    where
        CCT: ChainConfig<CRT>,
        CRT: ChainRevision,
    {
        let chain_params = chain_config
            .get_chain_revision(header.block_round)
            .chain_params();
        let chain_id = chain_config.chain_id();

        let execution_chain_params = {
            let timestamp_s: u64 = (header.timestamp_ns / 1_000_000_000)
                .try_into()
                // we don't assert because timestamp_ns is untrusted
                .unwrap_or(u64::MAX);

            chain_config
                .get_execution_chain_revision(timestamp_s)
                .execution_chain_params()
        };

        let EthBlockBody {
            transactions,
            ommers,
            withdrawals,
        } = &body.execution_body;

        if !ommers.is_empty() {
            return Err(PayloadError::NonEmptyOmmers(ommers.to_vec()).into());
        }

        if !withdrawals.is_empty() {
            return Err(PayloadError::NonEmptyWithdrawals(withdrawals.to_vec()).into());
        }

        // early return if number of transactions exceed limit
        // no need to individually validate transactions
        let num_txs = transactions.len();
        if num_txs > chain_params.tx_limit {
            return Err(PayloadError::ExceededNumTxnLimit { num_txs }.into());
        }

        // early return if sum of transaction gas limits exceed block gas limit
        let total_gas: u64 = transactions
            .iter()
            .try_fold(0u64, |acc, tx| acc.checked_add(tx.gas_limit()))
            .ok_or(PayloadError::ExceededBlockGasLimit {
                total_gas: u64::MAX,
            })?;
        if total_gas > chain_params.proposal_gas_limit {
            return Err(PayloadError::ExceededBlockGasLimit { total_gas }.into());
        }

        // early return if proposal size exceed limit, before any signature is checked
        let proposal_size: usize = transactions.iter().map(|tx| tx.length()).sum();
        if proposal_size as u64 > chain_params.proposal_byte_limit {
            return Err(PayloadError::ExceededBlockSizeLimit {
                txs_size: proposal_size,
            }
            .into());
        }

        // the authentication checks that need no signature verification, so that a block with an
        // inactive feature or scheme costs no FLEX_AUTH verification
        for tx in transactions.iter() {
            if let Err(txn_err) = static_validate_native_authentication(tx, execution_chain_params)
            {
                debug!(
                    ?tx,
                    ?txn_err,
                    "transaction authentication static validation failed"
                );
                return Err(TxnError::StaticValidationError(txn_err).into());
            }
        }

        // authenticating the senders verifies every ECDSA and FLEX_AUTH signature
        let recovered_txns: VecDeque<Recovered<TxEnvelope>> = transactions
            .par_iter()
            .map(|tx| {
                let _span = trace_span!("validator: authenticate sender").entered();
                let signer = tx.authenticate_sender(flex_verifier)?;
                Ok(Recovered::new_unchecked(tx.clone(), signer))
            })
            .collect::<Result<_, SenderError>>()
            .map_err(|sender_error| match sender_error {
                SenderError::Recovery(error) => TxnError::SignerRecoveryError(error),
                SenderError::Auth(error) => TxnError::AuthenticationError(error),
            })?;

        let (system_txns, eth_txns) = match SystemTransactionValidator::extract_system_transactions(
            header,
            recovered_txns,
            chain_config,
        ) {
            Ok((system_txns, eth_txns)) => (system_txns, eth_txns),
            Err(system_txn_error) => {
                debug!(
                    ?system_txn_error,
                    "failed to extract system transactions from block"
                );
                return Err(system_txn_error.into());
            }
        };

        debug!(
            total_gas,
            proposal_size,
            txs = eth_txns.len(),
            "proposal stats"
        );

        let mut nonce_usages = NonceUsageMap::default();

        for sys_txn in &system_txns {
            let maybe_old_nonce_usage = nonce_usages.add_known(sys_txn.signer(), sys_txn.nonce());
            // A block is invalid if we see a smaller or equal nonce
            // after the first or if there is a nonce gap
            if let Some(old_nonce_usage) = maybe_old_nonce_usage {
                match old_nonce_usage {
                    NonceUsage::Possible(_) => {
                        // TODO: assert this ?
                        // This should never happen since system transactions are validated
                        // first and they are always legacy
                        // System account cannot be the authority of an authorization
                        warn!("unexpected possible nonce usage for system transaction");
                        return Err(TxnError::InvalidNonce.into());
                    }
                    NonceUsage::Known(old_nonce) => {
                        let Some(expected_nonce) = old_nonce.checked_add(1) else {
                            debug!(old_nonce, ?sys_txn, "nonce overflow for system transaction");
                            return Err(TxnError::NonceOverflow.into());
                        };

                        if expected_nonce != sys_txn.nonce() {
                            debug!(
                                expected_nonce,
                                ?sys_txn,
                                "invalid nonce for system transaction"
                            );
                            return Err(TxnError::InvalidNonce.into());
                        }
                    }
                }
            }
        }

        // early return if any user transaction fails static validation
        for eth_txn in eth_txns.iter() {
            if let Err(txn_err) =
                static_validate_transaction(eth_txn, chain_id, chain_params, execution_chain_params)
            {
                debug!(?eth_txn, ?txn_err, "transaction static validation failed");
                return Err(TxnError::StaticValidationError(txn_err).into());
            }
        }

        let validated_txns: Vec<ValidatedTx> = eth_txns
            .into_par_iter()
            .map(|eth_txn| {
                if let Some(txn_7702) = eth_txn.as_eip7702() {
                    let authorizations_7702: Vec<RecoveredAuthorization> = txn_7702
                        .tx()
                        .authorization_list
                        .par_iter()
                        .filter_map(|signed_auth| {
                            signed_auth.recover_authority().ok().map(|authority| {
                                RecoveredAuthorization::new_unchecked(
                                    signed_auth.inner().clone(),
                                    RecoveredAuthority::Valid(authority),
                                )
                            })
                        })
                        .collect();
                    ValidatedTx {
                        tx: eth_txn,
                        authorizations_7702,
                    }
                } else {
                    ValidatedTx {
                        tx: eth_txn,
                        authorizations_7702: Vec::new(),
                    }
                }
            })
            .collect();

        let mut txn_fees: TxnFees = TxnFees::default();
        for eth_txn in validated_txns.iter() {
            let block_base_fee = header.base_fee;
            if eth_txn.max_fee_per_gas() < u128::from(block_base_fee) {
                debug!(
                    ?eth_txn,
                    block_base_fee, "transaction max fee less than base fee"
                );
                return Err(TxnError::MaxFeeLessThanBaseFee.into());
            }

            let maybe_old_nonce_usage = nonce_usages.add_known(eth_txn.signer(), eth_txn.nonce());
            // txn iteration is following the same order as they are in the
            // block. A block is invalid if we see a smaller or equal nonce
            // after the first or if there is a nonce gap
            if let Some(old_nonce_usage) = maybe_old_nonce_usage {
                match old_nonce_usage {
                    NonceUsage::Possible(_) => {
                        // Could be valid or invalid authorization, can't verify within block
                    }
                    NonceUsage::Known(old_nonce) => {
                        let Some(expected_nonce) = old_nonce.checked_add(1) else {
                            // previous transaction had nonce of u64::MAX
                            debug!(old_nonce, ?eth_txn, "nonce overflow for eth txn");
                            return Err(TxnError::NonceOverflow.into());
                        };

                        if expected_nonce != eth_txn.nonce() {
                            debug!(expected_nonce, ?eth_txn, "invalid nonce for eth txn");
                            return Err(TxnError::InvalidNonce.into());
                        }
                    }
                }
            }

            // we first consider delegation status of authority addresses before dealing with reserve balance
            // authorizations for the current transaction also count towards has_delegated status in reserve balance
            if eth_txn.is_eip7702() {
                for recovered_auth in eth_txn.authorizations_7702.iter() {
                    let Some(authority) = recovered_auth.authority() else {
                        continue;
                    };

                    // do not allow system account from sending authorization
                    if authority == SYSTEM_SENDER_ETH_ADDRESS {
                        debug!(
                            ?eth_txn,
                            "transaction includes system account authorization"
                        );
                        return Err(TxnError::InvalidSystemAccountAuthorization.into());
                    }

                    // TODO: currently consensus and execution both treats invalid authorization as has_delegated
                    // this has to be updated together with execution change in the future
                    txn_fees
                        .entry(authority)
                        .and_modify(|e| e.is_delegated = true)
                        .or_insert(TxnFee {
                            first_txn_value: Balance::ZERO,
                            first_txn_gas: Balance::ZERO,
                            max_gas_cost: Balance::ZERO,
                            is_delegated: true,
                            delegation_before_first_txn: true,
                        });

                    // authorizations with invalid chain id are skipped for nonce tracking
                    if !recovered_auth.chain_id().is_zero()
                        && *recovered_auth.chain_id() != U256::from(chain_config.chain_id())
                    {
                        continue;
                    }

                    // EIP-7702 states that only authority with empty code or already delegated is considered a valid authorization
                    // Otherwise the authorization is skipped
                    // Similar to consensus not validating transaction sender is an EOA, code check is skipped here
                    // It is deemed impractical for an authority to find a hash collision to deploy code on its own address

                    // update nonce usage for authority
                    match nonce_usages.entry(authority) {
                        BTreeMapEntry::Occupied(nonce_usage) => match nonce_usage.into_mut() {
                            NonceUsage::Known(nonce) => {
                                if let Some(next) = nonce.checked_add(1) {
                                    if next == recovered_auth.nonce() {
                                        *nonce = next;
                                    }
                                } else {
                                    // nonce overflow, invalid
                                    debug!(?eth_txn, "sender account over nonce limit");
                                    return Err(TxnError::NonceOverflow.into());
                                }
                            }
                            NonceUsage::Possible(possible_nonces) => {
                                possible_nonces.push_back(recovered_auth.nonce());
                            }
                        },
                        BTreeMapEntry::Vacant(nonce_usage) => {
                            nonce_usage.insert(NonceUsage::Possible(VecDeque::from_iter([
                                recovered_auth.nonce(),
                            ])));
                        }
                    }
                }
            }

            let txn_fee_entry = txn_fees
                .entry(eth_txn.signer())
                .and_modify(|e| {
                    e.max_gas_cost = e
                        .max_gas_cost
                        .saturating_add(compute_txn_max_gas_cost(eth_txn, block_base_fee));
                })
                .or_insert(TxnFee {
                    first_txn_value: eth_txn.value(),
                    first_txn_gas: compute_txn_max_gas_cost(eth_txn, block_base_fee),
                    max_gas_cost: Balance::ZERO,
                    is_delegated: false,
                    delegation_before_first_txn: false,
                });

            trace!(seq_num = ?header.seq_num, address = ?eth_txn.signer(), nonce = ?eth_txn.nonce(), ?txn_fee_entry, "TxnFeeEntry");
        }

        Ok((system_txns, validated_txns, nonce_usages, txn_fees))
    }
}

#[cfg(test)]
mod test {
    use std::{collections::BTreeMap, time::Duration};

    use alloy_consensus::Signed;
    use alloy_eips::eip7702::SignedAuthorization;
    use alloy_primitives::{Address, FixedBytes, Signature, B256, U256};
    use itertools::{FoldWhile, Itertools};
    use monad_chain_config::{
        revision::{ChainParams, MockChainRevision},
        MockChainConfig,
    };
    use monad_consensus_types::{
        payload::{ConsensusBlockBodyId, ConsensusBlockBodyInner, RoundSignature},
        quorum_certificate::QuorumCertificate,
    };
    use monad_crypto::{certificate_signature::CertificateKeyPair, NopKeyPair, NopSignature};
    use monad_eth_testutil::{
        compute_expected_nonce_usages, generate_consensus_test_block, make_eip7702_tx,
        make_legacy_tx, make_signed_authorization, recover_tx, secret_to_eth_address,
        ConsensusTestBlock,
    };
    use monad_execution_state_read::InMemoryStateInner;
    use monad_testutil::signing::MockSignatures;
    use monad_types::{Epoch, NodeId, Round, SeqNum, GENESIS_SEQ_NUM};
    use proptest::prelude::*;

    use super::*;

    const BASE_FEE: u128 = 100_000_000_000;
    const BASE_FEE_TREND: u64 = 0;
    const BASE_FEE_MOMENT: u64 = 0;

    const PROPOSAL_GAS_LIMIT: u64 = 300_000_000;
    const PROPOSAL_SIZE_LIMIT: u64 = 4_000_000;
    const MAX_RESERVE_BALANCE: u128 = 100_000_000_000_000_000_000;

    fn get_header(
        payload_id: ConsensusBlockBodyId,
    ) -> ConsensusBlockHeader<NopSignature, MockSignatures<NopSignature>, EthExecutionProtocol>
    {
        let nop_keypair = NopKeyPair::from_bytes(&mut [0_u8; 32]).unwrap();
        ConsensusBlockHeader::new(
            NodeId::new(nop_keypair.pubkey()),
            Epoch(1),
            Round(1),
            Vec::new(), // delayed_execution_results
            ProposedEthHeader::default(),
            payload_id,
            QuorumCertificate::genesis_qc(),
            GENESIS_SEQ_NUM + SeqNum(1),
            1,
            RoundSignature::new(Round(1), &nop_keypair),
            BASE_FEE as u64,
            BASE_FEE_TREND,
            BASE_FEE_MOMENT,
        )
    }

    fn native_block_body(chain_id: u64) -> ConsensusBlockBody<EthExecutionProtocol> {
        use alloy_consensus::SignableTransaction;
        use alloy_primitives::TxKind;
        use alloy_signer::SignerSync;
        use alloy_signer_local::PrivateKeySigner;
        use monad_transaction::TxMonad;

        let tx = TxMonad {
            chain_id,
            gas_limit: 21_000,
            max_fee_per_gas: BASE_FEE,
            to: TxKind::Call(Address::repeat_byte(1)),
            ..Default::default()
        };
        let signer = PrivateKeySigner::from_bytes(&B256::repeat_byte(0x0a)).unwrap();
        let signature = signer.sign_hash_sync(&tx.signature_hash()).unwrap();
        ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: vec![tx.into_signed(signature).into()].into(),
                ..Default::default()
            },
        })
    }

    #[test]
    fn native_block_body_activates_at_its_execution_timestamp() {
        use monad_chain_config::{MonadChainConfig, MONAD_DEVNET_CHAIN_ID};
        use monad_eth_block_policy::validation::StaticValidationError;

        let mut config = MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, None).unwrap();
        const FORK: u64 = 100;
        config.execution_v_next_activation = Some(FORK);
        let body = native_block_body(config.chain_id());
        let mut header = get_header(body.get_id());
        let mut validate = |time: u64| {
            header.timestamp_ns = u128::from(time) * 1_000_000_000;
            header.execution_inputs.timestamp = time;
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &body,
                &config,
                &SharedFlexVerifier::reject_all(),
            )
        };
        assert!(matches!(
            validate(FORK - 1),
            Err(EthBlockValidationError::TxnError(
                TxnError::StaticValidationError(StaticValidationError::UnsupportedTransactionType)
            ))
        ));
        assert_eq!(validate(FORK).unwrap().1.len(), 1);
    }

    #[test]
    fn native_block_validator_checks_transactions_root_and_requests_hash() {
        use monad_chain_config::{
            execution_revision::MonadExecutionRevision, MonadChainConfig, MONAD_DEVNET_CHAIN_ID,
        };

        let config = MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, None).unwrap();
        let timestamp = 1;
        assert_eq!(
            config.get_execution_chain_revision(timestamp),
            MonadExecutionRevision::V_NEXT
        );
        let body = native_block_body(config.chain_id());
        let mut header = get_header(body.get_id());
        header.timestamp_ns = u128::from(timestamp) * 1_000_000_000;
        header.execution_inputs = ProposedEthHeader {
            ommers_hash: *EMPTY_OMMER_ROOT_HASH,
            transactions_root: *calculate_transaction_root(&body.execution_body.transactions),
            withdrawals_root: *EMPTY_WITHDRAWALS,
            number: header.seq_num.0,
            timestamp,
            gas_limit: config
                .get_chain_revision(header.block_round)
                .chain_params()
                .proposal_gas_limit,
            base_fee_per_gas: header.base_fee,
            mix_hash: header.round_signature.get_hash().0,
            requests_hash: Some([0; 32]),
            ..Default::default()
        };
        let validator = EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::default();
        let validate = |header| {
            BlockValidator::<
                _,
                _,
                EthExecutionProtocol,
                EthBlockPolicy<_, _, _, _>,
                InMemoryStateInner<_, _>,
                _,
                _,
            >::validate(
                &validator,
                header,
                body.clone(),
                None,
                &config,
                &mut Metrics::default(),
            )
        };
        let block = validate(header.clone()).unwrap();
        assert_eq!(block.validated_txns.len(), 1);
        assert_eq!(
            block.validated_txns[0].tx.hash(),
            body.execution_body.transactions[0].hash()
        );

        let mut wrong_root = header.clone();
        wrong_root.execution_inputs.transactions_root =
            *calculate_transaction_root::<TxEnvelope>(&[]);
        assert!(matches!(
            validate(wrong_root),
            Err(EthBlockValidationError::HeaderError(
                HeaderError::InvalidTransactionsRoot { .. }
            ))
        ));
        header.execution_inputs.requests_hash = None;
        assert!(matches!(
            validate(header),
            Err(EthBlockValidationError::HeaderError(
                HeaderError::InvalidRequestsHash { .. }
            ))
        ));
    }

    #[test]
    fn test_validated_tx_extraction() {
        let txn1 = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, 1, 10);

        let authorization_list = vec![
            make_signed_authorization(
                B256::repeat_byte(0xCu8),
                secret_to_eth_address(B256::repeat_byte(0x1u8)),
                50,
            ),
            make_signed_authorization(
                B256::repeat_byte(0xDu8),
                secret_to_eth_address(B256::repeat_byte(0x2u8)),
                2,
            ),
        ];
        let txn2 = make_eip7702_tx(
            B256::repeat_byte(0xBu8),
            BASE_FEE,
            0,
            1_000_000,
            2,
            authorization_list,
            0,
        );

        // create a block with the above transactions
        let txs = vec![txn1, txn2];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_ok());

        let (_, validated_txns, _, _) = result.unwrap();
        assert_eq!(validated_txns.len(), 2);
        assert_eq!(validated_txns[0].authorizations_7702.len(), 0);
        assert_eq!(validated_txns[1].authorizations_7702.len(), 2);
    }

    #[test]
    fn test_delegation_status_extraction() {
        let authorization_list = vec![
            make_signed_authorization(
                B256::repeat_byte(0xAu8),
                secret_to_eth_address(B256::repeat_byte(0x1u8)),
                50,
            ),
            make_signed_authorization(
                B256::repeat_byte(0xCu8),
                secret_to_eth_address(B256::repeat_byte(0x2u8)),
                2,
            ),
        ];
        let txn1 = make_legacy_tx(B256::repeat_byte(0xCu8), BASE_FEE, 30_000, 1, 10);
        let txn2 = make_eip7702_tx(
            B256::repeat_byte(0xBu8),
            BASE_FEE,
            0,
            1_000_000,
            2,
            authorization_list,
            0,
        );
        let txn3 = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, 1, 10);

        // create a block with the above transactions
        let txs = vec![txn1, txn2, txn3];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_ok());

        let (_, _, _, txn_fees) = result.unwrap();
        assert_eq!(txn_fees.len(), 3);
        let signer_a = secret_to_eth_address(B256::repeat_byte(0xAu8));
        let signer_b = secret_to_eth_address(B256::repeat_byte(0xBu8));
        let signer_c = secret_to_eth_address(B256::repeat_byte(0xCu8));

        assert!(txn_fees.get(&signer_a).unwrap().is_delegated);
        assert!(txn_fees.get(&signer_a).unwrap().delegation_before_first_txn);

        assert!(!txn_fees.get(&signer_b).unwrap().is_delegated);
        assert!(!txn_fees.get(&signer_b).unwrap().delegation_before_first_txn);

        assert!(txn_fees.get(&signer_c).unwrap().is_delegated);
        assert!(!txn_fees.get(&signer_c).unwrap().delegation_before_first_txn);
    }

    #[test]
    fn test_invalid_block_with_nonce_gap() {
        // txn1 with nonce 1 while txn2 with nonce 3 (there is a nonce gap)
        let txn1 = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, 1, 10);
        let txn2 = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, 3, 10);

        // create a block with the above transactions
        let txs = vec![txn1, txn2];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        // block validation should return error
        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(matches!(
            result,
            Err(EthBlockValidationError::TxnError(TxnError::InvalidNonce))
        ));
    }

    #[test]
    fn test_invalid_block_with_max_nonce() {
        // txn1 with max nonce while txn2 is a 7702 transaction with any nonce from the same signer
        let txn1 = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, u64::MAX, 10);

        let auth_list = vec![make_signed_authorization(
            B256::repeat_byte(0xAu8),
            secret_to_eth_address(B256::repeat_byte(0x1u8)),
            1,
        )];
        let txn2 = make_eip7702_tx(
            B256::repeat_byte(0xBu8),
            BASE_FEE,
            0,
            1_000_000,
            1,
            auth_list,
            0,
        );

        // create a block with the above transactions
        let txs = vec![txn1, txn2];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        // block validation should return error
        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(matches!(
            result,
            Err(EthBlockValidationError::TxnError(TxnError::NonceOverflow))
        ));
    }

    #[test]
    fn test_invalid_block_over_gas_limit() {
        let chain_config = MockChainConfig::DEFAULT;
        let proposal_gas_limit = chain_config
            .get_chain_revision(Round(1))
            .chain_params
            .proposal_gas_limit;

        // total gas used is higher than block gas limit
        let txn1 = make_legacy_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            proposal_gas_limit,
            1,
            10,
        );
        let txn2 = make_legacy_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            proposal_gas_limit,
            2,
            10,
        );

        // create a block with the above transactions
        let txs = vec![txn1, txn2];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        // block validation should return error
        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(matches!(
            result,
            Err(EthBlockValidationError::PayloadError(
                PayloadError::ExceededBlockGasLimit { total_gas: _ }
            ))
        ));
    }

    #[test]
    fn test_invalid_block_over_tx_limit() {
        // tx limit per block is 1
        let txn1 = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, 1, 10);
        let txn2 = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, 2, 10);

        // create a block with the above transactions
        let txs = vec![txn1, txn2];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        // block validation should return error
        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::new(&ChainParams {
                    tx_limit: 1,
                    proposal_gas_limit: PROPOSAL_GAS_LIMIT,
                    proposal_byte_limit: PROPOSAL_SIZE_LIMIT,
                    max_reserve_balance: MAX_RESERVE_BALANCE,
                    vote_pace: Duration::ZERO,
                }),
                &SharedFlexVerifier::reject_all(),
            );
        assert!(matches!(
            result,
            Err(EthBlockValidationError::PayloadError(
                PayloadError::ExceededNumTxnLimit { num_txs: _ }
            ))
        ));
    }

    #[test]
    fn test_invalid_block_over_size_limit() {
        // proposal limit is 4MB
        let txn1 = make_legacy_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            30_000,
            1,
            PROPOSAL_SIZE_LIMIT as usize,
        );

        // create a block with the above transactions
        let txs = vec![txn1];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        // block validation should return error
        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(matches!(
            result,
            Err(EthBlockValidationError::PayloadError(
                PayloadError::ExceededBlockSizeLimit { txs_size: _ }
            ))
        ));
    }

    #[test]
    fn test_invalid_eip2_signature() {
        let valid_txn = make_legacy_tx(B256::repeat_byte(0xAu8), BASE_FEE, 30_000, 1, 10);

        // create a block with the above transaction
        let txs = vec![valid_txn.clone()];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        // block validation should return Ok
        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_ok());

        // ECDSA signature is malleable
        // given a signature, we can form a second signature by computing additive inverse of s and flips v
        let original_signature = valid_txn.signature().expect("legacy transaction");
        let secp256k1_n = U256::from_str_radix(
            "FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFEBAAEDCE6AF48A03BBFD25E8CD0364141",
            16,
        )
        .unwrap();
        let new_s = secp256k1_n.saturating_sub(original_signature.s());

        // form the new signature and transaction
        let invalid_signature = Signature::from_scalars_and_parity(
            original_signature.r().into(),
            new_s.into(),
            !original_signature.v(),
        );
        let inner_tx = valid_txn.as_legacy().unwrap().tx();
        let invalid_txn: TxEnvelope =
            Signed::new_unchecked(inner_tx.clone(), invalid_signature, *valid_txn.tx_hash()).into();

        // both transactions recover to the same signer
        assert_eq!(
            valid_txn.recover_signer_unchecked().unwrap(),
            invalid_txn.recover_signer_unchecked().unwrap()
        );

        // create a block with the above transaction
        let txs = vec![invalid_txn];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        // block validation should return Err
        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(matches!(
            result,
            Err(EthBlockValidationError::TxnError(
                TxnError::StaticValidationError(_)
            ))
        ));
    }

    // TODO write tests for rest of eth-block-validator stuff

    #[test]
    fn test_7702_skipped_tuple() {
        let auth_list = vec![
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x1u8)),
                1,
            ),
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x3u8)),
                3,
            ),
        ];

        let txn1 = make_eip7702_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            0,
            1_000_000,
            1,
            auth_list,
            0,
        );
        let txn2 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 2, 10);
        let txn3 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 4, 10);

        let txs = vec![txn1, txn2, txn3];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_err());
    }

    #[test]
    fn test_7702_valid_tuple() {
        let auth_list = vec![
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x1u8)),
                1,
            ),
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x2u8)),
                2,
            ),
        ];

        let txn1 = make_eip7702_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            0,
            1_000_000,
            1,
            auth_list,
            0,
        );
        let txn2 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 3, 10);
        let txn3 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 4, 10);

        let txs = vec![txn1, txn2, txn3];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_ok());
    }

    #[test]
    fn test_7702_invalid_tuple_followed_by_valid_nonces() {
        let auth_list = vec![
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x1u8)),
                1,
            ),
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x2u8)),
                3,
            ),
        ];

        let txn1 = make_eip7702_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            0,
            1_000_000,
            1,
            auth_list,
            0,
        );
        let txn2 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 2, 10);
        let txn3 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 3, 10);

        let txs = vec![txn1, txn2, txn3];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_ok());
    }

    #[test]
    fn test_7702_skipped_tuple2() {
        let txn1 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 1, 10);

        let auth_list = vec![
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x1u8)),
                2,
            ),
            make_signed_authorization(
                B256::repeat_byte(0xBu8),
                secret_to_eth_address(B256::repeat_byte(0x3u8)),
                4,
            ),
        ];

        let txn2 = make_eip7702_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            0,
            1_000_000,
            1,
            auth_list,
            0,
        );
        let txn3 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 3, 10);
        let txn4 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 5, 10);

        let txs = vec![txn1, txn2, txn3, txn4];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_err());
    }

    #[test]
    fn test_7702_skipped_tuples_across_7702_txns() {
        let auth_list_1 = vec![make_signed_authorization(
            B256::repeat_byte(0xBu8),
            secret_to_eth_address(B256::repeat_byte(0x1u8)),
            1,
        )];
        let auth_list_2 = vec![make_signed_authorization(
            B256::repeat_byte(0xBu8),
            secret_to_eth_address(B256::repeat_byte(0x2u8)),
            3,
        )];

        let txn1 = make_eip7702_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            0,
            1_000_000,
            1,
            auth_list_1,
            0,
        );
        let txn2 = make_eip7702_tx(
            B256::repeat_byte(0xAu8),
            BASE_FEE,
            0,
            1_000_000,
            2,
            auth_list_2,
            0,
        );
        let txn3 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 2, 10);
        let txn4 = make_legacy_tx(B256::repeat_byte(0xBu8), BASE_FEE, 30_000, 4, 10);

        let txs = vec![txn1, txn2, txn3, txn4];
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });
        let header = get_header(payload.get_id());

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
                &header,
                &payload,
                &MockChainConfig::DEFAULT,
                &SharedFlexVerifier::reject_all(),
            );
        assert!(result.is_err());
    }

    prop_compose! {
        fn signed_authorization_strategy()(authority in 1..=4u8, address in 1..=4u8, nonce in 0..8u64)
        -> SignedAuthorization {
            // TODO(andr-dev): Make invalid chain id authorization
            make_signed_authorization(
                FixedBytes([authority; 32]),
                secret_to_eth_address(FixedBytes([address; 32])),
                nonce,
            )
        }
    }

    fn eip7702_tx_strategy(
        tx_signer: FixedBytes<32>,
        nonce: u64,
    ) -> impl Strategy<Value = Recovered<TxEnvelope>> {
        (1..=8usize)
            .prop_flat_map(|authorizations| {
                prop::collection::vec(signed_authorization_strategy(), authorizations)
            })
            .prop_map(move |authorization_list| {
                recover_tx(make_eip7702_tx(
                    tx_signer,
                    BASE_FEE,
                    0,
                    1_000_000,
                    nonce,
                    authorization_list,
                    0,
                ))
            })
    }

    fn block_with_eip7702_txs_strategy(
        tx_signer: FixedBytes<32>,
        starting_nonce: u64,
    ) -> impl Strategy<Value = ConsensusTestBlock<NopSignature, MockSignatures<NopSignature>>> {
        (1..=16u64)
            .prop_map(move |nonce_offset| starting_nonce + nonce_offset)
            .prop_flat_map(move |len| {
                (0..len)
                    .map(|nonce| eip7702_tx_strategy(tx_signer, nonce))
                    .collect::<Vec<_>>()
            })
            .prop_map(|txs| {
                generate_consensus_test_block(
                    Round(1),
                    SeqNum(1),
                    BASE_FEE.try_into().unwrap(),
                    &MockChainConfig::DEFAULT,
                    txs,
                )
            })
    }

    fn random_block_with_eip7702_txs_strategy(
    ) -> impl Strategy<Value = ConsensusTestBlock<NopSignature, MockSignatures<NopSignature>>> {
        (4..=5u8, 0..=8u64).prop_flat_map(|(signer, starting_nonce)| {
            block_with_eip7702_txs_strategy(FixedBytes([signer; 32]), starting_nonce)
        })
    }

    #[test]
    fn test_invalid_block_header_base_fee_mismatch() {
        let nop_keypair = NopKeyPair::from_bytes(&mut [0_u8; 32]).unwrap();

        // payload with empty transactions
        let payload = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: Default::default(),
                ommers: Default::default(),
                withdrawals: Default::default(),
            },
        });

        let chain_config = MockChainConfig::DEFAULT;
        let chain_params = chain_config.get_chain_revision(Round(1)).chain_params();
        let execution_chain_params = chain_config
            .get_execution_chain_revision(1)
            .execution_chain_params();

        // header where consensus base_fee differs from eth header base_fee_per_gas
        let consensus_base_fee: u64 = 100;
        let eth_header_base_fee: u64 = 200;

        let round_signature = RoundSignature::new(Round(1), &nop_keypair);
        let seq_num = GENESIS_SEQ_NUM + SeqNum(1);
        let timestamp_ns: u128 = 1_000_000_000;

        let header: ConsensusBlockHeader<
            NopSignature,
            MockSignatures<NopSignature>,
            EthExecutionProtocol,
        > = ConsensusBlockHeader::new(
            NodeId::new(nop_keypair.pubkey()),
            Epoch(1),
            Round(1),
            Vec::new(),
            ProposedEthHeader {
                ommers_hash: *EMPTY_OMMER_ROOT_HASH,
                transactions_root: *calculate_transaction_root::<TxEnvelope>(&[]),
                withdrawals_root: *EMPTY_WITHDRAWALS,
                difficulty: 0,
                number: seq_num.0,
                gas_limit: chain_params.proposal_gas_limit,
                timestamp: (timestamp_ns / 1_000_000_000) as u64,
                extra_data: [0_u8; 32],
                mix_hash: round_signature.get_hash().0,
                nonce: [0_u8; 8],
                base_fee_per_gas: eth_header_base_fee,
                blob_gas_used: 0,
                excess_blob_gas: 0,
                parent_beacon_block_root: [0_u8; 32],
                requests_hash: Some([0_u8; 32]),
                ..ProposedEthHeader::default()
            },
            payload.get_id(),
            QuorumCertificate::genesis_qc(),
            seq_num,
            timestamp_ns,
            round_signature,
            consensus_base_fee,
            BASE_FEE_TREND,
            BASE_FEE_MOMENT,
        );

        let result =
            EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_header(
                &header,
                &payload,
                None,
                chain_params,
                execution_chain_params,
            );

        assert!(matches!(
            result,
            Err(HeaderError::InvalidBaseFee {
                consensus_header_base_fee: 100,
                eth_header_base_fee: 200,
            })
        ));
    }

    proptest! {
        #[test]
        fn proptest_validate_authorization_lists(block in random_block_with_eip7702_txs_strategy()) {
            let validator = EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::default();

            let (header, body) = block.block.split();

            let expect_success = block.validated_txns.iter().fold_while(Ok(BTreeMap::<Address, u64>::default()), |map, tx| {
                match map {
                    Err(()) => unreachable!(),
                    Ok(mut map) => {
                        match map.get_mut(tx.signer_ref()) {
                            None => {
                                map.insert(tx.signer(), tx.nonce() + 1);
                            },
                            Some(nonce) => {
                                if *nonce != tx.nonce() {
                                    return FoldWhile::Done(Err(()));
                                }

                                *nonce += 1;
                            }
                        }

                        for authorization in tx.authorization_list().into_iter().flatten() {
                            let authority = authorization.recover_authority().unwrap();

                            let Some(nonce) = map.get_mut(&authority) else {
                                continue;
                            };

                            if *nonce != authorization.nonce {
                                continue;
                            }

                            *nonce += 1;
                        }

                        FoldWhile::Continue(Ok(map))
                    }
                }
            }).into_inner().is_ok();

            let author = header.author.pubkey();

            let result = BlockValidator::<
                NopSignature,
                MockSignatures<NopSignature>,
                EthExecutionProtocol,
                EthBlockPolicy<_, _, _, _>,
                InMemoryStateInner<_, _>,
                MockChainConfig,
                MockChainRevision
            >::validate(&validator, header, body, Some(&author), &MockChainConfig::DEFAULT, &mut Metrics::default());

            match result {
                Err(error) => {
                    assert!(!expect_success, "EthBlockValidator failed when expected success, error: {error:?}");
                }
                Ok(block) => {
                    assert!(expect_success);

                    let txns: Vec<Recovered<TxEnvelope>> = block
                        .validated_txns
                        .iter()
                        .map(|vtx| vtx.tx.clone())
                        .collect();
                    let expected_nonce_usages = compute_expected_nonce_usages(&txns);

                    assert_eq!(block.nonce_usages, expected_nonce_usages);
                }
            }
        }
    }

    /// The devnet with V_NEXT, and so flexible authentication, from this timestamp.
    const FLEX_FORK: u64 = 100;

    fn validate_flex_body(
        txs: Vec<TxEnvelope>,
        time: u64,
        flex_verifier: &SharedFlexVerifier,
    ) -> Result<ValidatedTxns, EthBlockValidationError> {
        use alloy_consensus::Transaction;
        use monad_chain_config::{MonadChainConfig, MONAD_DEVNET_CHAIN_ID};

        let mut config = MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, None).unwrap();
        config.execution_v_next_activation = Some(FLEX_FORK);
        assert_eq!(
            config.chain_id(),
            monad_eth_testutil::flex::flex_vector_chain_id()
        );
        // The vectors bid below the test header's base fee
        let base_fee = txs
            .iter()
            .map(|tx| tx.max_fee_per_gas())
            .min()
            .unwrap_or_default();
        let body = ConsensusBlockBody::new(ConsensusBlockBodyInner {
            execution_body: EthBlockBody {
                transactions: txs.into(),
                ..Default::default()
            },
        });
        let mut header = get_header(body.get_id());
        header.timestamp_ns = u128::from(time) * 1_000_000_000;
        header.execution_inputs.timestamp = time;
        header.base_fee = base_fee.try_into().unwrap();
        EthBlockValidator::<NopSignature, MockSignatures<NopSignature>>::validate_block_body(
            &header,
            &body,
            &config,
            flex_verifier,
        )
        .map(|(_, validated_txns, _, _)| validated_txns)
    }

    #[test]
    fn flex_block_body_authenticates_every_sender() {
        use monad_eth_testutil::flex::{flex_vector_verifier, flex_vectors, native_vector};

        let vectors = flex_vectors();
        let ecdsa_with_sender = native_vector("sender-transfer");
        let txs: Vec<TxEnvelope> = vectors
            .iter()
            .chain([&ecdsa_with_sender])
            .map(|vector| vector.tx())
            .collect();
        let expected: Vec<Address> = vectors
            .iter()
            .chain([&ecdsa_with_sender])
            .map(|vector| vector.sender.unwrap())
            .collect();

        let validated =
            validate_flex_body(txs.clone(), FLEX_FORK, &flex_vector_verifier()).unwrap();
        assert_eq!(
            validated.iter().map(|tx| tx.tx.signer()).collect_vec(),
            expected
        );
        assert!(matches!(
            validate_flex_body(txs, FLEX_FORK, &SharedFlexVerifier::reject_all()),
            Err(EthBlockValidationError::TxnError(
                TxnError::AuthenticationError(monad_transaction::AuthError::InvalidSignature)
            ))
        ));
    }

    #[test]
    fn flex_block_body_checks_size_and_activation_before_verifying() {
        use std::sync::atomic::Ordering;

        use monad_eth_block_policy::validation::StaticValidationError;
        use monad_eth_testutil::flex::{counting_verifier, flex_vector, flex_vector_verifier};

        let (verifier, verifications) = counting_verifier(flex_vector_verifier());
        let tx = flex_vector("slh-dsa-sha2-128s-transfer").tx();

        assert!(matches!(
            validate_flex_body(vec![tx.clone()], FLEX_FORK - 1, &verifier),
            Err(EthBlockValidationError::TxnError(
                TxnError::StaticValidationError(StaticValidationError::UnsupportedTransactionType)
            ))
        ));
        // About 2 MB of SLH-DSA transactions, over the 1.5 MB proposal limit
        assert!(matches!(
            validate_flex_body(vec![tx.clone(); 250], FLEX_FORK, &verifier),
            Err(EthBlockValidationError::PayloadError(
                PayloadError::ExceededBlockSizeLimit { .. }
            ))
        ));
        for (name, expected) in [
            ("inactive-scheme", StaticValidationError::UnknownAuthScheme),
            (
                "scheme-key-mismatch",
                StaticValidationError::InvalidAuthLength,
            ),
        ] {
            let result = validate_flex_body(vec![flex_vector(name).tx()], FLEX_FORK, &verifier);
            assert!(
                matches!(
                    result,
                    Err(EthBlockValidationError::TxnError(
                        TxnError::StaticValidationError(error)
                    )) if error == expected
                ),
                "{name}: {result:?}"
            );
        }
        assert_eq!(verifications.load(Ordering::SeqCst), 0);

        assert!(validate_flex_body(vec![tx], FLEX_FORK, &verifier).is_ok());
        assert_eq!(verifications.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn flex_block_body_rejects_unauthenticated_senders() {
        use monad_eth_testutil::flex::{flex_vector, flex_vector_verifier, native_vector};
        use monad_transaction::AuthError;

        let verifier = flex_vector_verifier();
        let authentication_error =
            |tx: TxEnvelope| match validate_flex_body(vec![tx], FLEX_FORK, &verifier) {
                Err(EthBlockValidationError::TxnError(TxnError::AuthenticationError(error))) => {
                    error
                }
                other => panic!("expected an authentication error: {other:?}"),
            };
        // SENDER is not the key's address, including the system sender
        for name in ["wrong-sender", "system-sender"] {
            assert!(matches!(
                authentication_error(flex_vector(name).tx()),
                AuthError::AddressMismatch { .. }
            ));
        }
        // A signature over another chain's digest
        assert_eq!(
            authentication_error(flex_vector("other-chain").tx()),
            AuthError::InvalidSignature
        );
        // SENDER next to an ECDSA signature names another account
        assert!(matches!(
            authentication_error(native_vector("sender-mismatch").tx()),
            AuthError::SenderMismatch { .. }
        ));
    }
}
