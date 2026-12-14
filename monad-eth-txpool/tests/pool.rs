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
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use alloy_consensus::{transaction::Recovered, SignableTransaction, Transaction, TxLegacy};
use alloy_primitives::{Address, TxKind, B256, U256};
use alloy_signer::SignerSync;
use alloy_signer_local::PrivateKeySigner;
use itertools::Itertools;
use monad_chain_config::{
    execution_revision::MonadExecutionRevision, revision::MockChainRevision, ChainConfig,
    MockChainConfig,
};
use monad_consensus_types::{
    block::{BlockPolicy, GENESIS_TIMESTAMP},
    block_validator::BlockValidator,
    metrics::Metrics,
    payload::RoundSignature,
};
use monad_crypto::{
    certificate_signature::CertificateKeyPair, NopKeyPair, NopPubKey, NopSignature,
};
use monad_eth_block_policy::{validation::TFM_MAX_GAS_LIMIT, EthBlockPolicy};
use monad_eth_block_validator::EthBlockValidator;
use monad_eth_testutil::{
    generate_block_with_txs, make_eip1559_tx, make_eip7702_tx, make_legacy_tx,
    make_signed_authorization, recover_tx, secret_to_eth_address, S1, S2, S3, S4, S5,
};
use monad_eth_txpool::{
    max_eip2718_encoded_length, EthTxPool, EthTxPoolConfig, EthTxPoolEventTracker,
    EthTxPoolMetrics, PoolTxKind, TrackedTxLimitsConfig,
};
use monad_eth_txpool_types::EthTxPoolSnapshot;
use monad_execution_state_read::{
    AccountState, InMemoryBlockState, InMemoryState, InMemoryStateInner,
};
use monad_secp::SharedFlexVerifier;
use monad_testutil::signing::MockSignatures;
use monad_transaction::TxEnvelope;
use monad_types::{Balance, Epoch, NodeId, Round, SeqNum, GENESIS_ROUND, GENESIS_SEQ_NUM};
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use tracing_test::traced_test;

use self::common::dummy_node_id;

mod common;

const EXECUTION_DELAY: u64 = 4;
const BASE_FEE_PER_GAS: u64 = 100_000_000_000;
const BASE_FEE: u128 = BASE_FEE_PER_GAS as u128;
const GAS_LIMIT: u64 = 30000;
const GAS_LIMIT_EIP_7702: u64 = 55000;
const PROPOSAL_GAS_LIMIT: u64 = 300_000_000;
const PROPOSAL_SIZE_LIMIT: u64 = 4_000_000;

type SignatureType = NopSignature;
type SignatureCollectionType = MockSignatures<SignatureType>;
type ExecutionStateReadType = InMemoryState<SignatureType, SignatureCollectionType>;
type BlockPolicyType =
    EthBlockPolicy<SignatureType, SignatureCollectionType, MockChainConfig, MockChainRevision>;
type TxPoolType = EthTxPool<
    SignatureType,
    SignatureCollectionType,
    ExecutionStateReadType,
    MockChainConfig,
    MockChainRevision,
>;

fn make_test_block_policy() -> BlockPolicyType {
    EthBlockPolicy::new(GENESIS_SEQ_NUM, EXECUTION_DELAY)
}

#[derive(Clone)]
enum TxPoolTestEvent<'a> {
    SetChainConfig(&'a MockChainConfig),
    InsertTxs {
        txs: Vec<(&'a TxEnvelope, bool)>,
        expected_pool_size_change: usize,
    },
    InsertTxBatch {
        txs: Vec<&'a TxEnvelope>,
        should_insert: bool,
    },
    InsertTxsWithKind {
        txs: Vec<(&'a TxEnvelope, PoolTxKind<NopPubKey>)>,
        should_insert: bool,
    },
    CreateProposal {
        base_fee: u64,
        tx_limit: usize,
        gas_limit: u64,
        byte_limit: u64,
        expected_txs: Vec<&'a TxEnvelope>,
        expected_sender_gas: Option<Vec<(NodeId<NopPubKey>, u64)>>,
        add_to_blocktree: bool,
    },
    CommitPendingBlocks {
        num_blocks: usize,
        expected_committed_seq_num: u64,
    },
    AssertNonce {
        address: Address,
        nonce: u64,
    },
    Block(
        Arc<
            dyn Fn(
                &mut EthTxPool<
                    SignatureType,
                    SignatureCollectionType,
                    ExecutionStateReadType,
                    MockChainConfig,
                    MockChainRevision,
                >,
            ),
        >,
    ),
}

fn run_custom_iter<const N: usize>(
    pool: TxPoolType,
    eth_block_policy: BlockPolicyType,
    nonces_override: Option<BTreeMap<Address, AccountState>>,
    events: [TxPoolTestEvent<'_>; N],
    owned: bool,
) {
    run_custom_iter_with_chain(
        pool,
        eth_block_policy,
        nonces_override,
        events,
        owned,
        &MockChainConfig::DEFAULT,
    );
}

fn run_custom_iter_with_chain<'a, const N: usize>(
    mut pool: TxPoolType,
    mut eth_block_policy: BlockPolicyType,
    nonces_override: Option<BTreeMap<Address, AccountState>>,
    events: [TxPoolTestEvent<'a>; N],
    owned: bool,
    mut chain_config: &'a MockChainConfig,
) {
    let mut state_read = {
        let nonces = if let Some(nonces) = nonces_override {
            nonces
        } else {
            events
                .iter()
                .flat_map(|event| match event {
                    TxPoolTestEvent::InsertTxs {
                        txs,
                        expected_pool_size_change: _,
                    } => txs
                        .iter()
                        .map(|(tx, _)| tx.recover_signer().expect("signer is recoverable"))
                        .collect_vec(),
                    TxPoolTestEvent::InsertTxBatch {
                        txs,
                        should_insert: _,
                    } => txs
                        .into_par_iter()
                        .map(|tx| tx.recover_signer().expect("signer is recoverable"))
                        .collect(),
                    TxPoolTestEvent::InsertTxsWithKind {
                        txs,
                        should_insert: _,
                    } => txs
                        .iter()
                        .map(|(tx, _)| tx.recover_signer().expect("signer is recoverable"))
                        .collect(),
                    _ => vec![],
                })
                .map(|address| (address, AccountState::max_balance()))
                .collect()
        };

        InMemoryStateInner::new(SeqNum(4), InMemoryBlockState::genesis(nonces))
    };

    let metrics = EthTxPoolMetrics::default();
    let mut ipc_events = BTreeMap::default();
    let mut event_tracker = EthTxPoolEventTracker::new(&metrics, &mut ipc_events);

    pool.update_committed_block(
        &mut event_tracker,
        chain_config,
        generate_block_with_txs(
            Round(0),
            SeqNum(0),
            BASE_FEE_PER_GAS,
            chain_config,
            Vec::default(),
        ),
    );

    let mut current_round = 1u64;
    let mut current_seq_num = 1u64;
    let mut pending_blocks = VecDeque::default();

    for event in events {
        match event {
            TxPoolTestEvent::SetChainConfig(config) => chain_config = config,
            TxPoolTestEvent::InsertTxs {
                txs,
                expected_pool_size_change,
            } => {
                let pool_previous_num_txs = pool.num_txs();

                for (tx, should_insert) in txs {
                    let tx = recover_tx(tx.to_owned());

                    let mut was_inserted = false;

                    pool.insert_txs(
                        &mut event_tracker,
                        &eth_block_policy,
                        &mut state_read,
                        chain_config,
                        vec![(
                            tx.clone(),
                            if owned {
                                PoolTxKind::owned_default()
                            } else {
                                PoolTxKind::Forwarded {
                                    sender: dummy_node_id(),
                                }
                            },
                        )],
                        |inserted_tx| {
                            assert_eq!(&tx, inserted_tx.raw());

                            was_inserted = true;
                        },
                    );

                    if !should_insert && was_inserted {
                        panic!(
                            "tx was inserted when it shouldn't have been!\n{:#?}",
                            ipc_events
                        );
                    }

                    if should_insert && !was_inserted {
                        panic!(
                            "tx should have been inserted but was not! events:\n{ipc_events:#?}",
                        );
                    }

                    event_tracker.now += Duration::from_millis(1);
                }

                assert_eq!(
                    pool.num_txs(),
                    pool_previous_num_txs
                        .checked_add(expected_pool_size_change)
                        .expect("pool size change does not overflow"),
                );
            }
            TxPoolTestEvent::InsertTxBatch { txs, should_insert } => {
                let pool_previous_num_txs = pool.num_txs();

                let mut num_inserted = 0;
                let num_expected = if should_insert {
                    txs.len()
                } else {
                    Default::default()
                };

                pool.insert_txs(
                    &mut event_tracker,
                    &eth_block_policy,
                    &mut state_read,
                    chain_config,
                    txs.into_iter()
                        .map(ToOwned::to_owned)
                        .map(recover_tx)
                        .map(|tx| {
                            (
                                tx,
                                if owned {
                                    PoolTxKind::owned_default()
                                } else {
                                    PoolTxKind::Forwarded {
                                        sender: dummy_node_id(),
                                    }
                                },
                            )
                        })
                        .collect(),
                    |_| {
                        if !should_insert {
                            panic!("tx inserted when it shouldn't have been!");
                        }

                        num_inserted += 1;
                    },
                );

                assert_eq!(num_inserted, num_expected, "tx insertion count mismatch");

                assert_eq!(
                    pool.num_txs(),
                    pool_previous_num_txs
                        .checked_add(num_expected)
                        .expect("pool size change does not overflow"),
                    "pool size tx insertion count mismatch"
                );
            }
            TxPoolTestEvent::InsertTxsWithKind { txs, should_insert } => {
                let mut num_inserted = 0usize;
                let num_expected = if should_insert { txs.len() } else { 0 };

                pool.insert_txs(
                    &mut event_tracker,
                    &eth_block_policy,
                    &mut state_read,
                    chain_config,
                    txs.into_iter()
                        .map(|(tx, kind)| (recover_tx(tx.to_owned()), kind))
                        .collect(),
                    |_| num_inserted += 1,
                );

                assert_eq!(num_inserted, num_expected, "tx insertion count mismatch");
            }
            TxPoolTestEvent::CreateProposal {
                base_fee,
                tx_limit,
                gas_limit,
                byte_limit,
                expected_txs,
                expected_sender_gas,
                add_to_blocktree,
            } => {
                let mock_keypair = NopKeyPair::from_bytes(&mut [5_u8; 32]).unwrap();
                let proposal = pool
                    .create_proposal(
                        &mut event_tracker,
                        Epoch(1),
                        Round(current_round),
                        SeqNum(current_seq_num),
                        base_fee,
                        tx_limit,
                        gas_limit,
                        byte_limit,
                        [0_u8; 20],
                        GENESIS_TIMESTAMP + current_seq_num as u128,
                        dummy_node_id(),
                        RoundSignature::new(Round(0), &mock_keypair),
                        pending_blocks.iter().cloned().collect_vec(),
                        &eth_block_policy,
                        &mut state_read,
                        chain_config,
                    )
                    .expect("create proposal succeeds");
                let decoded_txns = proposal.proposed_execution_inputs.body.transactions;

                let expected_txs: Vec<_> = expected_txs.into_iter().cloned().collect();

                assert_eq!(
                    decoded_txns[..],
                    expected_txs[..],
                    "create_proposal decoded txns do not match expected txs!\n{:#?}",
                    decoded_txns
                        .iter()
                        .zip_longest(expected_txs.iter())
                        .collect_vec()
                );

                if let Some(expected_sender_gas) = expected_sender_gas {
                    assert_eq!(
                        proposal.sender_gas,
                        BTreeMap::from_iter(expected_sender_gas),
                        "create_proposal sender gas does not match expected",
                    );
                }

                let block = generate_block_with_txs(
                    Round(current_round),
                    SeqNum(current_seq_num),
                    BASE_FEE_PER_GAS,
                    chain_config,
                    decoded_txns
                        .into_iter()
                        .map(|tx| {
                            let signer = tx.recover_signer().unwrap();
                            Recovered::new_unchecked(tx, signer)
                        })
                        .collect(),
                );

                let block_validator_block = BlockValidator::<
                    _,
                    _,
                    _,
                    EthBlockPolicy<
                        SignatureType,
                        SignatureCollectionType,
                        MockChainConfig,
                        MockChainRevision,
                    >,
                    ExecutionStateReadType,
                    MockChainConfig,
                    MockChainRevision,
                >::validate(
                    &EthBlockValidator::default(),
                    block.header().clone(),
                    block.body().clone(),
                    Some(&block.get_author().pubkey()),
                    chain_config,
                    &mut Metrics::default(),
                )
                .unwrap();

                assert_eq!(block.nonce_usages, block_validator_block.nonce_usages);

                if add_to_blocktree {
                    current_seq_num += 1;

                    pending_blocks.push_back(block);
                }

                current_round += 1;
            }
            TxPoolTestEvent::CommitPendingBlocks {
                num_blocks,
                expected_committed_seq_num,
            } => {
                for _ in 0..num_blocks {
                    let block = pending_blocks
                        .pop_front()
                        .expect("missing block in blocktree");

                    BlockPolicy::<_, _, _, ExecutionStateReadType, _, _>::update_committed_block(
                        &mut eth_block_policy,
                        &block,
                    );

                    pool.update_committed_block(&mut event_tracker, chain_config, block);
                }

                assert_eq!(
                    expected_committed_seq_num,
                    eth_block_policy.get_last_commit().0
                );
            }
            TxPoolTestEvent::AssertNonce {
                address,
                nonce: expected_nonce,
            } => {
                let mut nonces = eth_block_policy
                    .get_account_base_nonces(
                        SeqNum(current_seq_num),
                        &mut state_read,
                        &pending_blocks.iter().collect_vec(),
                        [&address].into_iter(),
                    )
                    .unwrap();

                let (lookup_address, nonce) = nonces.pop_first().unwrap();
                assert_eq!(&address, lookup_address);

                assert!(nonces.is_empty());

                assert_eq!(
                    expected_nonce, nonce,
                    "expected nonce does not match actual nonce"
                );
            }
            TxPoolTestEvent::Block(f) => f(&mut pool),
        }
    }

    event_tracker.now += Duration::from_millis(1);
}

fn run_custom<const N: usize>(
    pool_generator: impl Fn() -> EthTxPool<
        SignatureType,
        SignatureCollectionType,
        ExecutionStateReadType,
        MockChainConfig,
        MockChainRevision,
    >,
    eth_block_policy_generator: impl Fn() -> EthBlockPolicy<
        SignatureType,
        SignatureCollectionType,
        MockChainConfig,
        MockChainRevision,
    >,
    account_override: Option<BTreeMap<Address, AccountState>>,
    events: [TxPoolTestEvent<'_>; N],
) {
    for owned in [false, true] {
        run_custom_iter(
            pool_generator(),
            eth_block_policy_generator(),
            account_override.clone(),
            events.clone(),
            owned,
        );
    }
}

fn run_simple<const N: usize>(account: &[B256], events: [TxPoolTestEvent<'_>; N]) {
    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter(account.iter().map(|a| {
            (secret_to_eth_address(*a), AccountState::max_balance())
        }))),
        events,
    );
}

fn make_forwarded_test_txs(gas_limits: impl IntoIterator<Item = u64>) -> Vec<TxEnvelope> {
    gas_limits
        .into_iter()
        .enumerate()
        .map(|(offset, gas_limit)| make_legacy_tx(S1, BASE_FEE + 1, gas_limit, offset as u64, 0))
        .collect()
}

#[test]
#[traced_test]
fn test_insert_tx_exceeds_gas_limit() {
    let tx = make_legacy_tx(S1, BASE_FEE, PROPOSAL_GAS_LIMIT + 1, 0, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, false)],
                expected_pool_size_change: 0,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_create_proposal_with_insufficient_tx_limit() {
    let tx = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 0,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert_eq!(pool.num_txs(), 1);
            })),
        ],
    );
}

#[test]
#[traced_test]
fn test_create_partial_proposal_with_insufficient_gas_limit() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, 100_000, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, 100_000, 1, 10);
    let tx3 = make_legacy_tx(S1, BASE_FEE, 100_000, 2, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true), (&tx3, true)],
                expected_pool_size_change: 3,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 3,
                gas_limit: 200_000,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert_eq!(pool.num_txs(), 3);
            })),
        ],
    );
}

#[test]
#[traced_test]
fn test_basic_price_priority() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S2, 2 * BASE_FEE, 2 * GAS_LIMIT, 0, 10);

    run_simple(
        &[S1, S2],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true)],
                expected_pool_size_change: 2,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: GAS_LIMIT * 3,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2, &tx1],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert_eq!(pool.num_txs(), 2);
            })),
        ],
    );
}

#[test]
#[traced_test]
fn test_resubmit_with_same_price() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 1000);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, false)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: GAS_LIMIT * 2,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_resubmit_with_better_price() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, 2 * BASE_FEE, 2 * GAS_LIMIT, 0, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: GAS_LIMIT * 3,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn nontrivial_example() {
    let tx1 = make_legacy_tx(S1, 10 * BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, 5 * BASE_FEE, GAS_LIMIT, 1, 10);
    let tx3 = make_legacy_tx(S1, 3 * BASE_FEE, GAS_LIMIT, 2, 10);
    let tx4 = make_legacy_tx(S2, 5 * BASE_FEE, GAS_LIMIT, 0, 10);
    let tx5 = make_legacy_tx(S2, 3 * BASE_FEE, GAS_LIMIT, 1, 10);
    let tx6 = make_legacy_tx(S2, 1 * BASE_FEE, GAS_LIMIT, 2, 10);
    let tx7 = make_legacy_tx(S3, 8 * BASE_FEE, GAS_LIMIT, 0, 10);
    let tx8 = make_legacy_tx(S3, 9 * BASE_FEE, GAS_LIMIT, 1, 10);
    let tx9 = make_legacy_tx(S3, 10 * BASE_FEE, GAS_LIMIT, 2, 10);

    run_simple(
        &[S1, S2, S3],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![&tx1, &tx2, &tx3, &tx4, &tx5, &tx6, &tx7, &tx8, &tx9]
                    .into_iter()
                    .map(|tx| (tx, true))
                    .collect_vec(),
                expected_pool_size_change: 9,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 1024 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx7, &tx8, &tx9, &tx4, &tx2, &tx5, &tx3, &tx6],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn another_non_trivial_example() {
    let tx1 = make_legacy_tx(S1, 10 * BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, 5 * BASE_FEE, GAS_LIMIT, 1, 10);
    let tx3 = make_legacy_tx(S2, 5 * BASE_FEE, GAS_LIMIT, 0, 10);
    let tx4 = make_legacy_tx(S2, 3 * BASE_FEE, GAS_LIMIT, 1, 10);
    let tx5 = make_legacy_tx(S3, 8 * BASE_FEE, GAS_LIMIT, 0, 10);
    let tx6 = make_legacy_tx(S3, 9 * BASE_FEE, GAS_LIMIT, 1, 10);

    run_simple(
        &[S1, S2, S3],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![&tx1, &tx2, &tx3, &tx4, &tx5, &tx6]
                    .into_iter()
                    .map(|tx| (tx, true))
                    .collect_vec(),
                expected_pool_size_change: 6,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 1024 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx5, &tx6, &tx3, &tx2, &tx4],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn attacker_tries_to_include_transaction_with_large_gas_limit_to_exit_proposal_creation_early() {
    let tx1 = make_legacy_tx(S1, 10 * BASE_FEE, 2 * PROPOSAL_GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx3 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx4 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 2, 10);
    let tx5 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 3, 10);
    let tx6 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 4, 10);
    let tx7 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 5, 10);
    let tx8 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 6, 10);
    let tx9 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 7, 10);
    let tx10 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 8, 10);
    let tx11 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 9, 10);

    run_simple(
        &[S1, S2],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![
                    &tx1, &tx2, &tx3, &tx4, &tx5, &tx6, &tx7, &tx8, &tx9, &tx10, &tx11,
                ]
                .into_iter()
                .enumerate()
                .map(|(index, tx)| (tx, index != 0)) // tx1 does not get included
                .collect_vec(),
                expected_pool_size_change: 10,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2, &tx3, &tx4, &tx5, &tx6, &tx7, &tx8, &tx9, &tx10, &tx11],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn suboptimal_block() {
    let tx1 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 0, 10);
    let tx2 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 1, 10);
    let tx3 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 2, 10);
    let tx4 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 3, 10);
    let tx5 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 4, 10);
    let tx6 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 5, 10);
    let tx7 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 6, 10);
    let tx8 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 7, 10);
    let tx9 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 8, 10);
    let tx10 = make_legacy_tx(S2, BASE_FEE, TFM_MAX_GAS_LIMIT / 10, 9, 10);
    let tx11 = make_legacy_tx(S1, 2 * BASE_FEE, TFM_MAX_GAS_LIMIT, 0, 10);

    for reverse in [false, true] {
        let mut txs = vec![
            &tx1, &tx2, &tx3, &tx4, &tx5, &tx6, &tx7, &tx8, &tx9, &tx10, &tx11,
        ];

        if reverse {
            txs.reverse();
        }

        run_simple(
            &[S1, S2],
            [
                TxPoolTestEvent::InsertTxs {
                    txs: txs.into_iter().map(|tx| (tx, true)).collect_vec(),
                    expected_pool_size_change: 11,
                },
                TxPoolTestEvent::CreateProposal {
                    base_fee: BASE_FEE_PER_GAS,
                    tx_limit: 11,
                    gas_limit: TFM_MAX_GAS_LIMIT,
                    byte_limit: PROPOSAL_SIZE_LIMIT,
                    expected_txs: vec![&tx11],
                    expected_sender_gas: None,
                    add_to_blocktree: true,
                },
            ],
        );
    }
}

#[test]
#[traced_test]
fn zero_gas_limit() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, 0, 0, 10);

    run_simple(
        &[S1],
        [TxPoolTestEvent::InsertTxs {
            txs: vec![(&tx1, false)],
            expected_pool_size_change: 0,
        }],
    );
}

#[test]
#[traced_test]
fn insertion_order() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx3 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx4 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx5 = make_legacy_tx(S3, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx6 = make_legacy_tx(S3, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx7 = make_legacy_tx(S4, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx8 = make_legacy_tx(S4, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx9 = make_legacy_tx(S5, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx10 = make_legacy_tx(S5, BASE_FEE, GAS_LIMIT, 1, 10);

    run_simple(
        &[S1, S2, S3, S4, S5],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![&tx1, &tx2, &tx3, &tx4, &tx5, &tx7, &tx8, &tx6, &tx9, &tx10]
                    .into_iter()
                    .map(|tx| (tx, true))
                    .collect_vec(),
                expected_pool_size_change: 10,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 10,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx3, &tx5, &tx7, &tx9, &tx2, &tx4, &tx6, &tx8, &tx10],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_zero_nonce_included_in_block() {
    // The first transaction from an account with 0 nonce should be including in the block

    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_nonce_gap() {
    // A transaction with nonce 1 should not be included in the block if a tx with nonce 0 is missing

    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_intermediary_nonce_gap() {
    // A transaction with nonce 3 should not be included in the block if a tx with nonce 2 is missing

    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx3 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 3, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true), (&tx3, true)],
                expected_pool_size_change: 3,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_nonce_exists_in_committed_block() {
    // A transaction with nonce 0 should not be included in the block if the latest nonce of the account is 1

    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);

    let nonces = [(
        tx1.recover_signer().expect("signer is recoverable"),
        AccountState::max_balance_with_nonce(1),
    )]
    .into_iter()
    .collect();

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(nonces),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, false), (&tx2, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_insert_unknown_account() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::default()),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, false)],
                expected_pool_size_change: 0,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert!(pool.is_empty());
            })),
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_insert_legacy_low_balance() {
    let tx = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::empty_account(),
        )])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, false)],
                expected_pool_size_change: 0,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert!(pool.is_empty());
            })),
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::new_with_balance(
                (BASE_FEE_PER_GAS * tx.gas_limit() - 1).try_into().unwrap(),
            ),
        )])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, false)],
                expected_pool_size_change: 0,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert!(pool.is_empty());
            })),
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::new_with_balance((BASE_FEE_PER_GAS * tx.gas_limit()).try_into().unwrap()),
        )])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_insert_1559_low_balance() {
    let tx = make_eip1559_tx(S1, BASE_FEE + 1, 1, GAS_LIMIT, 0, 10);

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::new_with_balance(Balance::ZERO),
        )])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, false)],
                expected_pool_size_change: 0,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert!(pool.is_empty());
            })),
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::new_with_balance((BASE_FEE_PER_GAS * tx.gas_limit()).try_into().unwrap()),
        )])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, false)],
                expected_pool_size_change: 0,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert!(pool.is_empty());
            })),
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::new_with_balance(
                ((BASE_FEE_PER_GAS + 1) * tx.gas_limit())
                    .try_into()
                    .unwrap(),
            ),
        )])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_nonce_exists_in_pending_block() {
    // A transaction with nonce 0 should not be included in the block if the latest nonce of the account is 0

    // generate two transactions, both with nonce = 0
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE + 1, GAS_LIMIT, 0, 500);

    let tx3 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx2, true), (&tx3, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx3],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_combine_nonces_of_blocks() {
    // TxPool should combine the nonces of commited block and pending blocks to check nonce

    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx3 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 2, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CommitPendingBlocks {
                num_blocks: 1,
                expected_committed_seq_num: 1,
            },
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx2, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx3, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx3],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_nonce_gap_maintained_across_proposals() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx3 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 2, 10);
    let tx4 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 3, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true), (&tx4, true)],
                expected_pool_size_change: 3,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: false,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: false,
            },
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx3, true)],
                expected_pool_size_change: 1,
            },
            // Even though proposals have been created, the txpool should still contain tx4!
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2, &tx3, &tx4],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_nonce_gap_maintained_across_commit() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);
    let tx3 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 2, 10);
    let tx4 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 3, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true), (&tx4, true)],
                expected_pool_size_change: 3,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CommitPendingBlocks {
                num_blocks: 1,
                expected_committed_seq_num: 1,
            },
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx3, true)],
                expected_pool_size_change: 1,
            },
            // Even though block has been committed, the txpool should still contain tx4!
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx3, &tx4],
                expected_sender_gas: None,
                add_to_blocktree: false,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx3, &tx4],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 128,
                gas_limit: 10 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[should_panic]
fn test_tx_invalid_chain_id() {
    let tx1 = {
        let transaction = alloy_consensus::TxLegacy {
            chain_id: Some(999),
            nonce: 0,
            gas_price: BASE_FEE,
            gas_limit: GAS_LIMIT,
            to: alloy_primitives::TxKind::Call(alloy_primitives::Address::repeat_byte(0u8)),
            value: Default::default(),
            input: vec![0; 10].into(),
        };

        let signer = S1
            .to_string()
            .parse::<alloy_signer_local::PrivateKeySigner>()
            .unwrap();

        use alloy_consensus::SignableTransaction;
        use alloy_signer::SignerSync;

        let signature = signer
            .sign_hash_sync(&transaction.signature_hash())
            .unwrap();

        transaction.into_signed(signature).into()
    };

    run_custom(
        EthTxPool::default_testing,
        || EthBlockPolicy::new(GENESIS_SEQ_NUM, 0),
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::max_balance(),
        )])),
        [TxPoolTestEvent::InsertTxs {
            txs: vec![(&tx1, true)],
            expected_pool_size_change: 0,
        }],
    );
}

#[test]
fn test_same_account_priority_fee_ordering() {
    let tx_a = make_eip1559_tx(S1, (BASE_FEE_PER_GAS + 50).into(), 20, GAS_LIMIT, 0, 10);
    let tx_b = make_eip1559_tx(S1, (BASE_FEE_PER_GAS + 100).into(), 10, GAS_LIMIT, 0, 10);
    let tx_c = make_eip1559_tx(S1, (BASE_FEE_PER_GAS + 100).into(), 20, GAS_LIMIT, 0, 10);
    let tx_d = make_eip1559_tx(S1, (BASE_FEE_PER_GAS + 101).into(), 20, GAS_LIMIT, 0, 10);

    for (tx1, tx2, tx3, tx4) in [(&tx_a, &tx_b, &tx_c, &tx_d), (&tx_b, &tx_a, &tx_c, &tx_d)] {
        run_simple(
            &[S1],
            [
                TxPoolTestEvent::InsertTxs {
                    txs: vec![(tx1, true), (tx2, false), (tx3, tx1 == &tx_a), (tx4, true)],
                    expected_pool_size_change: 1,
                },
                TxPoolTestEvent::CreateProposal {
                    base_fee: BASE_FEE_PER_GAS,
                    tx_limit: 4,
                    gas_limit: GAS_LIMIT * 4,
                    byte_limit: PROPOSAL_SIZE_LIMIT,
                    expected_txs: vec![&tx_d],
                    expected_sender_gas: None,
                    add_to_blocktree: false,
                },
            ],
        );
    }
}

#[test]
fn test_different_account_priority_fee_ordering() {
    for (addr1, addr2) in [(S1, S2), (S2, S1)] {
        let tx_higher = make_eip1559_tx(addr1, BASE_FEE + 50, 20, GAS_LIMIT, 0, 10);
        let tx_lower = make_eip1559_tx(addr2, BASE_FEE + 100, 10, GAS_LIMIT, 0, 10);

        for (tx1, tx2) in [(&tx_higher, &tx_lower), (&tx_lower, &tx_higher)] {
            run_simple(
                &[S1, S2],
                [
                    TxPoolTestEvent::InsertTxs {
                        txs: vec![(tx1, true), (tx2, true)],
                        expected_pool_size_change: 2,
                    },
                    TxPoolTestEvent::CreateProposal {
                        base_fee: BASE_FEE_PER_GAS,
                        tx_limit: 2,
                        gas_limit: GAS_LIMIT * 2,
                        byte_limit: PROPOSAL_SIZE_LIMIT,
                        expected_txs: vec![&tx_higher, &tx_lower],
                        expected_sender_gas: None,
                        add_to_blocktree: false,
                    },
                ],
            );
        }
    }
}

#[test]
fn test_eip1559_proposal_base_fee() {
    let tx1 = make_eip1559_tx(S2, (BASE_FEE_PER_GAS + 10).into(), 10, GAS_LIMIT, 0, 10);
    let tx2 = make_eip1559_tx(S1, (BASE_FEE_PER_GAS + 15).into(), 5, GAS_LIMIT, 0, 10);

    for (txa, txb) in [(&tx1, &tx2), (&tx2, &tx1)] {
        run_simple(
            &[S1, S2],
            [
                TxPoolTestEvent::InsertTxs {
                    txs: vec![(txa, true), (txb, true)],
                    expected_pool_size_change: 2,
                },
                TxPoolTestEvent::CreateProposal {
                    base_fee: BASE_FEE_PER_GAS,
                    tx_limit: 2,
                    gas_limit: 2 * GAS_LIMIT,
                    byte_limit: PROPOSAL_SIZE_LIMIT,
                    expected_txs: vec![&tx1, &tx2],
                    expected_sender_gas: None,
                    add_to_blocktree: false,
                },
                TxPoolTestEvent::CreateProposal {
                    base_fee: BASE_FEE_PER_GAS + 10,
                    tx_limit: 2,
                    gas_limit: 2 * GAS_LIMIT,
                    byte_limit: PROPOSAL_SIZE_LIMIT,
                    expected_txs: vec![&tx2, &tx1],
                    expected_sender_gas: None,
                    add_to_blocktree: false,
                },
            ],
        );
    }
}

#[test]
fn test_missing_chain_id() {
    let tx: TxEnvelope = {
        let tx = TxLegacy {
            chain_id: None,
            nonce: 0,
            gas_price: BASE_FEE,
            gas_limit: GAS_LIMIT,
            to: TxKind::Call(Address::repeat_byte(0u8)),
            value: Default::default(),
            input: vec![0; 0].into(),
        };

        let signer = PrivateKeySigner::from_bytes(&S1).unwrap();
        let signature = signer.sign_hash_sync(&tx.signature_hash()).unwrap();

        tx.into_signed(signature).into()
    };

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_large_batch_many_senders() {
    let (senders, txs): (Vec<_>, Vec<_>) = (0..1024)
        .into_par_iter()
        .map(|idx| {
            let sender = B256::new(U256::from(idx as u64 + 1).to_be_bytes());
            (sender, make_legacy_tx(sender, BASE_FEE, GAS_LIMIT, 0, 10))
        })
        .collect();

    run_simple(
        &senders,
        [
            TxPoolTestEvent::InsertTxBatch {
                txs: txs.iter().collect(),
                should_insert: true,
            },
            TxPoolTestEvent::Block(Arc::new({
                let txs = txs.clone();

                move |pool| {
                    let EthTxPoolSnapshot { txs: snapshot_txs } = pool.generate_snapshot();

                    let mut txs = txs.clone();
                    txs.retain(|tx| !snapshot_txs.contains(tx.tx_hash()));

                    assert!(txs.is_empty())
                }
            })),
        ],
    );
}

#[test]
#[traced_test]
fn test_exceed_proposal_byte_limit() {
    const PROPOSAL_BYTE_LIMIT: usize = 256 * 1024;

    let tx1 = make_legacy_tx(
        S1,
        BASE_FEE,
        TFM_MAX_GAS_LIMIT,
        0,
        PROPOSAL_BYTE_LIMIT - 111,
    );
    assert_eq!(
        recover_tx(tx1.clone()).eip2718_encoded_length(),
        PROPOSAL_BYTE_LIMIT
    );

    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true)],
                expected_pool_size_change: 2,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_BYTE_LIMIT as u64 - 1,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_BYTE_LIMIT as u64,
                expected_txs: vec![&tx1],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_exceed_tx_max_size_limit() {
    let max_eip2718_encoded_length: usize = max_eip2718_encoded_length(
        MockChainConfig::DEFAULT
            .get_execution_chain_revision(0)
            .execution_chain_params(),
    );

    let tx1 = make_legacy_tx(
        S1,
        BASE_FEE,
        TFM_MAX_GAS_LIMIT,
        0,
        max_eip2718_encoded_length - 111,
    );
    assert_eq!(
        recover_tx(tx1.clone()).eip2718_encoded_length(),
        max_eip2718_encoded_length
    );

    let tx2 = make_legacy_tx(
        S1,
        BASE_FEE,
        TFM_MAX_GAS_LIMIT,
        1,
        max_eip2718_encoded_length - 110,
    );
    assert_eq!(
        recover_tx(tx2.clone()).eip2718_encoded_length(),
        max_eip2718_encoded_length + 1
    );

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx2, false)],
                expected_pool_size_change: 0,
            },
        ],
    );
}

#[test]
#[traced_test]
fn test_proposal_tx_low_base_fee() {
    let tx1 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 0, 10);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true)],
                expected_pool_size_change: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS + 1,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![],
                expected_sender_gas: None,
                add_to_blocktree: false,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1],
                expected_sender_gas: None,
                add_to_blocktree: false,
            },
        ],
    );
}

#[test]
fn test_eviction_policy() {
    let tx_a = make_eip1559_tx(S1, (BASE_FEE_PER_GAS + 1).into(), 1, GAS_LIMIT, 0, 0);
    let tx_b = make_eip1559_tx(S1, (BASE_FEE_PER_GAS + 1).into(), 2, GAS_LIMIT, 1, 0);
    let tx_c = make_eip1559_tx(S2, (BASE_FEE_PER_GAS + 2).into(), 1, GAS_LIMIT, 0, 0);
    let tx_d = make_eip1559_tx(S3, (BASE_FEE_PER_GAS + 3).into(), 3, GAS_LIMIT, 0, 0);

    for txs in [&tx_a, &tx_b, &tx_c, &tx_d].iter().cloned().permutations(4) {
        assert_eq!(txs.len(), 4);

        let a_idx = txs.iter().position(|tx| *tx == &tx_a).unwrap();
        let b_idx = txs.iter().position(|tx| *tx == &tx_b).unwrap();
        let c_idx = txs.iter().position(|tx| *tx == &tx_c).unwrap();
        let d_idx = txs.iter().position(|tx| *tx == &tx_d).unwrap();

        let a_eviction_condition =
            // tx_b will be evicted so tx_a will not have priority
            a_idx == 3
            // tx_a will be evicted to tx_b will not have priority
            || (c_idx < a_idx && b_idx == 3);

        run_custom(
            || {
                EthTxPool::new(
                    EthTxPoolConfig {
                        limits: TrackedTxLimitsConfig::new(
                            Some(2),
                            Some(3),
                            None,
                            Some(3),
                            Duration::from_secs(60),
                            Duration::from_secs(60),
                        ),
                        flex_verifier: SharedFlexVerifier::reject_all(),
                    },
                    MockChainConfig::DEFAULT.chain_id(),
                    MockChainConfig::DEFAULT.get_chain_revision(GENESIS_ROUND),
                    MockChainConfig::DEFAULT.get_execution_chain_revision(GENESIS_TIMESTAMP as u64),
                )
            },
            make_test_block_policy,
            Some(BTreeMap::from_iter([
                (secret_to_eth_address(S1), AccountState::max_balance()),
                (secret_to_eth_address(S2), AccountState::max_balance()),
                (secret_to_eth_address(S3), AccountState::max_balance()),
            ])),
            [
                TxPoolTestEvent::InsertTxs {
                    txs: txs.clone().into_iter().map(|tx| (tx, true)).collect_vec(),
                    expected_pool_size_change: if a_eviction_condition { 2 } else { 3 },
                },
                TxPoolTestEvent::CreateProposal {
                    base_fee: BASE_FEE_PER_GAS,
                    tx_limit: usize::MAX,
                    gas_limit: u64::MAX,
                    byte_limit: u64::MAX,
                    expected_txs: if a_eviction_condition {
                        vec![&tx_d, &tx_c]
                    } else {
                        vec![&tx_d, &tx_a, &tx_b]
                    },
                    expected_sender_gas: None,
                    add_to_blocktree: true,
                },
            ],
        );
    }
}

#[test]
fn test_eip7702_valid_authorization_changes_nonce() {
    let tx1 = make_eip7702_tx(
        S1,
        BASE_FEE + 1,
        1,
        GAS_LIMIT_EIP_7702,
        0,
        vec![make_signed_authorization(S2, secret_to_eth_address(S1), 0)],
        10,
    );

    let tx2 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 1, 0);

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([
            (secret_to_eth_address(S1), AccountState::max_balance()),
            (secret_to_eth_address(S2), AccountState::max_balance()),
        ])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true)],
                expected_pool_size_change: 2,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: 2 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![
                    &tx1,
                    // Txpool sequencer does not resolve authorization nonces and thus does not sequence tx2 in same block
                ],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S1),
                nonce: 1,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S2),
                nonce: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: 2 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S2),
                nonce: 2,
            },
        ],
    );
}

#[test]
fn test_eip7702_authorization_nonce_higher() {
    let tx1 = make_eip7702_tx(
        S1,
        BASE_FEE + 1,
        1,
        GAS_LIMIT_EIP_7702,
        0,
        vec![make_signed_authorization(S2, secret_to_eth_address(S1), 1)],
        10,
    );

    let tx2 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 0, 0);

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([
            (secret_to_eth_address(S1), AccountState::max_balance()),
            (secret_to_eth_address(S2), AccountState::max_balance()),
        ])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true)],
                expected_pool_size_change: 2,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: 2 * GAS_LIMIT_EIP_7702,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S1),
                nonce: 1,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S2),
                nonce: 1,
            },
        ],
    );
}

#[test]
fn test_eip7702_authorization_nonce_equal() {
    let tx1 = make_eip7702_tx(
        S1,
        BASE_FEE + 1,
        1,
        GAS_LIMIT_EIP_7702,
        0,
        vec![make_signed_authorization(S1, secret_to_eth_address(S1), 0)],
        10,
    );
    let tx2 = make_legacy_tx(S1, BASE_FEE, GAS_LIMIT, 1, 0);

    run_simple(
        &[S1],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true)],
                expected_pool_size_change: 2,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 2,
                gas_limit: GAS_LIMIT + GAS_LIMIT_EIP_7702,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S1),
                nonce: 2,
            },
        ],
    );
}

#[test]
fn test_eip7702_authorization_nonce_lower() {
    let tx1 = make_eip7702_tx(
        S1,
        BASE_FEE + 1,
        1,
        GAS_LIMIT_EIP_7702,
        0,
        vec![make_signed_authorization(S2, secret_to_eth_address(S1), 0)],
        10,
    );
    let tx2 = make_legacy_tx(S2, BASE_FEE, GAS_LIMIT, 1, 0);

    run_custom(
        EthTxPool::default_testing,
        make_test_block_policy,
        Some(BTreeMap::from_iter([
            (secret_to_eth_address(S1), AccountState::max_balance()),
            (
                secret_to_eth_address(S2),
                AccountState::max_balance_with_nonce(1),
            ),
        ])),
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx1, true), (&tx2, true)],
                expected_pool_size_change: 2,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 3,
                gas_limit: 3 * GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1, &tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S1),
                nonce: 1,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S2),
                nonce: 2,
            },
        ],
    );
}

#[test]
fn test_eip7702_authorizations_with_conflicting_txs() {
    // tx0 is 7702 has 4 auths from S2 sent from S1, S2 should have nonce 4 after inclusion
    // tx1 is 1559 from S2 with nonce 3 (conflicting)
    // tx2 is 1559 from S2 with nonce 4 (should be included)
    const AUTH_LIST_SIZE: u64 = 4;
    let auth_list = (0..AUTH_LIST_SIZE)
        .map(|i| make_signed_authorization(S2, secret_to_eth_address(S1), i))
        .collect_vec();
    let tx0 = make_eip7702_tx(
        S1,
        BASE_FEE + 1,
        1,
        GAS_LIMIT_EIP_7702 * AUTH_LIST_SIZE,
        0,
        auth_list,
        0,
    );
    let tx1 = make_eip1559_tx(S2, BASE_FEE + 1, 1, 21_000, 3, 0);
    let tx2 = make_eip1559_tx(S2, BASE_FEE + 1, 1, 21_000, 4, 0);

    run_simple(
        &[S1, S2],
        [
            TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx0, true), (&tx1, true), (&tx2, true)],
                expected_pool_size_change: 3,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 3,
                gas_limit: GAS_LIMIT_EIP_7702 * 100,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx0],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S1),
                nonce: 1,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S2),
                nonce: 4,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 3,
                gas_limit: GAS_LIMIT_EIP_7702 * 100,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S1),
                nonce: 1,
            },
            TxPoolTestEvent::AssertNonce {
                address: secret_to_eth_address(S2),
                nonce: 5,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert!(!pool.is_empty());
            })),
            TxPoolTestEvent::CommitPendingBlocks {
                num_blocks: 2,
                expected_committed_seq_num: 2,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert!(pool.is_empty());
            })),
        ],
    );
}

#[test]
fn test_eip7702_authorizations_list_too_long() {
    for (auths, should_include) in [(4, true), (5, false)] {
        let auth_list = (0..auths)
            .map(|i| make_signed_authorization(S2, secret_to_eth_address(S1), i))
            .collect_vec();
        let tx0 = make_eip7702_tx(S1, BASE_FEE + 1, 1, 10_000_000, 0, auth_list, 0);

        run_simple(
            &[S1, S2],
            [TxPoolTestEvent::InsertTxs {
                txs: vec![(&tx0, should_include)],
                expected_pool_size_change: if should_include { 1 } else { 0 },
            }],
        );
    }
}

#[test]
fn test_eip_7702_sponsor_with_1559() {
    // 1. S2 will "sponsor" S1's eth transfer and include an authorization tuple delegating S1 to S4.
    // 2. S1 will send a 1559 tx.
    // Do 1 and 2 in order 10 times.
    // Expect tx[0,2,4,6,8] in first proposal and tx[1] in second proposal.
    let mut s1_nonce = 0;
    let txs = (0..10)
        .map(|s2_nonce| {
            // Step 1
            let auth = make_signed_authorization(S1, secret_to_eth_address(S4), s1_nonce);
            s1_nonce += 1;

            let tx1 = make_eip7702_tx(
                S2,
                BASE_FEE + 1,
                1,
                GAS_LIMIT_EIP_7702 * 2,
                s2_nonce,
                vec![auth],
                10,
            );

            // Step 2
            let tx2 = make_eip1559_tx(S1, BASE_FEE + 1, 1, 21_000, s1_nonce, 0);
            s1_nonce += 1;

            [tx1, tx2]
        })
        .flatten()
        .collect_vec();

    let insert_txs = txs.iter().map(|tx| (tx, true)).collect_vec();

    run_simple(
        &[S1, S2],
        [
            TxPoolTestEvent::InsertTxs {
                txs: insert_txs,
                expected_pool_size_change: 20,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 20,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: txs.iter().step_by(2).collect(),
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 20,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&txs[1]],
                expected_sender_gas: None,
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CommitPendingBlocks {
                num_blocks: 2,
                expected_committed_seq_num: 2,
            },
            TxPoolTestEvent::Block(Arc::new(|pool| {
                assert_eq!(pool.num_txs(), 9);
            })),
        ],
    );
}

#[test]
#[traced_test]
fn test_forwarded_sender_gas_contributions_follow_pool_lifecycle() {
    let sender1 = common::test_node_id(1);
    let sender2 = common::test_node_id(2);
    let sender3 = common::test_node_id(3);
    let mut tracked_txs = make_forwarded_test_txs([100_000, 200_000, 300_000]).into_iter();
    let tx1 = tracked_txs.next().unwrap();
    let tx2 = tracked_txs.next().unwrap();
    let tx3 = tracked_txs.next().unwrap();

    run_custom_iter(
        EthTxPool::default_testing(),
        make_test_block_policy(),
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::max_balance(),
        )])),
        [
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![
                    (&tx1, PoolTxKind::Forwarded { sender: sender1 }),
                    (&tx2, PoolTxKind::Forwarded { sender: sender2 }),
                    (&tx3, PoolTxKind::Forwarded { sender: sender3 }),
                ],
                should_insert: true,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: 1,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx1],
                expected_sender_gas: Some(vec![(sender1, tx1.gas_limit())]),
                add_to_blocktree: true,
            },
            TxPoolTestEvent::CommitPendingBlocks {
                num_blocks: 1,
                expected_committed_seq_num: 1,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: usize::MAX,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx2, &tx3],
                expected_sender_gas: Some(vec![
                    (sender2, tx2.gas_limit()),
                    (sender3, tx3.gas_limit()),
                ]),
                add_to_blocktree: false,
            },
        ],
        false,
    );
}

#[test]
#[traced_test]
fn test_forwarded_sender_gas_contributions_preserve_sender_on_duplicate_drop() {
    let sender = common::test_node_id(4);
    let tx = make_forwarded_test_txs([100_000])
        .into_iter()
        .next()
        .unwrap();

    run_custom_iter(
        EthTxPool::default_testing(),
        make_test_block_policy(),
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::max_balance(),
        )])),
        [
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![(&tx, PoolTxKind::Forwarded { sender })],
                should_insert: true,
            },
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![(&tx, PoolTxKind::Forwarded { sender })],
                should_insert: false,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: usize::MAX,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx],
                expected_sender_gas: Some(vec![(sender, tx.gas_limit())]),
                add_to_blocktree: false,
            },
        ],
        false,
    );
}

#[test]
#[traced_test]
fn test_forwarded_sender_gas_contributions_preserve_original_sender_on_duplicate_receive() {
    let sender1 = common::test_node_id(5);
    let sender2 = common::test_node_id(6);
    let tx = make_forwarded_test_txs([100_000])
        .into_iter()
        .next()
        .unwrap();

    run_custom_iter(
        EthTxPool::default_testing(),
        make_test_block_policy(),
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::max_balance(),
        )])),
        [
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![(&tx, PoolTxKind::Forwarded { sender: sender1 })],
                should_insert: true,
            },
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![(&tx, PoolTxKind::Forwarded { sender: sender2 })],
                should_insert: false,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: usize::MAX,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&tx],
                expected_sender_gas: Some(vec![(sender1, tx.gas_limit())]),
                add_to_blocktree: false,
            },
        ],
        false,
    );
}

#[test]
#[traced_test]
fn test_forwarded_sender_gas_contributions_remove_replaced_forwarded_tx_after_same_batch_duplicates(
) {
    let sender = common::test_node_id(7);
    let forwarded_tx = make_forwarded_test_txs([100_000])
        .into_iter()
        .next()
        .unwrap();
    let replacement_tx = make_legacy_tx(
        S1,
        BASE_FEE + 2,
        forwarded_tx.gas_limit(),
        forwarded_tx.nonce(),
        0,
    );

    run_custom_iter(
        EthTxPool::default_testing(),
        make_test_block_policy(),
        Some(BTreeMap::from_iter([(
            secret_to_eth_address(S1),
            AccountState::max_balance(),
        )])),
        [
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![(&forwarded_tx, PoolTxKind::Forwarded { sender })],
                should_insert: true,
            },
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![
                    (&forwarded_tx, PoolTxKind::Forwarded { sender }),
                    (&forwarded_tx, PoolTxKind::Forwarded { sender }),
                ],
                should_insert: false,
            },
            TxPoolTestEvent::InsertTxsWithKind {
                txs: vec![(&replacement_tx, PoolTxKind::owned_default())],
                should_insert: true,
            },
            TxPoolTestEvent::CreateProposal {
                base_fee: BASE_FEE_PER_GAS,
                tx_limit: usize::MAX,
                gas_limit: PROPOSAL_GAS_LIMIT,
                byte_limit: PROPOSAL_SIZE_LIMIT,
                expected_txs: vec![&replacement_tx],
                expected_sender_gas: Some(vec![]),
                add_to_blocktree: false,
            },
        ],
        false,
    );
}

#[test]
fn reset_and_proposal_use_the_native_activation_timestamp() {
    use monad_chain_config::{
        revision::MonadChainRevision, MonadChainConfig, MONAD_DEVNET_CHAIN_ID,
    };
    use monad_consensus_types::block::ConsensusFullBlock;
    use monad_execution_state_read::NopExecutionStateRead;
    use monad_transaction::TxMonad;

    type Pool = EthTxPool<
        SignatureType,
        SignatureCollectionType,
        NopExecutionStateRead,
        MonadChainConfig,
        MonadChainRevision,
    >;
    const FORK: u64 = 100;
    let mut config = MonadChainConfig::new(MONAD_DEVNET_CHAIN_ID, None).unwrap();
    config.execution_v_next_activation = Some(FORK);
    let mut pool = Pool::new(
        EthTxPoolConfig {
            limits: TrackedTxLimitsConfig::new(
                None,
                None,
                None,
                None,
                Duration::from_secs(60),
                Duration::from_secs(60),
            ),
            flex_verifier: SharedFlexVerifier::reject_all(),
        },
        config.chain_id(),
        config.get_chain_revision(GENESIS_ROUND),
        MonadExecutionRevision::V_FOUR,
    );
    let policy = EthBlockPolicy::new(GENESIS_SEQ_NUM, EXECUTION_DELAY);
    let signer = PrivateKeySigner::from_bytes(&S1).unwrap();
    let native = TxMonad {
        chain_id: config.chain_id(),
        gas_limit: GAS_LIMIT,
        max_fee_per_gas: BASE_FEE,
        to: Address::with_last_byte(2).into(),
        ..Default::default()
    };
    let sig = signer.sign_hash_sync(&native.signature_hash()).unwrap();
    let tx = recover_tx(native.into_signed(sig).into());
    let mut state = NopExecutionStateRead {
        balances: BTreeMap::from([(signer.address(), U256::MAX)]),
        ..Default::default()
    };
    let metrics = EthTxPoolMetrics::default();
    let mut events = BTreeMap::new();
    let mut tracker = EthTxPoolEventTracker::new(&metrics, &mut events);
    let insert = |pool: &mut Pool,
                  tracker: &mut EthTxPoolEventTracker<'_>,
                  state: &mut NopExecutionStateRead| {
        let mut accepted = false;
        pool.insert_txs(
            tracker,
            &policy,
            state,
            &config,
            vec![(tx.clone(), PoolTxKind::owned_default())],
            |_| accepted = true,
        );
        accepted
    };

    for (time, admitted) in [(FORK, true), (FORK - 1, false)] {
        let mut tip = generate_block_with_txs(
            GENESIS_ROUND,
            GENESIS_SEQ_NUM,
            BASE_FEE_PER_GAS,
            &MockChainConfig::DEFAULT,
            vec![],
        );
        let mut header = tip.header().clone();
        header.timestamp_ns = u128::from(time) * 1_000_000_000;
        header.execution_inputs.timestamp = time;
        tip.block = ConsensusFullBlock::new(header, tip.body().clone()).unwrap();
        pool.reset(&mut tracker, &config, vec![tip]);
        assert_eq!(insert(&mut pool, &mut tracker, &mut state), admitted);
        assert_eq!(pool.num_txs(), usize::from(admitted));
    }

    let proposer = NopKeyPair::from_bytes(&mut [5; 32]).unwrap();
    let propose = |pool: &mut Pool,
                   tracker: &mut EthTxPoolEventTracker<'_>,
                   state: &mut NopExecutionStateRead,
                   time: u64| {
        let proposal = pool
            .create_proposal(
                tracker,
                Epoch(1),
                Round(1),
                SeqNum(1),
                BASE_FEE_PER_GAS,
                10,
                PROPOSAL_GAS_LIMIT,
                PROPOSAL_SIZE_LIMIT,
                [0; 20],
                u128::from(time) * 1_000_000_000 + 1,
                dummy_node_id(),
                RoundSignature::new(Round(1), &proposer),
                vec![],
                &policy,
                state,
                &config,
            )
            .unwrap();
        proposal
            .proposed_execution_inputs
            .body
            .transactions
            .iter()
            .any(|candidate| candidate.hash() == tx.tx_hash())
    };
    assert!(!propose(&mut pool, &mut tracker, &mut state, FORK));
    assert!(insert(&mut pool, &mut tracker, &mut state));
    assert!(propose(&mut pool, &mut tracker, &mut state, FORK));
    assert_eq!(pool.num_txs(), 1);
    assert!(!propose(&mut pool, &mut tracker, &mut state, FORK - 1));
    assert_eq!(pool.num_txs(), 0);
    assert!(!insert(&mut pool, &mut tracker, &mut state));
}

#[test]
fn native_submission_survives_pool_proposal_and_block_validation() {
    use alloy_eips::eip2718::{Decodable2718, Encodable2718};
    use alloy_rlp::Decodable;
    use monad_transaction::{TxMonad, MONAD_DEVNET_CHAIN_ID};

    let signer = PrivateKeySigner::from_bytes(&S1).unwrap();
    let native = TxMonad {
        chain_id: MONAD_DEVNET_CHAIN_ID,
        gas_limit: GAS_LIMIT,
        max_fee_per_gas: u128::MAX,
        max_priority_fee_per_gas: 1,
        to: TxKind::Call(Address::repeat_byte(2)),
        access_list: Some(Default::default()),
        ..Default::default()
    };
    let signature = signer.sign_hash_sync(&native.signature_hash()).unwrap();
    let submission = native.encode_submission(&signature.into());
    let tx = TxEnvelope::decode_submission(&submission).unwrap();
    let canonical = tx.encoded_2718();
    assert_ne!(*tx.hash(), alloy_primitives::keccak256(&submission));
    assert_eq!(*tx.hash(), alloy_primitives::keccak256(&canonical));
    assert_eq!(TxEnvelope::decode_2718_exact(&canonical).unwrap(), tx);
    let body = monad_eth_types::EthBlockBody {
        transactions: vec![tx.clone()].into(),
        ..Default::default()
    };
    let encoded = alloy_rlp::encode(&body);
    let mut input = encoded.as_slice();
    assert_eq!(
        monad_eth_types::EthBlockBody::decode(&mut input).unwrap(),
        body
    );
    assert!(input.is_empty());

    let revision = MonadExecutionRevision::V_NEXT;
    let chain_config = MockChainConfig::DEFAULT
        .with_chain_id(MONAD_DEVNET_CHAIN_ID)
        .with_execution_revision(revision);
    let pre_fork = chain_config.with_execution_revision(MonadExecutionRevision::V_FOUR);
    let make_pool = |revision| {
        EthTxPool::new(
            EthTxPoolConfig {
                limits: TrackedTxLimitsConfig::new(
                    None,
                    None,
                    None,
                    None,
                    Duration::from_secs(60),
                    Duration::from_secs(60),
                ),
                flex_verifier: SharedFlexVerifier::reject_all(),
            },
            MONAD_DEVNET_CHAIN_ID,
            MockChainRevision::DEFAULT,
            revision,
        )
    };
    let empty_proposal = TxPoolTestEvent::CreateProposal {
        base_fee: BASE_FEE_PER_GAS,
        tx_limit: 1,
        gas_limit: PROPOSAL_GAS_LIMIT,
        byte_limit: PROPOSAL_SIZE_LIMIT,
        expected_txs: vec![],
        expected_sender_gas: None,
        add_to_blocktree: true,
    };
    for owned in [false, true] {
        run_custom_iter_with_chain(
            make_pool(MonadExecutionRevision::V_FOUR),
            make_test_block_policy(),
            None,
            [
                empty_proposal.clone(),
                TxPoolTestEvent::SetChainConfig(&chain_config),
                empty_proposal.clone(),
                TxPoolTestEvent::InsertTxs {
                    txs: vec![(&tx, true)],
                    expected_pool_size_change: 1,
                },
                // The last pre-fork block commits after the pool admitted the native transaction.
                TxPoolTestEvent::SetChainConfig(&pre_fork),
                TxPoolTestEvent::CommitPendingBlocks {
                    num_blocks: 1,
                    expected_committed_seq_num: 1,
                },
                TxPoolTestEvent::SetChainConfig(&chain_config),
                TxPoolTestEvent::CreateProposal {
                    base_fee: BASE_FEE_PER_GAS,
                    tx_limit: 1,
                    gas_limit: PROPOSAL_GAS_LIMIT,
                    byte_limit: PROPOSAL_SIZE_LIMIT,
                    expected_txs: vec![&tx],
                    expected_sender_gas: None,
                    add_to_blocktree: true,
                },
            ],
            owned,
            &pre_fork,
        );
    }
    run_simple(
        &[S1],
        [TxPoolTestEvent::InsertTxs {
            txs: vec![(&tx, false)],
            expected_pool_size_change: 0,
        }],
    );

    let invalid_bid = TxMonad {
        max_fee_per_gas: u128::MAX - 1,
        max_priority_fee_per_gas: u128::MAX,
        ..native
    };
    let signature = signer
        .sign_hash_sync(&invalid_bid.signature_hash())
        .unwrap();
    let invalid_bid = TxEnvelope::from(invalid_bid.into_signed(signature));
    run_custom_iter_with_chain(
        make_pool(revision),
        make_test_block_policy(),
        None,
        [TxPoolTestEvent::InsertTxs {
            txs: vec![(&invalid_bid, false)],
            expected_pool_size_change: 0,
        }],
        true,
        &chain_config,
    );
}
