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

//! FLEX_AUTH in the pool: a signature is verified only for a transaction that can pay and could
//! enter the pool, after the cheaper checks and before the transaction changes the pool.

use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use alloy_consensus::transaction::Recovered;
use alloy_primitives::{Address, Bytes, TxHash, TxKind};
use monad_chain_config::{
    execution_revision::MonadExecutionRevision, revision::MockChainRevision, MockChainConfig,
};
use monad_crypto::NopSignature;
use monad_eth_block_policy::{
    flex::SharedFlexVerifier, validation::StaticValidationError, EthBlockPolicy,
};
use monad_eth_testutil::{
    flex::{counting_verifier, make_flex_tx, placeholder_flex_verifier},
    generate_block_with_txs,
};
use monad_eth_txpool::{
    EthTxPool, EthTxPoolConfig, EthTxPoolEventTracker, EthTxPoolMetrics, PoolTxKind,
    TrackedTxLimitsConfig,
};
use monad_eth_txpool_types::{EthTxPoolDropReason, EthTxPoolEventType};
use monad_execution_state_read::{
    AccountState, InMemoryBlockState, InMemoryState, InMemoryStateInner,
};
use monad_secp::RecoverableAddress;
use monad_testutil::signing::MockSignatures;
use monad_transaction::{TxEnvelope, TxMonad, MONAD_DEVNET_CHAIN_ID};
use monad_types::{Balance, Round, SeqNum, GENESIS_SEQ_NUM};

type SignatureType = NopSignature;
type SignatureCollectionType = MockSignatures<SignatureType>;
type Pool = EthTxPool<
    SignatureType,
    SignatureCollectionType,
    InMemoryState<SignatureType, SignatureCollectionType>,
    MockChainConfig,
    MockChainRevision,
>;

const EXECUTION_DELAY: u64 = 4;
const BASE_FEE_PER_GAS: u64 = 100_000_000_000;

fn native(nonce: u64) -> TxMonad {
    TxMonad {
        chain_id: MONAD_DEVNET_CHAIN_ID,
        nonce,
        gas_limit: 21_000,
        max_fee_per_gas: u128::from(BASE_FEE_PER_GAS) * 2,
        max_priority_fee_per_gas: 1,
        to: TxKind::Call(Address::repeat_byte(0x11)),
        ..Default::default()
    }
}

fn sender(tx: &TxEnvelope) -> Address {
    tx.presumed_sender().expect("presumed sender")
}

fn chain_config(revision: MonadExecutionRevision) -> MockChainConfig {
    MockChainConfig::DEFAULT
        .with_chain_id(MONAD_DEVNET_CHAIN_ID)
        .with_execution_revision(revision)
}

/// Inserts `txs` into `pool` after the executor's checks, and returns the pool's events and the
/// hashes it inserted.
fn insert(
    pool: &mut Pool,
    revision: MonadExecutionRevision,
    accounts: &BTreeMap<Address, AccountState>,
    txs: &[TxEnvelope],
) -> (BTreeMap<TxHash, EthTxPoolEventType>, Vec<TxHash>) {
    let txs: Vec<_> = txs.iter().map(|tx| (tx.clone(), sender(tx))).collect();
    insert_as(pool, revision, accounts, &txs)
}

/// [`insert`], with the sender the executor presumed for each transaction.
fn insert_as(
    pool: &mut Pool,
    revision: MonadExecutionRevision,
    accounts: &BTreeMap<Address, AccountState>,
    txs: &[(TxEnvelope, Address)],
) -> (BTreeMap<TxHash, EthTxPoolEventType>, Vec<TxHash>) {
    let block_policy = EthBlockPolicy::new(GENESIS_SEQ_NUM, EXECUTION_DELAY);
    let mut state_read = InMemoryStateInner::new(
        SeqNum(EXECUTION_DELAY),
        InMemoryBlockState::genesis(accounts.clone()),
    );
    let metrics = EthTxPoolMetrics::default();
    let mut events = BTreeMap::default();
    let mut inserted = Vec::new();
    let recovered = txs
        .iter()
        .map(|(tx, signer)| {
            (
                Recovered::new_unchecked(tx.clone(), *signer),
                PoolTxKind::owned_default(),
            )
        })
        .collect();
    pool.insert_txs(
        &mut EthTxPoolEventTracker::new(&metrics, &mut events),
        &block_policy,
        &mut state_read,
        &chain_config(revision),
        recovered,
        |tx| inserted.push(tx.hash()),
    );
    (events, inserted)
}

fn new_pool(revision: MonadExecutionRevision, flex_verifier: SharedFlexVerifier) -> Pool {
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
            flex_verifier,
        },
        MONAD_DEVNET_CHAIN_ID,
        MockChainRevision::DEFAULT,
        revision,
    );
    let metrics = EthTxPoolMetrics::default();
    let chain_config = chain_config(revision);
    pool.update_committed_block(
        &mut EthTxPoolEventTracker::new(&metrics, &mut BTreeMap::default()),
        &chain_config,
        generate_block_with_txs(
            Round(0),
            SeqNum(0),
            BASE_FEE_PER_GAS,
            &chain_config,
            Vec::default(),
        ),
    );
    pool
}

fn dropped(
    events: &BTreeMap<TxHash, EthTxPoolEventType>,
    tx: &TxEnvelope,
) -> Option<EthTxPoolDropReason> {
    match events.get(tx.tx_hash()) {
        Some(EthTxPoolEventType::Drop { reason }) => Some(*reason),
        _ => None,
    }
}

fn verifier() -> (SharedFlexVerifier, std::sync::Arc<AtomicUsize>) {
    counting_verifier(placeholder_flex_verifier())
}

/// `tx` with its FLEX_AUTH signature zeroed, which no verifier accepts.
fn forge(tx: TxEnvelope) -> TxEnvelope {
    let TxEnvelope::Monad(signed) = tx else {
        unreachable!()
    };
    let mut flex_auth = signed.signature().as_flex().unwrap().clone();
    flex_auth.auth_data = Bytes::from(vec![0; flex_auth.auth_data.len()]);
    TxEnvelope::from(signed.tx().clone().into_flex_signed(flex_auth))
}

#[test]
fn flex_auth_is_verified_only_for_transactions_that_could_enter_the_pool() {
    let revision = MonadExecutionRevision::V_NEXT;
    let (flex_verifier, verifications) = verifier();
    let mut pool = new_pool(revision, flex_verifier);

    let valid = make_flex_tx(0x01, 1, native(0));
    let unfunded = make_flex_tx(0x02, 2, native(0));
    let stale_nonce = make_flex_tx(0x02, 3, native(3));
    let low_fee = make_flex_tx(
        0x01,
        4,
        TxMonad {
            max_fee_per_gas: 1,
            ..native(0)
        },
    );
    let forged = forge(make_flex_tx(0x02, 5, native(0)));

    let accounts = BTreeMap::from([
        (sender(&valid), AccountState::max_balance()),
        (
            sender(&unfunded),
            AccountState::new_with_balance(Balance::ZERO),
        ),
        (
            sender(&stale_nonce),
            AccountState::max_balance_with_nonce(5),
        ),
        (sender(&low_fee), AccountState::max_balance()),
        (sender(&forged), AccountState::max_balance()),
    ]);
    let txs = [
        valid.clone(),
        unfunded.clone(),
        stale_nonce.clone(),
        low_fee.clone(),
        forged.clone(),
    ];
    let (events, inserted) = insert(&mut pool, revision, &accounts, &txs);

    assert_eq!(inserted, vec![*valid.tx_hash()]);
    assert_eq!(
        dropped(&events, &unfunded),
        Some(EthTxPoolDropReason::InsufficientBalance)
    );
    assert_eq!(
        dropped(&events, &stale_nonce),
        Some(EthTxPoolDropReason::NonceTooLow)
    );
    assert_eq!(
        dropped(&events, &low_fee),
        Some(EthTxPoolDropReason::FeeTooLow)
    );
    assert_eq!(
        dropped(&events, &forged),
        Some(EthTxPoolDropReason::InvalidSignature)
    );
    // Only the valid and the forged transactions could enter the pool
    assert_eq!(verifications.load(Ordering::SeqCst), 2);

    // The same transaction again is a duplicate before any verification
    let (events, inserted) = insert(&mut pool, revision, &accounts, &[valid.clone()]);
    assert!(inserted.is_empty());
    assert_eq!(
        dropped(&events, &valid),
        Some(EthTxPoolDropReason::ExistingHigherPriority)
    );
    assert_eq!(verifications.load(Ordering::SeqCst), 2);
}

#[test]
fn copies_of_a_flex_auth_transaction_are_verified_once() {
    let revision = MonadExecutionRevision::V_NEXT;
    let (flex_verifier, verifications) = verifier();
    let mut pool = new_pool(revision, flex_verifier);

    let valid = make_flex_tx(0x01, 1, native(0));
    let forged = forge(make_flex_tx(0x02, 2, native(0)));
    let accounts = BTreeMap::from([
        (sender(&valid), AccountState::max_balance()),
        (sender(&forged), AccountState::max_balance()),
    ]);
    let txs = [
        valid.clone(),
        forged.clone(),
        valid.clone(),
        forged.clone(),
        forged.clone(),
    ];
    let (events, inserted) = insert(&mut pool, revision, &accounts, &txs);

    assert_eq!(inserted, vec![*valid.tx_hash()]);
    assert_eq!(
        dropped(&events, &forged),
        Some(EthTxPoolDropReason::InvalidSignature)
    );
    // Copies share their bytes, so each distinct transaction costs one verification
    assert_eq!(verifications.load(Ordering::SeqCst), 2);
    assert_eq!(pool.num_txs(), 1);
}

#[test]
fn flex_auth_must_authenticate_the_sender_the_pool_tracks() {
    let revision = MonadExecutionRevision::V_NEXT;
    let (flex_verifier, verifications) = verifier();
    let mut pool = new_pool(revision, flex_verifier);

    let tx = make_flex_tx(0x01, 1, native(0));
    let presumed = Address::repeat_byte(0x22);
    assert_ne!(presumed, sender(&tx));
    let accounts = BTreeMap::from([
        (presumed, AccountState::max_balance()),
        (sender(&tx), AccountState::max_balance()),
    ]);

    // The signature verifies, but authenticates SENDER rather than the presumed sender
    let (events, inserted) = insert_as(&mut pool, revision, &accounts, &[(tx.clone(), presumed)]);
    assert!(inserted.is_empty());
    assert_eq!(
        dropped(&events, &tx),
        Some(EthTxPoolDropReason::InvalidSignature)
    );
    assert_eq!(verifications.load(Ordering::SeqCst), 1);
    assert_eq!(pool.num_txs(), 0);
}

#[test]
fn copies_under_different_senders_are_judged_by_the_sender_they_authenticate() {
    let revision = MonadExecutionRevision::V_NEXT;
    let tx = make_flex_tx(0x01, 1, native(0));
    let wrong = Address::repeat_byte(0x22);
    let accounts = BTreeMap::from([
        (sender(&tx), AccountState::max_balance()),
        (wrong, AccountState::max_balance()),
    ]);
    for batch in [
        [(tx.clone(), sender(&tx)), (tx.clone(), wrong)],
        [(tx.clone(), wrong), (tx.clone(), sender(&tx))],
    ] {
        let (flex_verifier, verifications) = verifier();
        let mut pool = new_pool(revision, flex_verifier);
        let (_, inserted) = insert_as(&mut pool, revision, &accounts, &batch);
        // One verification; the transaction enters once, under the sender it authenticates
        assert_eq!(verifications.load(Ordering::SeqCst), 1);
        assert_eq!(inserted, vec![*tx.tx_hash()]);
        assert_eq!(pool.num_txs(), 1);
    }
}

#[test]
fn flex_auth_waits_for_its_revision() {
    let (flex_verifier, verifications) = verifier();
    let revision = MonadExecutionRevision::V_FOUR;
    let mut pool = new_pool(revision, flex_verifier);
    let tx = make_flex_tx(0x01, 1, native(0));
    let accounts = BTreeMap::from([(sender(&tx), AccountState::max_balance())]);

    let (events, inserted) = insert(&mut pool, revision, &accounts, &[tx.clone()]);
    assert!(inserted.is_empty());
    assert_eq!(
        dropped(&events, &tx),
        Some(EthTxPoolDropReason::NotWellFormed(
            StaticValidationError::UnsupportedTransactionType
        ))
    );
    assert_eq!(verifications.load(Ordering::SeqCst), 0);
}

#[test]
fn rejecting_verifier_keeps_flex_auth_out_of_the_pool() {
    let revision = MonadExecutionRevision::V_NEXT;
    let mut pool = new_pool(revision, SharedFlexVerifier::reject_all());
    let tx = make_flex_tx(0x02, 1, native(0));
    let accounts = BTreeMap::from([(sender(&tx), AccountState::max_balance())]);

    let (events, inserted) = insert(&mut pool, revision, &accounts, &[tx.clone()]);
    assert!(inserted.is_empty());
    assert_eq!(
        dropped(&events, &tx),
        Some(EthTxPoolDropReason::InvalidSignature)
    );
    assert_eq!(pool.num_txs(), 0);
}
