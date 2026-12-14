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
    collections::{btree_map, BTreeMap},
    time::{Duration, Instant},
};

use alloy_consensus::Transaction;
use alloy_primitives::Address;
use indexmap::map::VacantEntry;
use monad_chain_config::{execution_revision::MonadExecutionRevision, revision::ChainRevision};
use monad_crypto::certificate_signature::{
    CertificateSignaturePubKey, CertificateSignatureRecoverable,
};
use monad_eth_block_policy::nonce_usage::NonceUsage;
use monad_eth_txpool_types::EthTxPoolDropReason;
use monad_tfm::base_fee::MIN_BASE_FEE;
use monad_types::Nonce;
use tracing::error;

use super::{limits::TrackedTxLimits, PoolTx};
use crate::{pool::tracked::priority::Priority, EthTxPoolEventTracker};

/// Stores byte-validated transactions alongside the an account_nonce to enforce at the type level
/// that all the transactions in the txs map have a nonce at least account_nonce. Similar to
/// PendingTxList, this struct also enforces non-emptyness in the txs map to guarantee that
/// TrackedTxMap has a transaction for every address.
#[derive(Clone, Debug, Default)]
pub struct TrackedTxList<ST>
where
    ST: CertificateSignatureRecoverable,
{
    account_nonce: Nonce,
    txs: BTreeMap<Nonce, (PoolTx<CertificateSignaturePubKey<ST>>, Instant)>,
}

impl<ST> TrackedTxList<ST>
where
    ST: CertificateSignatureRecoverable,
{
    pub fn try_new(
        this_entry: VacantEntry<'_, Address, Self>,
        event_tracker: &mut EthTxPoolEventTracker<'_>,
        limit_tracker: &mut TrackedTxLimits,
        txs: Vec<PoolTx<CertificateSignaturePubKey<ST>>>,
        account_nonce: u64,
        on_insert: &mut impl FnMut(&PoolTx<CertificateSignaturePubKey<ST>>),
        last_commit_base_fee: u64,
    ) {
        let mut this = TrackedTxList {
            account_nonce,
            txs: BTreeMap::default(),
        };

        for tx in txs {
            if let Some(tx) =
                this.try_insert_tx(event_tracker, limit_tracker, tx, last_commit_base_fee)
            {
                on_insert(tx);
            }
        }

        if this.txs.is_empty() {
            return;
        }

        this_entry.insert(this);
    }

    pub fn iter(&self) -> impl Iterator<Item = &PoolTx<CertificateSignaturePubKey<ST>>> {
        self.txs.values().map(|(tx, _)| tx)
    }

    pub fn iter_mut(
        &mut self,
    ) -> impl Iterator<Item = &mut PoolTx<CertificateSignaturePubKey<ST>>> {
        self.txs.values_mut().map(|(tx, _)| tx)
    }

    pub fn num_txs(&self) -> usize {
        self.txs.len()
    }

    pub(super) fn compute_priority(&self) -> Priority {
        let nonce_gap = self
            .txs
            .first_key_value()
            .and_then(|(tx_nonce, _)| tx_nonce.checked_sub(self.account_nonce))
            .unwrap_or(u64::MAX);

        let mut tips = [u64::MAX; 7];

        for (idx, tx) in self.get_queued(None).take(7).enumerate() {
            tips[idx] = u64::MAX.saturating_sub(
                tx.raw()
                    .effective_tip_per_gas(MIN_BASE_FEE)
                    .unwrap_or_default()
                    .min(u64::MAX as u128) as u64,
            );
        }

        Priority { nonce_gap, tips }
    }

    pub fn get_queued(
        &self,
        pending_nonce_usage: Option<NonceUsage>,
    ) -> impl Iterator<Item = &PoolTx<CertificateSignaturePubKey<ST>>> {
        let mut account_nonce = pending_nonce_usage
            .map_or(self.account_nonce, |pending_nonce_usage| {
                pending_nonce_usage.apply_to_account_nonce(self.account_nonce)
            });

        self.txs
            .range(account_nonce..)
            .map_while(move |(tx_nonce, (tx, _))| {
                debug_assert_eq!(*tx_nonce, tx.nonce());

                if *tx_nonce != account_nonce {
                    return None;
                }

                account_nonce += 1;
                Some(tx)
            })
    }

    /// Why [`Self::try_insert_tx`] would drop `tx` now, without changing the list: a nonce
    /// below the account nonce, or an unexpired transaction with the same nonce and at least its
    /// priority, which includes the same transaction already in the list. The pool checks this
    /// before verifying FLEX_AUTH signatures.
    pub fn insert_rejection(
        &self,
        tx: &PoolTx<CertificateSignaturePubKey<ST>>,
        expiry: Duration,
        now: &Instant,
        last_commit_base_fee: u64,
    ) -> Option<EthTxPoolDropReason> {
        if tx.nonce() < self.account_nonce {
            return Some(EthTxPoolDropReason::NonceTooLow);
        }

        let (existing_tx, existing_tx_insert_time) = self.txs.get(&tx.nonce())?;

        (!tx_expired(existing_tx_insert_time, expiry, now)
            && !tx.has_higher_priority(existing_tx, last_commit_base_fee))
        .then_some(EthTxPoolDropReason::ExistingHigherPriority)
    }

    pub fn try_insert_tx(
        &mut self,
        event_tracker: &mut EthTxPoolEventTracker<'_>,
        limit_tracker: &mut TrackedTxLimits,
        tx: PoolTx<CertificateSignaturePubKey<ST>>,
        last_commit_base_fee: u64,
    ) -> Option<&PoolTx<CertificateSignaturePubKey<ST>>> {
        if let Some(drop_reason) = self.insert_rejection(
            &tx,
            limit_tracker.expiry_duration_during_insert(),
            &event_tracker.now,
            last_commit_base_fee,
        ) {
            event_tracker.drop(tx.hash(), drop_reason);
            return None;
        }

        match self.txs.entry(tx.nonce()) {
            btree_map::Entry::Vacant(v) => {
                limit_tracker.add_tx(&tx);

                event_tracker.insert(tx.raw(), tx.is_owned());

                Some(&v.insert((tx, event_tracker.now)).0)
            }
            btree_map::Entry::Occupied(mut entry) => {
                let (existing_tx, _) = entry.get();

                limit_tracker.add_tx(&tx);
                limit_tracker.remove_tx(existing_tx);

                event_tracker.replace(existing_tx.hash(), tx.raw(), tx.is_owned());

                entry.insert((tx, event_tracker.now));

                Some(&entry.into_mut().0)
            }
        }
    }

    pub fn update_committed_nonce_usage(
        event_tracker: &mut EthTxPoolEventTracker<'_>,
        limit_tracker: &mut TrackedTxLimits,
        mut this: indexmap::map::OccupiedEntry<'_, Address, Self>,
        nonce_usage: NonceUsage,
    ) -> bool {
        let account_nonce = nonce_usage.apply_to_account_nonce(this.get().account_nonce);
        this.get_mut().account_nonce = account_nonce;

        let Some((lowest_nonce, _)) = this.get().txs.first_key_value() else {
            error!("txpool invalid tracked tx list state");

            this.swap_remove();
            return false;
        };

        if lowest_nonce >= &account_nonce {
            return true;
        }

        let remaining_txs = this.get_mut().txs.split_off(&account_nonce);

        limit_tracker.remove_txs(this.get().txs.values().map(|(tx, _)| tx));
        event_tracker.tracked_commit(
            remaining_txs.is_empty(),
            this.get().txs.values().map(|(tx, _)| tx.hash()),
        );

        if remaining_txs.is_empty() {
            this.swap_remove();
            return false;
        }

        this.get_mut().txs = remaining_txs;
        true
    }

    // Produces true when the entry was removed and false otherwise
    pub fn evict_expired_txs(
        event_tracker: &mut EthTxPoolEventTracker<'_>,
        limit_tracker: &mut TrackedTxLimits,
        mut this: indexmap::map::IndexedEntry<'_, Address, Self>,
        tx_expiry: Duration,
    ) -> bool {
        let now = Instant::now();

        let txs = &mut this.get_mut().txs;

        let mut removed_txs = Vec::default();

        txs.retain(|_, (tx, tx_insert)| {
            if !tx_expired(tx_insert, tx_expiry, &now) {
                return true;
            }

            removed_txs.push(tx.clone());
            false
        });

        limit_tracker.remove_txs(removed_txs.iter());
        event_tracker.tracked_evict_expired(txs.is_empty(), removed_txs.iter().map(PoolTx::hash));

        if txs.is_empty() {
            this.swap_remove();
            true
        } else {
            false
        }
    }

    pub fn static_validate_all_txs<CRT>(
        &mut self,
        event_tracker: &mut EthTxPoolEventTracker<'_>,
        limit_tracker: &mut TrackedTxLimits,
        chain_id: u64,
        chain_revision: &CRT,
        execution_revision: &MonadExecutionRevision,
    ) -> bool
    where
        CRT: ChainRevision,
    {
        self.txs.retain(|_, (tx, _)| {
            let Err(error) = tx.static_validate(
                chain_id,
                chain_revision.chain_params(),
                execution_revision.execution_chain_params(),
            ) else {
                return true;
            };

            limit_tracker.remove_tx(tx);
            event_tracker.drop(tx.hash(), EthTxPoolDropReason::NotWellFormed(error));

            false
        });

        !self.txs.is_empty()
    }

    pub(crate) fn evict_pool_full(
        event_tracker: &mut EthTxPoolEventTracker<'_>,
        limit_tracker: &mut TrackedTxLimits,
        this: indexmap::map::OccupiedEntry<'_, Address, Self>,
    ) {
        let this = this.swap_remove();

        limit_tracker.remove_txs(this.txs.values().map(|(tx, _)| tx));
        event_tracker.drop_all(
            this.txs.into_values().map(|(tx, _)| tx.into_raw()),
            EthTxPoolDropReason::PoolFull,
        );
    }
}

fn tx_expired(tx_insert: &Instant, expiry: Duration, now: &Instant) -> bool {
    &tx_insert
        .checked_add(expiry)
        .expect("time does not overflow")
        < now
}
