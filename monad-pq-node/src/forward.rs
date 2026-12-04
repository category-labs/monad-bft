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

//! Client-tx ingress. A validator pools a client tx only if it holds a lane
//! in every slot of the horizon: the first slot it can still seal after a
//! forwarded tx could arrive (Δ), and the next `horizon_slots - 1`. Any
//! other validator hands the tx, one hop, to a validator that holds the
//! horizon; the receiver pools it and never forwards it again, unless it is
//! under a restart's boot guard (it holds no lane then). A holder
//! whose newest finalized lane went uncommitted is passed over while another
//! qualifies.
//!
//! A tx takes at most one forwarding hop. It is not committed exactly once:
//! as in mcp, a stale copy in another lane's mempool (a re-send, or a tx
//! requeued after an uncommitted lane) can commit again, deduped at execution.
//!
//! This layer remembers where each recent tx went, until its horizon ends (a
//! re-send within it follows the first copy; a later one stays, at most once
//! per route, with a target that still holds the new horizon and is not
//! silent, even if this node now holds it; else it is pooled if this node
//! holds the new horizon, or forwarded afresh avoiding the old target unless
//! that alone holds it), and, in a separate store bounded by slot age, every
//! tx of the committed lanes this node resolved (a re-send is dropped).

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    mem,
};

use bytes::Bytes;
use monad_mcp_common::{Slot, Timestamp, TimestampDelta, spec::ValidatorData as _};
use monad_mcp_ledger::{Hash, Tx, decode_batch};
use monad_mcp_node::EpochHandle;

use crate::common::NodeId;

// covers client re-sends: assumes resend_after / slot_interval < 64
const ROUTE_GRACE_SLOTS: u64 = 64;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ForwardConfig {
    pub slot_interval: TimestampDelta,
    // the planner seals a slot this long before its deadline
    pub lead: TimestampDelta,
    // a forwarded tx arrives within this (Δ): a seal sooner is already gone
    pub transit: TimestampDelta,
    // the seals, from the first after `transit`, a pooling node must hold;
    // past the first, slack for a seal the planner withholds
    pub horizon_slots: u64,
    // recent routes remembered
    pub memory: usize,
    // committed txs are remembered this many slots past the newest commit
    pub committed_retention_slots: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TxRoute {
    Pool,
    Forward(NodeId),
    Drop,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Routed {
    Pooled,
    Forwarded(NodeId),
}

impl From<Routed> for TxRoute {
    fn from(routed: Routed) -> Self {
        match routed {
            Routed::Pooled => TxRoute::Pool,
            Routed::Forwarded(to) => TxRoute::Forward(to),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Route {
    routed: Routed,
    // the last slot of the horizon it was routed for
    until: Slot,
    // kept its target past an expiry; the next expiry routes afresh
    kept: bool,
}

pub struct TxIngress {
    // this node
    me: NodeId,
    config: ForwardConfig,
    // the newest opened slot and its deadline; deadlines are an interval apart
    reference: Option<(Slot, Timestamp)>,
    // never iterated: `expiry` evicts
    routes: HashMap<Hash, Route>,
    expiry: BTreeSet<(Slot, Hash)>,
    // never iterated: `commits` evicts
    committed: HashMap<Hash, Slot>,
    commits: BTreeMap<Slot, Vec<Hash>>,
    newest_final: Slot,
    // per proposer, the newest finalized slot its lane committed in and the
    // newest it missed; never iterated
    lanes: HashMap<NodeId, (Slot, Slot)>,
    // the boot guard: this node holds no lane in a slot below this
    acting_from: Slot,
}

impl TxIngress {
    pub fn new(me: NodeId, config: ForwardConfig) -> Self {
        Self {
            me,
            config,
            reference: None,
            routes: HashMap::new(),
            expiry: BTreeSet::new(),
            committed: HashMap::new(),
            commits: BTreeMap::new(),
            newest_final: Slot::MIN,
            lanes: HashMap::new(),
            acting_from: Slot::MIN,
        }
    }

    // under a boot guard this node holds no lane below its first acting slot,
    // and none at all while that is unknown
    pub fn set_guard(&mut self, first_acting: Option<Slot>) {
        self.acting_from = first_acting.unwrap_or(Slot::MAX_CAP);
    }

    pub fn on_slot_open(&mut self, slot: Slot, deadline: Timestamp) {
        if self.reference.is_none_or(|(newest, _)| slot >= newest) {
            self.reference = Some((slot, deadline));
        }
    }

    // an expired route still steers re-sends (keep once, then avoid) for a grace
    // past its horizon; slots open a whole window ahead, so prune by the seal
    fn prune(&mut self, first: Slot) {
        while let Some(&(until, hash)) = self.expiry.first()
            && until.0.saturating_add(ROUTE_GRACE_SLOTS) < first.0
        {
            self.expiry.pop_first();
            self.routes.remove(&hash);
        }
    }

    // the committed lanes of a finalized slot
    pub fn on_committed<'a>(&mut self, slot: Slot, payloads: impl IntoIterator<Item = &'a Bytes>) {
        for payload in payloads {
            // a random-source payload is no batch
            let Ok(txs) = decode_batch(payload) else {
                continue;
            };
            for tx in txs {
                let at = self.committed.entry(tx.hash()).or_insert(slot);
                *at = (*at).max(slot);
                self.commits.entry(slot).or_default().push(tx.hash());
            }
        }
        self.newest_final = self.newest_final.max(slot);
        let retention = self.config.committed_retention_slots;
        let oldest = Slot(self.newest_final.0.saturating_sub(retention));
        let kept = self.commits.split_off(&oldest);
        for (slot, hashes) in mem::replace(&mut self.commits, kept) {
            for hash in hashes {
                // a later commit of the same tx keeps it
                if self.committed.get(&hash) == Some(&slot) {
                    self.committed.remove(&hash);
                }
            }
        }
    }

    // which lanes of a finalized slot committed, in lane order
    pub fn on_final(&mut self, epoch: &EpochHandle, slot: Slot, committed: &[bool]) {
        let Ok(set) = epoch.proposers_at(slot) else {
            return;
        };
        for (lane, node) in set.iter() {
            let (Some(node), Some(positive)) = (node, committed.get(usize::from(lane))) else {
                continue;
            };
            let (last_committed, last_missed) =
                self.lanes.entry(node).or_insert((Slot::MIN, Slot::MIN));
            let last = if *positive {
                last_committed
            } else {
                last_missed
            };
            *last = (*last).max(slot);
        }
    }

    // its newest finalized lane went uncommitted: crashed, paused or cut off
    fn silent(&self, node: &NodeId) -> bool {
        self.lanes
            .get(node)
            .is_some_and(|(committed, missed)| missed > committed)
    }

    // a tx from a client (the rpc, mcp-tx)
    pub fn client(&mut self, epoch: &EpochHandle, now: Timestamp, tx: &Tx) -> TxRoute {
        let hash = tx.hash();
        if self.committed.contains_key(&hash) {
            return TxRoute::Drop;
        }
        // before any slot opens there is no horizon: pool, unremembered
        let Some(first) = self.first_seal(now) else {
            return TxRoute::Pool;
        };
        self.prune(first);
        let horizon = self.horizon(first);
        let avoid = match self.routes.get(&hash) {
            // within its horizon: the same receiver, whose mempool knows it
            Some(route) if first <= route.until => return route.routed.into(),
            Some(&Route {
                routed: Routed::Forwarded(to),
                kept,
                ..
            }) => {
                // a live target of the new horizon may still hold it backlogged;
                // kept over pooling here (same latency, no second mempool copy)
                if !kept && !self.silent(&to) && self.holds(epoch, &to, horizon) {
                    self.remember(hash, Routed::Forwarded(to), horizon.1, true);
                    return TxRoute::Forward(to);
                }
                Some(to)
            }
            _ => None,
        };
        let routed = if self.holds(epoch, &self.me, horizon) {
            Routed::Pooled
        } else {
            match self.target(epoch, horizon, &hash, avoid) {
                Some(to) => Routed::Forwarded(to),
                // no other proposer (a lone node, or a vacancy): keep it
                None => Routed::Pooled,
            }
        };
        self.remember(hash, routed, horizon.1, false);
        routed.into()
    }

    // a tx another validator forwarded: pooled, or dropped. The one exception
    // to a single hop: a guarded node forwards it once more (see below)
    pub fn forwarded(
        &mut self,
        epoch: &EpochHandle,
        now: Timestamp,
        from: NodeId,
        tx: &Tx,
    ) -> TxRoute {
        let first = self.first_seal(now);
        let validator = epoch
            .validators_at(first.unwrap_or(Slot::MIN))
            .is_ok_and(|validators| validators.index_of(&from).is_some());
        if from == self.me || !validator {
            return TxRoute::Drop;
        }
        let hash = tx.hash();
        if self.committed.contains_key(&hash) {
            return TxRoute::Drop;
        }
        let Some(first) = first else {
            return TxRoute::Pool;
        };
        self.prune(first);
        let horizon = self.horizon(first);
        // pooled here it would wait out the guard; a tx this node already saw
        // is pooled, so a chain through guarded nodes ends
        if first < self.acting_from
            && !self.routes.contains_key(&hash)
            && let Some(to) = self.target(epoch, horizon, &hash, Some(from))
        {
            self.remember(hash, Routed::Forwarded(to), horizon.1, false);
            return TxRoute::Forward(to);
        }
        // a client re-send to this node follows the copy it now holds (this
        // resets a route's keep-once; only `avoid` names the last target dropped)
        self.remember(hash, Routed::Pooled, horizon.1, false);
        TxRoute::Pool
    }

    // the first slot whose seal (deadline - lead) is later than now + transit
    fn first_seal(&self, now: Timestamp) -> Option<Slot> {
        let (newest, deadline) = self.reference?;
        let config = &self.config;
        let interval = i128::from(config.slot_interval.as_nanos());
        if interval == 0 {
            return None;
        }
        let after = u128::from(config.transit.as_nanos()) + u128::from(config.lead.as_nanos());
        let at = i128::try_from(now.as_nanos() + after).ok()?;
        let ahead = at - i128::try_from(deadline.as_nanos()).ok()?;
        let slot = i128::from(newest.0) + ahead.div_euclid(interval) + 1;
        Some(Slot(u64::try_from(slot.max(0)).ok()?))
    }

    // its first and last slot
    fn horizon(&self, first: Slot) -> (Slot, Slot) {
        let slots = self.config.horizon_slots.max(1);
        (first, Slot(first.0.saturating_add(slots - 1)))
    }

    // a slot of an unknown epoch is not held, nor one this node abstains from
    fn holds(&self, epoch: &EpochHandle, node: &NodeId, (first, last): (Slot, Slot)) -> bool {
        if first < self.acting_from && *node == self.me {
            return false;
        }
        (first.0..=last.0).map(Slot).all(|slot| {
            epoch
                .proposers_at(slot)
                .is_ok_and(|set| set.lane_of(node).is_some())
        })
    }

    // one proposer holding the whole horizon, else one holding its last
    // slot, picked by the tx hash; a silent one, then `avoid` (an earlier
    // target: silent, rotated out or already kept once), only if no other qualifies
    fn target(
        &self,
        epoch: &EpochHandle,
        horizon: (Slot, Slot),
        hash: &Hash,
        avoid: Option<NodeId>,
    ) -> Option<NodeId> {
        let me = self.me;
        let proposers_at = |slot: Slot| -> BTreeSet<NodeId> {
            epoch
                .proposers_at(slot)
                .map(|set| set.iter().filter_map(|(_, node)| node).collect())
                .unwrap_or_default()
        };
        let (first, last) = horizon;
        let mut candidates: Vec<NodeId> = proposers_at(first)
            .into_iter()
            .filter(|node| *node != me && self.holds(epoch, node, horizon))
            .collect();
        if candidates.is_empty() {
            candidates = proposers_at(last)
                .into_iter()
                .filter(|node| *node != me)
                .collect();
        }
        let fresh = |node: &NodeId| Some(*node) != avoid;
        let live = |node: &NodeId| fresh(node) && !self.silent(node);
        if candidates.iter().any(live) {
            candidates.retain(live);
        } else if candidates.iter().any(fresh) {
            candidates.retain(fresh);
        }
        let pick = u64::from_le_bytes(hash[..8].try_into().expect("8 bytes"));
        let len = u64::try_from(candidates.len()).ok()?;
        let index = usize::try_from(pick.checked_rem(len)?).ok()?;
        candidates.get(index).copied()
    }

    // an overwrite moves the entry to its new expiry; past `memory` routes
    // the soonest to expire goes
    fn remember(&mut self, hash: Hash, routed: Routed, until: Slot, kept: bool) {
        let route = Route {
            routed,
            until,
            kept,
        };
        if let Some(old) = self.routes.insert(hash, route) {
            self.expiry.remove(&(old.until, hash));
        }
        self.expiry.insert((until, hash));
        while self.routes.len() > self.config.memory {
            let Some((_, oldest)) = self.expiry.pop_first() else {
                break;
            };
            self.routes.remove(&oldest);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::net::SocketAddr;

    use monad_mcp_common::spec::KeyPair as _;
    use monad_mcp_ledger::BatchBuilder;
    use monad_mcp_node::config::ValidatorConfig;

    use super::*;
    use crate::{
        common::KeyPair,
        config::{DEMO_DELTA_MS, DEMO_PROPOSE_BEFORE_MS, PqNodeConfig},
    };

    const GENESIS_MS: u64 = 1_000_000;
    pub(crate) const VALIDATORS: u64 = 8;

    // node `me` of `validators` on localhost, with the local demo values
    pub(crate) fn config(me: u64, validators: u64) -> PqNodeConfig {
        let genesis = Timestamp::from_millis(GENESIS_MS);
        let mut config = PqNodeConfig::single_node(0, genesis, "unused-ledger");
        let base = &mut config.base;
        base.node_id = NodeId::dummy(me);
        base.cadence_key_pair = KeyPair::dummy(me);
        base.validators = (0..validators)
            .map(|v| ValidatorConfig {
                node_id: NodeId::dummy(v),
                stake: 1,
                chorus_pubkey: KeyPair::dummy(v).pubkey(),
                address: SocketAddr::from(([127, 0, 0, 1], 9000 + v as u16)),
            })
            .collect();
        config
    }

    // an ingress and the epoch it reads the schedule from
    pub(crate) struct Fixture {
        pub(crate) ingress: TxIngress,
        pub(crate) epoch: EpochHandle,
    }

    impl Fixture {
        fn client(&mut self, now: Timestamp, tx: &Tx) -> TxRoute {
            self.ingress.client(&self.epoch, now, tx)
        }

        fn forwarded(&mut self, now: Timestamp, from: u64, tx: &Tx) -> bool {
            self.forwarded_route(now, from, tx) == TxRoute::Pool
        }

        fn forwarded_route(&mut self, now: Timestamp, from: u64, tx: &Tx) -> TxRoute {
            let from = NodeId::dummy(from);
            self.ingress.forwarded(&self.epoch, now, from, tx)
        }

        fn holds(&self, node: u64, slot: u64) -> bool {
            let node = NodeId::dummy(node);
            self.ingress
                .holds(&self.epoch, &node, (Slot(slot), Slot(slot)))
        }
    }

    // node `me` of `validators`, with slot 0 open
    pub(crate) fn fixture(me: u64, validators: u64) -> Fixture {
        let mut fixture = unopened(me, validators);
        fixture.ingress.on_slot_open(Slot(0), deadline(0));
        fixture
    }

    fn unopened(me: u64, validators: u64) -> Fixture {
        let config = config(me, validators);
        let epoch = config.base.epoch_manager().unwrap().genesis();
        Fixture {
            ingress: TxIngress::new(config.base.node_id, config.forward_config()),
            epoch,
        }
    }

    pub(crate) fn deadline(slot: u64) -> Timestamp {
        Timestamp::from_millis(GENESIS_MS + 100 * slot)
    }

    // the last instant whose first seal a forward can reach is `slot`'s
    pub(crate) fn sending_for(slot: u64) -> Timestamp {
        let before = DEMO_PROPOSE_BEFORE_MS + DEMO_DELTA_MS + 1;
        Timestamp::from_millis(GENESIS_MS + 100 * slot - before)
    }

    pub(crate) fn tx(nonce: u64) -> Tx {
        Tx {
            sender: [7; 20],
            nonce,
            payload: Bytes::from_static(b"forward"),
            sent_at_ns: 0,
            rpc_received_at_ns: 0,
            mempool_admitted_at_ns: 0,
        }
    }

    // the first slot from 2 on where `node` holds a lane as `pattern` says
    // for that slot and the next
    pub(crate) fn find(fixture: &Fixture, node: u64, pattern: (bool, bool)) -> u64 {
        find_from(fixture, 2, node, pattern)
    }

    fn find_from(fixture: &Fixture, from: u64, node: u64, pattern: (bool, bool)) -> u64 {
        (from..10_000)
            .find(|s| (fixture.holds(node, *s), fixture.holds(node, s + 1)) == pattern)
            .expect("the schedule has such a slot")
    }

    fn commit(fixture: &mut Fixture, slot: u64, nonces: &[u64]) {
        let mut batch = BatchBuilder::new(1 << 16);
        for nonce in nonces {
            batch.try_push(tx(*nonce)).unwrap();
        }
        let payload = batch.finish(0);
        let random = Bytes::from_static(b"random source");
        fixture
            .ingress
            .on_committed(Slot(slot), [&payload, &random]);
    }

    #[test]
    fn the_first_seal_is_past_the_transit() {
        let fixture = fixture(0, VALIDATORS);
        let ingress = &fixture.ingress;
        assert_eq!(ingress.first_seal(sending_for(40)), Some(Slot(40)));
        let later = sending_for(40)
            .checked_add_delta(TimestampDelta::from_millis(1))
            .unwrap();
        assert_eq!(ingress.first_seal(later), Some(Slot(41)));
        // slots opened later move the reference, not the answer
        let mut moved = super::tests::fixture(0, VALIDATORS);
        moved.ingress.on_slot_open(Slot(30), deadline(30));
        moved.ingress.on_slot_open(Slot(20), deadline(20));
        assert_eq!(moved.ingress.first_seal(sending_for(40)), Some(Slot(40)));
    }

    #[test]
    fn a_node_sealing_the_horizon_pools() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (true, true));
        assert_eq!(fixture.client(sending_for(slot), &tx(1)), TxRoute::Pool);
    }

    #[test]
    fn a_node_without_a_lane_forwards_to_a_holder_of_the_horizon() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (false, false));
        let mut targets = BTreeSet::new();
        for nonce in 0..64 {
            let TxRoute::Forward(to) = fixture.client(sending_for(slot), &tx(nonce)) else {
                panic!("a node without a lane forwards");
            };
            let to = u64::from(to);
            assert!(to != 0 && to < VALIDATORS);
            assert!(fixture.holds(to, slot) && fixture.holds(to, slot + 1));
            // the choice is a function of the tx and the schedule
            let mut other = super::tests::fixture(0, VALIDATORS);
            let again = other.client(sending_for(slot), &tx(nonce));
            assert_eq!(again, TxRoute::Forward(NodeId::dummy(to)));
            targets.insert(to);
        }
        assert!(
            targets.len() > 1,
            "txs spread over the holders: {targets:?}"
        );
    }

    // a tx it would drain in its last slot could be stranded by a withheld seal
    #[test]
    fn a_node_whose_lane_ends_within_the_horizon_forwards() {
        let mut fixture = fixture(0, VALIDATORS);
        let last = find(&fixture, 0, (true, false));
        let route = fixture.client(sending_for(last), &tx(1));
        assert!(matches!(route, TxRoute::Forward(to) if to != NodeId::dummy(0)));
    }

    #[test]
    fn a_forwarded_tx_is_pooled_and_never_forwarded_again() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (false, false));
        let now = sending_for(slot);
        assert!(matches!(fixture.client(now, &tx(1)), TxRoute::Forward(_)));
        assert!(fixture.forwarded(now, 3, &tx(2)));
        // a non-validator and this node itself are no forwarders
        assert!(!fixture.forwarded(now, 99, &tx(3)));
        assert!(!fixture.forwarded(now, 0, &tx(3)));
    }

    // a slot from which node 0 and another node both hold two slots
    fn shared_horizon(fixture: &Fixture) -> u64 {
        let both = |node: u64, s: u64| fixture.holds(node, s) && fixture.holds(node, s + 1);
        (2..10_000)
            .find(|s| both(0, *s) && (1..VALIDATORS).any(|node| both(node, *s)))
            .expect("the schedule has such a slot")
    }

    #[test]
    fn a_guarded_node_forwards_what_it_would_pool() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = shared_horizon(&fixture);
        let now = sending_for(slot);
        fixture.ingress.set_guard(None);
        let route = fixture.client(now, &tx(1));
        let TxRoute::Forward(to) = route else {
            panic!("a guarded holder forwards, got {route:?}");
        };
        assert!(fixture.holds(u64::from(to), slot) && fixture.holds(u64::from(to), slot + 1));

        // a first acting slot past the horizon keeps it guarded; at it, it pools
        fixture.ingress.set_guard(Some(Slot(slot + 1)));
        assert!(matches!(fixture.client(now, &tx(2)), TxRoute::Forward(_)));
        fixture.ingress.set_guard(Some(Slot(slot)));
        assert_eq!(fixture.client(now, &tx(3)), TxRoute::Pool);
    }

    // the one exception to a single hop, taken at most once per tx and node
    #[test]
    fn a_guarded_node_forwards_a_forwarded_tx_once() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = shared_horizon(&fixture);
        let now = sending_for(slot);
        fixture.ingress.set_guard(None);
        let route = fixture.forwarded_route(now, 3, &tx(1));
        let TxRoute::Forward(to) = route else {
            panic!("a guarded node forwards a forwarded tx, got {route:?}");
        };
        assert!(fixture.holds(u64::from(to), slot) && fixture.holds(u64::from(to), slot + 1));
        // back again, it is pooled
        assert_eq!(fixture.forwarded_route(now, 5, &tx(1)), TxRoute::Pool);
        assert_eq!(fixture.forwarded_route(now, 99, &tx(2)), TxRoute::Drop);

        fixture.ingress.set_guard(Some(Slot(slot)));
        assert_eq!(fixture.forwarded_route(now, 3, &tx(3)), TxRoute::Pool);
    }

    #[test]
    fn an_unguarded_node_never_forwards_a_forwarded_tx() {
        let mut fixture = fixture(0, VALIDATORS);
        for pattern in [(false, false), (true, true), (true, false)] {
            let now = sending_for(find(&fixture, 0, pattern));
            for nonce in 0..16 {
                assert_eq!(fixture.forwarded_route(now, 3, &tx(nonce)), TxRoute::Pool);
            }
        }
    }

    // the receiver of a forward pools a client re-send within the horizon,
    // even where it would forward a fresh tx
    #[test]
    fn a_resend_to_the_receiver_of_a_forward_is_pooled() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (false, false));
        let now = sending_for(slot);
        assert!(fixture.forwarded(now, 3, &tx(1)));
        assert_eq!(fixture.client(now, &tx(1)), TxRoute::Pool);
        assert!(matches!(fixture.client(now, &tx(2)), TxRoute::Forward(_)));
    }

    #[test]
    fn a_resend_within_the_horizon_follows_the_first_copy() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (false, false));
        let first = fixture.client(sending_for(slot), &tx(1));
        assert!(matches!(first, TxRoute::Forward(_)));
        assert_eq!(fixture.client(sending_for(slot + 1), &tx(1)), first);

        let pooled = find(&fixture, 0, (true, true));
        assert_eq!(fixture.client(sending_for(pooled), &tx(2)), TxRoute::Pool);
        assert_eq!(
            fixture.client(sending_for(pooled + 1), &tx(2)),
            TxRoute::Pool
        );
    }

    // where a fresh node 0 forwards a first send for `slot`
    fn first_target(slot: u64, nonce: u64) -> Option<u64> {
        match fixture(0, VALIDATORS).client(sending_for(slot), &tx(nonce)) {
            TxRoute::Forward(to) => Some(u64::from(to)),
            _ => None,
        }
    }

    // a slot from which node 0 idles `idle` slots, and a nonce whose first
    // target `fits` that slot
    fn resend_case(
        fixture: &Fixture,
        idle: u64,
        fits: impl Fn(u64, u64) -> bool,
    ) -> (u64, u64, u64) {
        (2..10_000)
            .filter(|s| (0..idle).all(|i| !fixture.holds(0, s + i)))
            .find_map(|slot| {
                (0..64).find_map(|nonce| {
                    let to = first_target(slot, nonce)?;
                    fits(slot, to).then_some((slot, nonce, to))
                })
            })
            .expect("the schedule has such a slot")
    }

    // the target rotated out: a re-send after the horizon goes to another
    // holder of the new one
    #[test]
    fn a_resend_after_the_horizon_is_routed_afresh() {
        let mut fixture = fixture(0, VALIDATORS);
        let horizon = |fixture: &Fixture, node: u64, slot: u64| {
            fixture.holds(node, slot) && fixture.holds(node, slot + 1)
        };
        // the target no longer holds the second horizon, another node does
        let (slot, nonce, first) = resend_case(&fixture, 4, |slot, to| {
            let mut others = (1..VALIDATORS).filter(|node| *node != to);
            !horizon(&fixture, to, slot + 2) && others.any(|n| horizon(&fixture, n, slot + 2))
        });
        let route = fixture.client(sending_for(slot), &tx(nonce));
        assert_eq!(route, TxRoute::Forward(NodeId::dummy(first)));
        let again = fixture.client(sending_for(slot + 2), &tx(nonce));
        let TxRoute::Forward(to) = again else {
            panic!("still no lane: {again:?}");
        };
        let to = u64::from(to);
        assert_ne!(to, first, "the same target again");
        assert!(horizon(&fixture, to, slot + 2));
        // and that route is sticky in turn
        let sticky = fixture.client(sending_for(slot + 3), &tx(nonce));
        assert_eq!(sticky, TxRoute::Forward(NodeId::dummy(to)));

        // a node pooled for a horizon its lane outlives no longer
        let last = find(&fixture, 0, (true, true));
        let end = find_from(&fixture, last, 0, (true, false));
        assert_eq!(
            fixture.client(sending_for(end - 1), &tx(500)),
            TxRoute::Pool
        );
        let after = fixture.client(sending_for(end + 1), &tx(500));
        assert!(matches!(after, TxRoute::Forward(_)), "{after:?}");
    }

    // a backlogged tx is not copied to a second mempool while its target
    // still holds the new horizon and commits; a silent one is passed over
    #[test]
    fn a_resend_after_the_horizon_stays_with_a_live_holder() {
        let holds_all = |fixture: &Fixture, node: u64, slot: u64| {
            (slot..slot + 4).all(|s| fixture.holds(node, s))
        };
        let mut fixture = fixture(0, VALIDATORS);
        let (slot, nonce, first) = resend_case(&fixture, 4, |slot, to| {
            let mut others = (1..VALIDATORS).filter(|node| *node != to);
            holds_all(&fixture, to, slot)
                && others.any(|n| fixture.holds(n, slot + 2) && fixture.holds(n, slot + 3))
        });
        let target = TxRoute::Forward(NodeId::dummy(first));
        let mut silent = super::tests::fixture(0, VALIDATORS);
        for fixture in [&mut fixture, &mut silent] {
            assert_eq!(fixture.client(sending_for(slot), &tx(nonce)), target);
        }
        assert_eq!(fixture.client(sending_for(slot + 2), &tx(nonce)), target);

        finalize(&mut silent, slot, &[first]);
        let again = silent.client(sending_for(slot + 2), &tx(nonce));
        assert!(matches!(again, TxRoute::Forward(_)), "{again:?}");
        assert_ne!(again, target, "a silent target again");
    }

    // a live old target beats pooling locally on the first expiry
    #[test]
    fn a_kept_target_beats_pooling_where_this_node_now_holds() {
        let mut fixture = fixture(0, VALIDATORS);
        let horizon = |fixture: &Fixture, node: u64, slot: u64| {
            fixture.holds(node, slot) && fixture.holds(node, slot + 1)
        };
        let (slot, nonce, first) = (2..10_000)
            .filter(|s| !fixture.holds(0, *s) && !fixture.holds(0, s + 1))
            .filter(|s| horizon(&fixture, 0, s + 2))
            .find_map(|slot| {
                (0..64).find_map(|nonce| {
                    let to = first_target(slot, nonce)?;
                    horizon(&fixture, to, slot + 2).then_some((slot, nonce, to))
                })
            })
            .expect("the schedule has such a slot");
        let target = TxRoute::Forward(NodeId::dummy(first));
        assert_eq!(fixture.client(sending_for(slot), &tx(nonce)), target);
        assert_eq!(fixture.client(sending_for(slot + 2), &tx(nonce)), target);
        // a fresh tx for that horizon is pooled
        assert_eq!(
            fixture.client(sending_for(slot + 2), &tx(1_000)),
            TxRoute::Pool
        );
    }

    // a target that holds on and never goes silent (cut off from this node
    // only, or not yet finalized as missed) is kept for one expiry, not two
    fn the_old_target_is_kept_once(commits: bool) {
        let holds_all = |fixture: &Fixture, node: u64, slot: u64| {
            (slot..slot + 6).all(|s| fixture.holds(node, s))
        };
        let mut fixture = fixture(0, VALIDATORS);
        let (slot, nonce, first) = resend_case(&fixture, 6, |slot, to| {
            let mut others = (1..VALIDATORS).filter(|node| *node != to);
            holds_all(&fixture, to, slot)
                && others.any(|n| fixture.holds(n, slot + 4) && fixture.holds(n, slot + 5))
        });
        let target = TxRoute::Forward(NodeId::dummy(first));
        assert_eq!(fixture.client(sending_for(slot), &tx(nonce)), target);
        if commits {
            finalize(&mut fixture, slot, &[]);
        }
        assert_eq!(fixture.client(sending_for(slot + 2), &tx(nonce)), target);
        if commits {
            finalize(&mut fixture, slot + 2, &[]);
        }
        assert!(!fixture.ingress.silent(&NodeId::dummy(first)));
        let again = fixture.client(sending_for(slot + 4), &tx(nonce));
        let TxRoute::Forward(to) = again else {
            panic!("still no lane: {again:?}");
        };
        assert_ne!(to, NodeId::dummy(first), "the old target kept twice");
        assert!(fixture.holds(u64::from(to), slot + 4) && fixture.holds(u64::from(to), slot + 5));
        // and the new route is sticky within its horizon
        assert_eq!(fixture.client(sending_for(slot + 5), &tx(nonce)), again);
    }

    #[test]
    fn a_live_old_target_is_kept_at_most_once() {
        the_old_target_is_kept_once(false);
    }

    // its lanes keep committing, so it never goes silent here
    #[test]
    fn a_resend_to_a_target_cut_off_one_way_goes_elsewhere_by_the_second() {
        the_old_target_is_kept_once(true);
    }

    // every lane of `slot` committed but those of `missing`
    fn finalize(fixture: &mut Fixture, slot: u64, missing: &[u64]) {
        let set = fixture.epoch.proposers_at(Slot(slot)).unwrap();
        let committed: Vec<bool> = set
            .iter()
            .map(|(_, node)| !node.is_some_and(|node| missing.contains(&u64::from(node))))
            .collect();
        fixture
            .ingress
            .on_final(&fixture.epoch, Slot(slot), &committed);
    }

    // with every holder of the horizon silent, one of them still gets it
    #[test]
    fn a_silent_holder_is_picked_when_every_holder_is_silent() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (false, false));
        let holders: Vec<u64> = (1..VALIDATORS)
            .filter(|node| fixture.holds(*node, slot) && fixture.holds(*node, slot + 1))
            .collect();
        assert!(!holders.is_empty());
        finalize(&mut fixture, slot, &holders);
        for nonce in 0..16 {
            let route = fixture.client(sending_for(slot), &tx(nonce));
            let TxRoute::Forward(to) = route else {
                panic!("a node without a lane forwards: {route:?}");
            };
            assert!(holders.contains(&u64::from(to)), "{to:?}");
        }
    }

    // a sole holder of the horizon gets the tx even if it is to be avoided
    #[test]
    fn the_avoided_target_is_picked_when_it_alone_holds() {
        let (fixture, slot, sole) = (2..=VALIDATORS)
            .find_map(|validators| {
                let fixture = fixture(0, validators);
                (2..1_000)
                    .find_map(|slot| {
                        let horizon =
                            |node: u64| fixture.holds(node, slot) && fixture.holds(node, slot + 1);
                        let holders: Vec<u64> = (1..validators).filter(|n| horizon(*n)).collect();
                        match holders[..] {
                            [sole] if !horizon(0) => Some((slot, sole)),
                            _ => None,
                        }
                    })
                    .map(|(slot, sole)| (fixture, slot, sole))
            })
            .expect("a schedule with a sole holder");
        let sole = NodeId::dummy(sole);
        let horizon = (Slot(slot), Slot(slot + 1));
        let ingress = &fixture.ingress;
        let target = ingress.target(&fixture.epoch, horizon, &tx(1).hash(), Some(sole));
        assert_eq!(target, Some(sole));
    }

    // a paused or crashed holder is passed over until it commits again
    #[test]
    fn a_holder_whose_lane_went_uncommitted_is_passed_over() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (false, false));
        let (nonce, target) = (0..64)
            .find_map(
                |nonce| match fixture.client(sending_for(slot), &tx(nonce)) {
                    TxRoute::Forward(to) => Some((nonce, u64::from(to))),
                    _ => None,
                },
            )
            .expect("a node without a lane forwards");
        let held = (0..slot)
            .rev()
            .find(|s| fixture.holds(target, *s))
            .expect("the target held a lane before");
        // routed by a fresh ingress, which knows these lanes only
        let route = |fixture: &Fixture| {
            let mut fresh = super::tests::fixture(0, VALIDATORS);
            fresh.ingress.lanes = fixture.ingress.lanes.clone();
            fresh.client(sending_for(slot), &tx(nonce))
        };

        finalize(&mut fixture, held, &[target]);
        let TxRoute::Forward(other) = route(&fixture) else {
            panic!("still forwarded");
        };
        assert_ne!(u64::from(other), target);
        assert!(fixture.holds(u64::from(other), slot));
        // a later committed lane clears it, and an older miss does not undo that
        finalize(&mut fixture, slot, &[]);
        let back = TxRoute::Forward(NodeId::dummy(target));
        assert_eq!(route(&fixture), back);
        finalize(&mut fixture, held, &[target]);
        assert_eq!(route(&fixture), back);
    }

    #[test]
    fn a_committed_tx_is_dropped() {
        let mut fixture = fixture(0, VALIDATORS);
        let slot = find(&fixture, 0, (false, false));
        assert!(matches!(
            fixture.client(sending_for(slot), &tx(1)),
            TxRoute::Forward(_)
        ));
        commit(&mut fixture, slot, &[1, 2, 3]);
        for nonce in [1, 2, 3] {
            assert_eq!(fixture.client(sending_for(slot), &tx(nonce)), TxRoute::Drop);
            assert!(!fixture.forwarded(sending_for(slot), 3, &tx(nonce)));
        }
    }

    // junk client txs cannot evict a commit; age does
    #[test]
    fn commits_outlive_a_flood_and_expire_by_slot_age() {
        let mut fixture = fixture(0, VALIDATORS);
        fixture.ingress.config.memory = 64;
        fixture.ingress.config.committed_retention_slots = 100;
        let slot = find(&fixture, 0, (false, false));
        commit(&mut fixture, 10, &[1]);
        for nonce in 1_000..2_000 {
            fixture.client(sending_for(slot), &tx(nonce));
        }
        assert_eq!(fixture.ingress.routes.len(), 64);
        assert_eq!(fixture.ingress.expiry.len(), 64);
        assert_eq!(fixture.client(sending_for(slot), &tx(1)), TxRoute::Drop);

        // a re-commit restarts the age; out-of-order finals are kept
        commit(&mut fixture, 100, &[2]);
        commit(&mut fixture, 105, &[1]);
        commit(&mut fixture, 50, &[3]);
        commit(&mut fixture, 110, &[]);
        for nonce in [1, 2, 3] {
            assert_eq!(fixture.client(sending_for(slot), &tx(nonce)), TxRoute::Drop);
        }
        commit(&mut fixture, 151, &[]);
        assert_ne!(fixture.client(sending_for(slot), &tx(3)), TxRoute::Drop);
        assert_eq!(fixture.client(sending_for(slot), &tx(2)), TxRoute::Drop);
        commit(&mut fixture, 206, &[]);
        assert_ne!(fixture.client(sending_for(slot), &tx(2)), TxRoute::Drop);
        assert_ne!(fixture.client(sending_for(slot), &tx(1)), TxRoute::Drop);
        assert_eq!(fixture.ingress.committed.len(), 0);
    }

    #[test]
    fn before_any_slot_opens_a_tx_is_pooled() {
        let mut fixture = unopened(0, VALIDATORS);
        assert_eq!(fixture.client(sending_for(40), &tx(1)), TxRoute::Pool);
        assert!(fixture.forwarded(sending_for(40), 3, &tx(2)));
        assert!(fixture.ingress.routes.is_empty());
    }

    // with no other proposer to hand it to, a vacant lone node keeps it
    #[test]
    fn a_lone_node_pools_through_its_vacancy() {
        let mut fixture = fixture(0, 1);
        let vacant = find(&fixture, 0, (false, false));
        assert_eq!(fixture.client(sending_for(vacant), &tx(1)), TxRoute::Pool);
    }

    // past `memory` the route closest to expiry goes; a re-route renews one
    #[test]
    fn the_routing_memory_is_bounded() {
        let mut fixture = fixture(0, VALIDATORS);
        fixture.ingress.config.memory = 2;
        let slot = find(&fixture, 0, (false, false));
        fixture.client(sending_for(slot), &tx(1));
        fixture.client(sending_for(slot), &tx(2));
        let later = find_from(&fixture, slot + 2, 0, (false, false));
        fixture.client(sending_for(later), &tx(1));
        fixture.client(sending_for(later), &tx(3));
        let routes = &fixture.ingress.routes;
        assert_eq!(routes.len(), 2);
        assert!(routes.contains_key(&tx(1).hash()) && !routes.contains_key(&tx(2).hash()));
        assert_eq!(fixture.ingress.expiry.len(), 2);

        // a window opened far ahead prunes nothing
        fixture
            .ingress
            .on_slot_open(Slot(later + 100), deadline(later + 100));
        assert_eq!(fixture.ingress.routes.len(), 2);

        // a route is pruned once the seal is a grace past its horizon
        fixture.client(sending_for(later + 4 + ROUTE_GRACE_SLOTS), &tx(4));
        let routes = &fixture.ingress.routes;
        assert_eq!(routes.len(), 1);
        assert!(routes.contains_key(&tx(4).hash()));
        assert_eq!(fixture.ingress.expiry.len(), 1);
    }
}
