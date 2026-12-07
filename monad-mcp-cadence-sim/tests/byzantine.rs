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

//! Swarms with f Byzantine validators: the honest nodes agree on every slot
//! they finalize, and keep finalizing.

use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::Duration,
};

use cadence::{
    CadenceMessage, CadenceWireMsg,
    conductor::{GateConductor, GateConfig},
    message::RangeMessage,
    runtime::RangeStats,
    slot::{
        chorus::{BatchVoteMsg, Chorus, ChorusConfig, ChorusMessage, Entry, SlotFinalization},
        range::{RangeCommitMsg, RangeVoteMsg},
    },
    types::{IsVote, ProposalId, SlotRange},
};
use monad_mcp_cadence::stub as cadence;
use monad_mcp_cadence_sim::{
    Behaviour, CadenceSwarm, CadenceSwarmBuilder, Equivocate, MockDa, Outbox,
    PositiveForEverything, Silent, SimMessage, header_auth, mock_pid,
};
use monad_mcp_common::{
    FinalizationPath, Lane, Lanes, Slot, SlotDeadline, Timestamp, TimestampDelta,
    spec::{KeyPair as _, Signature as _},
    stub::{KeyPair, NodeCredential, NodeId, PubKey, ValidatorData},
};
use monad_mcp_epoch::stub::{
    EpochHandle,
    election::{ProposerScheduleConfig, RotatingProposerSchedule, RoundRobinLeaderSchedule},
};
use monad_mcp_proposing::stub::{FixedLeadConfig, FixedLeadPlanner};
use monad_sim::Time;
use monad_sim_swarm::{Link, Network};

const LAG_THRESHOLD: NonZeroU64 = NonZeroU64::new(10).unwrap();
// B: the least with OPEN_LEAD + 11Δ ≤ B·τ
const CONCURRENCY: NonZeroU64 = NonZeroU64::new(12).unwrap();
const OPEN_LEAD: TimestampDelta = TimestampDelta::from_millis(100);
const SLOT_INTERVAL: TimestampDelta = TimestampDelta::from_millis(100);
const GENESIS_DEADLINE: SlotDeadline = SlotDeadline::from_millis(100);
const LATENCY: TimestampDelta = TimestampDelta::from_millis(50);
const DELTA: TimestampDelta = TimestampDelta::from_millis(100);
const LEAD: TimestampDelta = TimestampDelta::from_millis(60);
const MIN_LEAD: TimestampDelta = TimestampDelta::from_millis(30);
// 40 slots
const END: Timestamp = Timestamp::from_millis(4_100);
// the lane a PositiveForEverything node votes positive on
const ATTACKED: Lane = Lane::new_unchecked(1);

type Conductor = GateConductor;
type Wire = SimMessage<CadenceWireMsg<Chorus, Conductor>>;

// what a node finalized at a slot: the path and the pid of each lane
type Finalized = (FinalizationPath, Lanes<Option<ProposalId>>);
type FinalizedLog = Arc<Mutex<BTreeMap<(NodeId, Slot), Finalized>>>;

fn conductor(epoch_handle: &EpochHandle) -> Conductor {
    let config = GateConfig::new(
        GENESIS_DEADLINE,
        SLOT_INTERVAL,
        OPEN_LEAD,
        CONCURRENCY,
        LAG_THRESHOLD,
    )
    .unwrap();
    Conductor::genesis(config, epoch_handle.clone())
}

fn deadline_of(slot: Slot) -> Timestamp {
    GENESIS_DEADLINE
        .checked_add_deltas(SLOT_INTERVAL, slot.0)
        .unwrap()
}

// two lanes, round robin over the validators
fn epoch_handle(nodes: u64) -> EpochHandle {
    let config = ProposerScheduleConfig {
        concurrent_proposers: 2,
        observation_cutoff: 0,
        rotation_slack: 1,
        slots_per_epoch: 1_000,
    };
    let validators = ValidatorData::dummy(nodes);
    let algorithm = RoundRobinLeaderSchedule::new(&config);
    let election = RotatingProposerSchedule::new(config, algorithm, &validators).unwrap();
    EpochHandle::new(validators, election)
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Silent,
    Equivocate,
    PositiveForEverything,
    RangeSpam,
}

struct Run {
    swarm: CadenceSwarm<Chorus, Conductor>,
    finalized: FinalizedLog,
    honest: Vec<NodeId>,
}

// `nodes` proposer nodes, the last f of them Byzantine of `kind`
fn build(nodes: u64, kind: Kind, network: Network<NodeId, Wire>) -> Run {
    let f = (nodes - 1) / 3;
    let epoch_handle = epoch_handle(nodes);
    let finalized: FinalizedLog = Arc::default();

    let mut builder = CadenceSwarmBuilder::<Chorus, _>::new();
    builder.set_network(network);
    for i in 0..nodes {
        let id = NodeId::dummy(i);
        let header_auth = header_auth();
        let da = MockDa::new(id, epoch_handle.clone(), header_auth.clone());
        let credential = NodeCredential::dummy(i);
        let slot_config = ChorusConfig {
            delta: DELTA,
            credential: credential.clone(),
            header_auth,
        };
        let planner = FixedLeadPlanner::new(
            id,
            epoch_handle.clone(),
            FixedLeadConfig {
                lead: LEAD,
                min_lead: MIN_LEAD,
                observation_cutoff: 0,
            },
        );
        let log = finalized.clone();
        let observer = move |_now: Timestamp, slot: Slot, data: &SlotFinalization| {
            let entry = (data.path(), data.pids());
            let previous = log.lock().unwrap().insert((id, slot), entry);
            assert!(previous.is_none(), "slot finalized twice");
        };
        builder.add_proposer_node(
            id,
            conductor(&epoch_handle),
            slot_config,
            epoch_handle.clone(),
            planner,
            da,
            observer,
        );

        if i < nodes - f {
            continue;
        }
        match kind {
            Kind::Silent => builder.set_behaviour(id, Silent::always()),
            Kind::Equivocate => {
                builder.set_behaviour(id, Equivocate::new(&credential, epoch_handle.clone()))
            }
            Kind::PositiveForEverything => {
                let lane = ATTACKED;
                let behaviour = PositiveForEverything::new(
                    &credential,
                    epoch_handle.clone(),
                    lane,
                    deadline_of,
                );
                builder.set_behaviour(id, behaviour);
            }
            Kind::RangeSpam => {
                let key = credential.vote_key.clone();
                builder.set_behaviour(
                    id,
                    RangeSpam {
                        key,
                        next: Timestamp::GENESIS,
                    },
                );
            }
        }
    }

    Run {
        swarm: builder.build(),
        finalized,
        honest: (0..nodes - f).map(NodeId::dummy).collect(),
    }
}

impl Run {
    // every slot an honest node finalized, with what it finalized; panics
    // if two honest nodes disagree
    fn agreed(&self) -> BTreeMap<Slot, Finalized> {
        let finalized = self.finalized.lock().unwrap();
        let mut agreed: BTreeMap<Slot, Finalized> = BTreeMap::new();
        for ((node, slot), entry) in finalized.iter() {
            if !self.honest.contains(node) {
                continue;
            }
            let first = agreed.entry(*slot).or_insert_with(|| entry.clone());
            assert_eq!(&first.1, &entry.1, "{node:?} disagrees at {slot:?}");
        }
        agreed
    }

    fn range_stats(&self, node: NodeId) -> RangeStats {
        let swarm = self.swarm.swarm();
        swarm.with_node(&node, |node| node.runtime().range_stats())
    }

    fn finalized_by(&self, node: NodeId) -> Vec<Slot> {
        let finalized = self.finalized.lock().unwrap();
        let slots = finalized.keys().filter(|(id, _)| *id == node);
        slots.map(|(_, slot)| *slot).collect()
    }
}

fn reliable() -> Network<NodeId, Wire> {
    Network::reliable(LATENCY.as_duration())
}

// the batch votes on the wire from the observed node: (to, slot, entries)
type VoteLog = Arc<Mutex<Vec<(NodeId, Slot, Vec<Entry>)>>>;

// Records the batch votes of `from` to its peers, checking each signature
// against its key, and drops what `drop` says.
fn observed(
    from: NodeId,
    drop: impl Fn(&Link<NodeId>, &Wire) -> bool + Send + Sync + 'static,
) -> (Network<NodeId, Wire>, VoteLog) {
    let votes: VoteLog = Arc::default();
    let log = votes.clone();
    let pubkey = from.keypair().pubkey();
    let network = reliable().drop_if(move |link, message: &Wire| {
        if let SimMessage::Cadence(CadenceMessage::Slot(ChorusMessage::BatchVote(vote))) = message
            && link.from == from
            && link.to != from
        {
            let entries = verified(vote, &pubkey);
            log.lock().unwrap().push((link.to, vote.slot(), entries));
        }
        drop(link, message)
    });
    (network, votes)
}

fn verified(vote: &BatchVoteMsg, pubkey: &PubKey) -> Vec<Entry> {
    let votes = vote.clone().split();
    let entries = votes.into_iter().map(|vote| {
        let data = vote.vote.signing_bytes(&vote.scope);
        assert!(vote.signature.verify(&data, pubkey), "an invalid signature");
        vote.vote
    });
    entries.collect()
}

// drops every proposal announcement to `blind`
fn blind(blind: NodeId) -> impl Fn(&Link<NodeId>, &Wire) -> bool + Send + Sync + 'static {
    move |link, message| matches!(message, SimMessage::Da(_)) && link.to == blind
}

// The honest nodes agree on every slot, and each finalizes at least
// `min_slots` of them. Run on a reliable network, and on one where honest
// node 1 hears no proposal, so its ⊥ votes leave the outcome of a lane to
// the Byzantine votes. Returns the votes of the last node on each.
fn safety_and_progress(nodes: u64, kind: Kind, min_slots: usize) -> Vec<VoteLog> {
    let byzantine = NodeId::dummy(nodes - 1);
    let networks = [
        observed(byzantine, |_, _| false),
        observed(byzantine, blind(NodeId::dummy(1))),
    ];
    let mut logs = Vec::new();
    for (network, votes) in networks {
        let mut run = build(nodes, kind, network);
        run.swarm.run_until(END);
        let agreed = run.agreed();
        assert!(
            agreed.len() >= min_slots,
            "{nodes} {kind:?}: {}",
            agreed.len()
        );
        for node in &run.honest {
            let finalized = run.finalized_by(*node).len();
            assert!(finalized >= min_slots, "{nodes} {kind:?}: {node:?} stalls");
        }
        logs.push(votes);
    }
    logs
}

fn vote_count(votes: &VoteLog) -> usize {
    votes.lock().unwrap().len()
}

// the slots whose votes differ between peers
fn conflicting(votes: &VoteLog) -> usize {
    let votes = votes.lock().unwrap();
    let mut by_slot: BTreeMap<Slot, Vec<&Vec<Entry>>> = BTreeMap::new();
    for (_, slot, entries) in votes.iter() {
        by_slot.entry(*slot).or_default().push(entries);
    }
    let split = by_slot
        .values()
        .filter(|entries| entries.windows(2).any(|w| w[0] != w[1]));
    split.count()
}

#[test]
fn silent_nodes_keep_safety_and_progress() {
    for nodes in [4, 7] {
        for votes in safety_and_progress(nodes, Kind::Silent, 30) {
            assert_eq!(vote_count(&votes), 0);
        }
    }
}

#[test]
fn equivocating_nodes_keep_safety_and_progress() {
    for nodes in [4, 7] {
        for votes in safety_and_progress(nodes, Kind::Equivocate, 30) {
            // a slot with a proposer splits the peers
            assert!(conflicting(&votes) >= 38);
        }
    }
}

#[test]
fn positive_for_everything_keeps_safety_and_progress() {
    for nodes in [4, 7] {
        for votes in safety_and_progress(nodes, Kind::PositiveForEverything, 30) {
            assert!(vote_count(&votes) >= 40 * (nodes as usize - 1));
            assert_eq!(conflicting(&votes), 0);
        }
    }
}

fn fallbacks(run: &Run) -> usize {
    let agreed = run.agreed();
    let fallback = agreed
        .values()
        .filter(|(path, _)| *path == FinalizationPath::Fallback);
    fallback.count()
}

/// With an honest node that hears no proposal, the positive votes of the
/// Byzantine node on the attacked lane split the honest nodes' views of the
/// lane, and slots take the fallback path; the honest nodes still agree. An
/// equivocator, whose positive votes go to too few peers, does not.
#[test]
fn positive_for_everything_forces_fallbacks() {
    let byzantine = NodeId::dummy(3);
    let (network, _) = observed(byzantine, blind(NodeId::dummy(1)));
    let mut run = build(4, Kind::PositiveForEverything, network);
    run.swarm.run_until(END);
    assert!(fallbacks(&run) > 0);

    let (network, _) = observed(byzantine, blind(NodeId::dummy(1)));
    let mut run = build(4, Kind::Equivocate, network);
    run.swarm.run_until(END);
    assert_eq!(fallbacks(&run), 0);
}

/// A Byzantine node that hears nothing opens no slot past its first window
/// and finalizes nothing, yet votes positive on the attacked lane at the
/// deadline of every slot, for the pid of the lane's proposer, and announces
/// the header where it is that proposer.
#[test]
fn positive_for_everything_votes_for_slots_it_never_opened() {
    let byzantine = NodeId::dummy(3);
    let announced: Arc<Mutex<Vec<Slot>>> = Arc::default();
    let record = announced.clone();
    let (network, votes) = observed(byzantine, move |link, message| {
        if let SimMessage::Da(announcement) = message
            && link.from == byzantine
            && link.to == NodeId::dummy(0)
        {
            record.lock().unwrap().push(announcement.slot());
        }
        link.to == byzantine
    });
    let mut run = build(4, Kind::PositiveForEverything, network);
    run.swarm.run_until(END);

    assert!(run.finalized_by(byzantine).is_empty());
    assert!(run.agreed().len() >= 38);

    let epoch_handle = epoch_handle(4);
    let lane = ATTACKED;
    let votes = votes.lock().unwrap();
    let mut own_lane = Vec::new();
    for slot in (0..40).map(Slot) {
        let proposers = epoch_handle.proposers_at(slot).unwrap();
        // a vacant lane gets ⊥
        let mut expected = vec![Entry::Negative; proposers.num_lanes()];
        if let Some(proposer) = proposers.proposer(lane) {
            expected[usize::from(lane)] = Entry::Positive(mock_pid(proposer, slot, lane));
            if proposer == byzantine {
                own_lane.push(slot);
            }
        }
        for peer in (0..3).map(NodeId::dummy) {
            let sent = votes
                .iter()
                .filter(|(to, at, _)| *to == peer && *at == slot);
            let sent: Vec<_> = sent.map(|(_, _, entries)| entries).collect();
            assert_eq!(sent, [&expected], "{slot:?} to {peer:?}");
        }
    }
    // its own proposals on the lane, past the first B slots too, have a header
    assert!(own_lane.iter().any(|slot| slot.0 >= CONCURRENCY.get()));
    let announced = announced.lock().unwrap();
    for slot in &own_lane {
        assert!(announced.contains(slot), "no header for {slot:?}");
    }
}

// slots of the epoch, the largest range a receiver accepts
const EPOCH: u64 = 1_000;
// when a RangeSpam node adds the huge ranges
const HUGE_FROM: Timestamp = Timestamp::from_millis(2_000);

/// Every slot interval, signs and broadcasts a range vote and a range commit
/// for each of the next 100 slots, more disjoint ranges than a receiver
/// keeps; from `HUGE_FROM` on also over the whole epoch and past it. Its
/// runtime's own messages go out unchanged.
struct RangeSpam {
    key: Arc<KeyPair>,
    next: Timestamp,
}

impl Behaviour<CadenceWireMsg<Chorus, Conductor>> for RangeSpam {
    fn next_wake(&self) -> Option<Timestamp> {
        Some(self.next)
    }

    fn on_wake(&mut self, now: Timestamp, out: &mut Outbox<CadenceWireMsg<Chorus, Conductor>>) {
        let range = |start, end| SlotRange::new(Slot(start), Slot(end)).unwrap();
        let first = now.as_nanos() / SLOT_INTERVAL.as_duration().as_nanos();
        let first = u64::try_from(first).unwrap();
        // the small ones first: once a huge one is kept, they are contained
        let mut ranges: Vec<_> = (first..first + 100)
            .map(|slot| range(slot, slot + 1))
            .collect();
        if now >= HUGE_FROM {
            ranges.extend([range(0, EPOCH), range(0, u64::MAX)]);
        }
        for range in ranges {
            let vote = RangeVoteMsg::new_signed(range, &self.key);
            let commit = RangeCommitMsg::new_signed(range, &self.key);
            for message in [RangeMessage::Vote(vote), RangeMessage::Commit(commit)] {
                out.broadcast(SimMessage::Cadence(CadenceMessage::Range(message)));
            }
        }
        self.next = now.checked_add_delta(SLOT_INTERVAL).unwrap();
    }
}

// what a receiver keeps at most: K ranges per validator and kind, K
// certificates per kind
fn store_bound(nodes: u64) -> usize {
    2 * 4 * nodes as usize + 2 * 4
}

/// Hundreds of small ranges and ranges over the whole epoch from the
/// Byzantine nodes leave the store of each honest node within its bound,
/// and the honest nodes agree and keep finalizing.
#[test]
fn range_spam_keeps_the_store_bounded() {
    for nodes in [4, 7] {
        safety_and_progress(nodes, Kind::RangeSpam, 30);
        let mut run = build(nodes, Kind::RangeSpam, reliable());
        run.swarm.run_until(END);
        run.agreed();
        for node in run.honest.clone() {
            let stats = run.range_stats(node);
            // each Byzantine node fills its K ranges of each kind
            let f = (nodes as usize - 1) / 3;
            assert!(stats.max_store >= 2 * 4 * f, "{node:?}: {stats:?}");
            assert!(stats.max_store <= store_bound(nodes), "{node:?}: {stats:?}");
        }
    }
}

/// A stall where the honest nodes hear only the Byzantine node, which
/// sends a positive batch vote at the deadline of every slot: the honest
/// nodes decline the slots past their window, and each of those votes
/// would materialize one. Only those within the horizon are, so the live
/// instances stay within B + horizon; after the stall the honest nodes
/// agree and finalize again.
#[test]
fn a_materialization_flood_stays_within_the_horizon() {
    let nodes = 4;
    let stall = Time(0) + Duration::from_secs(1)..Time(0) + Duration::from_secs(4);
    let end = Timestamp::from_millis(7_000);
    let honest = (0..nodes - 1).map(|i| [NodeId::dummy(i)]);
    let network = reliable().partition(stall, honest);
    let mut run = build(nodes, Kind::PositiveForEverything, network);
    run.swarm.run_until(end);

    let horizon = (CONCURRENCY.get() + LAG_THRESHOLD.get()) as usize;
    let agreed = run.agreed();
    for node in run.honest.clone() {
        let stats = run.range_stats(node);
        assert!(stats.materialized > 0, "{node:?}: {stats:?}");
        let bound = CONCURRENCY.get() as usize + horizon;
        assert!(stats.max_instances <= bound, "{node:?}: {stats:?}");
        let last = run.finalized_by(node).into_iter().max();
        // slots past the stall, 40 to 70, finalize
        assert!(last.is_some_and(|slot| slot.0 >= 60), "{node:?}: {last:?}");
    }
    assert!(agreed.keys().filter(|slot| slot.0 >= 40).count() >= 20);
}
