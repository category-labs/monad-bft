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

//! Typed wire rules: late votes on the sim, in-process and UDP, and a vacuity control.

use std::sync::{Arc, Mutex};

use alloy_rlp::Decodable as _;
use monad_pq_api::{Entry, Lane, Metablock, ProposalId};
use monad_pq_harness::{
    prelude::*,
    sim::{LATENCY, time_at},
};

const SEED: u64 = 0x5717;
const WINDOW: std::ops::Range<Slot> = Slot(20)..Slot(40);

fn base() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(60)
        .scheme(Scheme::D33LeanSig)
}

const SETTLE_BEFORE_THE_SPLIT: Duration = Duration::from_millis(500);
const LATE_BY: Duration = Duration::from_millis(200);

pub(crate) const FORGED_CAP: Slot = Slot(100_000);

pub(crate) fn delta() -> Duration {
    TimingPreset::Sim.delta()
}

pub(crate) fn ids(nodes: impl IntoIterator<Item = u64>) -> Vec<NodeId> {
    nodes.into_iter().map(NodeId::dummy).collect()
}

pub(crate) fn epoch(validators: u64, seed: u64, scheme: Scheme) -> EpochHandle {
    ConfigGen::sim(validators, seed)
        .scheme(scheme)
        .node(0)
        .node
        .epoch_manager()
        .expect("schedules")
        .genesis()
}

pub(crate) fn lane_of(epoch: &EpochHandle, slot: Slot, node: u64) -> Option<Lane> {
    epoch.proposers_at(slot).ok()?.lane_of(&NodeId::dummy(node))
}

pub(crate) fn epoch_of(config: &Config) -> EpochHandle {
    config.node.epoch_manager().expect("schedules").genesis()
}

pub(crate) fn with_node<T>(
    swarm: &Swarm<SimNode>,
    node: u64,
    read: impl FnOnce(&SimNode) -> T,
) -> T {
    swarm.with_node(&NodeId::dummy(node), read)
}

pub(crate) fn offset_of(now: Timestamp) -> Offset {
    Offset::from_nanos(i128::try_from(now.as_nanos()).expect("fits"))
}

pub(crate) fn plus_ms(at: Offset, ms: i128) -> Offset {
    Offset::from_nanos(at.as_nanos() + ms * 1_000_000)
}

pub(crate) fn ms_after(at: Offset, from: Offset) -> i128 {
    (at.as_nanos() - from.as_nanos()) / 1_000_000
}

pub(crate) fn wait_until(now: Time, arrival: Offset) -> Option<Duration> {
    let latency = i128::try_from(LATENCY.as_nanos()).expect("fits");
    let wait = u64::try_from(time_at(arrival).0 - latency - now.0).ok()?;
    (wait > 0).then(|| Duration::from_nanos(wait))
}

pub(crate) fn lag_ms(slot: Slot, at: Offset) -> i128 {
    (at.as_nanos() - Offset::deadline(slot.0).as_nanos()) / 1_000_000
}

pub(crate) fn median_lag_ms(run: &RunView<'_>, node: u64, slots: std::ops::Range<u64>) -> i128 {
    let mut lags: Vec<i128> = run
        .commits(node)
        .filter(|(slot, _)| slots.contains(&slot.0))
        .map(|(slot, at)| lag_ms(slot, at))
        .collect();
    lags.sort_unstable();
    assert!(
        lags.len() >= 5,
        "node {node} committed {lags:?} in {slots:?}"
    );
    lags[lags.len() / 2]
}

pub(crate) fn path_mix(run: &RunView<'_>, node: u64, slots: std::ops::Range<u64>) -> PathMix {
    PathMix::of(
        run.commit_paths(node)
            .filter(|(slot, _)| slots.contains(&slot.0))
            .map(|(_, path)| path),
    )
}

pub(crate) fn all_fast(run: &RunView<'_>, node: u64, slots: std::ops::Range<u64>) -> bool {
    let mix = path_mix(run, node, slots.clone());
    mix.fast == mix.total() && mix.fast as usize == slots.count()
}

pub(crate) fn bottom(epoch: &EpochHandle, slot: Slot) -> Metablock {
    epoch
        .proposers_at(slot)
        .expect("in the epoch")
        .occupancy()
        .map(|_| Entry::Excluded)
}

pub(crate) fn pid_of(bytes: [u8; 32]) -> ProposalId {
    let mut rlp = vec![0xa0];
    rlp.extend(bytes);
    ProposalId::decode(&mut &rlp[..]).expect("a pid")
}

pub(crate) fn fabricated(byte: u8) -> ProposalId {
    pid_of([byte; 32])
}

pub(crate) fn finalized(slot: Slot, metablock: Metablock) -> WireMessage {
    cadence_message(CadenceWireMsg::Finalized { slot, metablock })
}

pub(crate) fn injection(at: Offset, to: u64, claimed: u64, message: &WireMessage) -> Injection {
    Injection {
        at,
        to,
        claimed,
        message: message.clone(),
    }
}

pub(crate) fn coda_start(node: &SimNode, slot: Slot) -> Option<Offset> {
    let sent = node.own_votes().get(&(slot, "coda-vote1", 1))?;
    sent.values()
        .flat_map(|incarnations| incarnations.values())
        .min()
        .copied()
}

pub(crate) fn split(validators: u64, slots: u64) -> Scenario {
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(slots)
        .scheme(Scheme::D33LeanSig)
}

pub(crate) fn commits_within(run: &RunView<'_>, node: u64, from: Offset, to: Offset) -> usize {
    run.commits(node)
        .filter(|(_, at)| (from..to).contains(at))
        .count()
}

pub(crate) fn split_offsets(split: (u64, u64)) -> (Offset, Offset) {
    (
        Offset::deadline(split.0) + SETTLE_BEFORE_THE_SPLIT,
        Offset::deadline(split.1),
    )
}

pub(crate) fn nothing_commits_in_the_window(run: &RunView<'_>, split: (u64, u64), slots: u64) {
    let (settled, healed) = split_offsets(split);
    for node in 0..run.nodes() {
        assert_eq!(commits_within(run, node, settled, healed), 0, "node {node}");
        let after = commits_within(run, node, healed, Offset::end_of(slots));
        assert!(after > 0, "node {node} did not resume");
    }
}

pub(crate) fn sent_cadence(node: &SimNode, kind: &str, slot: Slot) -> Vec<CadenceWireMsg> {
    node.sent_votes()
        .into_iter()
        .filter(|vote| vote.key.0 == slot && vote.key.1 == kind)
        .map(|vote| vote.message)
        .collect()
}

pub(crate) fn untouched(name: String, slots: u64, slot: Slot, scenario: Scenario) -> Scenario {
    scenario.sim_check(move |swarm, _| {
        let summary = summarize(&name, swarm);
        let blocks = assert_blocks_agree(swarm, Slot(slots));
        assert_committed_on(swarm, Slot(slots), CommitPath::Fast);
        let included = blocks[&slot].entries.iter().filter(|e| e.is_included());
        assert!(included.count() > 0, "{slot:?} is empty\n{summary}");
        for id in swarm.node_ids() {
            let cap = swarm.with_node(&id, |node| node.agreed_cap());
            assert!(
                cap >= Slot(slots / 2),
                "{id:?} agreed cap {cap:?}\n{summary}"
            );
            assert!(cap < FORGED_CAP, "{id:?} agreed cap {cap:?}\n{summary}");
        }
    })
}

pub(crate) type Heard = Arc<Mutex<Vec<(u64, NodeId, Offset, CadenceWireMsg)>>>;

pub(crate) fn hear(scenario: Scenario, receivers: &[u64], heard: &Heard) -> Scenario {
    receivers.iter().fold(scenario, |scenario, &receiver| {
        let heard = Arc::clone(heard);
        scenario.sim_observe(receiver, move |now, effect| {
            if let Some((sender, message)) = inbound_cadence(effect) {
                let mut heard = heard.lock().expect("not poisoned");
                heard.push((receiver, sender, offset_of(now), message.clone()));
            }
        })
    })
}

pub(crate) fn heard_from(
    heard: &Heard,
    receiver: u64,
    sender: u64,
    kind: &str,
    slot: Slot,
) -> Vec<(Offset, CadenceWireMsg)> {
    let heard = heard.lock().expect("not poisoned");
    heard
        .iter()
        .filter(|(to, from, _, message)| {
            *to == receiver
                && *from == NodeId::dummy(sender)
                && cadence_slot(message) == slot
                && wire_kind(&cadence_message(message.clone())) == kind
        })
        .map(|(_, _, at, message)| (*at, message.clone()))
        .collect()
}

fn late_votes() -> Scenario {
    base()
        .late_votes(WINDOW, 2, LATE_BY)
        .late_votes(WINDOW, 3, LATE_BY)
}

fn about_the_delay() -> Scenario {
    late_votes().check(|run, _| {
        let by = i128::try_from(LATE_BY.as_millis()).expect("in range");
        for node in 0..run.nodes() {
            let before = median_lag_ms(run, node, 5..15);
            let during = median_lag_ms(run, node, 25..40);
            let after = median_lag_ms(run, node, 50..60);
            let added = during - before;
            assert!(
                (by * 3 / 4..=by * 3 / 2).contains(&added),
                "node {node}: {before} ms before, {during} ms during"
            );
            assert!(
                after - before < by / 4,
                "node {node}: {before} ms before, {after} ms after"
            );
        }
    })
}

const ABOUT: Slot = Slot(30);
const DROPPED_TO: [u64; 2] = [0, 2];

fn drop_votes_about_one_slot() -> Scenario {
    let matcher = Match::any()
        .from([1])
        .to(DROPPED_TO)
        .kinds(["vote"])
        .about(ABOUT..Slot(ABOUT.0 + 1));
    base().rule(Rule {
        name: format!("drop node 1's votes about {ABOUT:?} to nodes 0, 2"),
        window: Slot(ABOUT.0 - 5)..Slot(ABOUT.0 + 5),
        matcher,
        action: Action::Drop,
    })
}

scenario! {
    fn late_votes_from_two_nodes_delay_commits_by_the_delay() {
        late_votes()
            .check(|run, _| {
                let by = i128::try_from(LATE_BY.as_millis()).expect("in range");
                for node in 0..run.nodes() {
                    let lags: Vec<(Slot, i128)> = run
                        .commits(node)
                        .map(|(slot, at)| (slot, lag_ms(slot, at)))
                        .collect();
                    let before = lags.iter().find(|(slot, _)| *slot == Slot(10));
                    let (_, on_time) = *before.expect("slot 10 committed");
                    let late = lags.iter().filter(|(_, lag)| *lag == on_time + by).count();
                    assert!(late >= 15, "node {node}: {lags:?}");
                    let after: Vec<i128> = lags
                        .iter()
                        .filter(|(slot, _)| (50..60).contains(&slot.0))
                        .map(|(_, lag)| *lag)
                        .collect();
                    assert_eq!(after, [on_time; 10], "node {node}");
                }
            })
    }

    #[should_panic(
        expected = "vacuous: .drop_kind(Slot(20)..Slot(40), [1], [0, 2, 3], {\"tx\"}) dropped nothing"
    )]
    fn a_drop_kind_that_never_flows_is_vacuous() {
        base().drop_kind(WINDOW, [1], [0, 2, 3], ["tx"])
    }

    fn a_slot_matcher_drops_only_the_votes_about_its_slot() {
        drop_votes_about_one_slot().sim_check(|swarm, _| {
            swarm.with_node(&NodeId::dummy(1), |node| {
                let votes_about = |slot| {
                    let sends = node.sends().iter();
                    sends.filter(move |sent| {
                        sent.kind == "vote" && message_slot(&sent.message) == Some(slot)
                    })
                };
                let dropped_about = |slot| {
                    let dropped = votes_about(slot).flat_map(|sent| sent.dropped.iter());
                    dropped.map(|to| u64::from(*to)).collect::<Vec<u64>>()
                };
                let dropped = dropped_about(ABOUT);
                assert!(!dropped.is_empty());
                assert!(dropped.iter().all(|to| DROPPED_TO.contains(to)), "{dropped:?}");
                let reached = |sent: &Sent| {
                    sent.to.iter().any(|(to, _)| DROPPED_TO.contains(&u64::from(*to)))
                };
                assert!(!votes_about(ABOUT).any(reached));
                assert_eq!(node.acted_by_rule(), [dropped.len() as u64]);
                for slot in [Slot(ABOUT.0 - 1), Slot(ABOUT.0 + 1)] {
                    assert!(votes_about(slot).count() > 0, "no vote about {slot:?}");
                    assert!(dropped_about(slot).is_empty(), "a vote about {slot:?} was dropped");
                }
            })
        })
    }

    fn a_slot_matcher_drops_the_votes_about_its_slot_in_process() {
        drop_votes_about_one_slot().pin(Backend::InProcess)
    }

    fn a_slot_matcher_drops_the_votes_about_its_slot_on_udp() {
        drop_votes_about_one_slot().pin(Backend::Udp)
    }

    fn late_votes_from_two_nodes_delay_commits_by_about_the_delay_in_process() {
        about_the_delay().pin(Backend::InProcess)
    }

    fn late_votes_from_two_nodes_delay_commits_by_about_the_delay_on_udp() {
        about_the_delay().pin(Backend::Udp)
    }
}
