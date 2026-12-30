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

//! A validator far behind (empty, or from old stores) learns that two-thirds
//! of the stake do not serve its log end, so Chain Sync restarts at the agreed
//! head. State Sync then syncs a state above the block floor, and the node
//! emits every later slot.

use std::time::Duration;

use monad_pq_api::{CommitPath, NodeId, Slot};
use monad_pq_net::wire::WireMessage;
use monad_sim_swarm::{Parallel, Swarm};

use crate::harness::{
    DropRule, SimNode, assert_blocks_agree_from, assert_emitted_blocks_agree,
    assert_no_equivocation, assert_parallel_matches, at_deadline, crash_at, drop_any, end_of,
    factory, node_config, reliable, restart_at, restart_without_ledger_at, run_digest, start_swarm,
    summarize, wire_kind,
};

const VALIDATORS: u64 = 4;
const SEED: u64 = 0x57A7;
const NODE: u64 = 3;
const STALE: Duration = Duration::from_millis(1_500);

#[derive(Clone, Copy)]
struct Case {
    // every validator keeps this many slots of block entries, fewer than
    // `boot`: the peers of the node hold no slot it has
    keep: usize,
    // the node (re)boots at this slot
    boot: u64,
    // Cadence messages to the node are dropped this long after its boot, so
    // the slots right after the restart must come from Chain Sync's pull
    deaf: u64,
    // crashed at this slot with its stores kept; None: a late start
    crash: Option<u64>,
    // crashes at its first MetablockReq (after the restart), back 1 s later
    crash_on_pull: bool,
    // peers hold their StateResps back 1.5 s for 60 slots after the boot:
    // the synced state is older than the node's own emission by then
    stale_state: bool,
}

impl Case {
    fn slots(&self) -> u64 {
        self.boot + self.deaf + 50
    }

    // the slots the crashed node emitted before its crash lie below this
    fn old(&self) -> Slot {
        Slot(self.boot / 3)
    }
}

const LATE: Case = Case {
    keep: 1_000,
    boot: 3_050,
    deaf: 30,
    crash: None,
    crash_on_pull: false,
    stale_state: false,
};

fn validator(id: u64, keep: usize) -> SimNode {
    SimNode::new(
        NodeId::dummy(id),
        factory(move || {
            let mut config = node_config(SEED, id, VALIDATORS);
            config.pq.chain_sync.keep = Some(keep);
            config
        }),
    )
}

fn swarm(case: Case, parallel: Option<Parallel<NodeId>>) -> Swarm<SimNode> {
    let behind = NodeId::dummy(NODE);
    let nodes = (0..VALIDATORS)
        .map(|id| {
            let mut node = validator(id, case.keep);
            if id != NODE {
                if !case.stale_state {
                    return node;
                }
                let window = at_deadline(case.boot)..at_deadline(case.boot + 60);
                return node.delay_sends(move |now, message| {
                    let late = window.contains(&now) && wire_kind(message) == "state-resp";
                    late.then_some(STALE)
                });
            }
            if case.crash.is_none() {
                node = node.start_down();
            }
            if case.crash_on_pull {
                let pull = |message: &WireMessage| wire_kind(message) == "metablock-req";
                node = node.crash_on_send(pull, Duration::from_secs(1));
            }
            node
        })
        .collect();
    let deaf = at_deadline(case.boot)..at_deadline(case.boot + case.deaf);
    let rule: DropRule = Box::new(move |link, message| {
        link.to == behind
            && matches!(message.message, WireMessage::Cadence(_))
            && deaf.contains(&link.now)
    });
    let network = drop_any(reliable(), vec![rule]);
    start_swarm(SEED, network, nodes, parallel)
}

fn run(case: Case, parallel: Option<Parallel<NodeId>>) -> u64 {
    let behind = NodeId::dummy(NODE);
    let mut swarm = swarm(case, parallel);
    if let Some(slot) = case.crash {
        crash_at(&mut swarm, behind, at_deadline(slot));
    }
    restart_at(&mut swarm, behind, at_deadline(case.boot));
    swarm.run_until_time(end_of(case.slots()));
    let summary = summarize("state sync", &swarm);
    check(&swarm, case, &summary);
    run_digest(&swarm)
}

fn check(swarm: &Swarm<SimNode>, case: Case, summary: &str) {
    let behind = NodeId::dummy(NODE);
    let Case {
        boot, deaf, crash, ..
    } = case;
    let old = case.old();
    let floor = swarm.with_node(&behind, |node| {
        assert!(node.sent("state-req") > 0, "{summary}");
        assert!(node.delivered("state-resp") > 0, "{summary}");
        // the first block after the restart is at the floor, the agreed head
        let floor = node
            .blocks()
            .range(old..)
            .next()
            .map(|(slot, _)| *slot)
            .expect("blocks after the sync");
        if crash.is_none() {
            assert_eq!(node.blocks().keys().next(), Some(&floor), "{summary}");
        }
        assert!(floor.0 > boot - 100, "floor {floor:?}\n{summary}");
        assert!(
            node.blocks().range(old..floor).next().is_none(),
            "{summary}"
        );
        if deaf > 0 {
            assert!(node.sent("metablock-req") > 0, "{summary}");
        }
        if deaf >= 20 {
            // the deaf window after the restart: pulled by Chain Sync
            let pulled = node.blocks_on(CommitPath::ChainSync);
            let window = (floor.0..boot + deaf - 5).map(Slot);
            assert!(window.clone().count() >= 10, "floor {floor:?}\n{summary}");
            assert!(
                window.into_iter().all(|slot| pulled.contains(&slot)),
                "{summary}"
            );
        }
        if case.crash_on_pull {
            assert_eq!(
                node.incarnation(),
                2,
                "crashed after the restart\n{summary}"
            );
        }
        // then Cadence commits again, and its executed state is certified
        assert!(
            node.commits().range(Slot(boot + deaf + 10)..).count() >= 10,
            "{summary}"
        );
        assert!(node.exec_cap().0 > boot + deaf, "{summary}");
        floor
    });

    let horizon = Slot(case.slots());
    let blocks = assert_blocks_agree_from(swarm, horizon, |id| match id == behind {
        true => floor,
        false => Slot::FIRST,
    });
    assert_eq!(blocks.len() as u64, horizon.0);
    assert_no_equivocation(swarm);
    for id in 0..NODE {
        swarm.with_node(&NodeId::dummy(id), |node| {
            // the others' finality is undisturbed: every slot by Cadence
            assert!(
                node.blocks_on(CommitPath::ChainSync).is_empty(),
                "{summary}"
            );
            assert!(node.agreed_cap() >= horizon, "{summary}");
        });
    }
}

#[test]
fn a_validator_starting_3000_slots_late_state_syncs() {
    assert_parallel_matches(|parallel| run(LATE, parallel));
}

#[test]
fn a_validator_down_for_3000_slots_state_syncs_from_its_old_stores() {
    let case = Case {
        crash: Some(40),
        ..LATE
    };
    assert_parallel_matches(|parallel| run(case, parallel));
}

// Cadence is live through the restart: its commits above the floor chain
// at once
#[test]
fn a_late_validator_state_syncs_with_cadence_live() {
    let case = Case { deaf: 0, ..LATE };
    assert_parallel_matches(|parallel| run(case, parallel));
}

// a crash at the first pull after the restart (Cadence deaf for 5 slots,
// the synced state 1.5 s old): Chain Sync's store holds the floor at the
// agreed head, so the next boot goes on from there
#[test]
fn a_crash_right_after_the_restart_resumes_at_the_stored_floor() {
    let case = Case {
        keep: 200,
        boot: 350,
        deaf: 5,
        crash_on_pull: true,
        stale_state: true,
        ..LATE
    };
    assert_parallel_matches(|parallel| run(case, parallel));
}

// The Ledger store lost: Chain Sync restarts at the agreed head, the Ledger
// keeps the blocks above the floor while State Sync downloads a state, and
// the synced state (1.5 s old) lies below what Chain Sync emitted by then.
#[test]
fn a_restart_without_the_ledger_store_resyncs_the_ledger() {
    const CRASH: u64 = 1_300;
    const BOOT: u64 = CRASH + 10;
    const SLOTS: u64 = BOOT + 100;
    assert_parallel_matches(|parallel| {
        let case = Case {
            keep: 200,
            boot: BOOT,
            deaf: 0,
            crash: Some(CRASH),
            crash_on_pull: false,
            stale_state: true,
        };
        let behind = NodeId::dummy(NODE);
        let mut swarm = swarm(case, parallel);
        crash_at(&mut swarm, behind, at_deadline(CRASH));
        restart_without_ledger_at(&mut swarm, behind, at_deadline(BOOT));
        swarm.run_until_time(end_of(SLOTS));
        let summary = summarize("state sync without a ledger store", &swarm);

        // the restart skips the slots from the crash up to the floor
        let floor = swarm.with_node(&behind, |node| {
            let crashed = node.last_block_at_crash().expect("blocks before the crash");
            let after_crash = node.blocks().range(crashed..).nth(1);
            after_crash
                .map(|(slot, _)| *slot)
                .expect("blocks after the restart")
        });
        assert!(floor.0 > BOOT - 100, "floor {floor:?}\n{summary}");
        assert_blocks_agree_from(&swarm, Slot(SLOTS), |id| match id == behind {
            true => floor,
            false => Slot::FIRST,
        });
        assert_emitted_blocks_agree(&swarm);
        assert_no_equivocation(&swarm);
        swarm.with_node(&behind, |node| {
            assert_eq!(node.incarnation(), 1, "{summary}");
            // the boot had no Ledger state; a state sync gave it one, below
            // what Chain Sync had emitted by then
            let synced = node.executed_at_boot().expect("a synced state").slot;
            assert!(synced.0 > BOOT - 100, "{summary}");
            let emitted = node.last_block_at_boot_state().expect("blocks");
            assert!(synced < emitted, "synced {synced:?}, emitted {emitted:?}");
            assert!(node.sent("state-req") > 0, "{summary}");
            // and it executes and certifies to the end, as its peers
            let executed = node.executed().expect("executed").slot;
            assert!(executed.0 + 5 >= SLOTS, "executed {executed:?}\n{summary}");
            assert!(node.exec_cap().0 > BOOT + 50, "{summary}");
        });
        run_digest(&swarm)
    });
}
