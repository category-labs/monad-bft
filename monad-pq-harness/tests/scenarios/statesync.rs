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

//! State Sync (F-cs-jump): a validator far behind (empty, or from old
//! stores) syncs a state, anchors Chain Sync and emits every later slot.

use monad_pq_harness::{prelude::*, sim::restart_without_ledger_at};

const VALIDATORS: u64 = 4;
const SEED: u64 = 0x57A7;
const NODE: u64 = 3;
const STALE: Duration = Duration::from_millis(1_500);

#[derive(Clone, Copy)]
struct Case {
    sync: SyncProfile,
    // the node (re)boots at this slot, past the sync threshold
    boot: u64,
    // Cadence messages to the node are dropped this long after its boot, so
    // the slots right after the anchor must come from Chain Sync's pull
    deaf: u64,
    // crashed at this slot with its stores kept; None: a late start
    crash: Option<u64>,
    // crashes at its first MetablockReq (after the anchor), back 1 s later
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
    sync: SyncProfile::Default,
    boot: 3_050,
    deaf: 30,
    crash: None,
    crash_on_pull: false,
    stale_state: false,
};

fn stale_state(boot: u64) -> DelayRule {
    let window = at_deadline(boot)..at_deadline(boot + 60);
    Box::new(move |now, message, _| {
        let late = window.contains(&now) && wire_kind(message) == "state-resp";
        late.then_some(STALE)
    })
}

fn base(case: Case, slots: u64) -> Scenario {
    let Case { boot, deaf, .. } = case;
    let mut scenario = Scenario::new(Question::Protocol, VALIDATORS)
        .seed(SEED)
        .slots(slots)
        .scheme(Scheme::D33LeanSig)
        .sync_profile(case.sync);
    if deaf > 0 {
        scenario = scenario.sim_drop_during(Slot(boot), Slot(boot + deaf), [NODE], |_| {
            Box::new(|link, message| {
                link.to == NodeId::dummy(NODE) && matches!(message.message, WireMessage::Cadence(_))
            })
        });
    }
    if case.crash_on_pull {
        scenario = scenario.sim_node(NODE, |spec| {
            let pull = |message: &WireMessage| wire_kind(message) == "metablock-req";
            spec.validator().crash_on_send(pull, Duration::from_secs(1))
        });
    }
    if case.stale_state {
        let peers = 0..NODE;
        scenario = if boot + 60 + 10 < slots {
            scenario.sim_delay_during(Slot(boot), Slot(boot + 60), peers, move |_| {
                stale_state(boot)
            })
        } else {
            scenario.sim_delay(peers, move |_| stale_state(boot))
        };
    }
    scenario
}

// 3010 slots behind is inside a join's margin, so a crash returns by a restart
fn run(case: Case) -> Scenario {
    let scenario = base(case, case.slots());
    let boot = Slot(case.boot);
    let scenario = match case.crash {
        Some(slot) => {
            scenario
                .crash(Slot(slot), NODE, Loses::Memory)
                .restart(boot, NODE, Persist::Kept)
        }
        None => scenario.join(boot, NODE, Stores::Empty),
    };
    scenario.sim_check(move |swarm, _| check(swarm, case, &summarize("state sync", swarm)))
}

fn check(swarm: &Swarm<SimNode>, case: Case, summary: &str) {
    let behind = NodeId::dummy(NODE);
    let Case {
        boot, deaf, crash, ..
    } = case;
    let old = case.old();
    let anchor = swarm.with_node(&behind, |node| {
        assert!(node.sent("state-req") > 0, "{summary}");
        assert!(node.delivered("state-resp") > 0, "{summary}");
        let first = node
            .blocks()
            .range(old..)
            .next()
            .map(|(slot, _)| *slot)
            .expect("blocks after the sync");
        let anchor = first.0.checked_sub(1).expect("anchored above slot 0");
        if crash.is_none() {
            assert_eq!(node.blocks().keys().next(), Some(&first), "{summary}");
        }
        // past Chain Sync's reach, within statesync_to_live of the head
        assert!(anchor > boot - 100, "anchor {anchor}\n{summary}");
        assert!(
            node.blocks().range(old..first).next().is_none(),
            "{summary}"
        );
        if deaf > 0 {
            assert!(node.sent("metablock-req") > 0, "{summary}");
        }
        if deaf >= 20 {
            // the deaf window after the anchor: pulled by Chain Sync
            let pulled = node.blocks_on(CommitPath::ChainSync);
            let window = (first.0..boot + deaf - 5).map(Slot);
            assert!(window.clone().count() >= 10, "anchor {anchor}\n{summary}");
            assert!(
                window.into_iter().all(|slot| pulled.contains(&slot)),
                "{summary}"
            );
        }
        if case.crash_on_pull {
            assert_eq!(node.incarnation(), 2, "crashed after the anchor\n{summary}");
        }
        // then Cadence commits again, and its executed state is certified
        assert!(
            node.commits().range(Slot(boot + deaf + 10)..).count() >= 10,
            "{summary}"
        );
        assert!(node.exec_cap().0 > boot + deaf, "{summary}");
        anchor
    });

    let horizon = Slot(case.slots());
    let blocks = assert_blocks_agree_from(swarm, horizon, |id| match id == behind {
        true => Slot(anchor + 1),
        false => Slot::FIRST,
    });
    assert_eq!(blocks.len() as u64, horizon.0);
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

// The Ledger store lost, Chain Sync's log kept (from slot ~100): the Ledger
// waits for slot 0 with a full pending buffer, and the synced state (1.5 s
// old) lies below Chain Sync's emit tip: the stale anchor re-emits after it.
const CRASH: u64 = 1_300;
const BOOT: u64 = CRASH + 10;
const SLOTS: u64 = BOOT + 100;

fn restart_without_the_ledger_store() -> Scenario {
    let case = Case {
        sync: SyncProfile::Small,
        boot: BOOT,
        deaf: 0,
        crash: Some(CRASH),
        crash_on_pull: false,
        stale_state: true,
    };
    base(case, SLOTS)
        .crash(Slot(CRASH), NODE, Loses::Memory)
        .sim_at(Slot(BOOT), |swarm, _| {
            restart_without_ledger_at(swarm, NodeId::dummy(NODE), at_deadline(BOOT))
        })
        .sim_check(|swarm, _| {
            let summary = summarize("state sync without a ledger store", swarm);
            assert_blocks_agree(swarm, Slot(SLOTS));
            swarm.with_node(&NodeId::dummy(NODE), |node| {
                assert_eq!(node.incarnation(), 1, "{summary}");
                // the boot had no Ledger state; a state sync gave it one, below
                // what Chain Sync had emitted by then: a stale anchor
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
        })
}

scenario! {
    fn a_validator_starting_3000_slots_late_state_syncs() {
        run(LATE)
    }

    fn a_validator_down_for_3000_slots_state_syncs_from_its_old_stores() {
        run(Case {
            crash: Some(40),
            ..LATE
        })
    }

    // Cadence is live through the anchor: its commits above it chain at once
    fn a_late_validator_state_syncs_with_cadence_live() {
        run(Case { deaf: 0, ..LATE })
    }

    // a crash at the first pull after the anchor (Cadence deaf for 5 slots, the
    // synced state 1.5 s old): the kept Chain Sync store holds only unchained
    // Cadence commits above a gap, a frozen log, which the boot anchor resolves
    fn a_crash_right_after_the_anchor_resumes_from_the_kept_stores() {
        run(Case {
            sync: SyncProfile::Small,
            boot: 350,
            deaf: 5,
            crash_on_pull: true,
            stale_state: true,
            ..LATE
        })
    }

    fn a_restart_without_the_ledger_store_resyncs_the_ledger() {
        restart_without_the_ledger_store()
    }
}
