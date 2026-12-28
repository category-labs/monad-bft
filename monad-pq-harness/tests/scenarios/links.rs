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

//! Link loss and delay, and the fragment and mtu templates, with their controls.

use std::{collections::BTreeMap, ops::Range};

use monad_pq_harness::{prelude::*, scenario::PAST_TTL_EVERY};

use crate::rules::median_lag_ms;

const SEED: u64 = 0x11E5;
const SLOTS: u64 = 60;
const WINDOW: Range<Slot> = Slot(20)..Slot(40);
const ALL: [u64; 4] = [0, 1, 2, 3];
const VICTIM: u64 = 3;
const TXS: u64 = 8;
const SETTLED: u64 = WINDOW.start.0 + 6;
const BEFORE: Range<u64> = 5..15;
const AFTER: Range<u64> = WINDOW.end.0 + 10..SLOTS;
const HEADER: &str = "da-signed-header";

fn base(scheme: Scheme) -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(scheme)
}

fn every_node_commits_every_slot(run: &RunView<'_>, _: &Needs) {
    for node in 0..run.nodes() {
        let committed: Vec<u64> = run.commits(node).map(|(slot, _)| slot.0).collect();
        for slot in 0..SLOTS {
            assert!(committed.contains(&slot), "node {node}: {committed:?}");
        }
    }
}

fn lossy() -> Scenario {
    let link = LinkFault {
        loss: 0.3,
        ..LinkFault::default()
    };
    base(Scheme::D33LeanSig)
        .link(WINDOW, ALL, ALL, link)
        .check(every_node_commits_every_slot)
}

fn txs_in_the_window(scenario: Scenario, to: impl IntoIterator<Item = u64>) -> Scenario {
    let sent = Offset::deadline(WINDOW.start.0 + 4)..Offset::deadline(WINDOW.end.0 - 8);
    scenario
        .source(Source::Mempool)
        .txs(to, sent, TXS)
        .check(|run, needs| {
            let injected = needs.injected_txs();
            assert_eq!(injected.len() as u64, TXS);
            for node in 0..run.nodes() {
                let mut seen = BTreeMap::new();
                for (slot, hash) in run.committed_txs(node) {
                    assert!(
                        *slot >= WINDOW.end,
                        "node {node} committed a tx at {slot:?}"
                    );
                    *seen.entry(hash).or_insert(0) += 1;
                }
                for hash in &injected {
                    assert_eq!(seen.get(hash), Some(&1), "node {node}");
                }
            }
        })
}

fn outbound_lost() -> Scenario {
    let link = LinkFault {
        loss: 1.0,
        ..LinkFault::default()
    };
    let scenario = base(Scheme::D33LeanSig).link(WINDOW, [VICTIM], [0, 1, 2], link);
    txs_in_the_window(scenario, [VICTIM])
}

fn slow_links() -> Scenario {
    const DELAY: Duration = Duration::from_millis(150);
    const JITTER: Duration = Duration::from_millis(100);
    let link = LinkFault {
        delay: DELAY,
        jitter: JITTER,
        ..LinkFault::default()
    };
    base(Scheme::D33LeanSig)
        .link(WINDOW, [2, 3], ALL, link)
        .check(|run, _| {
            let ms = |by: Duration| i128::try_from(by.as_millis()).expect("in range");
            let (least, most) = (ms(DELAY) * 3 / 4, ms(DELAY + JITTER) * 2);
            for node in 0..run.nodes() {
                let before = median_lag_ms(run, node, BEFORE);
                let added = median_lag_ms(run, node, SETTLED..WINDOW.end.0 - 2) - before;
                let after = median_lag_ms(run, node, AFTER) - before;
                assert!(
                    (least..=most).contains(&added),
                    "node {node}: {added} ms added"
                );
                assert!(after < least / 2, "node {node}: {after} ms after");
            }
            assert!(run.overtakes(0) > 0);
        })
}

fn jitter_under_the_release_gate() -> Scenario {
    let link = LinkFault {
        delay: Duration::from_millis(20),
        jitter: Duration::from_millis(2),
        ..LinkFault::default()
    };
    base(Scheme::D33LeanSig)
        .link(WINDOW, [2, 3], ALL, link)
        .check(every_node_commits_every_slot)
        .check(move |run, needs| {
            assert!(link.jitter < needs.delta() / 20);
            assert!(run.acted(0, WireAction::Delay) > 0);
            assert_eq!(run.overtakes(0), 0);
        })
}

fn duplicated() -> Scenario {
    let link = LinkFault {
        duplicate: 1.0,
        ..LinkFault::default()
    };
    base(Scheme::D33LeanSig)
        .link(WINDOW, [1], [0, 2, 3], link)
        .check(every_node_commits_every_slot)
        .check(|run, _| {
            let copies: Vec<u64> = (0..run.nodes()).map(|node| run.copies(node)).collect();
            let acted = run.acted(0, WireAction::Duplicate);
            assert_eq!(copies.iter().sum::<u64>(), acted, "{copies:?}");
            assert_eq!(copies[1], 0);
        })
}

fn framed_and_duplicated() -> Scenario {
    let every_frame = Rule {
        name: "every frame twice".to_owned(),
        window: WINDOW,
        matcher: Match::any().frame(FrameMatch::LongerThan(0)),
        action: Action::Duplicate {
            per_million: 1_000_000,
        },
    };
    base(Scheme::D33LeanSig)
        .rule(every_frame)
        .check(every_node_commits_every_slot)
        .check(|run, _| {
            let copies: u64 = (0..run.nodes()).map(|node| run.copies(node)).sum();
            assert!(
                run.acted(0, WireAction::Duplicate) > 0 && copies > 0,
                "{copies}"
            );
        })
}

fn victim_through_the_gadget(scenario: Scenario) -> Scenario {
    scenario.check(|run, _| {
        for node in 0..run.nodes() {
            let slow = run
                .commit_paths(node)
                .filter(|(slot, path)| {
                    (SETTLED..WINDOW.end.0).contains(&slot.0) && *path != CommitPath::Fast
                })
                .count();
            match node {
                VICTIM => assert!(slow >= 10, "node {node}: {slow} slow commits"),
                _ => assert_eq!(slow, 0, "node {node}"),
            }
        }
    })
}

fn last_fragment_dropped() -> Scenario {
    victim_through_the_gadget(base(Scheme::D33LeanSig).drop_last_fragment(WINDOW, VICTIM))
}

fn partials_lost(swarm: &Swarm<SimNode>) -> (u64, u64) {
    let victim = NodeId::dummy(VICTIM);
    (0..VICTIM).fold((0, 0), |(capped, expired), sender| {
        let sender = NodeId::dummy(sender);
        let (by_cap, by_ttl) = swarm.with_node(&victim, |node| node.partials_lost_from(sender));
        (capped + by_cap, expired + by_ttl)
    })
}

fn last_fragment_past_ttl() -> Scenario {
    base(Scheme::D33LeanSig).delay_past_ttl(WINDOW, VICTIM, [HEADER])
}

fn late_headers_under_the_ttl() -> Scenario {
    let late = Rule {
        name: "late headers".to_owned(),
        window: WINDOW,
        matcher: Match::any()
            .to([VICTIM])
            .kinds([HEADER])
            .frame(FrameMatch::LastFragment {
                every: PAST_TTL_EVERY,
            }),
        action: Action::Delay(Duration::from_millis(500)),
    };
    base(Scheme::D33LeanSig).rule(late)
}

fn small_mtu() -> Scenario {
    txs_in_the_window(base(Scheme::D33LeanSig).mtu(WINDOW, 1_200), ALL)
}

scenario! {
    fn thirty_percent_link_loss_still_commits_every_slot() {
        lossy()
    }

    fn thirty_percent_link_loss_still_commits_every_slot_in_process() {
        lossy().pin(Backend::InProcess)
    }

    fn thirty_percent_link_loss_still_commits_every_slot_on_udp() {
        lossy().pin(Backend::Udp)
    }

    fn every_message_from_a_node_delivered_twice_still_commits_every_slot() {
        duplicated()
    }

    fn every_message_from_a_node_delivered_twice_still_commits_every_slot_in_process() {
        duplicated().pin(Backend::InProcess)
    }

    fn every_message_from_a_node_delivered_twice_still_commits_every_slot_on_udp() {
        duplicated().pin(Backend::Udp)
    }

    fn a_copied_fragment_of_a_completed_message_is_not_counted_lost() {
        framed_and_duplicated().sim_check(|swarm, _| {
            for id in swarm.node_ids() {
                swarm.with_node(&id, |node| {
                    let lost: u64 = node
                        .traffic()
                        .values()
                        .map(|traffic| traffic.dropped_by_receiving_transport.messages)
                        .sum();
                    assert_eq!(lost, 0, "{id:?}");
                    for sender in swarm.node_ids() {
                        let (arrived, reassembled) = node.arrivals_from(sender);
                        assert_eq!(arrived, reassembled, "{id:?} from {sender:?}");
                    }
                });
            }
        })
    }

    fn losing_a_nodes_outbound_holds_its_txs_until_the_window_closes() {
        outbound_lost()
    }

    fn losing_a_nodes_outbound_holds_its_txs_until_the_window_closes_in_process() {
        outbound_lost().pin(Backend::InProcess)
    }

    fn slow_links_from_two_nodes_delay_commits_by_about_the_delay() {
        slow_links()
    }

    fn slow_links_from_two_nodes_delay_commits_by_about_the_delay_in_process() {
        slow_links().pin(Backend::InProcess)
    }

    fn slow_links_from_two_nodes_delay_commits_by_about_the_delay_on_udp() {
        slow_links().pin(Backend::Udp)
    }

    fn a_jitter_under_the_release_gate_plans_no_overtake() {
        jitter_under_the_release_gate()
    }

    fn a_jitter_under_the_release_gate_plans_no_overtake_in_process() {
        jitter_under_the_release_gate().pin(Backend::InProcess)
    }

    fn a_jitter_under_the_release_gate_plans_no_overtake_on_udp() {
        jitter_under_the_release_gate().pin(Backend::Udp)
    }

    fn a_dropped_last_fragment_sends_the_victim_through_the_gadget() {
        last_fragment_dropped()
    }

    fn a_dropped_last_fragment_sends_the_victim_through_the_gadget_in_process() {
        last_fragment_dropped().pin(Backend::InProcess)
    }

    fn a_dropped_last_fragment_sends_the_victim_through_the_gadget_on_udp() {
        last_fragment_dropped().pin(Backend::Udp)
    }

    fn a_last_fragment_past_the_ttl_expires_its_partial_by_the_ttl_not_the_cap() {
        last_fragment_past_ttl().sim_check(|swarm, _| {
            let (by_cap, by_ttl) = partials_lost(swarm);
            println!("victim partials lost: {by_cap} by the in-flight cap, {by_ttl} by the ttl");
            assert_eq!(by_cap, 0);
            assert!(by_ttl > 0);
        })
    }

    fn a_last_fragment_past_the_ttl_is_delayed_in_process() {
        last_fragment_past_ttl().pin(Backend::InProcess)
    }

    fn a_last_fragment_under_the_ttl_still_reassembles() {
        late_headers_under_the_ttl().sim_check(|swarm, _| {
            assert_eq!(partials_lost(swarm), (0, 0));
        })
    }

    fn an_mtu_under_the_fragment_frame_holds_txs_until_the_window_closes() {
        small_mtu()
    }

    fn an_mtu_under_the_fragment_frame_holds_txs_until_the_window_closes_in_process() {
        small_mtu().pin(Backend::InProcess)
    }

    #[should_panic(
        expected = "vacuous: .drop_last_fragment(Slot(20)..Slot(40), 3) dropped nothing: no \
                    fragmented message it matches was sent"
    )]
    fn a_fragment_template_under_a_scheme_that_never_fragments_is_vacuous() {
        base(Scheme::D33Secp).drop_last_fragment(WINDOW, VICTIM)
    }
}
