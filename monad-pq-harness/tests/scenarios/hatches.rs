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

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

use monad_pq_harness::prelude::*;

const SEED: u64 = 0x4A7C;
const DEAF: u64 = 3;

fn delivered(node: &SimNode) -> u64 {
    node.traffic()
        .values()
        .map(|traffic| traffic.delivered.messages)
        .sum()
}

scenario! {
    fn a_mute_validator_sends_nothing_and_the_others_agree() {
        Scenario::new(Question::Protocol, 4)
            .seed(SEED)
            .slots(40)
            .scheme(Scheme::D33LeanSig)
            .sim_node(3, |node| SimNode::new(node.id(), mute(node)))
            .sim_check(|swarm, needs| {
                swarm.with_node(&NodeId::dummy(3), |node| {
                    let sent: u64 = node.traffic().values().map(|t| t.sent.messages).sum();
                    assert_eq!(sent, 0);
                    assert!(delivered(node) > 0);
                });
                for id in 0..3 {
                    let last = swarm.with_node(&NodeId::dummy(id), |node| {
                        node.blocks().keys().next_back().copied()
                    });
                    assert!(last >= Some(Slot(needs.slots / 2)), "node {id} at {last:?}");
                }
            })
    }

    fn a_network_changed_mid_run_reaches_a_deaf_node() {
        Scenario::new(Question::Protocol, 4)
            .seed(SEED)
            .slots(48)
            .scheme(Scheme::D33LeanSig)
            .sim_network(|_| {
                let deaf: DropRule = Box::new(|link, _| link.to == NodeId::dummy(DEAF));
                drop_any(reliable(), vec![deaf])
            })
            .sim_at(Slot(20), |swarm, _| swarm.set_network(reliable()))
            .sim_at(Slot(19), |swarm, _| {
                assert_eq!(swarm.with_node(&NodeId::dummy(DEAF), delivered), 0);
            })
            .sim_check(|swarm, _| {
                swarm.with_node(&NodeId::dummy(DEAF), |node| {
                    assert!(delivered(node) > 0);
                    let last = node.blocks().keys().next_back().copied();
                    assert!(last > Some(Slot(20)), "deaf node at {last:?}");
                });
            })
    }

    fn a_wrapped_router_sees_the_node_s_inbound_traffic() {
        let inbound = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&inbound);
        Scenario::new(Question::Protocol, 4)
            .seed(SEED)
            .slots(20)
            .scheme(Scheme::D33LeanSig)
            .sim_node(3, move |spec| {
                let inbound = Arc::clone(&inbound);
                spec.wrap_router(move |inner, _, _| Watch {
                    inner,
                    inbound: Arc::clone(&inbound),
                })
            })
            .sim_check(move |_, _| assert!(seen.load(Ordering::Relaxed) > 0))
    }

    fn a_slow_window_and_a_deaf_node_keep_the_floor_outside_their_scopes() {
        let effects = Arc::new(AtomicU64::new(0));
        let seen = Arc::clone(&effects);
        let heard = Arc::new(AtomicU64::new(0));
        let before = Arc::clone(&heard);
        Scenario::new(Question::Protocol, 4)
            .seed(SEED)
            .slots(90)
            .scheme(Scheme::D33LeanSig)
            .link_latency(Slot(20), Slot(40), Duration::from_millis(1_500))
            .sim_drop_during(Slot(60), Slot(70), [DEAF], |_| {
                Box::new(|link, _| link.to == NodeId::dummy(DEAF))
            })
            .sim_observe(0, move |_, effect| {
                if let Effect::Cadence(_) = effect {
                    effects.fetch_add(1, Ordering::Relaxed);
                }
            })
            .sim_probe(Slot(61), move |swarm, _| {
                let deaf = swarm.with_node(&NodeId::dummy(DEAF), delivered);
                before.store(deaf, Ordering::Relaxed);
            })
            .sim_probe(Slot(68), move |swarm, _| {
                let deaf = swarm.with_node(&NodeId::dummy(DEAF), delivered);
                assert_eq!(deaf, heard.load(Ordering::Relaxed));
            })
            .sim_check(move |_, _| assert!(seen.load(Ordering::Relaxed) > 0))
    }
}

struct Watch {
    inner: NodeRouter,
    inbound: Arc<AtomicU64>,
}

impl<W> Router<W> for Watch {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if matches!(effect, Effect::Transport(_)) {
            self.inbound.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.route(now, effect, sink);
    }
}
