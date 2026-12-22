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

use alloy_rlp::Decodable as _;
use monad_mcp_common::stub::KeyPair;
use monad_pq_api::{
    Entry, EpochHandle, Outbound, ProposalId, Slot, Timestamp, cadence::CadenceOutput,
};
use monad_pq_cadence::CadenceWireMsg;
use monad_pq_net::wire::WireMessage;
use monad_pq_node::{
    config::Config,
    router::{Effect, NodeRouter, Routed, Router, Sink},
};

use crate::scenario::Needs;

type Wrap = dyn Fn(NodeRouter, &Config, &EpochHandle) -> BehaviorRouter + Send + Sync;

#[derive(Clone)]
pub(crate) struct Behavior(Arc<Wrap>);

impl Behavior {
    pub(crate) fn new<R: Router<WireMessage> + Send + 'static>(
        wrap: impl Fn(NodeRouter, &Config, &EpochHandle) -> R + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(move |inner, config, epoch_handle| {
            BehaviorRouter(Box::new(wrap(inner, config, epoch_handle)))
        }))
    }

    pub(crate) fn wrap(
        &self,
        inner: NodeRouter,
        config: &Config,
        epoch_handle: &EpochHandle,
    ) -> BehaviorRouter {
        (self.0)(inner, config, epoch_handle)
    }
}

pub(crate) type Fired = (usize, Arc<AtomicU64>);

pub(crate) fn of_node(
    behaviors: &[(u64, Behavior)],
    needs: &Needs,
    node: u64,
) -> (Option<Behavior>, Option<Fired>) {
    if let Some((_, behaved)) = behaviors.iter().find(|(id, _)| *id == node) {
        return (Some(behaved.clone()), None);
    }
    let Some(op) = needs.double_votes.iter().position(|op| op.node == node) else {
        return (None, None);
    };
    let (from, fired) = (needs.double_votes[op].from, Arc::<AtomicU64>::default());
    let counted = Arc::clone(&fired);
    let double_vote = Behavior::new(move |inner, config, _| {
        DoubleVote::new(inner, config, from, Arc::clone(&counted))
    });
    (Some(double_vote), Some((op, fired)))
}

pub(crate) fn double_votes(
    lowerings: &[(Option<Behavior>, Option<Fired>)],
    ops: usize,
) -> Vec<Option<u64>> {
    (0..ops)
        .map(|op| {
            let fired = lowerings.iter().filter_map(|(_, fired)| fired.as_ref());
            let of_op = fired.filter(|(fired_op, _)| *fired_op == op);
            Some(of_op.map(|(_, fired)| fired.load(Ordering::Relaxed)).sum())
        })
        .collect()
}

pub(crate) enum Lowered {
    Correct(NodeRouter),
    Behaved(BehaviorRouter),
}

impl Lowered {
    pub(crate) fn new(
        inner: NodeRouter,
        behavior: Option<&Behavior>,
        config: &Config,
        epoch: &EpochHandle,
    ) -> Self {
        match behavior {
            Some(behavior) => Self::Behaved(behavior.wrap(inner, config, epoch)),
            None => Self::Correct(inner),
        }
    }
}

impl Router<WireMessage> for Lowered {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        match self {
            Self::Correct(router) => router.route(now, effect, sink),
            Self::Behaved(router) => router.route(now, effect, sink),
        }
    }
}

pub(crate) struct BehaviorRouter(Box<dyn DynRouter + Send>);

trait DynRouter {
    fn route_dyn(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut dyn Sink<Routed<WireMessage>>,
    );
}

struct DynSink<'a>(&'a mut dyn Sink<Routed<WireMessage>>);

impl Sink<Routed<WireMessage>> for DynSink<'_> {
    fn send(&mut self, item: Routed<WireMessage>) {
        self.0.send(item);
    }
}

impl<R: Router<WireMessage>> DynRouter for R {
    fn route_dyn(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut dyn Sink<Routed<WireMessage>>,
    ) {
        self.route(now, effect, &mut DynSink(sink));
    }
}

impl Router<WireMessage> for BehaviorRouter {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        self.0.route_dyn(now, effect, sink);
    }
}

pub(crate) fn other(entry: Entry) -> Entry {
    match entry {
        Entry::Included(_) => Entry::Excluded,
        Entry::Excluded => {
            let mut rlp = vec![0xa0];
            rlp.extend([7; 32]);
            Entry::Included(ProposalId::decode(&mut &rlp[..]).expect("a pid"))
        }
    }
}

pub(crate) struct DoubleVote {
    inner: NodeRouter,
    key: KeyPair,
    from: Slot,
    fired: Arc<AtomicU64>,
    done: bool,
}

impl DoubleVote {
    pub(crate) fn new(
        inner: NodeRouter,
        config: &Config,
        from: Slot,
        fired: Arc<AtomicU64>,
    ) -> Self {
        Self {
            inner,
            key: config.node.cadence_key_pair.clone(),
            from,
            fired,
            done: false,
        }
    }
}

impl<W> Router<W> for DoubleVote {
    fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
        if !self.done
            && let Effect::Cadence(CadenceOutput::Message(outbound)) = &effect
            && let CadenceWireMsg::Vote { slot, entries, .. } = &outbound.message
            && *slot >= self.from
        {
            let message = CadenceWireMsg::signed_vote(*slot, entries.clone().map(other), &self.key);
            let second = Outbound {
                to: outbound.to.clone(),
                message,
                qos: outbound.qos,
            };
            self.inner
                .route(now, Effect::Cadence(CadenceOutput::Message(second)), sink);
            self.fired.fetch_add(1, Ordering::Relaxed);
            self.done = true;
        }
        self.inner.route(now, effect, sink);
    }
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::spec::validator::ValidatorData as _;
    use monad_pq_api::{NodeId, Slot, da::Scheme};
    use monad_pq_node::{Node, NodeStores};

    use super::*;
    use crate::{configgen::ConfigGen, sim::Mute};

    fn members(epoch_handle: &EpochHandle, slot: Slot) -> Vec<(NodeId, String)> {
        let validators = epoch_handle.validators_at(slot).expect("in the epoch");
        (0..validators.len())
            .map(|index| {
                let index = validators.checked_index(index).expect("a validator");
                let key = format!("{:?}", validators.vote_key(index));
                (*validators.node_id(index), key)
            })
            .collect()
    }

    #[test]
    fn a_behavior_lowers_to_the_runtime_wrap_router() {
        let behavior = Behavior::new(Mute::new);
        let config = ConfigGen::sim_with(4, 0, Scheme::D33Secp).node(1);
        let epoch_handle = config.node.epoch_manager().expect("schedules").genesis();
        let node: Node = Node::new(&config, NodeStores::in_memory()).expect("config builds");
        for slot in (0..64).map(Slot) {
            assert_eq!(
                epoch_handle.proposers_at(slot),
                node.epoch_handle().proposers_at(slot)
            );
            assert_eq!(
                members(&epoch_handle, slot),
                members(node.epoch_handle(), slot)
            );
        }
        let _wrapped = node.map_router(move |inner| behavior.wrap(inner, &config, &epoch_handle));
    }
}
