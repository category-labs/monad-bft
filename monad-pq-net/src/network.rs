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

use std::collections::VecDeque;

use monad_mcp_common::{SlotScoped, spec::ValidatorData as _};
use monad_pq_api::{
    Component, EpochHandle, Inbound, NodeId, Outbound, Qos, Recipients, RepeatUntil, Slot,
    Timestamp, WirePriority,
    network::{AppMessage, NetworkInput, NetworkOutput, RepeatKey, Superseding, WireInbound},
};

pub use crate::repeater::RepeaterConfig;
use crate::{
    repeater::Repeater,
    wire::{Fits, Wire},
};

// The lowest layer of the node. It resolves the recipients of a message to
// node ids, loops a message to this node back, converts to and from the wire
// form W, and repeats a message as its qos asks. C is the Cadence wire
// message.
pub struct Network<C, W> {
    // this node, which no epoch scopes
    node_id: NodeId,
    epoch_handle: EpochHandle,
    // absent: nothing is repeated
    repeater: Option<Repeater<W>>,
    outbox: VecDeque<NetworkOutput<AppMessage<C>, W>>,
}

impl<C, W> Network<C, W> {
    pub fn new(node_id: NodeId, epoch_handle: EpochHandle) -> Self {
        Self {
            node_id,
            epoch_handle,
            repeater: None,
            outbox: VecDeque::new(),
        }
    }

    pub fn with_repeater(mut self, config: RepeaterConfig) -> Self {
        self.repeater = Some(Repeater::new(config));
        self
    }

    fn send(&mut self, now: Timestamp, outbound: Outbound<AppMessage<C>>)
    where
        C: Superseding,
        W: Wire<AppMessage<C>>,
    {
        let Outbound { to, message, qos } = outbound;
        let sender = self.node_id;
        // A slot of an unknown epoch has no validator table, so no recipients.
        let Some((to, loopback)) = self.resolve(&to) else {
            tracing::debug!("recipients of an unknown slot, dropped");
            return;
        };

        // deviation(F-repeat-supersede): Cadence's range messages and Chain
        // Sync's chain votes have a key
        let key = match &message {
            AppMessage::Cadence(cadence) => cadence.repeat_key(),
            AppMessage::ChainSync(chain_sync) => chain_sync.repeat_key(),
            _ => None,
        };
        if !to.is_empty() {
            for wire in W::to_wire(&message) {
                self.deliver(now, to.clone(), wire, qos, key);
            }
        }
        if loopback {
            let own = Inbound { sender, message };
            self.outbox.push_back(NetworkOutput::Received(own));
        }
    }

    fn deliver(
        &mut self,
        now: Timestamp,
        to: Vec<NodeId>,
        message: W,
        qos: Qos,
        key: Option<RepeatKey>,
    ) where
        W: Clone + PartialEq + Fits,
    {
        // deviation(F-repeat): both events end at the cap; see the repeater
        let slot = qos.repeat_until.map(|until| match until {
            RepeatUntil::Commit(slot) | RepeatUntil::CapAdvanced(slot) => slot,
        });
        // a message the transport drops is not repeated: it would be dropped
        // and warned of at every tick
        let repeatable = message.fits();
        if let (Some(slot), Some(repeater), true) = (slot, &mut self.repeater, repeatable) {
            let repeat = Outbound {
                to: to.clone(),
                message: message.clone(),
                qos: WirePriority::Regular,
            };
            repeater.record_keyed(now, slot, repeat, key);
        }
        let to_wire = Outbound {
            to,
            message,
            qos: qos.priority,
        };
        self.outbox.push_back(NetworkOutput::ToWire(to_wire));
    }

    // The node ids of the recipients without this node, in the order of the
    // table for validators, and whether the message loops back. None for a
    // slot out of the bound of the handle.
    fn resolve(&self, to: &Recipients) -> Option<(Vec<NodeId>, bool)> {
        let me = self.node_id;
        let mut nodes = node_ids(to, &self.epoch_handle)?;
        let loopback = nodes.contains(&me);
        nodes.retain(|node| *node != me);
        Some((nodes, loopback))
    }

    fn receive(&mut self, inbound: WireInbound<W>)
    where
        C: SlotScoped,
        W: Wire<AppMessage<C>>,
    {
        let Inbound { sender, message } = inbound;
        match W::from_wire(message) {
            Ok(message) => {
                if let AppMessage::Cadence(cadence) = &message {
                    self.heard(cadence.slot(), sender);
                }
                let received = Inbound { sender, message };
                self.outbox.push_back(NetworkOutput::Received(received));
            }
            Err(error) => tracing::debug!(?sender, ?error, "malformed message"),
        }
    }

    // deviation(F-repeat-backoff): the first Cadence message of a validator
    // on a slot is progress, whatever it says: the peer reaches this node
    // (again), so the slots it was not heard on go back to the interval.
    // The message is not verified here; a forged one costs one reset per
    // validator and slot, to the rate every slot had without the back-off.
    fn heard(&mut self, slot: Slot, sender: NodeId) {
        let Some(repeater) = &mut self.repeater else {
            return;
        };
        if sender == self.node_id || !repeater.is_new_peer(slot, &sender) {
            return;
        }
        let validators = self.epoch_handle.validators_at(slot).ok();
        if validators.is_some_and(|table| table.index_of(&sender).is_some()) {
            repeater.heard(slot, sender);
        }
    }

    fn repeat(&mut self, now: Timestamp)
    where
        W: Clone,
    {
        let Some(repeater) = &mut self.repeater else {
            return;
        };
        for repeat in repeater.tick(now) {
            self.outbox.push_back(NetworkOutput::ToWire(repeat));
        }
    }
}

// The node id of each recipient, validators in the order of the table of
// their slot. None for a slot out of the bound of the handle.
fn node_ids(to: &Recipients, epoch_handle: &EpochHandle) -> Option<Vec<NodeId>> {
    let nodes = match to {
        Recipients::Validators(slot, validators) => {
            let table = epoch_handle.validators_at(*slot).ok()?;
            // an index past the table is a bug of the sender: skipped
            let indices = validators.iter().filter(|index| index.get() < table.len());
            indices.map(|index| *table.node_id(index)).collect()
        }
        Recipients::Node(node) => vec![*node],
        Recipients::Nodes(nodes) => nodes.clone(),
    };
    Some(nodes)
}

impl<C: SlotScoped + Superseding, W: Wire<AppMessage<C>>> Component for Network<C, W> {
    type Input = NetworkInput<AppMessage<C>, W>;
    type Output = NetworkOutput<AppMessage<C>, W>;
    // the repeater is not persisted: Cadence re-sends from its own recovered
    // state (`recovered`), and repeats resume from those sends
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, input: Self::Input) {
        match input {
            NetworkInput::Send(outbound) => self.send(now, outbound),
            NetworkInput::FromWire(inbound) => self.receive(inbound),
            NetworkInput::Lifecycle(event) => {
                if let Some(repeater) = &mut self.repeater {
                    repeater.handle_lifecycle(event);
                }
            }
            NetworkInput::Epoch(epoch_handle) => self.epoch_handle = epoch_handle,
        }
        if let Some(repeater) = &mut self.repeater {
            repeater.arm(now);
        }
    }

    fn poll(&mut self) -> Option<Self::Output> {
        self.outbox.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.repeater.as_ref().and_then(Repeater::next_due)
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.repeat(now);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use monad_mcp_common::{TimestampDelta, ValidatorSet};
    use monad_pq_api::{SlotLifecycle, ValidatorIndex};

    use super::*;
    use crate::{
        test_util::{Dummy, epoch, node},
        wire::WireMessage,
    };

    const INTERVAL: TimestampDelta = TimestampDelta::from_millis(5_000);
    const SLOT: Slot = Slot(3);

    type Msg = AppMessage<Dummy>;
    type Bytes_ = Network<Dummy, WireMessage>;
    type Typed = Network<Dummy, Msg>;

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn message(value: u64) -> Msg {
        AppMessage::Cadence(Dummy { value })
    }

    // node 0 of three validators, with a repeater
    fn network<W>() -> Network<Dummy, W> {
        let repeater = RepeaterConfig {
            interval: INTERVAL,
            backoff_limit: INTERVAL.checked_mul(4).unwrap(),
        };
        Network::new(node(0), epoch(3)).with_repeater(repeater)
    }

    fn validators(ids: &[usize]) -> Recipients {
        let set = ids.iter().map(|id| ValidatorIndex::new_unchecked(*id));
        Recipients::Validators(SLOT, ValidatorSet::from_iter(set))
    }

    fn outbound(to: Recipients, value: u64) -> Outbound<Msg> {
        Outbound {
            to,
            message: message(value),
            qos: Qos::default(),
        }
    }

    fn ids(ids: &[u64]) -> Vec<NodeId> {
        ids.iter().copied().map(node).collect()
    }

    fn nodes(nodes: &[u64]) -> Recipients {
        Recipients::Nodes(ids(nodes))
    }

    fn wire(value: u64) -> WireMessage {
        let bytes = alloy_rlp::encode(Dummy { value });
        WireMessage::Cadence(bytes.into())
    }

    fn to_wire<W>(to: Vec<NodeId>, message: W) -> NetworkOutput<Msg, W> {
        let qos = WirePriority::Regular;
        NetworkOutput::ToWire(Outbound { to, message, qos })
    }

    fn own(value: u64) -> NetworkOutput<Msg, WireMessage> {
        let received = Inbound {
            sender: node(0),
            message: message(value),
        };
        NetworkOutput::Received(received)
    }

    fn outputs<W: Wire<Msg>>(network: &mut Network<Dummy, W>) -> Vec<NetworkOutput<Msg, W>> {
        std::iter::from_fn(|| network.poll()).collect()
    }

    // NetworkOutput has no PartialEq bound on its type parameters, so
    // compare by what it carries
    fn summary<W: Wire<Msg>>(outputs: Vec<NetworkOutput<Msg, W>>) -> Vec<String> {
        let describe = |output: NetworkOutput<Msg, W>| match output {
            NetworkOutput::ToWire(Outbound { to, qos, .. }) => format!("wire {to:?} {qos:?}"),
            NetworkOutput::Received(Inbound { sender, message }) => {
                format!("received {sender:?} {message:?}")
            }
        };
        outputs.into_iter().map(describe).collect()
    }

    #[test]
    fn a_broadcast_goes_to_the_others_and_loops_back() {
        let mut network: Bytes_ = network();
        network.handle(
            at(0),
            NetworkInput::Send(outbound(validators(&[0, 1, 2]), 1)),
        );

        let outputs = outputs(&mut network);
        assert_eq!(outputs.len(), 2);
        let NetworkOutput::ToWire(sent) = &outputs[0] else {
            panic!("the wire message first");
        };
        assert_eq!(sent.to, ids(&[1, 2]));
        assert_eq!(sent.message, wire(1));
        assert_eq!(sent.qos, WirePriority::Regular);
        assert!(matches!(&outputs[1], NetworkOutput::Received(received)
            if received.sender == node(0) && received.message == message(1)));
    }

    #[test]
    fn the_in_memory_form_does_no_serde() {
        let mut network: Typed = network();
        network.handle(at(0), NetworkInput::Send(outbound(validators(&[0, 2]), 1)));
        let outputs = outputs(&mut network);
        let [NetworkOutput::ToWire(sent), NetworkOutput::Received(_)] = outputs.as_slice() else {
            panic!("a send and a loopback");
        };
        assert_eq!(sent.to, ids(&[2]));
        assert_eq!(sent.message, message(1));
    }

    #[test]
    fn a_message_to_this_node_only_loops_back() {
        let mut network: Bytes_ = network();
        let high = outbound(Recipients::Node(node(0)), 1).with_priority(WirePriority::High);
        network.handle(at(0), NetworkInput::Send(high));
        assert_eq!(summary(outputs(&mut network)), summary(vec![own(1)]));
        assert_eq!(network.next_due(), None);

        let mixed = outbound(nodes(&[0]), 2);
        network.handle(at(0), NetworkInput::Send(mixed));
        assert_eq!(summary(outputs(&mut network)), summary(vec![own(2)]));
    }

    #[test]
    fn recipients_resolve_to_node_ids() {
        let mut network: Bytes_ = network();
        let cases = [
            // validators in index order, without this node
            (validators(&[2, 1]), Some(ids(&[1, 2]))),
            // a node and a list pass through, without this node
            (Recipients::Node(node(7)), Some(ids(&[7]))),
            (nodes(&[9, 0, 8]), Some(ids(&[9, 8]))),
            // an index past the table is skipped
            (validators(&[1, 200]), Some(ids(&[1]))),
            // no recipient: nothing on the wire
            (validators(&[]), None),
            // a slot outside the epoch has no table
            (
                Recipients::Validators(Slot::MAX_CAP, ValidatorSet::full(3)),
                None,
            ),
        ];
        for (to, expected) in cases {
            network.handle(at(0), NetworkInput::Send(outbound(to, 1)));
            let outputs = outputs(&mut network);
            match expected {
                Some(expected) => {
                    // a loopback follows the wire message
                    let Some(NetworkOutput::ToWire(sent)) = outputs.first() else {
                        panic!("a wire message");
                    };
                    assert_eq!(sent.to, expected);
                }
                None => assert!(outputs.is_empty()),
            }
        }
    }

    #[test]
    fn an_epoch_replaces_the_table_of_recipients() {
        let mut network: Bytes_ = Network::new(node(0), epoch(1));
        network.handle(at(0), NetworkInput::Send(outbound(validators(&[1]), 1)));
        assert!(outputs(&mut network).is_empty());

        network.handle(at(0), NetworkInput::Epoch(epoch(3)));
        network.handle(at(0), NetworkInput::Send(outbound(validators(&[1]), 1)));
        assert_eq!(outputs(&mut network).len(), 1);
    }

    #[test]
    fn a_malformed_message_is_dropped_and_a_good_one_is_received() {
        let mut network: Bytes_ = network();
        let junk = WireInbound {
            sender: node(1),
            message: WireMessage::Cadence(Bytes::from_static(b"junk")),
        };
        network.handle(at(0), NetworkInput::FromWire(junk));
        let trailing = WireInbound {
            sender: node(1),
            message: WireMessage::Cadence([&wire(1).payload()[..], &[0]].concat().into()),
        };
        network.handle(at(0), NetworkInput::FromWire(trailing));
        assert!(outputs(&mut network).is_empty());

        let good = WireInbound {
            sender: node(1),
            message: wire(1),
        };
        network.handle(at(0), NetworkInput::FromWire(good));
        let outputs = outputs(&mut network);
        assert!(
            matches!(outputs.as_slice(), [NetworkOutput::Received(received)]
            if received.sender == node(1) && received.message == message(1))
        );
    }

    #[test]
    fn a_prioritized_message_keeps_its_priority_on_the_wire() {
        let mut network: Bytes_ = network();
        let request = outbound(nodes(&[2]), 1).with_priority(WirePriority::High);
        network.handle(at(0), NetworkInput::Send(request));
        let outputs = outputs(&mut network);
        let [NetworkOutput::ToWire(sent)] = outputs.as_slice() else {
            panic!("one wire message");
        };
        assert_eq!(sent.qos, WirePriority::High);
    }

    // a slot's broadcast repeats after the slot halts, and stops at the cap
    #[test]
    fn a_repeat_stops_at_cap_agreed_and_not_at_completed() {
        for until in [RepeatUntil::Commit(SLOT), RepeatUntil::CapAdvanced(SLOT)] {
            let mut network: Bytes_ = network();
            let vote = outbound(validators(&[0, 1]), 1).repeat_until(until);
            network.handle(at(0), NetworkInput::Send(vote));
            assert_eq!(
                summary(outputs(&mut network)),
                summary(vec![to_wire(ids(&[1]), wire(1)), own(1)])
            );

            assert_eq!(network.next_due(), Some(at(5_000)));
            network.handle_due(at(5_000));
            assert_eq!(
                summary(outputs(&mut network)),
                summary(vec![to_wire(ids(&[1]), wire(1))])
            );

            // the slot halts locally, and the repeats go on
            let completed = SlotLifecycle::Completed { slot: SLOT };
            network.handle(at(6_000), NetworkInput::Lifecycle(completed));
            network.handle_due(at(10_000));
            assert_eq!(outputs(&mut network).len(), 1);

            // a cap at the slot does not stop it, one past does
            let cap = SlotLifecycle::CapAgreed { cap: SLOT };
            network.handle(at(11_000), NetworkInput::Lifecycle(cap));
            network.handle_due(at(15_000));
            assert_eq!(outputs(&mut network).len(), 1);

            let cap = SlotLifecycle::CapAgreed { cap: Slot(4) };
            network.handle(at(16_000), NetworkInput::Lifecycle(cap));
            network.handle_due(at(20_000));
            assert!(outputs(&mut network).is_empty());
            assert_eq!(network.next_due(), None);
        }
    }

    // deviation(F-repeat-supersede): a run that grows is repeated in its
    // last form only
    #[test]
    fn a_keyed_cadence_message_replaces_its_predecessor() {
        let mut network: Typed = network();
        // runs from slot 2: [2, 4], then [2, 7]; and an unkeyed message
        for (at_ms, value) in [(0, 204), (0, 5), (1_000, 207)] {
            let until = RepeatUntil::CapAdvanced(Slot(value));
            let send = outbound(validators(&[1, 2]), value).repeat_until(until);
            network.handle(at(at_ms), NetworkInput::Send(send));
        }
        outputs(&mut network);

        let repeated = |network: &mut Typed| -> Vec<Msg> {
            let wires = outputs(network).into_iter().map(|output| match output {
                NetworkOutput::ToWire(outbound) => outbound.message,
                NetworkOutput::Received(_) => panic!("a repeat is not a loopback"),
            });
            wires.collect()
        };
        network.handle_due(at(5_000));
        assert_eq!(repeated(&mut network), vec![message(5)]);
        network.handle_due(at(6_000));
        assert_eq!(repeated(&mut network), vec![message(207)]);
    }

    // deviation(F-cs-cumulative): a chain vote covers the chain below its
    // cap, so the vote for a higher cap is the only one of them repeated;
    // a Cadence message under the same slot is left alone
    #[test]
    fn a_chain_vote_replaces_the_earlier_ones() {
        use monad_pq_api::chain_sync::{ChainHash, ChainSyncMessage, ChainVote};

        let vote = |cap: u64| {
            AppMessage::ChainSync(ChainSyncMessage::ChainVote(ChainVote {
                cap: Slot(cap),
                chain_hash: ChainHash([cap as u8; 32]),
            }))
        };
        let mut network: Typed = network();
        for (at_ms, cap) in [(0, 5), (1_000, 6), (2_000, 40)] {
            let send = Outbound {
                to: validators(&[1, 2]),
                message: vote(cap),
                qos: Qos::default(),
            };
            let until = RepeatUntil::CapAdvanced(Slot(cap - 1));
            network.handle(at(at_ms), NetworkInput::Send(send.repeat_until(until)));
        }
        let until = RepeatUntil::CapAdvanced(Slot(39));
        let cadence = outbound(validators(&[1, 2]), 5).repeat_until(until);
        network.handle(at(2_000), NetworkInput::Send(cadence));
        outputs(&mut network);

        let repeated = |network: &mut Typed| -> Vec<Msg> {
            let wires = outputs(network).into_iter().map(|output| match output {
                NetworkOutput::ToWire(outbound) => outbound.message,
                NetworkOutput::Received(_) => panic!("a repeat is not a loopback"),
            });
            wires.collect()
        };
        network.handle_due(at(5_000));
        assert!(repeated(&mut network).is_empty());
        network.handle_due(at(7_000));
        assert_eq!(repeated(&mut network), vec![vote(40), message(5)]);
        // the cap past the vote's ends its repeats
        let cap = SlotLifecycle::CapAgreed { cap: Slot(40) };
        network.handle(at(8_000), NetworkInput::Lifecycle(cap));
        network.handle_due(at(12_000));
        assert!(repeated(&mut network).is_empty());
    }

    #[test]
    fn a_fragmentable_message_repeats_and_one_past_the_maximum_does_not() {
        use crate::wire::MAX_MESSAGE_LEN;

        for (len, repeats) in [(MAX_MESSAGE_LEN, true), (MAX_MESSAGE_LEN + 1, false)] {
            let mut network: Bytes_ = network();
            let large = WireMessage::Cadence(Bytes::from(vec![0; len]));
            assert_eq!(large.fits(), repeats);
            let to = ids(&[1]);
            let qos = Qos::default();
            let vote = Outbound {
                to,
                message: large,
                qos,
            };
            let vote = vote.repeat_until(RepeatUntil::CapAdvanced(SLOT));
            // a raw wire message cannot be sent through `Send`; deliver directly
            network.deliver(at(0), vote.to, vote.message, vote.qos, None);
            assert_eq!(outputs(&mut network).len(), 1);
            let completed = SlotLifecycle::Completed { slot: SLOT };
            network.handle(at(0), NetworkInput::Lifecycle(completed));
            assert_eq!(network.next_due().is_some(), repeats);
        }
    }

    #[test]
    fn a_message_without_a_repeat_rule_or_a_repeater_is_sent_once() {
        let mut network: Bytes_ = network();
        network.handle(at(0), NetworkInput::Send(outbound(nodes(&[1]), 1)));
        assert_eq!(network.next_due(), None);

        let mut bare: Bytes_ = Network::new(node(0), epoch(3));
        let vote = outbound(nodes(&[1]), 1).repeat_until(RepeatUntil::Commit(SLOT));
        bare.handle(at(0), NetworkInput::Send(vote));
        assert_eq!(bare.next_due(), None);
    }

    // deviation(F-repeat-backoff)
    #[test]
    fn the_first_cadence_message_of_a_validator_ends_the_back_off_of_its_slot() {
        let from = |sender: u64, message: WireMessage| {
            NetworkInput::FromWire(WireInbound {
                sender: node(sender),
                message,
            })
        };
        let mut network: Bytes_ = network();
        let vote = outbound(validators(&[0, 1, 2]), 1).repeat_until(RepeatUntil::CapAdvanced(SLOT));
        network.handle(at(0), NetworkInput::Send(vote));
        // the interval four times, then twice it, then the limit
        for due in [5_000, 10_000, 15_000, 20_000, 30_000] {
            assert_eq!(network.next_due(), Some(at(due)));
            network.handle_due(at(due));
        }
        assert_eq!(network.next_due(), Some(at(50_000)));
        outputs(&mut network);

        // no progress: this node's id, a node outside the table, another
        // slot, another kind of message, a malformed message
        let other_slot = wire(SLOT.0 + 1);
        let chain_sync = WireMessage::ChainSync(wire(SLOT.0).payload().clone());
        let junk = WireMessage::Cadence(Bytes::from_static(b"junk"));
        network.handle(at(31_000), from(0, wire(SLOT.0)));
        network.handle(at(31_000), from(7, wire(SLOT.0)));
        network.handle(at(31_000), from(1, other_slot));
        network.handle(at(31_000), from(1, chain_sync));
        network.handle(at(31_000), from(1, junk));
        assert_eq!(network.next_due(), Some(at(50_000)));

        // a validator on the slot: back to the interval after the last send
        network.handle(at(32_000), from(1, wire(SLOT.0)));
        assert_eq!(network.next_due(), Some(at(35_000)));
        // its next message is no progress
        for due in [35_000, 40_000, 45_000, 50_000, 60_000] {
            network.handle(at(due - 1), from(1, wire(SLOT.0)));
            assert_eq!(network.next_due(), Some(at(due)));
            network.handle_due(at(due));
        }
        assert_eq!(network.next_due(), Some(at(80_000)));
        // the other validator, late: the repeat is due at once
        network.handle(at(70_000), from(2, wire(SLOT.0)));
        assert_eq!(network.next_due(), Some(at(65_000)));
    }
}
