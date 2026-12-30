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

use monad_mcp_common::spec::ValidatorData as _;
use monad_pq_api::{
    Component, EpochHandle, Inbound, NodeId, Outbound, Qos, Recipients, Timestamp, WirePriority,
    network::{AppMessage, NetworkInput, NetworkOutput, WireInbound, WireOutbound},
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
        W: Wire<AppMessage<C>>,
    {
        let Outbound { to, message, qos } = outbound;
        let sender = self.node_id;
        // A slot of an unknown epoch has no validator table, so no recipients.
        let Some((to, loopback)) = self.resolve(&to) else {
            tracing::debug!("recipients of an unknown slot, dropped");
            return;
        };

        if !to.is_empty() {
            for wire in W::to_wire(&message) {
                self.deliver(now, to.clone(), wire, qos);
            }
        }
        if loopback {
            let own = Inbound { sender, message };
            self.outbox.push_back(NetworkOutput::Received(own));
        }
    }

    fn deliver(&mut self, now: Timestamp, to: Vec<NodeId>, message: W, qos: Qos)
    where
        W: Clone + PartialEq + Fits,
    {
        // a message the transport drops is not repeated: it would be dropped
        // and warned of at every tick
        let repeatable = message.fits();
        let until = qos.repeat_until.filter(|_| repeatable);
        if let (Some(until), Some(repeater)) = (until, &mut self.repeater) {
            let repeat = WireOutbound {
                to: to.clone(),
                message: message.clone(),
                qos: WirePriority::Regular,
            };
            repeater.record(now, until, repeat);
        }
        let to_wire = WireOutbound {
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
        W: Wire<AppMessage<C>>,
    {
        let Inbound { sender, message } = inbound;
        match W::from_wire(message) {
            Ok(message) => {
                let received = Inbound { sender, message };
                self.outbox.push_back(NetworkOutput::Received(received));
            }
            Err(error) => tracing::debug!(?sender, ?error, "malformed message"),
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

impl<C, W: Wire<AppMessage<C>>> Component for Network<C, W> {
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
    use monad_pq_api::{Slot, SlotLifecycle, SlotStage, ValidatorIndex};

    use super::*;
    use crate::{
        test_util::{Dummy, epoch, node},
        wire::WireMessage,
    };

    const FIRST_GAP: TimestampDelta = TimestampDelta::from_millis(5_000);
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
            first_gap: FIRST_GAP,
            max_gap: FIRST_GAP.checked_mul(4).unwrap(),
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

    fn repeated_until(to: Recipients, value: u64, until: SlotStage) -> Outbound<Msg> {
        let qos = Qos::default().repeat_until(until);
        outbound(to, value).with_qos(qos)
    }

    fn high(to: Recipients, value: u64) -> Outbound<Msg> {
        let qos = Qos::default().with_priority(WirePriority::High);
        outbound(to, value).with_qos(qos)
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
        let high = high(Recipients::Node(node(0)), 1);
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
        let request = high(nodes(&[2]), 1);
        network.handle(at(0), NetworkInput::Send(request));
        let outputs = outputs(&mut network);
        let [NetworkOutput::ToWire(sent)] = outputs.as_slice() else {
            panic!("one wire message");
        };
        assert_eq!(sent.qos, WirePriority::High);
    }

    // the repeat due, and what it sent
    fn repeat_due(network: &mut Bytes_) -> Vec<NetworkOutput<Msg, WireMessage>> {
        let due = network.next_due().expect("armed");
        network.handle_due(due);
        outputs(network)
    }

    #[test]
    fn a_message_until_the_halt_repeats_until_its_slot_halts() {
        let mut network: Bytes_ = network();
        let vote = repeated_until(validators(&[0, 1]), 1, SlotStage::Halted(SLOT));
        network.handle(at(0), NetworkInput::Send(vote));
        assert_eq!(
            summary(outputs(&mut network)),
            summary(vec![to_wire(ids(&[1]), wire(1)), own(1)])
        );
        assert!(network.next_due() >= Some(at(5_000)));
        assert_eq!(
            summary(repeat_due(&mut network)),
            summary(vec![to_wire(ids(&[1]), wire(1))])
        );

        // another slot halts, then this one
        let other = SlotLifecycle::Halted { slot: Slot(4) };
        network.handle(at(6_000), NetworkInput::Lifecycle(other));
        assert_eq!(repeat_due(&mut network).len(), 1);
        let halted = SlotLifecycle::Halted { slot: SLOT };
        network.handle(at(20_000), NetworkInput::Lifecycle(halted));
        assert_eq!(network.next_due(), None);
    }

    // a slot's Finalized repeats after the slot halts, and stops at the cap
    #[test]
    fn a_message_until_the_cap_repeats_after_the_halt_and_stops_at_the_cap() {
        let mut network: Bytes_ = network();
        let finalized = repeated_until(validators(&[0, 1]), 1, SlotStage::CapAgreed(SLOT));
        network.handle(at(0), NetworkInput::Send(finalized));
        outputs(&mut network);

        let halted = SlotLifecycle::Halted { slot: SLOT };
        network.handle(at(1_000), NetworkInput::Lifecycle(halted));
        assert_eq!(repeat_due(&mut network).len(), 1);

        // a cap at the slot does not stop it, one past does
        let cap = SlotLifecycle::CapAgreed { cap: SLOT };
        network.handle(at(11_000), NetworkInput::Lifecycle(cap));
        assert_eq!(repeat_due(&mut network).len(), 1);

        let cap = SlotLifecycle::CapAgreed { cap: Slot(4) };
        network.handle(at(40_000), NetworkInput::Lifecycle(cap));
        assert_eq!(network.next_due(), None);
    }

    // a message of a peer is no reason to repeat sooner
    #[test]
    fn a_received_message_does_not_move_a_repeat() {
        let mut network: Bytes_ = network();
        let vote = repeated_until(validators(&[0, 1, 2]), 1, SlotStage::Halted(SLOT));
        network.handle(at(0), NetworkInput::Send(vote));
        for _ in 0..3 {
            repeat_due(&mut network);
        }
        let due = network.next_due();

        let from_peer = WireInbound {
            sender: node(1),
            message: wire(SLOT.0),
        };
        network.handle(at(36_000), NetworkInput::FromWire(from_peer));
        assert_eq!(network.next_due(), due);
    }

    #[test]
    fn a_fragmentable_message_repeats_and_one_past_the_maximum_does_not() {
        use crate::wire::MAX_MESSAGE_LEN;

        for (len, repeats) in [(MAX_MESSAGE_LEN, true), (MAX_MESSAGE_LEN + 1, false)] {
            let mut network: Bytes_ = network();
            let large = WireMessage::Cadence(Bytes::from(vec![0; len]));
            assert_eq!(large.fits(), repeats);
            let qos = Qos::default().repeat_until(SlotStage::CapAgreed(SLOT));
            // a raw wire message cannot be sent through `Send`; deliver directly
            network.deliver(at(0), ids(&[1]), large, qos);
            assert_eq!(outputs(&mut network).len(), 1);
            let halted = SlotLifecycle::Halted { slot: SLOT };
            network.handle(at(0), NetworkInput::Lifecycle(halted));
            assert_eq!(network.next_due().is_some(), repeats);
        }
    }

    #[test]
    fn a_message_without_a_repeat_rule_or_a_repeater_is_sent_once() {
        let mut network: Bytes_ = network();
        network.handle(at(0), NetworkInput::Send(outbound(nodes(&[1]), 1)));
        assert_eq!(network.next_due(), None);

        let mut bare: Bytes_ = Network::new(node(0), epoch(3));
        let vote = repeated_until(nodes(&[1]), 1, SlotStage::Halted(SLOT));
        bare.handle(at(0), NetworkInput::Send(vote));
        assert_eq!(bare.next_due(), None);
    }
}
