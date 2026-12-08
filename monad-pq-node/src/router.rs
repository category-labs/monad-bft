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

//! The wiring of the pq node's effects (monad-mcp-node's router, with the
//! slot observer channel of §3.2 and the cadence wire of §6.4).

use monad_mcp_common::{
    FinalizationPath, Inbound, Lanes, Outbound, ProposalScope, Qos, Recipients, Slot, Timestamp,
    WirePriority, spec::ValidatorData as _,
};
use monad_mcp_ledger::Tx;
use monad_mcp_node::{
    EpochHandle, Sink,
    component::{ProposingInput, ProposingOutput},
    network::{NetworkInput, NetworkOutput, WireAppMessage, WireInbound, WireOutbound},
};
use monad_pq_chorus::{
    Evidence, PqEvent, PqPath,
    schedule::{Lifecycle, ScheduleMessage},
};

use crate::{
    cadence::{CadenceMessage, SlotLifecycle},
    common::NodeId,
    component::{
        PqCadenceInput, PqCadenceOutput, PqCadenceWireMsg, PqDAInput, PqFinalizationInput,
    },
    da::{DAOutput, ProposalScheme},
    finalization::{PqFinal, PqFinalizedSlot},
    forward::{ForwardConfig, TxIngress, TxRoute},
    wire::{PqAppMessage, SlotWire},
};

pub type PqNetworkInput = NetworkInput<PqAppMessage, WireAppMessage>;
pub type PqNetworkOutput = NetworkOutput<PqAppMessage, WireAppMessage>;

// everything the wiring takes in, named by where it comes from
pub enum PqEffect {
    Transport(WireInbound<WireAppMessage>),
    Network(PqNetworkOutput),
    Cadence(PqCadenceOutput),
    DA(DAOutput),
    Proposing(ProposingOutput),
    Finalization(PqFinalizedSlot),
}

// everything the wiring can emit, named by where it goes
pub enum PqRouted {
    Cadence(PqCadenceInput),
    DA(PqDAInput),
    Finalization(PqFinalizationInput),
    Proposing(ProposingInput),
    Network(PqNetworkInput),
    Transport(WireOutbound<WireAppMessage>),
    Ledger(PqFinalizedSlot),
    Evidence(Slot, Evidence),
}

// The wiring of effects.
pub trait PqRouter {
    fn route(&mut self, now: Timestamp, effect: PqEffect, sink: &mut impl Sink<PqRouted>);
}

// The local finalization prefix for the proposal planner (§3.4): every slot
// below it finalized here, or was closed by the conductor.
// the in-order finalized prefix: the runtime's appended log
pub struct ChainGate {
    prefix: Slot,
}

impl Default for ChainGate {
    fn default() -> Self {
        Self { prefix: Slot::MIN }
    }
}

impl ChainGate {
    // the new gate cap, if it grew
    pub fn on_appended(&mut self, slot: Slot) -> Option<Slot> {
        let next = Slot(slot.0 + 1);
        (next > self.prefix).then(|| {
            self.prefix = next;
            next
        })
    }
}

pub struct PqNodeRouter {
    // this node
    me: NodeId,
    epoch_handle: EpochHandle,
    // the scheme our proposals go to DA under
    proposal_scheme: ProposalScheme,
    wire: Box<dyn SlotWire>,
    gate: ChainGate,
    ingress: TxIngress,
    // after a restart: the first slot this node acts in, until it opens
    passive_until: Option<Slot>,
}

impl PqNodeRouter {
    pub fn new(
        me: NodeId,
        epoch_handle: EpochHandle,
        proposal_scheme: ProposalScheme,
        wire: Box<dyn SlotWire>,
        forward: ForwardConfig,
    ) -> Self {
        Self {
            me,
            ingress: TxIngress::new(me, forward),
            epoch_handle,
            proposal_scheme,
            wire,
            gate: ChainGate::default(),
            passive_until: None,
        }
    }

    // after a restart the runtime keeps the slots below `first_active`
    // passive (no proposal, no vote): no lane to forward txs to here. The
    // schedule is fixed, so the tx horizon runs from its deadline before
    // any slot opens
    pub fn set_first_active(&mut self, first_active: Slot, deadline: Timestamp) {
        self.ingress.set_guard(Some(first_active));
        self.ingress.on_slot_open(first_active, deadline);
        self.passive_until = Some(first_active);
    }

    fn lifecycle(&mut self, event: SlotLifecycle, sink: &mut impl Sink<PqRouted>) {
        sink.send(PqRouted::DA(PqDAInput::Lifecycle(event)));
        sink.send(PqRouted::Network(NetworkInput::Lifecycle(event)));
        sink.send(PqRouted::Finalization(PqFinalizationInput::Lifecycle(
            event,
        )));
    }

    fn route_cadence(&mut self, output: PqCadenceOutput, sink: &mut impl Sink<PqRouted>) {
        match output {
            PqCadenceOutput::Outbound(outbound) => self.send_cadence(outbound, sink),

            PqCadenceOutput::Lifecycle(event) => match event {
                Lifecycle::Opened { slot, deadline } => {
                    if self.passive_until.is_some_and(|first| slot >= first) {
                        self.passive_until = None;
                        tracing::info!(slot = slot.0, "boot guard: acting from slot");
                    }
                    self.lifecycle(SlotLifecycle::Opened { slot, deadline }, sink);
                    self.ingress.on_slot_open(slot, deadline);
                    // the planner drops a seal whose time passed (a slot
                    // opened late, after a stall)
                    let opened = SlotLifecycle::Opened { slot, deadline };
                    sink.send(PqRouted::Proposing(ProposingInput::Lifecycle(opened)));
                }
                // DA retrieves the committed proposals of the slot; it is
                // not open: no proposal, no tx routing
                Lifecycle::Materialized { slot, deadline } => {
                    self.lifecycle(SlotLifecycle::Opened { slot, deadline }, sink);
                }
                Lifecycle::Declined { slots } => {
                    tracing::debug!(from = slots.from().0, to = slots.to().0, "declined");
                }
                Lifecycle::CapAdvance { cap } => {
                    tracing::debug!(cap = cap.0, "cap advanced");
                    self.lifecycle(SlotLifecycle::CapAdvance { cap }, sink);
                }
            },

            PqCadenceOutput::DACommand(slot, command) => {
                sink.send(PqRouted::DA(PqDAInput::Command(slot, command)));
            }

            PqCadenceOutput::Event(at, slot, event) => self.route_event(at, slot, event, sink),

            // after halt nothing of the slot is retransmitted (the runtime
            // drops the instance; finalized_repeats defaults to 0, and there
            // is no network repeater): a laggard learns the outcome from
            // Status serving (design §10, R-8)
            PqCadenceOutput::Halted(at, slot, halt) => {
                let path = halt.path();
                tracing::info!(slot = slot.0, at = at.as_nanos(), ?path, "halted");
                self.lifecycle(SlotLifecycle::Completed { slot }, sink);
            }

            // the ledger and the planner's chain follow the gapless log
            PqCadenceOutput::Appended { slot, .. } => {
                if let Some(cap) = self.gate.on_appended(slot) {
                    sink.send(PqRouted::Proposing(cap_advance(cap)));
                }
            }
        }
    }

    fn route_event(
        &mut self,
        at: Timestamp,
        slot: Slot,
        event: PqEvent,
        sink: &mut impl Sink<PqRouted>,
    ) {
        match event {
            PqEvent::Speculative { .. } => {
                tracing::debug!(slot = slot.0, at = at.as_nanos(), "speculated");
                let input = PqFinalizationInput::Speculative(at, slot);
                sink.send(PqRouted::Finalization(input));
            }
            PqEvent::Final {
                metablock,
                path,
                at_view,
                path_votes,
            } => {
                let committed: Vec<bool> = metablock
                    .as_ref()
                    .into_iter()
                    .map(|entry| entry.root().is_some())
                    .collect();
                let count = committed.iter().filter(|positive| **positive).count();
                tracing::debug!(slot = slot.0, ?path, committed = count, "pq final");
                self.ingress.on_final(&self.epoch_handle, slot, &committed);

                // settles the mempool's lanes of the slot
                match Lanes::from_vec(committed) {
                    Some(committed) => {
                        let input = ProposingInput::Finalized(slot, committed, planner_path(path));
                        sink.send(PqRouted::Proposing(input));
                    }
                    None => tracing::warn!(slot = slot.0, "a metablock wider than the lanes"),
                }

                let finalized = PqFinal {
                    metablock,
                    path,
                    at_view,
                    path_votes,
                };
                let input = PqFinalizationInput::Final(at, slot, finalized);
                sink.send(PqRouted::Finalization(input));
            }
            PqEvent::Evidence(evidence) => sink.send(PqRouted::Evidence(slot, evidence)),
        }
    }

    // §7: votes (Coda's and ranges too) and Finalized go High, Status
    // Regular; nothing is repeated by the network (the runtime retransmits),
    // and udp ignores priority
    fn send_cadence(
        &mut self,
        outbound: Outbound<PqCadenceWireMsg>,
        sink: &mut impl Sink<PqRouted>,
    ) {
        let Outbound {
            to,
            message,
            mut qos,
        } = outbound;
        qos.priority = match &message {
            CadenceMessage::Conductor(ScheduleMessage::Status { .. }) => WirePriority::Regular,
            _ => WirePriority::High,
        };

        let (to, loopback) = self.split_self(to);
        if !to.is_empty() {
            let payloads = self.wire.encode(&message);
            for payload in payloads {
                let message = PqAppMessage::Cadence(payload);
                let outbound = Outbound {
                    to: to.clone(),
                    message,
                    qos,
                };
                sink.send(PqRouted::Network(NetworkInput::Send(outbound)));
            }
        }
        if loopback {
            // a message we authored needs no decoding
            let sender = self.me;
            let input = PqCadenceInput::Message(Inbound { sender, message });
            sink.send(PqRouted::Cadence(input));
        }
    }

    // the recipients without this node, and whether it was one of them; our
    // index is the one in the epoch of the slot
    fn split_self(&self, to: Recipients) -> (Recipients, bool) {
        let me = self.me;
        match to {
            Recipients::Validators(slot, mut validators) => {
                let index = self
                    .epoch_handle
                    .validators_at(slot)
                    .ok()
                    .and_then(|validators| validators.index_of(&me));
                let loopback = index.is_some_and(|index| validators.remove(index));
                (Recipients::Validators(slot, validators), loopback)
            }
            Recipients::Node(node) if node == me => (Recipients::default(), true),
            Recipients::Node(node) => (Recipients::Node(node), false),
            Recipients::Nodes(mut nodes) => {
                let loopback = nodes.contains(&me);
                nodes.retain(|node| *node != me);
                (Recipients::Nodes(nodes), loopback)
            }
        }
    }

    fn route_inbound(
        &mut self,
        now: Timestamp,
        inbound: Inbound<PqAppMessage, NodeId>,
        sink: &mut impl Sink<PqRouted>,
    ) {
        let Inbound { sender, message } = inbound;
        match message {
            PqAppMessage::Cadence(payload) => {
                let Some(message) = self.wire.decode(sender, payload, now) else {
                    return;
                };
                // D12 assumes authenticated links; the udp transport only
                // binds the sender id to its configured source address
                let input = PqCadenceInput::Message(Inbound { sender, message });
                sink.send(PqRouted::Cadence(input));
            }
            PqAppMessage::Chunk(message) => {
                let input = PqDAInput::Envelope(Inbound { sender, message });
                sink.send(PqRouted::DA(input));
            }
            PqAppMessage::ChunkRequest(message) => {
                let input = PqDAInput::ChunkRequest(Inbound { sender, message });
                sink.send(PqRouted::DA(input));
            }
            PqAppMessage::Tx(tx) => match self.ingress.client(&self.epoch_handle, now, &tx) {
                TxRoute::Pool => pool(now, sender, tx, sink),
                TxRoute::Forward(to) => {
                    let hash = hex::encode(tx.hash());
                    tracing::debug!(?to, hash, "forwarding a client tx");
                    let outbound = Outbound {
                        to: Recipients::Node(to),
                        message: PqAppMessage::ForwardedTx(tx),
                        qos: Qos::default(),
                    };
                    sink.send(PqRouted::Network(NetworkInput::Send(outbound)));
                }
                TxRoute::Drop => tracing::debug!(?sender, "client tx already committed, dropped"),
            },
            PqAppMessage::ForwardedTx(tx) => {
                match self.ingress.forwarded(&self.epoch_handle, now, sender, &tx) {
                    TxRoute::Pool => pool(now, sender, tx, sink),
                    // only under a boot guard
                    TxRoute::Forward(to) => {
                        tracing::debug!(?to, "boot guard: forwarding a forwarded tx");
                        let outbound = Outbound {
                            to: Recipients::Node(to),
                            message: PqAppMessage::ForwardedTx(tx),
                            qos: Qos::default(),
                        };
                        sink.send(PqRouted::Network(NetworkInput::Send(outbound)));
                    }
                    TxRoute::Drop => tracing::debug!(?sender, "forwarded tx dropped"),
                }
            }
        }
    }

    fn route_proposal(&self, output: ProposingOutput, sink: &mut impl Sink<PqRouted>) {
        let ProposingOutput {
            proposal,
            send_order,
        } = output;
        tracing::info!(
            slot = proposal.slot.0,
            lane = usize::from(proposal.lane),
            len = proposal.payload.len(),
            "proposing"
        );
        let input = PqDAInput::Propose {
            scheme: self.proposal_scheme,
            proposal,
            send_order,
        };
        sink.send(PqRouted::DA(input));
    }
}

impl PqRouter for PqNodeRouter {
    fn route(&mut self, now: Timestamp, effect: PqEffect, sink: &mut impl Sink<PqRouted>) {
        match effect {
            PqEffect::Transport(inbound) => {
                sink.send(PqRouted::Network(NetworkInput::FromWire(inbound)));
            }
            PqEffect::Network(NetworkOutput::ToWire(outbound)) => {
                sink.send(PqRouted::Transport(outbound));
            }
            PqEffect::Network(NetworkOutput::Received(inbound)) => {
                self.route_inbound(now, inbound, sink);
            }
            PqEffect::Cadence(output) => self.route_cadence(output, sink),
            PqEffect::DA(output) => route_da(now, output, sink),
            PqEffect::Proposing(output) => self.route_proposal(output, sink),
            PqEffect::Finalization(finalized) => {
                let committed = finalized.proposals.as_ref().into_iter().flatten();
                self.ingress.on_committed(finalized.slot, committed);
                sink.send(PqRouted::Ledger(finalized));
            }
        }
    }
}

fn pool(now: Timestamp, from: NodeId, tx: Tx, sink: &mut impl Sink<PqRouted>) {
    let input = ProposingInput::Tx { at: now, from, tx };
    sink.send(PqRouted::Proposing(input));
}

// every slot strictly below cap is finalized
fn cap_advance(cap: Slot) -> ProposingInput {
    ProposingInput::Lifecycle(SlotLifecycle::CapAdvance { cap })
}

// the planner's two paths: Coda and the gadget are both the fallback
pub fn planner_path(path: PqPath) -> FinalizationPath {
    match path {
        PqPath::Fast => FinalizationPath::Fast,
        PqPath::Coda | PqPath::Gadget => FinalizationPath::Fallback,
    }
}

fn route_da(now: Timestamp, output: DAOutput, sink: &mut impl Sink<PqRouted>) {
    match output {
        DAOutput::Consensus(slot, event) => {
            sink.send(PqRouted::Cadence(PqCadenceInput::DAEvent(slot, event)));
        }
        DAOutput::Resolved {
            scope,
            pid,
            message,
        } => {
            let ProposalScope { slot, lane } = scope;
            let input = PqFinalizationInput::Resolved {
                at: now,
                slot,
                j: usize::from(lane),
                pid,
                message,
            };
            sink.send(PqRouted::Finalization(input));
        }
        // DA names its recipients by node id
        DAOutput::Send(dissemination) => {
            let Outbound { to, message, qos } = dissemination;
            let to = Recipients::Nodes(to);
            let message = PqAppMessage::Chunk(message);
            let outbound = Outbound { to, message, qos };
            sink.send(PqRouted::Network(NetworkInput::Send(outbound)));
        }
        DAOutput::Pull(request) => {
            let Outbound { to, message, qos } = request;
            let to = Recipients::Node(to);
            let message = PqAppMessage::ChunkRequest(message);
            let outbound = Outbound { to, message, qos };
            sink.send(PqRouted::Network(NetworkInput::Send(outbound)));
        }
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_chorus::schedule::SlotRange;

    use super::*;
    use crate::{
        config::PqNodeConfig,
        forward,
        wire::{largest_messages, largest_schedule_messages, slot_message},
    };

    fn router(config: &PqNodeConfig) -> PqNodeRouter {
        let handle = config.base.epoch_manager().unwrap().genesis();
        let (scheme, wire) = (config.proposal_scheme(), config.slot_wire());
        let me = config.base.node_id;
        PqNodeRouter::new(me, handle, scheme, wire, config.forward_config())
    }

    // §7: what each slot message of this node leaves with
    #[test]
    fn consensus_messages_outrank_chunk_forwarding() {
        let config = PqNodeConfig::single_node(0, Timestamp::from_millis(1_000), "unused-ledger");
        let mut router = router(&config);
        let slot = Slot(7);
        for message in largest_messages(5, 32) {
            let expected = Qos {
                priority: WirePriority::High,
                repeat_until: None,
            };
            let outbound = Outbound {
                to: Recipients::Nodes(vec![NodeId::dummy(1)]),
                message: slot_message(slot, message),
                qos: Qos::default(),
            };
            let mut routed = Vec::new();
            let output = PqCadenceOutput::Outbound(outbound);
            router.route(
                Timestamp::from_millis(0),
                PqEffect::Cadence(output),
                &mut routed,
            );
            assert!(!routed.is_empty());
            for routed in routed {
                let PqRouted::Network(NetworkInput::Send(sent)) = routed else {
                    panic!("a cadence message to a peer goes to the network");
                };
                assert_eq!(sent.qos, expected);
            }
        }
    }

    fn inbound(
        router: &mut PqNodeRouter,
        now: Timestamp,
        sender: u64,
        message: PqAppMessage,
    ) -> Vec<PqRouted> {
        let sender = NodeId::dummy(sender);
        let received = NetworkOutput::Received(Inbound { sender, message });
        let mut routed = Vec::new();
        router.route(now, PqEffect::Network(received), &mut routed);
        routed
    }

    // a client tx goes to the mempool or, one hop, to a proposer; a
    // forwarded one only to the mempool, and only from a validator
    #[test]
    fn client_txs_are_pooled_or_forwarded_once() {
        let config = forward::tests::config(0, forward::tests::VALIDATORS);
        let mut router = router(&config);
        let opened = Lifecycle::Opened {
            slot: Slot(0),
            deadline: forward::tests::deadline(0),
        };
        router.route(
            Timestamp::GENESIS,
            PqEffect::Cadence(PqCadenceOutput::Lifecycle(opened)),
            &mut Vec::new(),
        );
        let fixture = forward::tests::fixture(0, forward::tests::VALIDATORS);
        let vacant = forward::tests::find(&fixture, 0, (false, false));
        let now = forward::tests::sending_for(vacant);
        let tx = forward::tests::tx(1);

        let routed = inbound(&mut router, now, 0, PqAppMessage::Tx(tx.clone()));
        let [PqRouted::Network(NetworkInput::Send(sent))] = &routed[..] else {
            panic!("a vacant node forwards");
        };
        assert!(matches!(sent.to, Recipients::Node(to) if to != NodeId::dummy(0)));
        assert_eq!(sent.message, PqAppMessage::ForwardedTx(tx));

        let forwarded = PqAppMessage::ForwardedTx(forward::tests::tx(2));
        let routed = inbound(&mut router, now, 3, forwarded.clone());
        assert!(matches!(
            &routed[..],
            [PqRouted::Proposing(ProposingInput::Tx { .. })]
        ));
        assert!(inbound(&mut router, now, 99, forwarded).is_empty());
    }

    fn lifecycle(router: &mut PqNodeRouter, event: Lifecycle) -> Vec<PqRouted> {
        let mut routed = Vec::new();
        let output = PqCadenceOutput::Lifecycle(event);
        router.route(Timestamp::GENESIS, PqEffect::Cadence(output), &mut routed);
        routed
    }

    fn slot_open_sent(routed: &[PqRouted]) -> bool {
        routed.iter().any(|routed| {
            matches!(
                routed,
                PqRouted::Proposing(ProposingInput::Lifecycle(SlotLifecycle::Opened { .. }))
            )
        })
    }

    fn da_opened(routed: &[PqRouted]) -> bool {
        routed.iter().any(|routed| {
            matches!(
                routed,
                PqRouted::DA(PqDAInput::Lifecycle(SlotLifecycle::Opened { .. }))
            )
        })
    }

    fn config() -> PqNodeConfig {
        PqNodeConfig::single_node(0, Timestamp::from_millis(1_000), "unused-ledger")
    }

    // §8: an opened slot is proposed in; a materialized one only goes to DA
    // and the collector
    #[test]
    fn a_materialized_slot_is_opened_for_da_only() {
        let mut router = router(&config());
        let deadline = Timestamp::from_millis(10);
        let routed = lifecycle(
            &mut router,
            Lifecycle::Opened {
                slot: Slot(3),
                deadline,
            },
        );
        assert!(slot_open_sent(&routed) && da_opened(&routed));
        let routed = lifecycle(
            &mut router,
            Lifecycle::Materialized {
                slot: Slot(4),
                deadline,
            },
        );
        assert!(!slot_open_sent(&routed) && da_opened(&routed));
        let slots = SlotRange::from_range(5..9).unwrap();
        assert!(lifecycle(&mut router, Lifecycle::Declined { slots }).is_empty());
    }

    // ranges travel as votes; Status as a hint
    #[test]
    fn schedule_messages_have_their_priorities() {
        let mut router = router(&config());
        for message in largest_schedule_messages(32) {
            let expected = match message {
                ScheduleMessage::Status { .. } => WirePriority::Regular,
                _ => WirePriority::High,
            };
            let outbound = Outbound {
                to: Recipients::Nodes(vec![NodeId::dummy(1)]),
                message: CadenceMessage::Conductor(message),
                qos: Qos::default(),
            };
            let mut routed = Vec::new();
            router.route(
                Timestamp::GENESIS,
                PqEffect::Cadence(PqCadenceOutput::Outbound(outbound)),
                &mut routed,
            );
            let [PqRouted::Network(NetworkInput::Send(sent))] = &routed[..] else {
                panic!("one frame to the peer");
            };
            assert_eq!(sent.qos.priority, expected);
            assert_eq!(sent.qos.repeat_until, None);
        }
    }

    #[test]
    fn the_gate_follows_the_appended_log() {
        let mut gate = ChainGate::default();
        assert_eq!(gate.on_appended(Slot(0)), Some(Slot(1)));
        assert_eq!(gate.on_appended(Slot(1)), Some(Slot(2)));
        // a restarted log appends again: no regression
        assert_eq!(gate.on_appended(Slot(0)), None);
        assert_eq!(gate.on_appended(Slot(2)), Some(Slot(3)));
    }
}
