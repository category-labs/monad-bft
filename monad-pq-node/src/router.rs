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

use std::collections::BTreeSet;

use monad_mcp_common::{
    FinalizationPath, Inbound, Lanes, Outbound, ProposalScope, Qos, Recipients, RepeatUntil, Slot,
    Timestamp, WirePriority, spec::ValidatorData as _,
};
use monad_mcp_ledger::Tx;
use monad_mcp_node::{
    EpochHandle, Sink,
    component::{ProposingInput, ProposingOutput},
    network::{NetworkInput, NetworkOutput, WireAppMessage, WireInbound, WireOutbound},
};
use monad_pq_chorus::{Evidence, PqEvent, PqMessage, PqPath};

use crate::{
    cadence::{CadenceMessage, SlotLifecycle, conductor::ConductorMessage},
    cap_guard::CapGuard,
    common::NodeId,
    component::{
        PqCadenceInput, PqCadenceOutput, PqCadenceWireMsg, PqDAInput, PqFinalizationInput,
    },
    da::{DAOutput, ProposalScheme},
    finalization::{PqFinal, PqFinalizedSlot},
    forward::{ForwardConfig, TxIngress, TxRoute},
    wire::{self, PqAppMessage, SlotWire},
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
pub struct ChainGate {
    finalized: BTreeSet<Slot>,
    prefix: Slot,
    conductor: Slot,
    fed: Slot,
}

impl Default for ChainGate {
    fn default() -> Self {
        Self {
            finalized: BTreeSet::new(),
            prefix: Slot::MIN,
            conductor: Slot::MIN,
            fed: Slot::MIN,
        }
    }
}

impl ChainGate {
    // the new gate cap, if it grew
    pub fn on_final(&mut self, slot: Slot) -> Option<Slot> {
        if slot >= self.prefix {
            self.finalized.insert(slot);
        }
        self.advance()
    }

    pub fn on_conductor_cap(&mut self, cap: Slot) -> Option<Slot> {
        self.conductor = self.conductor.max(cap);
        self.advance()
    }

    fn advance(&mut self) -> Option<Slot> {
        self.prefix = self.prefix.max(self.conductor);
        self.finalized = self.finalized.split_off(&self.prefix);
        while self.finalized.remove(&self.prefix) {
            self.prefix = Slot(self.prefix.0 + 1);
        }
        (self.prefix > self.fed).then(|| {
            self.fed = self.prefix;
            self.prefix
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
    // restart guard: the node keeps no memory, so it abstains from every slot
    // whose deadline is before this, which it may have acted in pre-crash
    abstain_before: Option<Timestamp>,
    // the first slot opened with a deadline at or after the guard; votes can
    // precede their slot's Opened (cadence flushes messages first)
    first_acting: Option<Slot>,
    // filters peers' CapAdvance before the conductor trusts one (pq-cadence.md D13)
    cap_guard: Option<CapGuard>,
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
            abstain_before: None,
            first_acting: None,
            cap_guard: None,
        }
    }

    // a peer CapAdvance reaches the conductor only through `guard`
    pub fn with_cap_guard(mut self, guard: CapGuard) -> Self {
        self.cap_guard = Some(guard);
        self
    }

    // abstain (no proposal, vote, path vote or Coda) from every slot whose
    // deadline is before `until`; Finalized still goes out
    pub fn set_boot_guard(&mut self, until: Timestamp) {
        self.abstain_before = Some(until);
        self.ingress.set_guard(self.first_acting);
    }

    // whether the slot opened with this deadline is guarded; the first one
    // that is not becomes first_acting (deadlines rise with the slot)
    fn guard_on_open(&mut self, slot: Slot, deadline: Timestamp) -> bool {
        let Some(until) = self.abstain_before else {
            return false;
        };
        if deadline < until {
            tracing::info!(slot = slot.0, "boot guard: abstaining from slot");
            return true;
        }
        if self.first_acting.is_none() {
            tracing::info!(slot = slot.0, "boot guard: acting from slot");
            self.first_acting = Some(slot);
            self.ingress.set_guard(self.first_acting);
        }
        false
    }

    fn is_guarded(&self, slot: Slot) -> bool {
        self.abstain_before.is_some() && self.first_acting.is_none_or(|first| slot < first)
    }

    fn route_cadence(&mut self, output: PqCadenceOutput, sink: &mut impl Sink<PqRouted>) {
        match output {
            PqCadenceOutput::Outbound(outbound) => self.send_cadence(outbound, sink),

            PqCadenceOutput::Lifecycle(event) => {
                sink.send(PqRouted::DA(PqDAInput::Lifecycle(event)));
                // the network ends its repeats on these
                sink.send(PqRouted::Network(NetworkInput::Lifecycle(event)));
                match event {
                    SlotLifecycle::Opened { slot, deadline } => {
                        self.ingress.on_slot_open(slot, deadline);
                        if !self.guard_on_open(slot, deadline) {
                            let input = ProposingInput::Lifecycle(event);
                            sink.send(PqRouted::Proposing(input));
                        }
                    }
                    SlotLifecycle::Completed { .. } => {}
                    SlotLifecycle::CapAdvance { cap } => {
                        tracing::debug!(cap = cap.0, "chain advanced");
                        if let Some(cap) = self.gate.on_conductor_cap(cap) {
                            sink.send(PqRouted::Proposing(cap_advance(cap)));
                        }
                    }
                }
                sink.send(PqRouted::Finalization(PqFinalizationInput::Lifecycle(
                    event,
                )));
            }

            PqCadenceOutput::DACommand(slot, command) => {
                sink.send(PqRouted::DA(PqDAInput::Command(slot, command)));
            }

            PqCadenceOutput::Event(at, slot, event) => self.route_event(at, slot, event, sink),

            // §7: after halt only Finalized stays alive, in the network's
            // repeater (see send_cadence)
            PqCadenceOutput::Halted(at, slot, halt) => {
                let path = halt.path();
                tracing::info!(slot = slot.0, at = at.as_nanos(), ?path, "halted");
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
                if let Some(cap) = self.gate.on_final(slot) {
                    sink.send(PqRouted::Proposing(cap_advance(cap)));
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

    // §7: votes (Coda's too) and Finalized go High; repeats of Finalized (until
    // cap > slot + certificate_retention) go Regular, and udp ignores priority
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
        if let CadenceMessage::Slot(slot_message) = &message {
            match slot_message.message {
                PqMessage::Vote(_) | PqMessage::PathVote(_) | PqMessage::Coda(_) => {
                    // dropped for loopback too: our tally must not count a vote
                    // that may contradict one sent before a crash
                    if self.is_guarded(slot_message.slot) {
                        tracing::trace!(slot = slot_message.slot.0, "boot guard: vote dropped");
                        return;
                    }
                    qos.priority = WirePriority::High;
                }
                PqMessage::Finalized(_) => {
                    qos.priority = WirePriority::High;
                    let slot = slot_message.slot;
                    qos.repeat_until
                        .get_or_insert(RepeatUntil::CapAdvanced(slot));
                }
            }
        }

        let (to, loopback) = self.split_self(to);
        if !to.is_empty() {
            let payloads = self.wire.encode(&message);
            // the repeater keeps one certificate frame per slot, which would be
            // the last fragment alone; validate keeps Finalized to one frame
            if payloads.len() > 1
                && let Some(RepeatUntil::CapAdvanced(_)) = qos.repeat_until
            {
                qos.repeat_until = None;
                tracing::warn!(
                    kind = wire::kind(&message),
                    "a fragmented certificate is not repeated"
                );
            }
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
                let Some(mut message) = self.wire.decode(sender, payload, now) else {
                    return;
                };
                if let (
                    Some(guard),
                    CadenceMessage::Conductor(ConductorMessage::CapAdvance(advance)),
                ) = (&mut self.cap_guard, &mut message)
                {
                    let Some(cap) = guard.admit(now, sender, advance.cap) else {
                        return;
                    };
                    advance.cap = cap;
                }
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
    use super::*;
    use crate::{
        config::PqNodeConfig,
        forward,
        wire::{largest_messages, slot_message},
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
            let expected = match &message {
                PqMessage::Vote(_) | PqMessage::PathVote(_) | PqMessage::Coda(_) => Qos {
                    priority: WirePriority::High,
                    repeat_until: None,
                },
                PqMessage::Finalized(_) => Qos {
                    priority: WirePriority::High,
                    repeat_until: Some(RepeatUntil::CapAdvanced(slot)),
                },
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
        let opened = SlotLifecycle::Opened {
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

    fn open(router: &mut PqNodeRouter, slot: u64, deadline: Timestamp) -> Vec<PqRouted> {
        let opened = SlotLifecycle::Opened {
            slot: Slot(slot),
            deadline,
        };
        let mut routed = Vec::new();
        let output = PqCadenceOutput::Lifecycle(opened);
        router.route(Timestamp::GENESIS, PqEffect::Cadence(output), &mut routed);
        routed
    }

    // (network sends, loopback inputs) of a slot message to a peer and to us
    fn send_to_peer_and_self(
        router: &mut PqNodeRouter,
        slot: u64,
        message: PqMessage,
    ) -> (usize, usize) {
        let me = router.me;
        let outbound = Outbound {
            to: Recipients::Nodes(vec![me, NodeId::dummy(1)]),
            message: slot_message(Slot(slot), message),
            qos: Qos::default(),
        };
        let mut routed = Vec::new();
        let output = PqCadenceOutput::Outbound(outbound);
        router.route(Timestamp::GENESIS, PqEffect::Cadence(output), &mut routed);
        let sent = routed
            .iter()
            .filter(|routed| matches!(routed, PqRouted::Network(NetworkInput::Send(_))))
            .count();
        let looped = routed
            .iter()
            .filter(|routed| matches!(routed, PqRouted::Cadence(PqCadenceInput::Message(_))))
            .count();
        (sent, looped)
    }

    fn slot_open_sent(routed: &[PqRouted]) -> bool {
        routed.iter().any(|routed| {
            matches!(
                routed,
                PqRouted::Proposing(ProposingInput::Lifecycle(SlotLifecycle::Opened { .. }))
            )
        })
    }

    fn is_vote(message: &PqMessage) -> bool {
        matches!(
            message,
            PqMessage::Vote(_) | PqMessage::PathVote(_) | PqMessage::Coda(_)
        )
    }

    fn config() -> PqNodeConfig {
        PqNodeConfig::single_node(0, Timestamp::from_millis(1_000), "unused-ledger")
    }

    // every variant, so no case below is vacuous
    fn messages() -> Vec<PqMessage> {
        let messages = largest_messages(5, 32);
        assert!(messages.iter().any(|m| matches!(m, PqMessage::Vote(_))));
        assert!(messages.iter().any(|m| matches!(m, PqMessage::PathVote(_))));
        assert!(messages.iter().any(|m| matches!(m, PqMessage::Coda(_))));
        assert!(
            messages
                .iter()
                .any(|m| matches!(m, PqMessage::Finalized(_)))
        );
        messages
    }

    #[test]
    fn without_a_boot_guard_every_slot_is_acted_in() {
        let mut router = router(&config());
        assert!(slot_open_sent(&open(
            &mut router,
            3,
            Timestamp::from_millis(10)
        )));
        for message in messages() {
            let (sent, looped) = send_to_peer_and_self(&mut router, 3, message);
            assert!(sent >= 1);
            assert_eq!(looped, 1);
        }
    }

    #[test]
    fn the_boot_guard_abstains_from_slots_due_before_it() {
        let until = Timestamp::from_millis(500);
        let mut router = router(&config());
        router.set_boot_guard(until);

        let routed = open(&mut router, 3, Timestamp::from_millis(400));
        assert!(!slot_open_sent(&routed));
        // the rest of the lifecycle is unchanged
        assert!(routed.iter().any(|r| matches!(r, PqRouted::DA(_))));
        assert!(
            routed
                .iter()
                .any(|r| matches!(r, PqRouted::Finalization(_)))
        );
        assert!(
            routed
                .iter()
                .any(|r| matches!(r, PqRouted::Network(NetworkInput::Lifecycle(_))))
        );

        // until a slot opens past the guard, every slot is guarded, even one
        // whose vote precedes its Opened
        assert_guarded(&mut router, &[3, 5], true);

        // a deadline at the guard is no longer guarded
        assert!(slot_open_sent(&open(&mut router, 4, until)));
        assert_guarded(&mut router, &[2, 3], true);
        // slot 6 has not opened yet, but rises past the first acting slot
        assert_guarded(&mut router, &[4, 6], false);
    }

    fn assert_guarded(router: &mut PqNodeRouter, slots: &[u64], guarded: bool) {
        for message in messages() {
            let vote = is_vote(&message);
            for slot in slots {
                let (sent, looped) = send_to_peer_and_self(router, *slot, message.clone());
                if vote && guarded {
                    assert_eq!((sent, looped), (0, 0), "a guarded vote is dropped");
                } else {
                    assert!(
                        sent >= 1,
                        "slot {slot}: Finalized or an unguarded vote goes out"
                    );
                    assert_eq!(looped, 1);
                }
            }
        }
    }

    #[test]
    fn the_gate_follows_the_contiguous_local_prefix() {
        let mut gate = ChainGate::default();
        assert_eq!(gate.on_final(Slot(1)), None);
        assert_eq!(gate.on_final(Slot(0)), Some(Slot(2)));
        assert_eq!(gate.on_final(Slot(3)), None);
        assert_eq!(gate.on_final(Slot(2)), Some(Slot(4)));
        // a duplicate or stale final changes nothing
        assert_eq!(gate.on_final(Slot(2)), None);
    }

    #[test]
    fn the_conductor_cap_lifts_the_gate_over_skipped_slots() {
        let mut gate = ChainGate::default();
        assert_eq!(gate.on_final(Slot(6)), None);
        assert_eq!(gate.on_conductor_cap(Slot(5)), Some(Slot(5)));
        assert_eq!(gate.on_final(Slot(5)), Some(Slot(7)));
        // a cap behind the local prefix is ignored
        assert_eq!(gate.on_conductor_cap(Slot(3)), None);
        assert_eq!(gate.on_final(Slot(7)), Some(Slot(8)));
        assert_eq!(gate.on_conductor_cap(Slot(10)), Some(Slot(10)));
    }
}
