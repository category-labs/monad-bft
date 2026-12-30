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

//! DA over mcp-da's `DARuntime`, driven as monad-mcp-node drives it, and the
//! check of a proposal pulled from a peer against its header.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use bytes::Bytes;
use monad_mcp_common::{
    SlotLifecycle as McpSlotLifecycle,
    spec::ProposalHeader as _,
    stub::{
        KeyPair, LeanSigProposalKeyPair, NodeCredential, NodeId, Scheme, SecpProposalKeyPair,
        TransportKeyPair, ValidatorData,
    },
};
use monad_mcp_da::stub::{
    self as mcp_da, DAConfig, DAMessage, DAOutbound, DARuntime, FirstHopDissemination,
    InvalidEncoding, validate_header,
};
use monad_pq_api::{
    ChorusDAEvent, Component, EpochHandle, Inbound, Lane, Proposal, ProposalDAEvent, ProposalId,
    ProposalScope, SignedProposalHeader, Slot, Timestamp, TimestampDelta, WirePriority,
    da::{DAInput, DAOutput},
};

// A ProposalResp of Chain Sync carries one whole proposal and must fit the
// leanudp limit of 512 KiB, so a larger proposal is invalid (F-proposal-size).
pub const MAX_PROPOSAL_LEN: usize = 400 << 10;

// The slots past CapAgreed that DA keeps, for the pulls of peers just behind.
// After that Chain Sync serves the proposal (F-da-keep).
const KEEP_AFTER_CAP: u64 = 10;

pub struct Da {
    runtime: DARuntime,
    credential: NodeCredential,
    epoch_handle: EpochHandle,
    // the headers DA reported (HeaderReceived), kept while DA keeps the slot
    headers: BTreeMap<Slot, Vec<(Lane, SignedProposalHeader)>>,
    outbox: VecDeque<DAOutput>,
}

impl Da {
    pub fn new(
        delta: TimestampDelta,
        credential: NodeCredential,
        epoch_handle: EpochHandle,
    ) -> Self {
        // deviation(F-da-keep): a constant, not [da].completed_slot_retention
        let config = DAConfig {
            completed_slot_retention: KEEP_AFTER_CAP,
            delta,
        };
        Self {
            runtime: DARuntime::new(config, credential.node_id, epoch_handle.clone()),
            credential,
            epoch_handle,
            headers: BTreeMap::new(),
            outbox: VecDeque::new(),
        }
    }

    // As mcp-node's route_first_hop: our own DA takes the proposal as a
    // peer's, every other validator gets the signed header, each owner its chunks.
    fn propose(&mut self, now: Timestamp, scheme: Scheme, proposal: Proposal<Bytes>) {
        let scope = ProposalScope::new(proposal.slot, proposal.lane);
        let validators = match self.epoch_handle.validators_at(scope.slot) {
            Ok(validators) => validators,
            Err(_) => {
                tracing::warn!(?scope, "dropping a proposal outside the epoch");
                return;
            }
        };
        let Some(first_hop) = FirstHopDissemination::build(
            scheme,
            scope,
            &proposal.payload,
            &self.credential,
            &validators,
        ) else {
            tracing::warn!(
                ?scope,
                len = proposal.payload.len(),
                "dropping a proposal no tree fits"
            );
            return;
        };

        let self_id = self.credential.node_id;
        let signed_header = first_hop.signed_header_msg();
        let own_copy = DAMessage::SignedHeader(signed_header.clone());
        self.runtime.ingest(own_copy, &self_id, now);
        let whole = DAMessage::Dissemination(first_hop.whole());
        self.runtime.ingest(whole, &self_id, now);

        // the first hop goes out before what our own DA relays of it
        let recipients = first_hop.signed_header_recipients();
        let header = DAMessage::SignedHeader(signed_header);
        self.send(DAOutbound::multicast(recipients, header));
        for (owner, chunks) in first_hop.into_disseminations(&[]) {
            let chunks = DAMessage::Dissemination(chunks);
            self.send(DAOutbound::multicast(vec![owner], chunks));
        }
    }

    fn send(&mut self, outbound: DAOutbound) {
        let outbound = outbound.with_priority(WirePriority::High);
        self.outbox.push_back(DAOutput::Send(outbound));
    }

    fn handle_lifecycle(&mut self, event: McpSlotLifecycle) {
        self.runtime.handle_slot_lifecycle(event);
        if let McpSlotLifecycle::CapAdvance { cap } = event {
            // as the runtime's close_slots
            let kept = cap.checked_sub(KEEP_AFTER_CAP).unwrap_or(Slot::MIN);
            self.headers.retain(|&slot, _| slot >= kept);
        }
    }

    // Drained after every input, so the header cache is current before a
    // cap advance prunes it.
    fn collect(&mut self) {
        while let Some(output) = self.runtime.poll() {
            match output {
                mcp_da::DAOutput::Send(outbound) => self.outbox.push_back(DAOutput::Send(outbound)),
                mcp_da::DAOutput::Event(slot, event) => self.event(slot, event),
            }
        }
    }

    // Resolved precedes the Consensus event, as mcp-node routes the message
    // to finalization before the event to Cadence.
    fn event(&mut self, slot: Slot, mut event: ChorusDAEvent) {
        let lane = event.j;
        if let ProposalDAEvent::Resolved(_, resolved) = &mut event.event {
            reject_oversized(resolved);
        }
        match &event.event {
            ProposalDAEvent::HeaderReceived(header) => {
                self.headers
                    .entry(slot)
                    .or_default()
                    .push((lane, header.clone()));
            }
            ProposalDAEvent::Resolved(pid, resolved) => match self.header(slot, lane, *pid) {
                Some(header) => self.outbox.push_back(DAOutput::Resolved {
                    scope: ProposalScope::new(slot, lane),
                    header,
                    message: resolved.clone().ok(),
                }),
                None => tracing::warn!(?slot, ?lane, ?pid, "a resolution without its header"),
            },
            ProposalDAEvent::ObligationFulfilled(_) => {}
        }
        self.outbox.push_back(DAOutput::Consensus(slot, event));
    }

    fn header(&self, slot: Slot, lane: Lane, pid: ProposalId) -> Option<SignedProposalHeader> {
        let headers = self.headers.get(&slot)?;
        let mut matching = headers.iter().filter(|(l, h)| *l == lane && h.pid() == pid);
        matching.next().map(|(_, header)| header.clone())
    }
}

fn reject_oversized(resolved: &mut Result<Bytes, InvalidEncoding>) {
    let oversized = resolved
        .as_ref()
        .is_ok_and(|bytes| bytes.len() > MAX_PROPOSAL_LEN);
    if oversized {
        *resolved = Err(InvalidEncoding);
    }
}

impl Component for Da {
    type Input = DAInput;
    type Output = DAOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, input: DAInput) {
        match input {
            DAInput::Message(Inbound { sender, message }) => {
                self.runtime.ingest(message, &sender, now)
            }
            DAInput::Lifecycle(event) => {
                if let Some(event) = event.to_mcp() {
                    self.handle_lifecycle(event);
                }
            }
            DAInput::Command(slot, command) => self.runtime.handle_command(command, slot, now),
            DAInput::Propose { scheme, proposal } => self.propose(now, scheme, proposal),
        }
        self.collect();
    }

    fn poll(&mut self) -> Option<DAOutput> {
        self.outbox.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        Some(self.runtime.next_tick())
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.runtime.handle_tick(now);
        self.collect();
    }
}

// What `check_proposal` concludes about bytes pulled from a peer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ProposalCheck {
    Matches,
    Mismatch,
}

// the validators at `scope` and its lane's proposer
fn lane_proposer(
    epoch: &EpochHandle,
    scope: ProposalScope,
) -> Option<(Arc<ValidatorData>, NodeId)> {
    let validators = epoch.validators_at(scope.slot).ok()?;
    let proposer = epoch.proposers_at(scope.slot).ok()?.proposer(scope.lane)?;
    Some((validators, proposer))
}

// whether the lane's proposer of `scope` signed `header`, for that scope
pub fn header_authentic(
    epoch: &EpochHandle,
    scope: ProposalScope,
    header: &SignedProposalHeader,
) -> bool {
    let Some((validators, proposer)) = lane_proposer(epoch, scope) else {
        return false;
    };
    header.scope() == scope && validate_header(header, &validators, &proposer)
}

// deviation(F-cs-proposal-check): the header is authentic, and `bytes`
// re-encode under it to its pid (which excludes the signature)
pub fn check_proposal(
    epoch: &EpochHandle,
    scope: ProposalScope,
    header: &SignedProposalHeader,
    bytes: &Bytes,
) -> ProposalCheck {
    let Some((validators, proposer)) = lane_proposer(epoch, scope) else {
        return ProposalCheck::Mismatch;
    };
    if header.scope() != scope || !validate_header(header, &validators, &proposer) {
        return ProposalCheck::Mismatch;
    }
    if bytes.len() > MAX_PROPOSAL_LEN {
        return ProposalCheck::Mismatch;
    }
    let scheme = header.header.scheme;
    // a cheap filter before the encoding
    if usize::try_from(header.header.msg_len).ok() != Some(bytes.len()) {
        return ProposalCheck::Mismatch;
    }
    let credential = credential_of(proposer);
    let rebuilt = FirstHopDissemination::build(scheme, scope, bytes, &credential, &validators);
    match rebuilt.is_some_and(|rebuilt| rebuilt.header().pid() == header.pid()) {
        true => ProposalCheck::Matches,
        false => ProposalCheck::Mismatch,
    }
}

// The stub credential of `node` (as monad-pq-test-util's, which is dev-only).
// deviation(F-cs-proposal-check): stub-only, proposal keys derive from the
// node id; the signature is discarded (only the pid is compared)
fn credential_of(node: NodeId) -> NodeCredential {
    NodeCredential {
        node_id: node,
        transport_key: Arc::new(TransportKeyPair::dummy(node)),
        vote_key: Arc::new(KeyPair::dummy(0)),
        secp_proposal_key: Arc::new(SecpProposalKeyPair::dummy(node)),
        leansig_proposal_key: Arc::new(LeanSigProposalKeyPair::dummy(node)),
    }
}

#[cfg(test)]
mod tests;
