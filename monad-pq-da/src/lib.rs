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

//! DA over the unchanged `monad_mcp_da::stub::DARuntime`, as
//! monad-mcp-node's DA component drives it, and the check of a proposal
//! pulled from a peer against its header.

use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
};

use bytes::Bytes;
use monad_mcp_cadence::{spec::ProposalHeader as _, stub::env::EncodingScheme};
use monad_mcp_common::stub::{NodeCredential, ProposalKeyPair};
use monad_mcp_da::stub::{
    self as mcp_da, AuthoredProposal, DAConfig, DAContext, DARuntime, ProposalScheme,
    validate_header,
};
use monad_pq_api::{
    ChorusDACommand, ChorusDAEvent, Component, EpochHandle, Inbound, Lane, Proposal,
    ProposalDAEvent, ProposalId, ProposalScope, SignedProposalHeader, Slot, SlotLifecycle,
    Timestamp,
    da::{DAInput, DAOutput},
};

pub struct Da {
    runtime: DARuntime,
    retention: u64,
    // the headers DA reported (HeaderSeen), at most two per lane and slot,
    // and the pinned one's, kept while DA keeps the slot, for Resolved
    headers: BTreeMap<Slot, Vec<SignedProposalHeader>>,
    // the committed pid per lane (PinFinal): DA reports no HeaderSeen for an
    // equivocator's third header, so its envelopes give the header
    pinned: BTreeMap<(Slot, Lane), ProposalId>,
    // slots below are closed in DA
    kept_from: Slot,
    // the runtime's outputs not polled yet: DA reports a Resolved before
    // the HeaderSeen of the same ingest, so poll reads ahead
    pending: VecDeque<mcp_da::DAOutput>,
}

impl Da {
    // deviation(F-epoch-inputs): one epoch handle for good; DA panics on a
    // slot the handle does not know
    pub fn new(config: DAConfig, credential: &NodeCredential, epoch_handle: EpochHandle) -> Self {
        Self {
            runtime: DARuntime::new(config, credential, epoch_handle),
            retention: config.completed_slot_retention,
            headers: BTreeMap::new(),
            pinned: BTreeMap::new(),
            kept_from: Slot::MIN,
            pending: VecDeque::new(),
        }
    }

    fn remember(&mut self, slot: Slot, header: &SignedProposalHeader) {
        let known = self.headers.entry(slot).or_default();
        if !known.contains(header) {
            known.push(header.clone());
        }
    }

    fn read_ahead(&mut self) {
        while let Some(output) = self.runtime.poll() {
            if let mcp_da::DAOutput::Consensus(slot, ChorusDAEvent { event, .. }) = &output
                && let ProposalDAEvent::HeaderSeen(header) = event
            {
                self.remember(*slot, header);
            }
            self.pending.push_back(output);
        }
    }

    // Resolved(Err(InvalidEncoding)) is the page's None proposal
    fn map_output(&self, output: mcp_da::DAOutput) -> Option<DAOutput> {
        let output = match output {
            mcp_da::DAOutput::Consensus(slot, event) => DAOutput::Consensus(slot, event),
            mcp_da::DAOutput::Resolved {
                scope,
                pid,
                message,
            } => {
                if scope.slot < self.kept_from {
                    return None;
                }
                let header = self
                    .headers
                    .get(&scope.slot)
                    .and_then(|known| known.iter().find(|header| header.pid() == pid));
                // DA decodes only a recorded or the pinned header's proposal
                let Some(header) = header else {
                    tracing::warn!(?scope, ?pid, "a resolution without its header");
                    return None;
                };
                DAOutput::Resolved {
                    scope,
                    header: header.clone(),
                    message: message.ok(),
                }
            }
            mcp_da::DAOutput::Send(dissemination) => DAOutput::Chunks(dissemination),
            mcp_da::DAOutput::Pull(pull) => DAOutput::Pull(pull),
        };
        Some(output)
    }
}

// What `check_proposal` concludes about bytes pulled from a peer.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ProposalCheck {
    Matches,
    Mismatch,
    // a hollow header: its root is a sim digest, not rebuilt here
    Unverifiable,
}

// whether the lane's proposer of `scope` signed `header`, for that scope
// (mcp-da's `validate_header`)
pub fn header_authentic(
    epoch: &EpochHandle,
    scope: ProposalScope,
    header: &SignedProposalHeader,
) -> bool {
    let (Ok(validators), Ok(proposers)) = (
        epoch.validators_at(scope.slot),
        epoch.proposers_at(scope.slot),
    ) else {
        return false;
    };
    let Some(proposer) = proposers.proposer(scope.lane) else {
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
    if !header_authentic(epoch, scope, header) {
        return ProposalCheck::Mismatch;
    }
    #[allow(unreachable_patterns)]
    let d33 = match &header.header.scheme {
        EncodingScheme::D33(d33) => d33,
        _ => return ProposalCheck::Unverifiable,
    };
    // a cheap filter before the encoding
    if usize::try_from(d33.msg_len).ok() != Some(bytes.len()) {
        return ProposalCheck::Mismatch;
    }
    let proposer = epoch
        .proposers_at(scope.slot)
        .ok()
        .and_then(|proposers| proposers.proposer(scope.lane))
        .expect("an authentic header has a proposer");
    let context = DAContext {
        self_id: proposer,
        key_pair: Arc::new(ProposalKeyPair::dummy(proposer)),
        validator_data: epoch.validators_at(scope.slot).expect("checked above"),
    };
    let proposal = Proposal {
        slot: scope.slot,
        lane: scope.lane,
        payload: bytes.clone(),
    };
    let rebuilt = AuthoredProposal::build(ProposalScheme::D33, &context, &proposal, d33.unix_ts);
    match rebuilt.is_some_and(|rebuilt| rebuilt.header().pid() == header.pid()) {
        true => ProposalCheck::Matches,
        false => ProposalCheck::Mismatch,
    }
}

impl Component for Da {
    type Input = DAInput;
    type Output = DAOutput;
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, input: DAInput) {
        match input {
            DAInput::Chunk(Inbound { sender, message }) => {
                let header = message.header().clone();
                match self.runtime.ingest(&sender, message) {
                    Ok(()) => {
                        let scope = header.scope();
                        if self.pinned.get(&(scope.slot, scope.lane)) == Some(&header.pid()) {
                            self.remember(scope.slot, &header);
                        }
                    }
                    Err(reason) => tracing::debug!(?reason, "rejected proposal envelope"),
                }
            }
            DAInput::ChunkPull(Inbound { sender, message }) => {
                self.runtime.handle_chunk_request(message, &sender, now);
            }
            // deviation(F-lifecycle-map): DA keeps slots until ExecAgreed
            DAInput::Lifecycle(event) => {
                if let SlotLifecycle::ExecAgreed { cap } = event {
                    // as DA closes its slots
                    let kept = cap.checked_sub(self.retention).unwrap_or(Slot::MIN);
                    self.kept_from = self.kept_from.max(kept);
                    self.headers = self.headers.split_off(&self.kept_from);
                    let first_lane = (self.kept_from, Lane::new_unchecked(0));
                    self.pinned = self.pinned.split_off(&first_lane);
                }
                if let Some(event) = event.to_mcp_for_da() {
                    self.runtime.handle_slot_lifecycle(event);
                }
            }
            DAInput::Command(slot, command) => {
                if let ChorusDACommand::PinFinal { j, pid: Some(pid) } = &command {
                    self.pinned.insert((slot, *j), *pid);
                }
                self.runtime.handle_command(command, slot, now)
            }
            DAInput::Propose { scheme, proposal } => {
                self.runtime.propose(scheme, proposal, None, now)
            }
        }
    }

    fn poll(&mut self) -> Option<DAOutput> {
        self.read_ahead();
        while let Some(output) = self.pending.pop_front() {
            if let Some(output) = self.map_output(output) {
                return Some(output);
            }
        }
        None
    }

    fn next_due(&self) -> Option<Timestamp> {
        Some(self.runtime.next_tick())
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.runtime.handle_tick(now);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use monad_mcp_da::stub::ProposalScheme;
    use monad_pq_api::{Lane, Proposal, ProposalScope, Slot, SlotLifecycle, TimestampDelta};
    use monad_pq_test_util::single_proposer_epoch;

    use super::*;

    fn lone_da() -> Da {
        let config = DAConfig {
            completed_slot_retention: 2,
            delta: TimestampDelta::from_millis(100),
        };
        Da::new(config, &NodeCredential::dummy(0), single_proposer_epoch(1))
    }

    // a lone validator owns every chunk: its own proposal resolves at once
    #[test]
    fn a_lone_validator_resolves_its_own_proposal() {
        let mut da = lone_da();
        let now = Timestamp::from_millis(5_000_000);
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline: now + TimestampDelta::from_millis(1_000),
        };
        da.handle(now, DAInput::Lifecycle(opened));
        let payload = Bytes::from_static(b"a proposal");
        let proposal = Proposal {
            slot: Slot(0),
            lane: Lane::new_unchecked(0),
            payload: payload.clone(),
        };
        let scheme = ProposalScheme::D33;
        da.handle(now, DAInput::Propose { scheme, proposal });
        let scope = ProposalScope::new(Slot(0), Lane::new_unchecked(0));
        assert_eq!(resolved(&mut da), vec![(scope, Some(payload))]);
    }

    fn resolved(da: &mut Da) -> Vec<(ProposalScope, Option<Bytes>)> {
        std::iter::from_fn(|| da.poll())
            .filter_map(|output| match output {
                DAOutput::Resolved { scope, message, .. } => Some((scope, message)),
                _ => None,
            })
            .collect()
    }

    // whether DA still holds slot 0: a lone validator's own proposal there
    // resolves only while the slot is kept
    fn slot_zero_kept(da: &mut Da, now: Timestamp, payload: &'static [u8]) -> bool {
        let proposal = Proposal {
            slot: Slot(0),
            lane: Lane::new_unchecked(0),
            payload: Bytes::from_static(payload),
        };
        let scheme = ProposalScheme::D33;
        da.handle(now, DAInput::Propose { scheme, proposal });
        !resolved(da).is_empty()
    }

    // deviation(F-lifecycle-map): CapAgreed has no mcp event for DA; it
    // prunes at ExecAgreed, keeping `completed_slot_retention` slots below
    #[test]
    fn da_prunes_at_exec_agreed_not_cap_agreed() {
        let mut da = lone_da();
        let now = Timestamp::from_millis(5_000_000);
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline: now + TimestampDelta::from_millis(1_000),
        };
        da.handle(now, DAInput::Lifecycle(opened));
        assert!(slot_zero_kept(&mut da, now, b"first"));
        let cap = Slot(9);
        da.handle(now, DAInput::Lifecycle(SlotLifecycle::CapAgreed { cap }));
        assert!(slot_zero_kept(&mut da, now, b"second"));
        da.handle(now, DAInput::Lifecycle(SlotLifecycle::ExecAgreed { cap }));
        assert!(!slot_zero_kept(&mut da, now, b"third"));
    }

    // the resolution carries the header DA reported after it, and the bytes
    // match it: only under the header's own timestamp
    #[test]
    fn a_resolution_carries_the_header_its_bytes_match() {
        use monad_mcp_common::stub::NodeId;

        let mut da = lone_da();
        let now = Timestamp::from_millis(5_000_000);
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline: now + TimestampDelta::from_millis(1_000),
        };
        da.handle(now, DAInput::Lifecycle(opened));
        let proposal = Proposal {
            slot: Slot(0),
            lane: Lane::new_unchecked(0),
            payload: Bytes::from(vec![3; 3_000]),
        };
        let scheme = ProposalScheme::D33;
        let input = DAInput::Propose {
            scheme,
            proposal: proposal.clone(),
        };
        da.handle(now, input);
        let (scope, header, message) = std::iter::from_fn(|| da.poll())
            .find_map(|output| match output {
                DAOutput::Resolved {
                    scope,
                    header,
                    message,
                } => Some((scope, header, message)),
                _ => None,
            })
            .expect("resolved");
        assert_eq!(message.as_ref(), Some(&proposal.payload));
        let epoch = single_proposer_epoch(1);
        assert!(proposal_matches(&epoch, scope, &header, &proposal.payload));

        // the same proposal at another second has another pid
        let context = DAContext {
            self_id: NodeId::dummy(0),
            key_pair: Arc::new(ProposalKeyPair::dummy(NodeId::dummy(0))),
            validator_data: epoch.validators_at(Slot(0)).unwrap(),
        };
        let rebuilt = AuthoredProposal::build(scheme, &context, &proposal, 5_001).unwrap();
        assert_ne!(rebuilt.header().pid(), header.pid());
        assert!(!proposal_matches(
            &epoch,
            scope,
            rebuilt.header(),
            &Bytes::from(vec![4; 3_000])
        ));
    }

    // a proposal matches only the header of its lane's proposer, signed by
    // it, over these very bytes
    #[test]
    fn a_proposal_matches_only_its_proposers_header_over_its_bytes() {
        use monad_mcp_common::stub::NodeId;
        use monad_pq_test_util::{epoch_of, header, header_by};

        let epoch = epoch_of(4);
        let lane0 = ProposalScope::new(Slot(3), Lane::new_unchecked(0));
        let lane1 = ProposalScope::new(Slot(3), Lane::new_unchecked(1));
        let bytes = Bytes::from_static(b"the proposal");
        let honest = header(&epoch, lane0, &bytes);
        assert!(proposal_matches(&epoch, lane0, &honest, &bytes));

        // tampered bytes
        let tampered = Bytes::from_static(b"the proposaL");
        assert!(!proposal_matches(&epoch, lane0, &honest, &tampered));
        // the header of another lane, for its own bytes
        let other_lane = header(&epoch, lane1, &bytes);
        assert!(!proposal_matches(&epoch, lane0, &other_lane, &bytes));
        // another root: the header of other bytes
        let other_root = header(&epoch, lane0, &tampered);
        assert!(!proposal_matches(&epoch, lane0, &other_root, &bytes));
        // signed by a validator that is not the lane's proposer (node 0)
        let stranger = header_by(NodeId::dummy(2), &epoch, lane0, &bytes);
        assert!(!proposal_matches(&epoch, lane0, &stranger, &bytes));
        // the honest header (and pid) under another header's signature
        let forged = SignedProposalHeader {
            header: honest.header.clone(),
            sig: other_root.sig,
        };
        assert_eq!(forged.pid(), honest.pid());
        assert!(!proposal_matches(&epoch, lane0, &forged, &bytes));
        assert!(!header_authentic(&epoch, lane0, &forged));
        assert!(header_authentic(&epoch, lane0, &honest));
        // bytes of another length fail before any encoding
        let longer = Bytes::from_static(b"the proposal!");
        assert!(!proposal_matches(&epoch, lane0, &honest, &longer));
    }

    fn proposal_matches(
        epoch: &EpochHandle,
        scope: ProposalScope,
        header: &SignedProposalHeader,
        bytes: &Bytes,
    ) -> bool {
        check_proposal(epoch, scope, header, bytes) == ProposalCheck::Matches
    }

    // a hollow header's root is a sim digest: authentic, but not rebuilt
    #[test]
    fn a_hollow_proposal_is_unverifiable() {
        use monad_mcp_common::stub::NodeId;
        use monad_pq_test_util::epoch_of;

        let epoch = epoch_of(4);
        let scope = ProposalScope::new(Slot(3), Lane::new_unchecked(0));
        let bytes = Bytes::from_static(b"the proposal");
        let context = DAContext {
            self_id: NodeId::dummy(0),
            key_pair: Arc::new(ProposalKeyPair::dummy(NodeId::dummy(0))),
            validator_data: epoch.validators_at(Slot(3)).unwrap(),
        };
        let proposal = Proposal {
            slot: scope.slot,
            lane: scope.lane,
            payload: bytes.clone(),
        };
        let hollow = AuthoredProposal::build(ProposalScheme::D33Hollow, &context, &proposal, 7)
            .expect("fits");
        let check = check_proposal(&epoch, scope, hollow.header(), &bytes);
        assert_eq!(check, ProposalCheck::Unverifiable);
    }

    // An equivocating proposer's third header, committed: DA reports no
    // HeaderSeen for it, but its Resolved still carries it.
    #[test]
    fn a_committed_third_header_goes_with_its_resolution() {
        use monad_mcp_common::stub::NodeId;
        use monad_pq_test_util::epoch_of;

        let config = DAConfig {
            completed_slot_retention: 2,
            delta: TimestampDelta::from_millis(100),
        };
        let epoch = epoch_of(4);
        let mut da = Da::new(config, &NodeCredential::dummy(2), epoch.clone());
        let now = Timestamp::from_millis(5_000_000);
        let opened = SlotLifecycle::Opened {
            slot: Slot(0),
            deadline: now + TimestampDelta::from_millis(1_000),
        };
        da.handle(now, DAInput::Lifecycle(opened));
        let author = NodeId::dummy(0);
        let context = DAContext {
            self_id: author,
            key_pair: Arc::new(ProposalKeyPair::dummy(author)),
            validator_data: epoch.validators_at(Slot(0)).unwrap(),
        };
        let lane = Lane::new_unchecked(0);
        let authored = |byte: u8| {
            let proposal = Proposal {
                slot: Slot(0),
                lane,
                payload: Bytes::from(vec![byte; 100]),
            };
            AuthoredProposal::build(ProposalScheme::D33, &context, &proposal, 5_000).unwrap()
        };
        let deliver = |da: &mut Da, byte: u8| {
            let message = authored(byte).envelope();
            da.handle(
                now,
                DAInput::Chunk(Inbound {
                    sender: author,
                    message,
                }),
            );
        };
        // headers a and b are recorded (and decode); c, the third, is not
        deliver(&mut da, 1);
        deliver(&mut da, 2);
        let early: Vec<DAOutput> = std::iter::from_fn(|| da.poll()).collect();
        let seen = |outputs: &[DAOutput]| {
            outputs
                .iter()
                .filter(|output| {
                    matches!(
                        output,
                        DAOutput::Consensus(
                            _,
                            ChorusDAEvent {
                                event: ProposalDAEvent::HeaderSeen(_),
                                ..
                            }
                        )
                    )
                })
                .count()
        };
        assert_eq!(seen(&early), 2);
        let third = authored(3).header().clone();
        let pin = ChorusDACommand::PinFinal {
            j: lane,
            pid: Some(third.pid()),
        };
        da.handle(now, DAInput::Command(Slot(0), pin));
        deliver(&mut da, 3);
        let outputs: Vec<DAOutput> = std::iter::from_fn(|| da.poll()).collect();
        assert_eq!(seen(&outputs), 0);
        let resolved: Vec<&SignedProposalHeader> = outputs
            .iter()
            .filter_map(|output| match output {
                DAOutput::Resolved { header, .. } => Some(header),
                _ => None,
            })
            .collect();
        assert_eq!(resolved, vec![&third]);
    }
}
