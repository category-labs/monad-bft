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

mod recovery;

use std::collections::HashMap;

use monad_mcp_cadence::spec::ProposalHeader as _;
use monad_mcp_common::ValidatorSet;
use recovery::{Recovery, everything_missing};

use super::{
    chunk::{ChunkRequest, ChunkRequestType, ChunksSubset, ProposalEnvelope},
    egress::ChunkEgress,
    encoding_scheme::{InvalidEncoding, Resolved},
    instance_rc::{MissingChunks, RaptorcastInstance},
    runtime::{DAContext, Timing},
    send_order::shuffle_sends,
    types::{
        EquivCert, MissingHeaders, NodeId, ProposalDAEvent, ProposalId, SignedProposalHeader,
        Timestamp, TimestampDelta, ValidatorData,
    },
};

// per-(slot, proposer) raptorcast: keyed by proposal pid
pub struct ProposerRaptorcast {
    proposer: NodeId,
    self_id: NodeId,

    pull_interval: TimestampDelta,
    // how often each tracked proposal serves a requester
    serve_window: TimestampDelta,

    pin: Pin,
    first_pull: Timestamp, // nothing is pulled before this timestamp

    tracked: HashMap<ProposalId, RaptorcastInstance>,
    headers: Option<HeaderState>,

    // before commit: roots named by PullRoot other than the pinned one
    vouched: Vec<Recovery>,
    // third and later headers, recorded only for vouched roots
    vouched_headers: Vec<SignedProposalHeader>,

    out_events: Vec<ProposalDAEvent>,
    resolved: Vec<(ProposalId, Resolved)>,
}

// each validator votes one root per lane, so at most floor(n / (f+1)) <= 3
// roots reach f+1 positive voters
const MAX_VOUCHED_ROOTS: usize = 3;

enum HeaderState {
    Single(SignedProposalHeader),
    Equivocation(EquivCert),
}

impl HeaderState {
    fn header_for(&self, pid: &ProposalId) -> Option<&SignedProposalHeader> {
        let headers: &[&SignedProposalHeader] = match self {
            HeaderState::Single(header) => &[header],
            HeaderState::Equivocation(EquivCert(first, second)) => &[first, second],
        };
        headers.iter().copied().find(|header| header.pid() == *pid)
    }
}

// the proposal we pull: the first one seen, then the committed one
#[derive(Default)]
enum Pin {
    // no header yet
    #[default]
    Unseen,
    // before commit: the first header's proposal. Recorded rivals and
    // vouched roots are tracked too
    Open(Recovery),
    // the committed proposal, the only one tracked
    Committed(Recovery),
    // a negative entry: nothing is tracked
    CommittedEmpty,
}

impl Pin {
    fn recovery_mut(&mut self) -> Option<&mut Recovery> {
        match self {
            Pin::Open(recovery) | Pin::Committed(recovery) => Some(recovery),
            Pin::Unseen | Pin::CommittedEmpty => None,
        }
    }

    fn pid(&self) -> Option<ProposalId> {
        match self {
            Pin::Open(recovery) | Pin::Committed(recovery) => Some(recovery.pid()),
            Pin::Unseen | Pin::CommittedEmpty => None,
        }
    }

    fn is_committed(&self) -> bool {
        matches!(self, Pin::Committed(_) | Pin::CommittedEmpty)
    }
}

impl ProposerRaptorcast {
    pub(crate) fn new(
        proposer: NodeId,
        self_id: NodeId,
        deadline: Timestamp,
        timing: Timing,
    ) -> Self {
        Self {
            proposer,
            self_id,
            first_pull: deadline + timing.pull_delay,
            pull_interval: timing.pull_interval,
            serve_window: timing.serve_window,
            headers: None,
            tracked: HashMap::new(),
            pin: Pin::Unseen,
            vouched: Vec::new(),
            vouched_headers: Vec::new(),
            out_events: Vec::new(),
            resolved: Vec::new(),
        }
    }

    pub(crate) fn proposer(&self) -> &NodeId {
        &self.proposer
    }

    pub(crate) fn drain_events(&mut self) -> Vec<ProposalDAEvent> {
        std::mem::take(&mut self.out_events)
    }

    pub(crate) fn drain_resolved(&mut self) -> Vec<(ProposalId, Resolved)> {
        std::mem::take(&mut self.resolved)
    }

    // The caller must ensure the header is authenticated.
    pub(crate) fn ingest(
        &mut self,
        envelope: ProposalEnvelope,
        sender: &NodeId,
        context: &DAContext,
        egress: &mut ChunkEgress,
    ) {
        let (header, chunks) = envelope.into_parts();
        let pid = header.pid();
        self.record_header(&header);
        if !self.tracks(pid) {
            // an untracked proposal: its chunks are dropped
            return;
        }

        let author = &self.proposer;
        let serve_window = self.serve_window;
        let instance = self
            .tracked
            .entry(pid)
            .or_insert_with(|| RaptorcastInstance::new(header, context, author, serve_window));

        for (wire_chunk_id, data) in chunks {
            if let Err(err) = instance.ingest(wire_chunk_id, data, sender, egress) {
                tracing::debug!(?pid, wire_chunk_id, ?err, "dropping invalid chunk");
            };
        }

        self.out_events.extend(instance.take_obligation_event());
        match instance.try_resolve(egress) {
            None => {}
            Some(Ok(message)) => {
                self.out_events.push(ProposalDAEvent::Decoded(pid));
                self.resolved.push((pid, Ok(message)));
            }
            Some(Err(InvalidEncoding)) => {
                tracing::debug!(?pid, "proposal does not re-encode to its pid");
                self.out_events.push(ProposalDAEvent::DecodingFailed(pid));
                self.resolved.push((pid, Err(InvalidEncoding)));
            }
        }
    }

    // the pinned proposal, or before commit a recorded rival or a vouched root
    fn tracks(&mut self, pid: ProposalId) -> bool {
        match &self.pin {
            Pin::Unseen => {
                let recovery = match self.take_vouched(&pid) {
                    Some(mut recovery) => {
                        recovery.widen(self.first_pull);
                        recovery
                    }
                    None => self.recovery_for(pid),
                };
                self.pin = Pin::Open(recovery);
                true
            }
            Pin::Open(_) => self.known_header(&pid).is_some() || self.is_vouched(&pid),
            Pin::Committed(recovery) => recovery.pid() == pid,
            Pin::CommittedEmpty => false,
        }
    }

    fn is_vouched(&self, pid: &ProposalId) -> bool {
        self.vouched.iter().any(|recovery| recovery.pid() == *pid)
    }

    // the pulls of the pinned root or of a vouched one
    fn recovery_of(&mut self, pid: &ProposalId) -> Option<&mut Recovery> {
        if self.pin.pid() == Some(*pid) {
            return self.pin.recovery_mut();
        }
        self.vouched
            .iter_mut()
            .find(|recovery| recovery.pid() == *pid)
    }

    fn take_vouched(&mut self, pid: &ProposalId) -> Option<Recovery> {
        let position = self
            .vouched
            .iter()
            .position(|recovery| recovery.pid() == *pid)?;
        Some(self.vouched.remove(position))
    }

    fn recovery_for(&self, pid: ProposalId) -> Recovery {
        Recovery::new(
            pid,
            self.proposer,
            self.self_id,
            self.first_pull,
            self.pull_interval,
        )
    }

    fn known_header(&self, pid: &ProposalId) -> Option<&SignedProposalHeader> {
        let recorded = self
            .headers
            .as_ref()
            .and_then(|headers| headers.header_for(pid));
        recorded.or_else(|| {
            self.vouched_headers
                .iter()
                .find(|header| header.pid() == *pid)
        })
    }

    fn record_header(&mut self, header: &SignedProposalHeader) {
        let next = match self.headers.take() {
            None => HeaderState::Single(header.clone()),
            Some(HeaderState::Single(first)) if first.pid() != header.pid() => {
                HeaderState::Equivocation(EquivCert(first, header.clone()))
            }
            known => {
                self.headers = known;
                self.record_vouched_header(header);
                return;
            }
        };
        self.headers = Some(next);
        self.out_events
            .push(ProposalDAEvent::HeaderSeen(header.clone()));
    }

    // a third or later distinct header, recorded once its root is vouched
    fn record_vouched_header(&mut self, header: &SignedProposalHeader) {
        let pid = header.pid();
        if !self.is_vouched(&pid) || self.known_header(&pid).is_some() {
            return;
        }
        self.vouched_headers.push(header.clone());
        self.out_events
            .push(ProposalDAEvent::HeaderSeen(header.clone()));
    }

    pub(crate) fn add_decoded_holders(
        &mut self,
        holders: &ValidatorSet,
        pid: &ProposalId,
        now: Timestamp,
        context: &DAContext,
    ) -> Vec<(NodeId, ChunkRequest)> {
        let Some(recovery) = self.recovery_of(pid) else {
            return vec![];
        };
        recovery.add_decoded_holders(holders, now);
        self.poll_chunk_requests(now, context)
    }

    // track the root and pull it from its positive voters until resolved
    pub(crate) fn pull_root(
        &mut self,
        pid: ProposalId,
        voters: &ValidatorSet,
        now: Timestamp,
        context: &DAContext,
    ) -> Vec<(NodeId, ChunkRequest)> {
        if self.pin.is_committed() || voters.is_empty() {
            return vec![];
        }
        // the pinned root already pulls every owner
        if self.pin.pid() == Some(pid) {
            return vec![];
        }
        if let Some(recovery) = self.recovery_of(&pid) {
            recovery.vouch(voters);
        } else if self.vouched.len() < MAX_VOUCHED_ROOTS {
            let (author, self_id) = (self.proposer, self.self_id);
            let interval = self.pull_interval;
            let recovery = Recovery::vouched(pid, author, self_id, voters, now, interval);
            self.vouched.push(recovery);
        } else {
            tracing::warn!(?pid, "dropping a pull beyond the vouched roots bound");
            return vec![];
        }
        self.poll_chunk_requests(now, context)
    }

    pub(crate) fn pin_final(&mut self, pid: Option<ProposalId>) {
        if self.pin.is_committed() {
            tracing::warn!(?pid, "ignoring a second final pin");
            return;
        }

        // discard all other proposals, vouched ones included
        self.tracked.retain(|tracked, _| Some(*tracked) == pid);
        let vouched = pid.and_then(|pid| self.take_vouched(&pid));
        self.vouched.clear();
        self.vouched_headers.clear();

        self.pin = match (std::mem::take(&mut self.pin), pid, vouched) {
            // committed a negative entry
            (_, None, _) => Pin::CommittedEmpty,
            (Pin::Open(recovery), Some(pid), _) if recovery.pid() == pid => {
                Pin::Committed(recovery)
            }
            // a vouched root keeps its hints and timers, now asking every owner
            (_, Some(_), Some(mut recovery)) => {
                recovery.widen(self.first_pull);
                Pin::Committed(recovery)
            }
            // without its header yet, the first reply to a pull brings it
            (_, Some(pid), None) => Pin::Committed(self.recovery_for(pid)),
        };
    }

    pub(crate) fn poll_chunk_requests(
        &mut self,
        now: Timestamp,
        context: &DAContext,
    ) -> Vec<(NodeId, ChunkRequest)> {
        let mut requests = Vec::new();
        let recoveries = self.pin.recovery_mut().into_iter();
        for recovery in recoveries.chain(self.vouched.iter_mut()) {
            let Some(missing) = missing_chunks(&self.tracked, &recovery.pid(), context) else {
                continue;
            };
            requests.extend(recovery.pull(missing, now, &context.validator_data));
        }
        requests
    }

    // `validator_data` is the epoch's that the voters were drawn from
    pub(crate) fn pull_header(
        &self,
        missing: MissingHeaders,
        validator_data: &ValidatorData,
    ) -> Vec<(NodeId, ChunkRequest)> {
        use monad_mcp_common::spec::ValidatorData as _;

        let mut subset = match self.pin {
            // heuristic, HeaderOnly alone is also correct.
            Pin::Unseen => ChunksSubset::All,
            _ => ChunksSubset::HeaderOnly,
        };
        let mut requests = vec![];
        for (pid, voters) in missing {
            if self.tracked.contains_key(&pid) {
                continue;
            }

            // in index order, which the shuffle below starts from
            let mut voters: Vec<NodeId> = voters
                .iter()
                .map(|voter| *validator_data.node_id(voter))
                .collect();

            shuffle_sends(&mut voters, &pid, &self.self_id);
            for voter in voters {
                let request = ChunkRequest {
                    pid,
                    kind: ChunkRequestType::YourChunks,
                    subset: subset.clone(),
                };
                requests.push((voter, request));
            }
            subset = ChunksSubset::HeaderOnly;
        }
        requests
    }

    pub(crate) fn handle_chunk_request(
        &mut self,
        request: ChunkRequest,
        requester: &NodeId,
        now: Timestamp,
        egress: &mut ChunkEgress,
    ) {
        let Some(instance) = self.tracked.get_mut(&request.pid) else {
            return;
        };
        instance.handle_chunk_request(request, requester, now, egress);
    }
}

fn missing_chunks(
    tracked: &HashMap<ProposalId, RaptorcastInstance>,
    pid: &ProposalId,
    context: &DAContext,
) -> Option<MissingChunks> {
    use monad_mcp_common::spec::ValidatorData as _;

    match tracked.get(pid) {
        Some(instance) => instance.missing_chunks(),
        // no header yet, so no assignment: any validator may own chunks we lack
        None => {
            let validator_data = &context.validator_data;
            let nodes = validator_data
                .indices()
                .map(|index| validator_data.node_id(index));
            Some(everything_missing(nodes))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::{
        super::{
            chunk::{ChunkRequestType, ChunksSubset, WireChunkId},
            egress::Dissemination,
            test_util::{
                NOW, author, chunk_id, context, group, inconsistent_proposal_chunks,
                proposal_chunks, timing,
            },
            types::TimestampDelta,
        },
        *,
    };

    // the validators of the epoch with these dummy ids
    fn validators<const N: usize>(context: &DAContext, ids: [u64; N]) -> ValidatorSet {
        use monad_mcp_common::spec::ValidatorData as _;

        ids.into_iter()
            .map(|id| {
                context
                    .validator_data
                    .index_of(&NodeId::dummy(id))
                    .expect("a validator")
            })
            .collect()
    }

    fn decoded_pids(instance: &mut ProposerRaptorcast) -> Vec<ProposalId> {
        let mut pids = Vec::new();
        for (pid, message) in instance.drain_resolved() {
            if message.is_ok() {
                pids.push(pid);
            }
        }
        pids
    }

    fn released_egress() -> ChunkEgress {
        let mut egress = ChunkEgress::new();
        egress.release();
        egress
    }

    #[test]
    fn first_unpinned_root_is_admitted() {
        let context = context();
        let mut egress = released_egress();
        let (header, _) = proposal_chunks(&context, 1);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(
            ProposalEnvelope::from_header(header.clone()),
            &author(),
            &context,
            &mut egress,
        );
        let events = instance.drain_events();

        assert!(events.contains(&ProposalDAEvent::HeaderSeen(header)));
    }

    #[test]
    fn header_alone_creates_the_instance() {
        let context = context();
        let mut egress = released_egress();
        let (header, chunks) = proposal_chunks(&context, 1);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(
            ProposalEnvelope::from_header(header.clone()),
            &author(),
            &context,
            &mut egress,
        );
        let events = instance.drain_events();
        assert_eq!(events, vec![ProposalDAEvent::HeaderSeen(header.clone())]);

        // the instance exists: later chunks decode it
        instance.ingest(group(&chunks[..3]), &author(), &context, &mut egress);
        let events = instance.drain_events();
        assert!(events.contains(&ProposalDAEvent::Decoded(header.pid())));
    }

    #[test]
    fn an_invalid_root_resolves_with_its_encoding_error() {
        let context = context();
        let mut egress = released_egress();
        let (header, chunks) = inconsistent_proposal_chunks(&context);
        let pid = header.pid();

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(group(&chunks[..3]), &author(), &context, &mut egress);

        let events = instance.drain_events();
        assert!(events.contains(&ProposalDAEvent::DecodingFailed(pid)));
        let resolved = instance.drain_resolved();
        assert_eq!(resolved, vec![(pid, Err(InvalidEncoding))]);
    }

    #[test]
    fn second_unpinned_root_announces_its_header_once() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, chunks_b) = proposal_chunks(&context, 2);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(
            ProposalEnvelope::from_header(header_a),
            &author(),
            &context,
            &mut egress,
        );
        instance.drain_events();

        instance.ingest(
            ProposalEnvelope::from_header(header_b.clone()),
            &author(),
            &context,
            &mut egress,
        );
        let events = instance.drain_events();
        assert_eq!(events, vec![ProposalDAEvent::HeaderSeen(header_b.clone())]);
        instance.ingest(
            ProposalEnvelope::from_header(header_b.clone()),
            &author(),
            &context,
            &mut egress,
        );
        let events = instance.drain_events();
        assert!(events.is_empty());

        // announced once; the rival's chunks decode it like any tracked root
        instance.ingest(group(&chunks_b), &author(), &context, &mut egress);
        let events = instance.drain_events();
        assert!(!events.contains(&ProposalDAEvent::HeaderSeen(header_b.clone())));
        assert_eq!(decoded_pids(&mut instance), vec![header_b.pid()]);
    }

    #[test]
    fn a_third_root_is_not_tracked() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let (_, chunks_c) = proposal_chunks(&context, 3);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(header_only(&header_a), &author(), &context, &mut egress);
        instance.ingest(header_only(&header_b), &author(), &context, &mut egress);
        instance.drain_events();
        egress.drain();

        // every chunk of the third root: no event, no decode, nothing relayed
        instance.ingest(group(&chunks_c), &author(), &context, &mut egress);
        assert!(instance.drain_events().is_empty());
        assert!(decoded_pids(&mut instance).is_empty());
        assert!(egress.drain().is_empty());
    }

    #[test]
    fn your_chunk_recovery_serves_what_we_hold_before_decoding() {
        let context = context();
        let mut egress = released_egress();
        let (header, chunks) = proposal_chunks(&context, 1);

        // chunk ids 2, 6 and 10 are ours (validator 1); ingesting id 2
        // alone is short of the two chunks decoding needs
        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(group(&chunks[2..3]), &author(), &context, &mut egress);
        assert!(decoded_pids(&mut instance).is_empty());
        // discard the relay of our own chunk
        egress.drain();

        let requester = NodeId::dummy(3);
        let your_chunks = ChunkRequest::all(header.pid(), ChunkRequestType::YourChunks);
        instance.handle_chunk_request(your_chunks, &requester, NOW, &mut egress);
        let recovered = egress.drain();
        let [
            Dissemination {
                to,
                message: envelope,
                ..
            },
        ] = &recovered[..]
        else {
            panic!("recovery unicasts to the requester");
        };
        assert_eq!(*to, [requester]);
        assert_eq!(
            envelope.chunk_data().keys().copied().collect::<Vec<_>>(),
            [2]
        );

        // the requester's own chunks (ids 1, 5 and 9) are not held yet
        let my_chunks = ChunkRequest::all(header.pid(), ChunkRequestType::MyChunks);
        instance.handle_chunk_request(my_chunks, &requester, NOW, &mut egress);
        assert!(egress.drain().is_empty());
    }

    fn after(millis: u64) -> Timestamp {
        NOW + TimestampDelta::from_millis(millis)
    }

    fn header_only(header: &SignedProposalHeader) -> ProposalEnvelope {
        ProposalEnvelope::from_header(header.clone())
    }

    // the (peer, request) pairs, in a stable order
    fn requests(mut requests: Vec<(NodeId, ChunkRequest)>) -> Vec<(NodeId, ChunkRequest)> {
        requests.sort_by_key(|(to, request)| (*to, request.kind == ChunkRequestType::YourChunks));
        requests
    }

    #[test]
    fn a_recorded_rival_root_is_decoded_and_served_like_the_first() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, chunks_b) = proposal_chunks(&context, 2);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(header_only(&header_a), &author(), &context, &mut egress);
        instance.ingest(group(&chunks_b), &author(), &context, &mut egress);

        assert_eq!(decoded_pids(&mut instance), vec![header_b.pid()]);
        egress.drain();
        let your_chunks = ChunkRequest::all(header_b.pid(), ChunkRequestType::YourChunks);
        instance.handle_chunk_request(your_chunks, &NodeId::dummy(1), NOW, &mut egress);
        assert!(!egress.drain().is_empty());
    }

    #[test]
    fn a_final_pin_keeps_the_committed_rival_and_frees_the_rest() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, chunks_b) = proposal_chunks(&context, 2);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(header_only(&header_a), &author(), &context, &mut egress);
        instance.ingest(group(&chunks_b[..3]), &author(), &context, &mut egress);
        assert_eq!(decoded_pids(&mut instance), vec![header_b.pid()]);

        instance.pin_final(Some(header_b.pid()));
        assert!(!instance.tracked.contains_key(&header_a.pid()));

        // a second final pin changes nothing
        instance.pin_final(None);
        assert!(instance.tracked.contains_key(&header_b.pid()));
    }

    #[test]
    fn a_negative_final_pin_frees_every_root() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, chunks_a) = proposal_chunks(&context, 1);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(group(&chunks_a[..1]), &author(), &context, &mut egress);
        instance.pin_final(None);

        assert!(instance.tracked.is_empty());
        instance.ingest(group(&chunks_a[1..2]), &author(), &context, &mut egress);
        assert!(!instance.tracked.contains_key(&header_a.pid()));
    }

    #[test]
    fn pulls_start_a_delta_after_the_deadline_and_repeat_after_the_interval() {
        let context = context();
        let mut egress = released_egress();
        let (header, chunks) = proposal_chunks(&context, 1);

        // we are 1 and own 2, 6 and 10; the author owns 0, 4 and 8; node 2
        // owns 3, 7 and 11; node 3 owns 1, 5 and 9
        let deadline = after(300);
        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, deadline, timing());
        instance.ingest(group(&chunks[2..3]), &author(), &context, &mut egress);

        let pulled = instance.poll_chunk_requests(after(350), &context);
        assert!(requests(pulled).is_empty());

        // Delta after the deadline: the author for ours, every owner for theirs
        let narrowed = |kind, ids: &[WireChunkId]| ChunkRequest {
            pid: header.pid(),
            kind,
            subset: ChunksSubset::narrowed(ids.iter().map(|id| chunk_id(&context, &header, *id))),
        };
        let expected = vec![
            (
                NodeId::dummy(0),
                narrowed(ChunkRequestType::MyChunks, &[6, 10]),
            ),
            (
                NodeId::dummy(0),
                narrowed(ChunkRequestType::YourChunks, &[0, 4, 8]),
            ),
            (
                NodeId::dummy(2),
                narrowed(ChunkRequestType::YourChunks, &[3, 7, 11]),
            ),
            (
                NodeId::dummy(3),
                narrowed(ChunkRequestType::YourChunks, &[1, 5, 9]),
            ),
        ];
        let pulled = instance.poll_chunk_requests(after(400), &context);
        assert_eq!(requests(pulled), expected);

        // asked within the interval: not again
        let pulled = instance.poll_chunk_requests(after(500), &context);
        assert!(requests(pulled).is_empty());
        let pulled = instance.poll_chunk_requests(after(600), &context);
        assert_eq!(requests(pulled), expected);

        // decoded: nothing more to pull
        instance.ingest(group(&chunks[3..4]), &author(), &context, &mut egress);
        let pulled = instance.poll_chunk_requests(after(1000), &context);
        assert!(requests(pulled).is_empty());
    }

    #[test]
    fn decoded_holders_are_asked_for_our_own_chunks() {
        let context = context();
        let mut egress = released_egress();
        let (header, chunks) = proposal_chunks(&context, 1);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(group(&chunks[1..2]), &author(), &context, &mut egress);
        let holders = validators(&context, [2]);
        instance.add_decoded_holders(&holders, &header.pid(), NOW, &context);
        let pulled = instance.poll_chunk_requests(after(200), &context);

        let my_chunks = ChunkRequest {
            pid: header.pid(),
            kind: ChunkRequestType::MyChunks,
            subset: ChunksSubset::narrowed([2, 6, 10].map(|id| chunk_id(&context, &header, id))),
        };
        assert!(requests(pulled).contains(&(NodeId::dummy(2), my_chunks)));
    }

    #[test]
    fn a_decoded_hint_asks_for_our_chunks_at_once() {
        let context = context();
        let mut egress = released_egress();
        let (header, chunks) = proposal_chunks(&context, 1);

        // we own 2, 6 and 10; node 2 owns 3, 7 and 11
        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(group(&chunks[1..2]), &author(), &context, &mut egress);

        let request = |kind, ids: &[WireChunkId]| ChunkRequest {
            pid: header.pid(),
            kind,
            subset: ChunksSubset::narrowed(ids.iter().map(|id| chunk_id(&context, &header, *id))),
        };
        let my_chunks = (
            NodeId::dummy(2),
            request(ChunkRequestType::MyChunks, &[2, 6, 10]),
        );
        let your_chunks = (
            NodeId::dummy(2),
            request(ChunkRequestType::YourChunks, &[3, 7, 11]),
        );
        let asked_holder = |pulled: Vec<(NodeId, ChunkRequest)>| {
            let mut asked = requests(pulled);
            asked.retain(|(node, _)| *node == NodeId::dummy(2));
            asked
        };

        // before the hint, node 2 is asked as an owner only
        let pulled = instance.poll_chunk_requests(after(100), &context);
        assert_eq!(asked_holder(pulled), vec![your_chunks.clone()]);

        // the hint asks for our chunks at once, the owner pull waits
        let holders = validators(&context, [2]);
        let hinted = instance.add_decoded_holders(&holders, &header.pid(), after(150), &context);
        assert_eq!(asked_holder(hinted), vec![my_chunks.clone()]);
        assert!(asked_holder(instance.poll_chunk_requests(after(200), &context)).is_empty());

        // each kind repeats on its own timer
        let pulled = instance.poll_chunk_requests(after(300), &context);
        assert_eq!(asked_holder(pulled), vec![your_chunks]);
        let pulled = instance.poll_chunk_requests(after(350), &context);
        assert_eq!(asked_holder(pulled), vec![my_chunks]);
    }

    #[test]
    fn with_no_root_seen_a_header_pull_also_fetches_the_first_roots_chunks() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);

        let instance = ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        let voters = validators(&context, [2, 3]);
        let missing = MissingHeaders::from([(header_a.pid(), voters), (header_b.pid(), voters)]);
        let pulled = instance.pull_header(missing, &context.validator_data);

        let all_of_a = ChunkRequest::all(header_a.pid(), ChunkRequestType::YourChunks);
        let header_of_b = ChunkRequest {
            pid: header_b.pid(),
            kind: ChunkRequestType::YourChunks,
            subset: ChunksSubset::HeaderOnly,
        };
        let expected = vec![
            (NodeId::dummy(2), all_of_a.clone()),
            (NodeId::dummy(2), header_of_b.clone()),
            (NodeId::dummy(3), all_of_a),
            (NodeId::dummy(3), header_of_b),
        ];
        assert_eq!(requests(pulled), expected);
    }

    #[test]
    fn a_header_pull_asks_each_voter_of_an_unknown_root_for_the_header_alone() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(header_only(&header_a), &author(), &context, &mut egress);

        let voters = validators(&context, [2, 3]);
        let missing = MissingHeaders::from([(header_a.pid(), voters), (header_b.pid(), voters)]);
        let pulled = instance.pull_header(missing, &context.validator_data);

        // a is known, so only b is asked for
        let header_alone = ChunkRequest {
            pid: header_b.pid(),
            kind: ChunkRequestType::YourChunks,
            subset: ChunksSubset::HeaderOnly,
        };
        let expected = vec![
            (NodeId::dummy(2), header_alone.clone()),
            (NodeId::dummy(3), header_alone),
        ];
        assert_eq!(requests(pulled), expected);
    }

    #[test]
    fn a_final_pin_on_the_rival_pulls_it_without_waiting_out_the_open_roots_cooldown() {
        let context = context();
        let mut egress = released_egress();
        let (_, chunks_a) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.ingest(group(&chunks_a[..1]), &author(), &context, &mut egress);
        instance.ingest(header_only(&header_b), &author(), &context, &mut egress);
        assert!(
            !instance
                .poll_chunk_requests(after(100), &context)
                .is_empty()
        );

        instance.pin_final(Some(header_b.pid()));
        let pulled = instance.poll_chunk_requests(after(150), &context);
        assert!(!pulled.is_empty());
        for (_, request) in &pulled {
            assert_eq!(&request.pid, &header_b.pid());
        }
    }

    #[test]
    fn a_final_pin_without_a_header_pulls_everyone_until_a_reply_brings_it() {
        let context = context();
        let mut egress = released_egress();
        let (header, chunks) = proposal_chunks(&context, 1);

        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());
        instance.pin_final(Some(header.pid()));
        let holders = validators(&context, [2]);
        let mut asked = instance.add_decoded_holders(&holders, &header.pid(), NOW, &context);

        // owners are pulled from Delta after the deadline, even once committed
        assert!(instance.poll_chunk_requests(NOW, &context).is_empty());
        asked.extend(instance.poll_chunk_requests(after(100), &context));

        let your_chunks = ChunkRequest::all(header.pid(), ChunkRequestType::YourChunks);
        let my_chunks = ChunkRequest::all(header.pid(), ChunkRequestType::MyChunks);
        let expected = vec![
            (NodeId::dummy(0), my_chunks.clone()),
            (NodeId::dummy(0), your_chunks.clone()),
            (NodeId::dummy(2), my_chunks),
            (NodeId::dummy(2), your_chunks.clone()),
            (NodeId::dummy(3), your_chunks),
        ];
        assert_eq!(requests(asked), expected);

        // the first reply carries the header and starts the committed root
        instance.ingest(
            group(&chunks[1..2]),
            &NodeId::dummy(2),
            &context,
            &mut egress,
        );
        instance.ingest(group(&chunks[..3]), &author(), &context, &mut egress);
        assert_eq!(decoded_pids(&mut instance), vec![header.pid()]);
    }

    // the requests for one root, in a stable order
    fn requests_for(
        pid: ProposalId,
        mut pulled: Vec<(NodeId, ChunkRequest)>,
    ) -> Vec<(NodeId, ChunkRequest)> {
        pulled.retain(|(_, request)| request.pid == pid);
        requests(pulled)
    }

    fn asked(pulled: &[(NodeId, ChunkRequest)]) -> BTreeSet<NodeId> {
        pulled.iter().map(|(to, _)| *to).collect()
    }

    // a proposer that sent the headers of `pins` to us, in order
    fn seen(
        context: &DAContext,
        deadline: Timestamp,
        pins: &[&SignedProposalHeader],
    ) -> ProposerRaptorcast {
        let mut egress = released_egress();
        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, deadline, timing());
        for header in pins {
            instance.ingest(header_only(header), &author(), context, &mut egress);
        }
        instance.drain_events();
        instance
    }

    #[test]
    fn third_root_tracked_when_vouched() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let (header_c, chunks_c) = proposal_chunks(&context, 3);
        let mut instance = seen(&context, NOW, &[&header_a, &header_b]);

        let voters = validators(&context, [2, 3]);
        instance.pull_root(header_c.pid(), &voters, NOW, &context);
        instance.ingest(group(&chunks_c), &author(), &context, &mut egress);
        let events = instance.drain_events();
        assert!(events.contains(&ProposalDAEvent::HeaderSeen(header_c.clone())));
        assert!(events.contains(&ProposalDAEvent::Decoded(header_c.pid())));
        assert_eq!(decoded_pids(&mut instance), vec![header_c.pid()]);

        // announced once
        instance.ingest(header_only(&header_c), &author(), &context, &mut egress);
        assert!(instance.drain_events().is_empty());
    }

    #[test]
    fn vouched_roots_are_bounded() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let mut instance = seen(&context, NOW, &[&header_a, &header_b]);
        let voters = validators(&context, [2, 3]);

        for payload in 3..3 + MAX_VOUCHED_ROOTS as u8 {
            let (header, _) = proposal_chunks(&context, payload);
            let pulled = instance.pull_root(header.pid(), &voters, NOW, &context);
            assert!(!requests_for(header.pid(), pulled).is_empty());
        }

        // one root too many: neither pulled nor tracked
        let (header_x, chunks_x) = proposal_chunks(&context, 9);
        let pulled = instance.pull_root(header_x.pid(), &voters, NOW, &context);
        assert!(pulled.is_empty());
        instance.ingest(group(&chunks_x), &author(), &context, &mut egress);
        assert!(
            !instance
                .drain_events()
                .contains(&ProposalDAEvent::HeaderSeen(header_x))
        );
        assert!(decoded_pids(&mut instance).is_empty());
    }

    #[test]
    fn pull_retries_until_decoded() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, chunks_b) = proposal_chunks(&context, 2);
        let pid = header_b.pid();
        // pulls of the pinned root start at 400
        let mut instance = seen(&context, after(300), &[&header_a]);

        // without b's header: ours from the author, all of theirs from the voters only
        let expected = vec![
            (
                NodeId::dummy(0),
                ChunkRequest::all(pid, ChunkRequestType::MyChunks),
            ),
            (
                NodeId::dummy(2),
                ChunkRequest::all(pid, ChunkRequestType::YourChunks),
            ),
            (
                NodeId::dummy(3),
                ChunkRequest::all(pid, ChunkRequestType::YourChunks),
            ),
        ];
        let voters = validators(&context, [2, 3]);
        let pulled = instance.pull_root(pid, &voters, NOW, &context);
        assert_eq!(requests(pulled), expected);

        // repeated every interval, not before
        assert!(
            instance
                .poll_chunk_requests(after(100), &context)
                .is_empty()
        );
        let pulled = instance.poll_chunk_requests(after(200), &context);
        assert_eq!(requests_for(pid, pulled), expected);

        // node 2's reply brings the header: the pulls narrow to what is missing
        // (ours 2, 6, 10; node 2's 3, 7, 11; node 3's 1, 5, 9)
        instance.ingest(
            group(&chunks_b[3..4]),
            &NodeId::dummy(2),
            &context,
            &mut egress,
        );
        let narrowed = |to, kind, ids: &[WireChunkId]| {
            let ids = ids.iter().map(|id| chunk_id(&context, &header_b, *id));
            let subset = ChunksSubset::narrowed(ids);
            (NodeId::dummy(to), ChunkRequest { pid, kind, subset })
        };
        let pulled = instance.poll_chunk_requests(after(400), &context);
        let expected = vec![
            narrowed(0, ChunkRequestType::MyChunks, &[2, 6, 10]),
            narrowed(2, ChunkRequestType::YourChunks, &[7, 11]),
            narrowed(3, ChunkRequestType::YourChunks, &[1, 5, 9]),
        ];
        assert_eq!(requests_for(pid, pulled), expected);

        // decoded: no more pulls of b
        instance.ingest(
            group(&chunks_b[7..8]),
            &NodeId::dummy(2),
            &context,
            &mut egress,
        );
        assert_eq!(decoded_pids(&mut instance), vec![pid]);
        for millis in [600, 800, 1000] {
            let pulled = instance.poll_chunk_requests(after(millis), &context);
            assert!(requests_for(pid, pulled).is_empty());
        }
    }

    #[test]
    fn a_vouched_pinned_root_keeps_its_first_pull() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        // pulls of the pinned root start at 400
        let mut instance = seen(&context, after(300), &[&header_a]);

        // forwarding still delivers the pin: no early pull
        let voters = validators(&context, [2]);
        let pulled = instance.pull_root(header_a.pid(), &voters, NOW, &context);
        assert!(pulled.is_empty());
        let voters = validators(&context, [2, 3]);
        let pulled = instance.pull_root(header_a.pid(), &voters, after(50), &context);
        assert!(pulled.is_empty());
        assert!(
            instance
                .poll_chunk_requests(after(399), &context)
                .is_empty()
        );

        // at first_pull, every owner is asked as usual
        let pulled = instance.poll_chunk_requests(after(400), &context);
        assert_eq!(asked(&pulled), BTreeSet::from([0, 2, 3].map(NodeId::dummy)));
    }

    #[test]
    fn a_repeated_pull_root_does_not_rearm_the_pulls() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let pid = header_b.pid();
        let mut instance = seen(&context, after(300), &[&header_a]);

        // an empty voter set neither tracks the root nor pulls it
        let pulled = instance.pull_root(pid, &ValidatorSet::new(), NOW, &context);
        assert!(pulled.is_empty());
        assert!(instance.vouched.is_empty());

        let voters = validators(&context, [2, 3]);
        let pulled = instance.pull_root(pid, &voters, NOW, &context);
        assert!(!requests_for(pid, pulled).is_empty());

        // re-emissions, identical or empty, wait for the interval
        for millis in [50, 100, 150] {
            let pulled = instance.pull_root(pid, &voters, after(millis), &context);
            assert!(requests_for(pid, pulled).is_empty());
            let empty = ValidatorSet::new();
            let pulled = instance.pull_root(pid, &empty, after(millis), &context);
            assert!(requests_for(pid, pulled).is_empty());
        }
        let subset = validators(&context, [2]);
        let pulled = instance.pull_root(pid, &subset, after(150), &context);
        assert!(requests_for(pid, pulled).is_empty());
        let pulled = instance.poll_chunk_requests(after(200), &context);
        assert!(!requests_for(pid, pulled).is_empty());
    }

    #[test]
    fn a_new_voter_is_asked_at_once() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let pid = header_b.pid();
        let mut instance = seen(&context, after(300), &[&header_a]);

        let voters = validators(&context, [2]);
        let pulled = instance.pull_root(pid, &voters, NOW, &context);
        assert_eq!(asked(&pulled), BTreeSet::from([0, 2].map(NodeId::dummy)));

        // 3 joins: only 3 is asked before the interval, as 2's reply may be in flight
        let voters = validators(&context, [2, 3]);
        let pulled = requests_for(pid, instance.pull_root(pid, &voters, after(50), &context));
        let your_chunks = ChunkRequest::all(pid, ChunkRequestType::YourChunks);
        assert_eq!(pulled, vec![(NodeId::dummy(3), your_chunks)]);
        let pulled = instance.poll_chunk_requests(after(150), &context);
        assert!(requests_for(pid, pulled).is_empty());

        // the interval retries every voter
        let pulled = requests_for(pid, instance.poll_chunk_requests(after(200), &context));
        assert_eq!(asked(&pulled), BTreeSet::from([0, 2, 3].map(NodeId::dummy)));
    }

    #[test]
    fn a_final_pin_clears_the_vouched_headers() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let (header_c, _) = proposal_chunks(&context, 3);
        let mut instance = seen(&context, NOW, &[&header_a, &header_b]);
        let voters = validators(&context, [2, 3]);
        instance.pull_root(header_c.pid(), &voters, NOW, &context);
        instance.ingest(header_only(&header_c), &author(), &context, &mut egress);
        assert_eq!(instance.vouched_headers.len(), 1);

        instance.pin_final(Some(header_a.pid()));
        assert!(instance.vouched_headers.is_empty());
    }

    #[test]
    fn a_negative_final_pin_drops_the_vouched_roots() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, chunks_b) = proposal_chunks(&context, 2);
        let mut instance = seen(&context, NOW, &[&header_a]);
        let voters = validators(&context, [2, 3]);
        instance.pull_root(header_b.pid(), &voters, NOW, &context);

        instance.pin_final(None);
        assert!(instance.vouched.is_empty());
        assert!(
            instance
                .poll_chunk_requests(after(1000), &context)
                .is_empty()
        );
        let pulled = instance.pull_root(header_b.pid(), &voters, after(1000), &context);
        assert!(pulled.is_empty());

        // b's chunks are no longer tracked
        instance.ingest(group(&chunks_b), &author(), &context, &mut egress);
        assert!(decoded_pids(&mut instance).is_empty());
    }

    #[test]
    fn a_vouched_root_seen_first_becomes_the_pin_and_asks_every_owner() {
        let context = context();
        let mut egress = released_egress();
        let (header_b, chunks_b) = proposal_chunks(&context, 2);
        let pid = header_b.pid();
        let mut instance =
            ProposerRaptorcast::new(NodeId::dummy(0), context.self_id, NOW, timing());

        let voters = validators(&context, [2]);
        let pulled = instance.pull_root(pid, &voters, NOW, &context);
        assert_eq!(asked(&pulled), BTreeSet::from([0, 2].map(NodeId::dummy)));

        // the reply pins b; one pull per peer and kind, now to every owner
        instance.ingest(
            group(&chunks_b[3..4]),
            &NodeId::dummy(2),
            &context,
            &mut egress,
        );
        assert_eq!(instance.pin.pid(), Some(pid));
        assert!(instance.vouched.is_empty());
        let kinds = |pulled: Vec<(NodeId, ChunkRequest)>| -> Vec<_> {
            pulled
                .iter()
                .map(|(to, request)| (*to, request.kind))
                .collect()
        };
        // non-voters at first_pull, not after the voters' retry
        assert!(requests(instance.poll_chunk_requests(after(99), &context)).is_empty());
        let pulled = requests(instance.poll_chunk_requests(after(100), &context));
        let expected = vec![
            (NodeId::dummy(0), ChunkRequestType::YourChunks),
            (NodeId::dummy(3), ChunkRequestType::YourChunks),
        ];
        assert_eq!(kinds(pulled), expected);
        let pulled = requests(instance.poll_chunk_requests(after(200), &context));
        let expected = vec![
            (NodeId::dummy(0), ChunkRequestType::MyChunks),
            (NodeId::dummy(0), ChunkRequestType::YourChunks),
            (NodeId::dummy(2), ChunkRequestType::YourChunks),
            (NodeId::dummy(3), ChunkRequestType::YourChunks),
        ];
        assert_eq!(kinds(pulled), expected);
    }

    #[test]
    fn decoded_holders_of_a_vouched_root_are_asked_for_our_chunks() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let pid = header_b.pid();
        let mut instance = seen(&context, NOW, &[&header_a]);
        let voters = validators(&context, [2, 3]);
        instance.pull_root(pid, &voters, NOW, &context);

        let holders = validators(&context, [3]);
        let hinted = instance.add_decoded_holders(&holders, &pid, after(50), &context);
        let my_chunks = ChunkRequest::all(pid, ChunkRequestType::MyChunks);
        assert!(requests_for(pid, hinted).contains(&(NodeId::dummy(3), my_chunks)));
    }

    #[test]
    fn a_final_pin_drops_the_vouched_roots() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let mut instance = seen(&context, NOW, &[&header_a]);
        let voters = validators(&context, [2, 3]);
        instance.pull_root(header_b.pid(), &voters, NOW, &context);

        instance.pin_final(Some(header_a.pid()));
        assert!(instance.vouched.is_empty());
        let pulled = instance.poll_chunk_requests(after(1000), &context);
        assert!(requests_for(header_b.pid(), pulled).is_empty());

        // committed: later vouches are ignored
        let pulled = instance.pull_root(header_b.pid(), &voters, after(1000), &context);
        assert!(pulled.is_empty());
    }

    #[test]
    fn a_final_pin_on_a_vouched_root_keeps_its_recovery_and_asks_every_owner() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let pid = header_b.pid();
        let mut instance = seen(&context, NOW, &[&header_a]);
        let voters = validators(&context, [2]);
        instance.pull_root(pid, &voters, NOW, &context);
        let holders = validators(&context, [3]);
        instance.add_decoded_holders(&holders, &pid, after(50), &context);

        instance.pin_final(Some(pid));
        assert_eq!(instance.pin.pid(), Some(pid));
        // the hinted holder is still asked for ours; every owner for theirs
        let pulled = requests_for(pid, instance.poll_chunk_requests(after(300), &context));
        let my_chunks = ChunkRequest::all(pid, ChunkRequestType::MyChunks);
        let your_chunks = ChunkRequest::all(pid, ChunkRequestType::YourChunks);
        let expected = vec![
            (NodeId::dummy(0), my_chunks.clone()),
            (NodeId::dummy(0), your_chunks.clone()),
            (NodeId::dummy(2), your_chunks.clone()),
            (NodeId::dummy(3), my_chunks),
            (NodeId::dummy(3), your_chunks),
        ];
        assert_eq!(pulled, expected);
    }

    #[test]
    fn a_final_pin_on_a_vouched_root_asks_the_non_voters_at_once() {
        let context = context();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let pid = header_b.pid();
        let mut instance = seen(&context, NOW, &[&header_a]);
        let voters = validators(&context, [2]);
        instance.pull_root(pid, &voters, NOW, &context);

        // committed past first_pull, while the voter's retry is still due at 200
        instance.pin_final(Some(pid));
        let pulled = requests_for(pid, instance.poll_chunk_requests(after(110), &context));
        let your_chunks = ChunkRequest::all(pid, ChunkRequestType::YourChunks);
        let expected = vec![
            (NodeId::dummy(0), your_chunks.clone()),
            (NodeId::dummy(3), your_chunks),
        ];
        assert_eq!(pulled, expected);
    }

    #[test]
    fn a_repeated_header_pull_asks_again_until_the_header_is_recorded() {
        let context = context();
        let mut egress = released_egress();
        let (header_a, _) = proposal_chunks(&context, 1);
        let (header_b, _) = proposal_chunks(&context, 2);
        let (header_c, _) = proposal_chunks(&context, 3);
        let mut instance = seen(&context, NOW, &[&header_a, &header_b]);
        let voters = validators(&context, [2, 3]);
        let missing = || MissingHeaders::from([(header_c.pid(), voters)]);
        let validator_data = &context.validator_data;

        let first = requests(instance.pull_header(missing(), validator_data));
        assert_eq!(first.len(), 2);
        assert_eq!(
            requests(instance.pull_header(missing(), validator_data)),
            first
        );

        // a third header that is not vouched is dropped, so the pull stays due
        instance.ingest(header_only(&header_c), &author(), &context, &mut egress);
        assert!(instance.drain_events().is_empty());
        assert_eq!(
            requests(instance.pull_header(missing(), validator_data)),
            first
        );

        // vouched, the reply is recorded and the pull is done
        instance.pull_root(header_c.pid(), &voters, NOW, &context);
        instance.ingest(header_only(&header_c), &author(), &context, &mut egress);
        let seen_c = ProposalDAEvent::HeaderSeen(header_c.clone());
        assert_eq!(instance.drain_events(), vec![seen_c]);
        assert!(instance.pull_header(missing(), validator_data).is_empty());
    }
}
