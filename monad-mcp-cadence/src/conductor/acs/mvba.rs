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

use std::{collections::VecDeque, sync::Arc};

use alloy_rlp::{Decodable, Encodable};
use monad_mcp_common::spec::Stake as _;

use super::{
    super::super::{
        message::{Outbound, SlotRecipients},
        slot::fallback::{
            FallbackView, MVBAOutput, Mvba,
            monad_mvba::{MonadMvba, MvbaContext, MvbaMessage, TimerEvent},
        },
    },
    Acs, AcsOutput, DeadlineProposal, WindowDecision,
    candidate_set::{CandidateSet, SetContext},
    submission::Submission,
    types::{
        KeyPair, Timestamp, TimestampDelta, ValidatorData, ValidatorIndex, ValidatorMap, WindowId,
    },
    window_cert::WindowCertificate,
};
use crate::spec::validator::ValidatorData as _;

/// What an instance needs of its validator, the committee and the schedule
#[derive(Clone)]
pub struct AcsContext {
    /// Message delay bound; the MVBA derives its view timeout from it
    pub delta: TimestampDelta,
    /// How often a pending submission, and the latest MVBA proposal and votes
    /// with it, are broadcast again
    pub retransmit_interval: TimestampDelta,
    /// `slots_per_window * slot_interval`
    pub window_length: TimestampDelta,

    /// `None` if this node is not a validator of the window's committee
    pub self_index: Option<ValidatorIndex>,
    pub key: Arc<KeyPair>,
    pub validator_data: Arc<ValidatorData>,
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum AcsMessage {
    Submission(Submission),
    Mvba(MvbaMessage<CandidateSet>),
}

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub enum AcsTimer {
    /// Broadcast the own submission again, and the latest MVBA proposal and
    /// votes once entered
    Retransmit,
    Mvba(TimerEvent<CandidateSet>),
}

/// The production ACS: one MVBA per window over candidate sets of signed
/// deadline submissions, deciding a window certificate
pub struct MvbaAcs {
    context: AcsContext,
    window: WindowId,

    /// Signed once, on `propose`
    own: Option<Submission>,
    /// The first submission received from each validator
    submissions: ValidatorMap<Submission>,

    /// `None` for a node outside the committee, which takes no part
    mvba: Option<MonadMvba<CandidateSet>>,
    /// Whether the MVBA was given its input. Until then it only buffers, and
    /// whatever it emits is discarded
    entered: bool,
    /// What the MVBA broadcast in the latest view it proposed or voted in: at
    /// most a proposal and two votes. It sends each once; a quorum may need all
    resend: Vec<MvbaMessage<CandidateSet>>,

    decision: Option<WindowCertificate>,
    outputs: VecDeque<AcsOutput<AcsMessage, AcsTimer>>,
    abandoned: bool,
}

impl Acs for MvbaAcs {
    type Input = DeadlineProposal;
    type Decision = WindowCertificate;
    type Message = AcsMessage;
    type Timer = AcsTimer;
    type Context = AcsContext;

    fn new(ctx: &AcsContext, window: WindowId) -> Self {
        let mvba = ctx.self_index.map(|self_index| {
            MonadMvba::new(
                MvbaContext {
                    id: window,
                    delta: ctx.delta,
                    self_index,
                    key: ctx.key.clone(),
                    validator_data: ctx.validator_data.clone(),
                },
                SetContext {
                    window,
                    window_length: ctx.window_length,
                    validator_data: ctx.validator_data.clone(),
                },
            )
        });

        Self {
            context: ctx.clone(),
            window,
            own: None,
            submissions: ValidatorMap::new(ctx.validator_data.len()),
            mvba,
            entered: false,
            resend: Vec::new(),
            decision: None,
            outputs: VecDeque::new(),
            abandoned: false,
        }
    }

    fn submitter(
        ctx: &AcsContext,
        window: WindowId,
        message: &AcsMessage,
    ) -> Option<ValidatorIndex> {
        let AcsMessage::Submission(submission) = message else {
            return None;
        };
        let valid = submission.window == window
            && admits(ctx, window, submission.prev_deadline, submission.deadline)
            && submission.verify(&ctx.validator_data);
        valid.then_some(submission.submitter)
    }

    fn propose(&mut self, input: DeadlineProposal) {
        if self.abandoned || self.own.is_some() {
            return;
        }
        let Some(submitter) = self.context.self_index else {
            return;
        };
        if !admits(
            &self.context,
            self.window,
            input.prev_deadline,
            input.deadline,
        ) {
            tracing::warn!(
                window = ?self.window,
                ?input,
                "not submitting an estimate no valid set can hold"
            );
            return;
        }

        // persist-before-send: the submission, so a restart sends the same one
        let own = Submission::new_signed(
            self.window,
            submitter,
            input.prev_deadline,
            input.deadline,
            &self.context.key,
        );
        self.own = Some(own.clone());
        self.outputs
            .push_back(AcsOutput::Broadcast(AcsMessage::Submission(own)));
        self.outputs.push_back(AcsOutput::ScheduleTimer {
            duration: self.context.retransmit_interval,
            timer: AcsTimer::Retransmit,
        });

        self.try_enter();
    }

    fn handle_message(&mut self, sender: ValidatorIndex, message: AcsMessage) {
        if self.abandoned {
            return;
        }

        match message {
            AcsMessage::Submission(submission) => self.handle_submission(submission),
            AcsMessage::Mvba(message) => {
                let Some(mvba) = &mut self.mvba else {
                    return;
                };
                mvba.handle_message(sender, message);
                self.drain_mvba();
            }
        }
    }

    fn handle_timer(&mut self, timer: AcsTimer) {
        if self.abandoned {
            return;
        }

        match timer {
            AcsTimer::Retransmit => {
                // not arming it again is what stops it
                if self.decision.is_some() {
                    return;
                }
                let Some(own) = &self.own else {
                    return;
                };
                self.outputs
                    .push_back(AcsOutput::Broadcast(AcsMessage::Submission(own.clone())));
                let resent = self.resend.iter().cloned();
                self.outputs
                    .extend(resent.map(|message| AcsOutput::Broadcast(AcsMessage::Mvba(message))));
                self.outputs.push_back(AcsOutput::ScheduleTimer {
                    duration: self.context.retransmit_interval,
                    timer: AcsTimer::Retransmit,
                });
            }
            AcsTimer::Mvba(timer_event) => {
                let Some(mvba) = &mut self.mvba else {
                    return;
                };
                mvba.handle_timer(timer_event);
                self.drain_mvba();
            }
        }
    }

    fn abandon(&mut self) {
        self.abandoned = true;
        self.outputs.clear();
        if let Some(mvba) = &mut self.mvba {
            mvba.abandon();
        }
    }

    fn decision(&self) -> Option<&WindowCertificate> {
        self.decision.as_ref()
    }

    // exactly while the retransmit timer keeps arming itself
    fn has_pending_submission(&self) -> bool {
        self.own.is_some() && self.decision.is_none() && !self.abandoned
    }

    fn poll(&mut self) -> Option<AcsOutput<AcsMessage, AcsTimer>> {
        self.outputs.pop_front()
    }
}

/// Whether a valid set of `window` can hold an estimate of `deadline` on top
/// of `prev_deadline`. No set is valid for the genesis window
fn admits(
    ctx: &AcsContext,
    window: WindowId,
    prev_deadline: Timestamp,
    deadline: Timestamp,
) -> bool {
    let earliest = prev_deadline.checked_add_delta(ctx.window_length);
    window > WindowId::FIRST && earliest.is_some_and(|earliest| deadline >= earliest)
}

/// The view of a proposal or a vote, the messages an instance sends again.
/// Timeouts and their certificate are sent again by the MVBA itself
fn view_of(message: &MvbaMessage<CandidateSet>) -> Option<FallbackView> {
    match message {
        MvbaMessage::PrePrepare(proposal) => Some(proposal.view),
        MvbaMessage::Prepare(vote) => Some(vote.scope.view),
        MvbaMessage::Commit(vote) => Some(vote.scope.view),
        _ => None,
    }
}

impl MvbaAcs {
    /// Keeps the first submission of each validator. The sender is not
    /// checked: a submission is authenticated by its signature alone
    fn handle_submission(&mut self, submission: Submission) {
        // the input is fixed at entry, so a later submission changes nothing
        if self.entered {
            return;
        }

        let acceptable = submission.window == self.window
            && admits(
                &self.context,
                self.window,
                submission.prev_deadline,
                submission.deadline,
            )
            && !self.submissions.contains_key(submission.submitter)
            && submission.verify(&self.context.validator_data);
        if !acceptable {
            return;
        }

        self.submissions.insert(submission.submitter, submission);
        self.try_enter();
    }

    /// Enters the MVBA, once, with the first valid set of the own submission and
    /// the lowest submitters sharing its `prev_deadline`, until they are a quorum
    fn try_enter(&mut self) {
        if self.entered {
            return;
        }
        let Some(own) = &self.own else {
            return;
        };

        let validators = &self.context.validator_data;
        let quorum = validators.total_stake().supermajority_threshold();
        let stake_of = |submission: &Submission| *validators.stake(submission.submitter);
        // a submission received under the own index is not the one signed here
        let others = self.submissions.values().filter(|submission| {
            submission.submitter != own.submitter && submission.prev_deadline == own.prev_deadline
        });

        let mut stake = stake_of(own);
        let mut chosen = vec![own.clone()];
        for submission in others {
            if stake > quorum {
                break;
            }
            stake = stake + stake_of(submission);
            chosen.push(submission.clone());
        }
        if stake <= quorum {
            return;
        }
        // the MVBA starts whatever it is handed, so an invalid set stays out
        let set = CandidateSet::new(chosen);
        if !set.is_valid(self.window, self.context.window_length, validators) {
            return;
        }

        // a node with an own submission is in the committee
        let Some(mvba) = &mut self.mvba else {
            return;
        };
        // persist-before-send: the set, before the MVBA prepares it
        self.entered = true;
        mvba.propose(set);
        self.drain_mvba();
    }

    fn drain_mvba(&mut self) {
        let Some(mvba) = &mut self.mvba else {
            return;
        };
        while let Some(output) = mvba.poll() {
            if !self.entered {
                continue;
            }
            if let MVBAOutput::Send(Outbound {
                to: SlotRecipients::Broadcast,
                message,
                ..
            }) = &output
                && let Some(view) = view_of(message)
            {
                self.resend.retain(|held| view_of(held) == Some(view));
                self.resend.push(message.clone());
            }

            self.outputs.push_back(match output {
                // the window kind sets no delivery contract; resending is ours
                MVBAOutput::Send(Outbound { to, message, .. }) => {
                    let message = AcsMessage::Mvba(message);
                    match to {
                        SlotRecipients::Broadcast => AcsOutput::Broadcast(message),
                        SlotRecipients::Unicast(to) => AcsOutput::Unicast { to, message },
                    }
                }
                MVBAOutput::ScheduleTimer {
                    duration,
                    timer_event,
                } => AcsOutput::ScheduleTimer {
                    duration,
                    timer: AcsTimer::Mvba(timer_event),
                },
            });
        }

        self.try_decide();
    }

    fn try_decide(&mut self) {
        if self.decision.is_some() {
            return;
        }
        let Some(mvba) = &self.mvba else {
            return;
        };
        let (Some(set), Some(commit_qc)) = (mvba.decision(), mvba.decision_proof()) else {
            return;
        };

        self.decision = Some(WindowCertificate {
            window: self.window,
            set: set.clone(),
            commit_qc: commit_qc.clone(),
        });
    }
}

impl WindowDecision for WindowCertificate {
    type Context = AcsContext;

    fn window(&self) -> WindowId {
        self.window
    }

    fn prev_first_deadline(&self) -> Timestamp {
        self.set.prev_deadline()
    }

    fn first_deadline(&self, ctx: &AcsContext) -> Timestamp {
        Self::first_deadline(self, &ctx.validator_data)
    }

    fn verify(&self, ctx: &AcsContext) -> bool {
        Self::verify(self, ctx.window_length, &ctx.validator_data)
    }
}

impl AcsMessage {
    fn tagged(&self) -> [&dyn Encodable; 2] {
        match self {
            Self::Submission(message) => [&1u8, message],
            Self::Mvba(message) => [&2u8, message],
        }
    }
}

impl Encodable for AcsMessage {
    fn encode(&self, out: &mut dyn bytes::BufMut) {
        alloy_rlp::encode_list::<_, dyn Encodable>(&self.tagged(), out);
    }

    fn length(&self) -> usize {
        alloy_rlp::list_length::<_, dyn Encodable>(&self.tagged())
    }
}

impl Decodable for AcsMessage {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let result = match u8::decode(&mut payload)? {
            1 => Self::Submission(Submission::decode(&mut payload)?),
            2 => Self::Mvba(MvbaMessage::decode(&mut payload)?),
            _ => return Err(alloy_rlp::Error::Custom("unknown AcsMessage tag")),
        };
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    //! Single instances fed by hand, and a committee (by default the MVBA
    //! helpers' four validators) running one window over a simulated network

    use std::cell::Cell;

    use monad_mcp_common::MAX_VALIDATORS;

    use super::{
        super::{
            super::super::{
                slot::fallback::{
                    Votable,
                    monad_mvba::{PrePrepareMsg, test_helpers as h},
                },
                test_utils::{assert_roundtrip, dummy_index},
            },
            candidate_set::test_helpers::{LENGTH, PREV, WINDOW, estimate, signed, staked},
            types::NodeId,
        },
        *,
    };

    type Output = AcsOutput<AcsMessage, AcsTimer>;

    const HOP: TimestampDelta = TimestampDelta::from_millis(2);
    const RETRANSMIT: TimestampDelta = TimestampDelta::from_millis(20);
    // 7 delta, restated so the tests do not take it from the code under test
    const VIEW_TIMEOUT: TimestampDelta = TimestampDelta::from_millis(70);

    fn node(i: usize) -> NodeId {
        NodeId::dummy(i as u64)
    }

    fn context_in(i: usize, validator_data: Arc<ValidatorData>) -> AcsContext {
        AcsContext {
            delta: h::DELTA,
            retransmit_interval: RETRANSMIT,
            window_length: LENGTH,
            self_index: Some(dummy_index(node(i))),
            key: Arc::new(node(i).keypair()),
            validator_data,
        }
    }

    fn context(i: usize) -> AcsContext {
        context_in(i, h::validator_data())
    }

    fn instance(i: usize) -> MvbaAcs {
        MvbaAcs::new(&context(i), WINDOW)
    }

    fn late(ms: u64) -> Timestamp {
        PREV + LENGTH + TimestampDelta::from_millis(ms)
    }

    /// An estimate on [`PREV`], `late_ms` after the earliest deadline allowed
    fn proposal(late_ms: u64) -> DeadlineProposal {
        DeadlineProposal {
            prev_deadline: PREV,
            deadline: late(late_ms),
        }
    }

    fn drain(acs: &mut MvbaAcs) -> Vec<Output> {
        std::iter::from_fn(|| acs.poll()).collect()
    }

    fn receive(acs: &mut MvbaAcs, submission: Submission) {
        acs.handle_message(submission.submitter, AcsMessage::Submission(submission));
    }

    /// What `propose` and each retransmission emit for `own`
    fn announcement(own: Submission) -> Vec<Output> {
        vec![
            AcsOutput::Broadcast(AcsMessage::Submission(own)),
            AcsOutput::ScheduleTimer {
                duration: RETRANSMIT,
                timer: AcsTimer::Retransmit,
            },
        ]
    }

    fn sent(outputs: &[Output]) -> Vec<&AcsMessage> {
        outputs
            .iter()
            .filter_map(|output| match output {
                AcsOutput::Broadcast(message) | AcsOutput::Unicast { message, .. } => Some(message),
                AcsOutput::ScheduleTimer { .. } => None,
            })
            .collect()
    }

    /// The submitters of the set a leader proposes in `outputs`: the set it
    /// entered with, when it leads the first view
    fn proposed_submitters(outputs: &[Output]) -> Option<Vec<usize>> {
        sent(outputs).into_iter().find_map(|message| match message {
            AcsMessage::Mvba(MvbaMessage::PrePrepare(proposal)) => {
                let submissions = proposal.value.submissions();
                Some(submissions.iter().map(|s| s.submitter.get()).collect())
            }
            _ => None,
        })
    }

    fn is_submission(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Submission(_))
    }

    fn is_proposal(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::PrePrepare(_)))
    }

    fn is_prepare(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::Prepare(_)))
    }

    fn is_commit(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::Commit(_)))
    }

    fn is_commit_certificate(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::CommitQc(_)))
    }

    fn is_timeout(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::Timeout(_)))
    }

    fn is_set_request(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::BlockRequest(_)))
    }

    fn is_set_response(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::BlockResponse(_)))
    }

    fn is_commit_qc(message: &AcsMessage) -> bool {
        matches!(message, AcsMessage::Mvba(MvbaMessage::CommitQc(_)))
    }

    /// One instance per validator for [`WINDOW`]. Every message takes [`HOP`]
    /// unless `lost`; timers fire as `run_for` moves the clock past them
    struct Cluster {
        now: Timestamp,
        validators: Arc<ValidatorData>,
        instances: Vec<MvbaAcs>,
        /// In order of sending: when due, sender, receiver
        in_flight: Vec<(Timestamp, usize, usize, AcsMessage)>,
        /// One arm per instance and timer: arming again replaces, as in the
        /// conductor
        timers: Vec<(Timestamp, usize, AcsTimer)>,
        /// Whether a message sent at `.0` from `.1` to `.2` never arrives
        lost: Box<dyn Fn(Timestamp, usize, usize, &AcsMessage) -> bool>,
        /// Every message each instance sent, lost or not
        sent: Vec<Vec<AcsMessage>>,
    }

    impl Cluster {
        fn new() -> Self {
            Self::of(h::validator_data())
        }

        fn of(validators: Arc<ValidatorData>) -> Self {
            let instances: Vec<_> = (0..validators.len())
                .map(|i| MvbaAcs::new(&context_in(i, validators.clone()), WINDOW))
                .collect();
            Self {
                now: Timestamp::GENESIS,
                validators,
                sent: vec![Vec::new(); instances.len()],
                instances,
                in_flight: Vec::new(),
                timers: Vec::new(),
                lost: Box::new(|_, _, _, _| false),
            }
        }

        fn propose(&mut self, i: usize, late_ms: u64) {
            self.instances[i].propose(proposal(late_ms));
            self.collect(i);
        }

        /// `message` reaches `to` now, whatever the network does
        fn deliver(&mut self, from: usize, to: usize, message: AcsMessage) {
            self.instances[to].handle_message(dummy_index(node(from)), message);
            self.collect(to);
        }

        fn fire(&mut self, i: usize, timer: AcsTimer) {
            self.instances[i].handle_timer(timer);
            self.collect(i);
        }

        fn send(&mut self, from: usize, to: usize, message: &AcsMessage) {
            if (self.lost)(self.now, from, to, message) {
                return;
            }
            // as a peer receives it: every message crosses the codec
            let message = alloy_rlp::decode_exact(alloy_rlp::encode(message))
                .expect("a message of an instance decodes");
            self.in_flight.push((self.now + HOP, from, to, message));
        }

        fn collect(&mut self, i: usize) {
            while let Some(output) = self.instances[i].poll() {
                match output {
                    // a broadcast reaches its sender too
                    AcsOutput::Broadcast(message) => {
                        for to in 0..self.instances.len() {
                            self.send(i, to, &message);
                        }
                        self.sent[i].push(message);
                    }
                    AcsOutput::Unicast { to, message } => {
                        self.send(i, to.get(), &message);
                        self.sent[i].push(message);
                    }
                    AcsOutput::ScheduleTimer { duration, timer } => {
                        self.timers
                            .retain(|(_, armed_by, armed)| !(*armed_by == i && *armed == timer));
                        self.timers.push((self.now + duration, i, timer));
                    }
                }
            }
        }

        /// Handles everything due within `duration` in order of time, messages
        /// before timers of the same instant
        fn run_for(&mut self, duration: TimestampDelta) {
            let end = self.now + duration;
            loop {
                let message = self.in_flight.iter().map(|(due, ..)| *due).min();
                let timer = self.timers.iter().map(|(due, ..)| *due).min();
                let Some(due) = [message, timer].into_iter().flatten().min() else {
                    break;
                };
                if due > end {
                    break;
                }

                self.now = due;
                if let Some(at) = self.in_flight.iter().position(|(at, ..)| *at == due) {
                    let (_, from, to, message) = self.in_flight.remove(at);
                    self.deliver(from, to, message);
                } else {
                    let at = self.timers.iter().position(|(at, ..)| *at == due);
                    let (_, i, timer) = self.timers.remove(at.expect("a timer is due"));
                    self.fire(i, timer);
                }
            }
            self.now = end;
        }

        fn decided(&self) -> Vec<usize> {
            (0..self.instances.len())
                .filter(|i| self.instances[*i].decision().is_some())
                .collect()
        }

        fn submissions_sent(&self, i: usize) -> usize {
            self.sent[i].iter().filter(|m| is_submission(m)).count()
        }

        /// The certificate of `deciders`, checked through the conductor's view
        /// of a decision: each verifies, and all name the same schedule
        fn certificate(&self, deciders: &[usize]) -> WindowCertificate {
            let certificates: Vec<_> = deciders
                .iter()
                .map(|i| self.instances[*i].decision().expect("decided").clone())
                .collect();
            let first = &certificates[0];
            for (i, certificate) in deciders.iter().zip(&certificates) {
                let context = context_in(*i, self.validators.clone());
                assert!(WindowDecision::verify(certificate, &context));
                assert_eq!(WindowDecision::window(certificate), WINDOW);
                assert_eq!(WindowDecision::prev_first_deadline(certificate), PREV);
                assert_eq!(certificate.set.entries(), first.set.entries());
                assert_eq!(
                    WindowDecision::first_deadline(certificate, &context),
                    WindowDecision::first_deadline(first, &context)
                );
            }
            first.clone()
        }
    }

    #[test]
    fn everyone_on_time_decides_one_certificate() {
        let mut cluster = Cluster::new();
        for i in 0..4 {
            cluster.propose(i, 10 * i as u64);
        }
        // submissions, proposal, prepare, commit: one hop each
        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1, 2, 3]);

        // node 1 leads the first view; it entered with itself, then 0 and 2
        let certificate = cluster.certificate(&[0, 1, 2, 3]);
        let submitters: Vec<_> = certificate.set.submissions().iter().collect();
        assert_eq!(
            submitters,
            [&estimate(0, 0), &estimate(1, 10), &estimate(2, 20)]
        );
        assert_eq!(certificate.commit_qc.scope.view, h::view(1));
        assert_eq!(certificate.first_deadline(&h::validator_data()), late(10));
    }

    #[test]
    fn a_silent_first_leader_delays_the_decision_by_a_view() {
        let mut cluster = Cluster::new();
        for i in [0, 2, 3] {
            cluster.propose(i, 10 * i as u64);
        }
        cluster.run_for(VIEW_TIMEOUT);
        assert!(cluster.decided().is_empty());

        // the timers fire a hop in: timeouts, proposal of node 2, prepare, commit
        cluster.run_for(HOP * 5);
        assert_eq!(cluster.decided(), [0, 2, 3]);
        let certificate = cluster.certificate(&[0, 2, 3]);
        assert_eq!(certificate.commit_qc.scope.view, h::view(2));
        assert_eq!(certificate.first_deadline(&h::validator_data()), late(20));

        assert!(cluster.sent[1].is_empty());

        // proposing late, node 1 decides from the view change it buffered
        cluster.propose(1, 10);
        assert_eq!(cluster.decided(), [0, 1, 2, 3]);
        let caught_up = cluster.certificate(&[1, 0]);
        assert_eq!(caught_up.set, certificate.set);
        assert_eq!(caught_up.commit_qc.scope.view, h::view(2));
    }

    #[test]
    fn a_validator_that_missed_the_proposal_fetches_the_set() {
        let mut cluster = Cluster::new();
        cluster.lost = Box::new(|_, _, to, message| {
            to == 3 && matches!(message, AcsMessage::Mvba(MvbaMessage::PrePrepare(_)))
        });
        for i in 0..4 {
            cluster.propose(i, 10 * i as u64);
        }
        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1, 2]);
        let certificate = cluster.certificate(&[0, 1, 2]);

        // node 3 got the commit certificate, but not the set it is over
        assert!(cluster.instances[3].entered);
        assert!(cluster.sent[..3].iter().flatten().any(is_commit_qc));
        assert_eq!(cluster.instances[3].decision(), None);
        assert!(cluster.sent[3].iter().any(is_set_request));

        // its request, then the reply of a peer that has decided
        cluster.run_for(HOP * 2);
        assert!(cluster.sent[..3].iter().flatten().any(is_set_response));
        assert_eq!(cluster.decided(), [0, 1, 2, 3]);
        let fetched = cluster.certificate(&[3, 0]);
        assert_eq!(fetched.set, certificate.set);
    }

    #[test]
    fn an_equivocating_submitter_yields_one_certificate() {
        let (early, far) = (estimate(0, 5), estimate(0, 500));
        let mut cluster = Cluster::new();
        // validator 0 tells 1 and 2 one estimate and 3 another, then swaps
        for (to, first, second) in [(1, &early, &far), (2, &early, &far), (3, &far, &early)] {
            cluster.deliver(0, to, AcsMessage::Submission(first.clone()));
            cluster.deliver(0, to, AcsMessage::Submission(second.clone()));
        }
        let held = |cluster: &Cluster, i: usize| {
            cluster.instances[i].submissions[dummy_index(node(0))].clone()
        };
        assert_eq!(held(&cluster, 1), early);
        assert_eq!(held(&cluster, 3), far);

        for i in [1, 2, 3] {
            cluster.propose(i, 10 * i as u64);
        }
        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [1, 2, 3]);

        // validator 3 entered with the other estimate; the leader's won
        let certificate = cluster.certificate(&[1, 2, 3]);
        let submissions: Vec<_> = certificate.set.submissions().iter().collect();
        assert_eq!(submissions, [&early, &estimate(1, 10), &estimate(2, 20)]);
    }

    #[test]
    fn submissions_on_another_prev_deadline_are_never_counted() {
        let other_prev = PREV + LENGTH;
        let other = |i| signed(i, WINDOW, other_prev, other_prev + LENGTH);

        // node 1 leads the first view, so entering shows as its proposal
        let mut acs = instance(1);
        acs.propose(proposal(0));
        assert_eq!(drain(&mut acs), announcement(estimate(1, 0)));
        for i in [0, 2, 3] {
            receive(&mut acs, other(i));
        }
        assert_eq!(acs.submissions.len(), 3);
        assert!(!acs.entered);
        assert!(drain(&mut acs).is_empty());

        // one of them does not keep a quorum of the others out
        let mut acs = instance(1);
        acs.propose(proposal(0));
        receive(&mut acs, other(0));
        receive(&mut acs, estimate(2, 0));
        assert!(!acs.entered);
        receive(&mut acs, estimate(3, 0));
        assert!(acs.entered);
        assert_eq!(proposed_submitters(&drain(&mut acs)), Some(vec![1, 2, 3]));
    }

    #[test]
    fn a_late_proposer_enters_at_once_with_the_lowest_submitters() {
        let mut acs = instance(1);
        for i in [3, 2, 0] {
            receive(&mut acs, estimate(i, 0));
        }
        assert!(!acs.entered);
        assert!(drain(&mut acs).is_empty());

        acs.propose(proposal(0));
        let outputs = drain(&mut acs);
        assert_eq!(outputs[..2], announcement(estimate(1, 0)));
        assert_eq!(proposed_submitters(&outputs), Some(vec![0, 1, 2]));

        // entered once: nothing received later changes the input
        receive(&mut acs, estimate(3, 7));
        assert!(drain(&mut acs).is_empty());
    }

    #[test]
    fn the_quorum_of_a_set_is_of_stake() {
        let validators = staked(&[5, 1, 1, 1]);
        let mut light = MvbaAcs::new(&context_in(1, validators.clone()), WINDOW);
        light.propose(proposal(0));
        receive(&mut light, estimate(2, 0));
        receive(&mut light, estimate(3, 0));
        assert!(!light.entered);

        // the heavy validator completes it; the quorum is met, so 2 stays out
        let mut heavy = MvbaAcs::new(&context_in(1, validators), WINDOW);
        heavy.propose(proposal(0));
        receive(&mut heavy, estimate(2, 0));
        receive(&mut heavy, estimate(0, 0));
        assert_eq!(proposed_submitters(&drain(&mut heavy)), Some(vec![0, 1]));
    }

    #[test]
    fn nothing_is_sent_before_propose() {
        let mut cluster = Cluster::new();
        for i in [0, 1, 2] {
            cluster.propose(i, 10 * i as u64);
        }
        cluster.run_for(VIEW_TIMEOUT);
        assert_eq!(cluster.decided(), [0, 1, 2]);
        let certificate = cluster.certificate(&[0, 1, 2]);

        // validator 3 saw all of it, the commit certificate included
        cluster.fire(3, AcsTimer::Retransmit);
        cluster.fire(3, AcsTimer::Mvba(TimerEvent::ViewTimeout(h::view(1))));
        assert!(cluster.sent[3].is_empty());
        assert!(cluster.timers.iter().all(|(_, armed_by, _)| *armed_by != 3));
        assert!(cluster.sent[..3].iter().flatten().any(is_commit_qc));
        assert_eq!(cluster.instances[3].decision(), None);

        // once it proposes, its MVBA starts from what was buffered
        cluster.propose(3, 30);
        assert!(cluster.sent[3].first().is_some_and(is_submission));
        let caught_up = cluster.certificate(&[0, 3]);
        assert_eq!(caught_up.set, certificate.set);
    }

    #[test]
    fn nothing_is_sent_after_abandon() {
        let mut cluster = Cluster::new();
        for i in 0..4 {
            cluster.propose(i, 0);
        }
        cluster.run_for(HOP);
        assert!(cluster.instances[0].entered);
        assert!(cluster.timers.iter().any(|(_, armed_by, _)| *armed_by == 0));

        cluster.instances[0].abandon();
        let before = cluster.sent[0].len();
        cluster.run_for(VIEW_TIMEOUT * 2);
        assert_eq!(cluster.decided(), [1, 2, 3]);
        cluster.certificate(&[1, 2, 3]);
        assert_eq!(cluster.sent[0].len(), before);
        assert!(cluster.timers.iter().all(|(_, armed_by, _)| *armed_by != 0));

        let abandoned = &mut cluster.instances[0];
        abandoned.propose(proposal(5));
        abandoned.handle_timer(AcsTimer::Retransmit);
        receive(abandoned, estimate(3, 0));
        assert!(drain(abandoned).is_empty());
        assert_eq!(abandoned.decision(), None);
    }

    #[test]
    fn an_instance_abandoned_before_propose_stays_silent() {
        let mut acs = instance(1);
        acs.abandon();
        acs.propose(proposal(0));
        for i in [0, 2, 3] {
            receive(&mut acs, estimate(i, 0));
        }
        assert!(drain(&mut acs).is_empty());
        assert_eq!(acs.own, None);
    }

    #[test]
    fn abandon_drops_the_outputs_not_yet_polled() {
        let mut acs = instance(0);
        acs.propose(proposal(0));
        assert_eq!(acs.outputs.len(), 2);
        acs.abandon();
        assert!(drain(&mut acs).is_empty());

        // node 1 leads the first view: entering queues its proposal as well
        let mut acs = instance(1);
        acs.propose(proposal(0));
        for i in [0, 2] {
            receive(&mut acs, estimate(i, 0));
        }
        assert!(acs.entered);
        assert!(acs.outputs.len() > 2);
        acs.abandon();
        assert!(drain(&mut acs).is_empty());
    }

    #[test]
    fn the_retransmit_timer_broadcasts_the_submission_again() {
        let mut acs = instance(0);
        acs.handle_timer(AcsTimer::Retransmit);
        assert!(drain(&mut acs).is_empty());

        acs.propose(proposal(0));
        assert_eq!(drain(&mut acs), announcement(estimate(0, 0)));
        for _ in 0..3 {
            acs.handle_timer(AcsTimer::Retransmit);
            assert_eq!(drain(&mut acs), announcement(estimate(0, 0)));
        }

        acs.abandon();
        acs.handle_timer(AcsTimer::Retransmit);
        assert!(drain(&mut acs).is_empty());
    }

    #[test]
    fn lost_submissions_are_recovered_by_retransmission() {
        let mut cluster = Cluster::new();
        let retransmitted = Timestamp::GENESIS + RETRANSMIT;
        cluster.lost =
            Box::new(move |at, _, _, message| at < retransmitted && is_submission(message));
        for i in 0..4 {
            cluster.propose(i, 0);
        }
        // the timers have fired; what they sent is still on its way
        cluster.run_for(RETRANSMIT);
        assert!(cluster.instances.iter().all(|acs| !acs.entered));

        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1, 2, 3]);
        cluster.certificate(&[0, 1, 2, 3]);
        assert_eq!(cluster.submissions_sent(0), 2);
    }

    #[test]
    fn retransmission_stops_on_the_decision() {
        let mut cluster = Cluster::new();
        for i in 0..4 {
            cluster.propose(i, 0);
        }
        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1, 2, 3]);

        let sent: Vec<_> = cluster.sent.iter().map(Vec::len).collect();
        cluster.run_for(VIEW_TIMEOUT * 3);
        assert_eq!(cluster.sent.iter().map(Vec::len).collect::<Vec<_>>(), sent);
        assert!(cluster.timers.is_empty());
        for i in 0..4 {
            assert_eq!(cluster.submissions_sent(i), 1);
        }
    }

    /// Validators 0, 1 and 2 alone, a quorum only together, lose what `dropped`
    /// names by sender and receiver of all they send before sending it again
    fn recovers_within_the_view(dropped: impl Fn(usize, usize, &AcsMessage) -> bool + 'static) {
        let mut cluster = Cluster::new();
        let retransmitted = Timestamp::GENESIS + RETRANSMIT;
        cluster.lost =
            Box::new(move |at, from, to, message| at < retransmitted && dropped(from, to, message));
        for i in 0..3 {
            cluster.propose(i, 0);
        }
        // the view is stuck: nothing is on its way, and only a timer moves it
        cluster.run_for(HOP * 9);
        assert!(cluster.decided().is_empty());
        assert!(cluster.in_flight.is_empty());

        // at most the proposal again, then prepare and commit
        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1, 2]);
        let certificate = cluster.certificate(&[0, 1, 2]);
        assert_eq!(certificate.commit_qc.scope.view, h::view(1));
        assert!(!cluster.sent.iter().flatten().any(is_timeout));
    }

    #[test]
    fn a_lost_proposal_is_recovered_within_the_view() {
        recovers_within_the_view(|_, to, message| to == 2 && is_proposal(message));
    }

    #[test]
    fn a_lost_prepare_vote_is_recovered_within_the_view() {
        recovers_within_the_view(|from, to, message| (from, to) == (0, 2) && is_prepare(message));
    }

    /// One lost commit vote costs nothing: the two that decide pass their
    /// certificate on. Here each validator misses one, so none can decide
    #[test]
    fn lost_commit_votes_are_recovered_within_the_view() {
        recovers_within_the_view(|from, to, message| to == (from + 1) % 3 && is_commit(message));
    }

    #[test]
    fn what_is_sent_again_is_what_was_first_sent() {
        let mut cluster = Cluster::new();
        // no commit vote arrives, so the view does not decide
        cluster.lost = Box::new(|_, _, _, message| is_commit(message));
        for i in 0..3 {
            cluster.propose(i, 0);
        }
        cluster.run_for(RETRANSMIT * 3);

        // node 1 leads the view: sent once, and again on each of three timers
        for kind in [is_proposal, is_prepare, is_commit] {
            let copies: Vec<_> = cluster.sent[1].iter().filter(|m| kind(m)).collect();
            assert_eq!(copies.len(), 4);
            for copy in &copies {
                assert_eq!(alloy_rlp::encode(copy), alloy_rlp::encode(copies[0]));
            }
        }

        let leader = &mut cluster.instances[1];
        leader.handle_timer(AcsTimer::Retransmit);
        let outputs = drain(leader);
        let [submission, proposal, prepare, commit] = sent(&outputs)[..] else {
            panic!("the submission, the proposal and a vote of each kind");
        };
        assert!(is_submission(submission) && is_proposal(proposal));
        assert!(is_prepare(prepare) && is_commit(commit));
        assert_eq!(outputs.last(), announcement(estimate(1, 0)).last());
    }

    #[test]
    fn votes_received_again_are_counted_once() {
        let mut cluster = Cluster::new();
        for i in 0..3 {
            cluster.propose(i, 0);
        }
        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1, 2]);

        let mut acs = instance(0);
        acs.propose(proposal(0));
        for i in [1, 2] {
            receive(&mut acs, estimate(i, 0));
        }
        drain(&mut acs);
        // what validator `from` sent of `kind` in the cluster, three times over
        let mut thrice = |from: usize, kind: fn(&AcsMessage) -> bool| {
            let message = cluster.sent[from].iter().find(|m| kind(m));
            for _ in 0..3 {
                acs.handle_message(dummy_index(node(from)), message.expect("sent").clone());
            }
            (drain(&mut acs), acs.decision().cloned())
        };

        let (outputs, _) = thrice(1, is_proposal);
        assert!(matches!(sent(&outputs)[..], [vote] if is_prepare(vote)));
        // its own vote and one other, however often, are no quorum
        assert!(thrice(0, is_prepare).0.is_empty());
        assert!(thrice(1, is_prepare).0.is_empty());
        let (outputs, _) = thrice(2, is_prepare);
        assert!(matches!(sent(&outputs)[..], [vote] if is_commit(vote)));

        assert_eq!(thrice(0, is_commit), (Vec::new(), None));
        assert_eq!(thrice(1, is_commit), (Vec::new(), None));
        let (outputs, decision) = thrice(2, is_commit);
        assert!(matches!(sent(&outputs)[..], [qc] if is_commit_certificate(qc)));
        assert_eq!(decision.as_ref(), cluster.instances[0].decision());
    }

    #[test]
    fn votes_are_sent_again_only_from_entering_until_the_decision_or_abandon() {
        let mut cluster = Cluster::new();
        // validator 2 hears of no commit, and does not decide with the others
        cluster.lost = Box::new(|_, _, to, message| {
            to == 2 && (is_commit(message) || is_commit_certificate(message))
        });
        for i in 0..3 {
            cluster.propose(i, 0);
        }
        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1]);
        let again = |acs: &mut MvbaAcs| {
            acs.handle_timer(AcsTimer::Retransmit);
            drain(acs)
        };

        assert!(again(&mut cluster.instances[0]).is_empty());

        let undecided = &mut cluster.instances[2];
        let outputs = again(undecided);
        let [submission, prepare, commit] = sent(&outputs)[..] else {
            panic!("the submission and a vote of each kind");
        };
        assert!(is_submission(submission) && is_prepare(prepare) && is_commit(commit));
        undecided.abandon();
        assert!(again(undecided).is_empty());

        // validator 3 holds the proposal and the votes, but has not entered
        let mut waiting = instance(3);
        waiting.propose(proposal(0));
        for message in cluster.sent[1].iter().filter(|m| !is_submission(m)) {
            waiting.handle_message(dummy_index(node(1)), message.clone());
        }
        assert!(!waiting.entered);
        assert_eq!(drain(&mut waiting), announcement(estimate(3, 0)));
        assert_eq!(again(&mut waiting), announcement(estimate(3, 0)));
    }

    #[test]
    fn only_the_latest_view_is_held_to_send_again() {
        let mut cluster = Cluster::new();
        // no commit vote arrives, so every view times out
        cluster.lost = Box::new(|_, _, _, message| is_commit(message));
        for i in 0..3 {
            cluster.propose(i, 0);
        }
        // looked at every hop: a timeout would be held only between two views
        let end = cluster.now + VIEW_TIMEOUT * 12;
        while cluster.now < end {
            cluster.run_for(HOP);
            for acs in &cluster.instances[..3] {
                let held: Vec<_> = acs.resend.iter().cloned().map(AcsMessage::Mvba).collect();
                let kinds = [is_proposal, is_prepare, is_commit]
                    .map(|kind| held.iter().filter(|m| kind(m)).count());
                assert!(kinds.iter().all(|count| *count <= 1));
                assert_eq!(kinds.iter().sum::<usize>(), held.len());
            }
        }
        assert!(cluster.decided().is_empty());

        for acs in &cluster.instances[..3] {
            let views: Vec<_> = acs.resend.iter().filter_map(view_of).collect();
            assert!(matches!(views.len(), 1..=3));
            assert!(
                views
                    .iter()
                    .all(|view| *view == views[0] && *view >= h::view(8))
            );
        }
    }

    /// Loses about `percent` of what validators send each other, by a fixed
    /// sequence of draws
    fn lossy(seed: u64, percent: u64) -> Box<dyn Fn(Timestamp, usize, usize, &AcsMessage) -> bool> {
        let draws = Cell::new(seed);
        Box::new(move |_, from, to, _| {
            let draw = draws
                .get()
                .wrapping_mul(0x5851_F42D_4C95_7F2D)
                .wrapping_add(1);
            draws.set(draw);
            from != to && (draw >> 33) % 100 < percent
        })
    }

    /// The node's loss scenarios: six of eight validators, a quorum only
    /// together, lose a tenth of what they send each other
    #[test]
    fn a_lossy_cluster_that_needs_every_live_vote_decides_within_two_views() {
        // neither silent validator leads before view 7
        const LIVE: [usize; 6] = [0, 1, 2, 5, 6, 7];

        for seed in 0..32 {
            let mut cluster = Cluster::of(staked(&[1; 8]));
            cluster.lost = lossy(seed, 10);
            for i in LIVE {
                cluster.propose(i, 10 * i as u64);
            }

            cluster.run_for(VIEW_TIMEOUT * 3);
            assert_eq!(cluster.decided(), LIVE, "seed {seed}");
            cluster.certificate(&LIVE);
            for i in LIVE {
                let decision = cluster.instances[i].decision().expect("decided");
                assert!(decision.commit_qc.scope.view <= h::view(2), "seed {seed}");
            }
        }
    }

    #[test]
    fn a_submission_is_pending_from_propose_until_the_decision_or_abandon() {
        let mut cluster = Cluster::new();
        assert!(!cluster.instances[0].has_pending_submission());
        for i in 0..4 {
            cluster.propose(i, 0);
        }
        assert!(cluster.instances[0].has_pending_submission());
        cluster.instances[3].abandon();
        assert!(!cluster.instances[3].has_pending_submission());

        cluster.run_for(HOP * 4);
        assert_eq!(cluster.decided(), [0, 1, 2]);
        assert!(!cluster.instances[0].has_pending_submission());

        // a proposal the instance did not sign leaves nothing pending
        let outsider = NodeId::dummy(7);
        let context = AcsContext {
            self_index: None,
            key: Arc::new(outsider.keypair()),
            ..context(0)
        };
        let mut acs = MvbaAcs::new(&context, WINDOW);
        acs.propose(proposal(0));
        assert!(!acs.has_pending_submission());
    }

    #[test]
    fn the_submitter_of_a_valid_submission_is_named_without_an_instance() {
        let submitter = |window, submission| {
            MvbaAcs::submitter(&context(0), window, &AcsMessage::Submission(submission))
        };
        assert_eq!(
            submitter(WINDOW, estimate(2, 30)),
            Some(dummy_index(node(2)))
        );

        let mut forged = estimate(2, 0);
        forged.submitter = dummy_index(node(3));
        assert_eq!(submitter(WINDOW, forged), None);
        // signed for another window than the one it is sent to
        assert_eq!(submitter(WindowId(5), estimate(2, 0)), None);
        assert_eq!(submitter(WINDOW, signed(2, WINDOW, PREV, PREV)), None);
        assert_eq!(submitter(WINDOW, estimate(4, 0)), None);

        let set = CandidateSet::new(vec![estimate(0, 0)]);
        let leader = node(1).keypair();
        let proposal = PrePrepareMsg::new_signed(WINDOW, h::view(1), set, None, &leader);
        let message = AcsMessage::Mvba(MvbaMessage::PrePrepare(proposal));
        assert_eq!(MvbaAcs::submitter(&context(0), WINDOW, &message), None);
    }

    /// Invariant 3: the second call is ignored, whatever it proposes
    #[test]
    fn proposing_twice_signs_once() {
        let mut acs = instance(0);
        acs.propose(proposal(0));
        acs.propose(proposal(40));
        acs.propose(proposal(0));
        assert_eq!(drain(&mut acs), announcement(estimate(0, 0)));
        assert_eq!(acs.own, Some(estimate(0, 0)));

        acs.handle_timer(AcsTimer::Retransmit);
        assert_eq!(drain(&mut acs), announcement(estimate(0, 0)));
    }

    #[test]
    fn an_estimate_no_valid_set_can_hold_is_not_signed() {
        let earliest = PREV + LENGTH;
        let too_early = DeadlineProposal {
            prev_deadline: PREV,
            deadline: earliest.saturating_sub_delta(TimestampDelta::from_nanos(1)),
        };
        let end = Timestamp::from_nanos(u128::MAX);
        let end_of_time = DeadlineProposal {
            prev_deadline: end,
            deadline: end,
        };

        let mut acs = instance(0);
        acs.propose(too_early);
        acs.propose(end_of_time);
        assert!(drain(&mut acs).is_empty());
        assert_eq!(acs.own, None);

        // neither counts as the one proposal of the instance
        acs.propose(proposal(0));
        assert_eq!(drain(&mut acs), announcement(estimate(0, 0)));
    }

    #[test]
    fn a_validator_outside_the_committee_submits_nothing() {
        let outsider = NodeId::dummy(7);
        let context = AcsContext {
            self_index: None,
            key: Arc::new(outsider.keypair()),
            ..context(0)
        };
        let mut acs = MvbaAcs::new(&context, WINDOW);
        acs.propose(proposal(0));
        for i in 0..4 {
            receive(&mut acs, estimate(i, 0));
        }
        assert!(drain(&mut acs).is_empty());
        assert!(!acs.entered);
    }

    #[test]
    fn a_set_that_is_not_valid_is_not_entered() {
        // the own submission is checked nowhere else; this key is not node 1's
        let context = AcsContext {
            key: Arc::new(node(3).keypair()),
            ..context(1)
        };
        let mut acs = MvbaAcs::new(&context, WINDOW);
        acs.propose(proposal(0));
        assert_eq!(drain(&mut acs).len(), 2);

        for i in [0, 2] {
            receive(&mut acs, estimate(i, 0));
        }
        assert_eq!(acs.submissions.len(), 2);
        assert!(!acs.entered);
        assert!(drain(&mut acs).is_empty());
    }

    #[test]
    fn the_genesis_window_instance_is_inert() {
        let genesis = WindowId::FIRST;
        let mut acs = MvbaAcs::new(&context(1), genesis);
        assert!(drain(&mut acs).is_empty());

        for i in [0, 2, 3] {
            receive(&mut acs, signed(i, genesis, PREV, late(0)));
        }
        assert!(acs.submissions.is_empty());
        acs.propose(proposal(0));
        acs.handle_timer(AcsTimer::Retransmit);
        acs.handle_timer(AcsTimer::Mvba(TimerEvent::ViewTimeout(h::view(1))));
        assert!(drain(&mut acs).is_empty());
        assert_eq!(acs.own, None);
        assert!(!acs.entered);
        assert_eq!(acs.decision(), None);
    }

    #[test]
    fn untrusted_submissions_are_dropped_without_a_panic() {
        let end = Timestamp::from_nanos(u128::MAX);
        let mut forged = estimate(2, 0);
        forged.submitter = dummy_index(node(3));
        let dropped = [
            // outside the committee, and past any index a map has grown to
            estimate(4, 0),
            Submission {
                submitter: ValidatorIndex::new_unchecked(MAX_VALIDATORS - 1),
                ..estimate(2, 0)
            },
            forged,
            signed(2, WindowId(5), PREV, late(0)),
            signed(2, WINDOW, PREV, PREV),
            signed(2, WINDOW, end, end),
        ];

        let mut acs = instance(1);
        acs.propose(proposal(0));
        drain(&mut acs);
        let relay = dummy_index(node(3));
        for submission in dropped {
            // also relayed by another validator
            acs.handle_message(relay, AcsMessage::Submission(submission));
        }
        assert!(acs.submissions.is_empty());

        // the first valid one of a validator is kept, whoever relays it
        acs.handle_message(relay, AcsMessage::Submission(estimate(2, 1)));
        receive(&mut acs, estimate(2, 2));
        assert_eq!(acs.submissions[dummy_index(node(2))], estimate(2, 1));
        assert!(drain(&mut acs).is_empty());
    }

    #[test]
    fn untrusted_sets_are_dropped_without_a_panic() {
        let leader = node(1);
        let propose = |submissions: Vec<Submission>| {
            let set = CandidateSet::new(submissions);
            let key = leader.keypair();
            let proposal = PrePrepareMsg::new_signed(WINDOW, h::view(1), set, None, &key);
            AcsMessage::Mvba(MvbaMessage::PrePrepare(proposal))
        };
        let quorum = || (0..3).map(|i| estimate(i, 0)).collect::<Vec<_>>();
        let repeated = [quorum(), vec![estimate(2, 0)]].concat();
        let outside = [quorum(), vec![estimate(4, 0)]].concat();
        let few = quorum()[..2].to_vec();

        let mut acs = instance(0);
        acs.propose(proposal(0));
        for i in [1, 2] {
            receive(&mut acs, estimate(i, 0));
        }
        assert!(acs.entered);
        drain(&mut acs);

        for invalid in [repeated, outside, few] {
            acs.handle_message(dummy_index(leader), propose(invalid));
            assert!(drain(&mut acs).is_empty());
        }
        // from a validator that does not lead
        acs.handle_message(dummy_index(node(2)), propose(quorum()));
        assert!(drain(&mut acs).is_empty());

        acs.handle_message(dummy_index(leader), propose(quorum()));
        let outputs = drain(&mut acs);
        assert!(matches!(
            sent(&outputs)[..],
            [AcsMessage::Mvba(MvbaMessage::Prepare(_))]
        ));
    }

    /// `NopAcs` decisions verify trivially; these are the first that can fail
    #[test]
    fn a_certificate_that_does_not_verify_is_told_apart() {
        let mut cluster = Cluster::new();
        for i in 0..4 {
            cluster.propose(i, 10 * i as u64);
        }
        cluster.run_for(HOP * 4);
        let genuine = cluster.certificate(&[0, 1, 2, 3]);
        let context = context(3);
        assert!(WindowDecision::verify(&genuine, &context));

        let longer_window = AcsContext {
            window_length: LENGTH * 2,
            ..context.clone()
        };
        assert!(!WindowDecision::verify(&genuine, &longer_window));
        let other_committee = context_in(3, staked(&[1, 1, 1, 1, 1]));
        assert!(!WindowDecision::verify(&genuine, &other_committee));

        // a valid set, but not the one the commit certificate is over
        let other_set = WindowCertificate {
            set: CandidateSet::new((1..4).map(|i| estimate(i, 10 * i)).collect()),
            ..genuine.clone()
        };
        assert!(other_set.set.is_valid(WINDOW, LENGTH, &h::validator_data()));
        assert!(!WindowDecision::verify(&other_set, &context));

        let other_window = WindowCertificate {
            window: WindowId(5),
            ..genuine.clone()
        };
        assert!(!WindowDecision::verify(&other_window, &context));

        // the commit certificate of an instance that did not decide this set
        let mut forged = genuine;
        forged.commit_qc = h::commit_qc_in(
            WINDOW,
            h::view(1),
            other_set.set.entries(),
            &h::quorum(),
            &h::validator_data(),
        );
        assert!(!WindowDecision::verify(&forged, &context));
    }

    fn list(fields: &[&dyn Encodable]) -> Vec<u8> {
        let mut out = Vec::new();
        alloy_rlp::encode_list::<_, dyn Encodable>(fields, &mut out);
        out
    }

    #[test]
    fn the_messages_of_an_instance_are_tagged_lists() {
        let submission = estimate(1, 10);
        let message = AcsMessage::Submission(submission.clone());
        assert_eq!(alloy_rlp::encode(&message), list(&[&1u8, &submission]));
        assert_roundtrip(&message);

        let set = CandidateSet::new((0..3).map(|i| estimate(i, i)).collect());
        let entries = set.entries();
        let key = node(1).keypair();
        let proposal = MvbaMessage::PrePrepare(PrePrepareMsg::new_signed(
            WINDOW,
            h::view(1),
            set,
            None,
            &key,
        ));
        let message = AcsMessage::Mvba(proposal.clone());
        assert_eq!(alloy_rlp::encode(&message), list(&[&2u8, &proposal]));
        assert_roundtrip(&message);

        let validators = h::validator_data();
        let commit_qc = h::commit_qc_in(WINDOW, h::view(1), entries, &h::quorum(), &validators);
        assert_roundtrip(&AcsMessage::Mvba(MvbaMessage::CommitQc(commit_qc)));

        for bad in [
            list(&[&3u8, &submission]),
            list(&[&2u8, &submission]),
            list(&[&1u8, &submission, &0u8]),
            list(&[&1u8]),
        ] {
            assert!(alloy_rlp::decode_exact::<AcsMessage>(&bad).is_err());
        }
    }
}
