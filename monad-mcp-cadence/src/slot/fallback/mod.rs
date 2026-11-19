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

//! The fallback path: agreement on a *metablock* -- one certified entry per
//! proposer -- when the fast path cannot commit a slot. Votes and certificates
//! range over `entries(x)`, never over the value that carried them

pub mod certified_metablock;
pub mod monad_mvba;
use std::{collections::VecDeque, fmt::Debug, hash::Hash};

use alloy_rlp::{Decodable, Encodable, RlpEncodable, RlpEncodableWrapper};
pub use monad_mvba::FallbackCommitQc;

/// MetaBlock components are exported
pub use super::fast::CertifiedEntry;
pub use super::fast::{
    EnterFallbackCert, EnterFallbackVote, Entry, FallbackEntry, FallbackQc, FastQc,
};
use super::{
    super::{
        message::{Inbound, Outbound, SlotRecipients},
        runtime::Runtime,
        timers::Timers,
    },
    types::{Lanes, RepeatUntil, Timestamp, TimestampDelta, ValidatorData, ValidatorIndex},
};
use crate::spec::vote::SigningDomain;

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, RlpEncodableWrapper)]
pub struct FallbackView(u64);

// u64::MAX is never a view, so `next` cannot overflow on a decoded one
impl Decodable for FallbackView {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let view = u64::decode(buf)?;
        if view == u64::MAX {
            return Err(alloy_rlp::Error::Custom("view out of range"));
        }
        Ok(Self(view))
    }
}

/// The instance and view authenticated by an MVBA vote.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, RlpEncodable)]
pub struct MvbaScope<I> {
    pub id: I,
    pub view: FallbackView,
}

impl<I: Decodable> Decodable for MvbaScope<I> {
    fn decode(buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        let mut payload = alloy_rlp::Header::decode_bytes(buf, true)?;
        let id = I::decode(&mut payload)?;
        let view = FallbackView::decode(&mut payload)?;
        if !payload.is_empty() {
            return Err(alloy_rlp::Error::UnexpectedLength);
        }
        if view < FallbackView::FIRST {
            return Err(alloy_rlp::Error::Custom("scope names no view"));
        }
        Ok(Self { id, view })
    }
}

impl<I> MvbaScope<I> {
    pub const fn new(id: I, view: FallbackView) -> Self {
        Self { id, view }
    }
}

impl FallbackView {
    /// Views are 1-indexed; view 0 is the not-yet-started state
    const GENESIS: Self = Self(0);
    const FIRST: Self = Self(1);

    pub const fn get(self) -> u64 {
        self.0
    }

    fn next(self) -> Self {
        Self(self.0 + 1)
    }

    fn saturating_sub(self, views: u64) -> Self {
        Self(self.0.saturating_sub(views))
    }
}

/// The value the MVBA agrees on: one certified entry per proposer
#[derive(Clone, PartialEq, Eq, Hash, Debug, RlpEncodableWrapper)]
pub struct Metablock(Lanes<CertifiedEntry>);

impl Metablock {
    pub fn new(entries: Lanes<CertifiedEntry>) -> Self {
        Self(entries)
    }
}

pub trait ValidateInput {
    type Context;

    fn validate(&self, context: &Self::Context) -> bool;
}

pub trait ValidateCert: Clone + Eq + Hash + Debug {
    type Context;

    fn validate(&self, context: &Self::Context) -> bool;
}

/// What an MVBA instance runs for. Instances of two kinds share neither ids
/// nor signing domains, so their messages are not interchangeable
pub trait MvbaKind {
    type Id: Copy + Eq + Hash + Debug + Encodable + Decodable;
    type PrePrepareDomain: SigningDomain;
    type PrepareDomain: SigningDomain;
    type CommitDomain: SigningDomain;
    type TimeoutDomain: SigningDomain;

    /// Where the placeholder round-robin leader rule starts for `id`
    fn leader_seed(id: Self::Id) -> u64;

    /// Until when the commit certificate of a decision is sent again; `None`
    /// sends it once
    fn commit_qc_repeat(id: Self::Id) -> Option<RepeatUntil>;
}

/// What votes range over. It fixes the kind, so votes and certificates are
/// keyed by their entries alone
pub trait MvbaEntries: Clone + Eq + Hash + Debug + Encodable {
    type Kind: MvbaKind;
}

/// The instance id of the kind `E` belongs to
pub type IdOf<E> = <<E as MvbaEntries>::Kind as MvbaKind>::Id;

/// One instance per slot, over the entries of a metablock
pub struct SlotKind;

impl MvbaEntries for Lanes<Entry> {
    type Kind = SlotKind;
}

/// The votable projection of an MVBA value: `entries(x)` in the paper
pub trait Votable: Clone + Eq + Hash + Debug {
    // votes range over the entries, so they must be signable
    type Entries: MvbaEntries;

    fn entries(&self) -> Self::Entries;
}

/// A protocol for Agreement on a Core Set
pub trait Mvba<V>
where
    V: ValidateInput + Votable,
{
    type Message;
    type Context;
    type TimerEvent;

    /// What a validator registers at entry
    type Input;

    /// What proves a decision to a party outside the instance
    type DecisionProof;

    /// `validation_context` is what the instance validates values against
    fn new(ctx: Self::Context, validation_context: V::Context) -> Self;

    /// At most one input per instance
    fn propose(&mut self, input: Self::Input);

    /// The instance this is, a slot for the slot kind
    fn id(&self) -> IdOf<V::Entries>;

    /// The validators the sender indices refer to
    fn validator_data(&self) -> &ValidatorData;

    fn handle_message(&mut self, sender: ValidatorIndex, message: Self::Message);

    fn handle_timer(&mut self, timer_event: Self::TimerEvent);

    // Q: can abandon be implicit via destruction? or do we need it to inform
    // persistence
    fn abandon(&mut self);

    /// The decided value. `Some` only once the block behind the certified
    /// entries is held, which may need retrieval
    fn decision(&self) -> Option<&V>;

    /// The certificate behind [`Mvba::decision`]. `Some` exactly when the
    /// decision is
    fn decision_proof(&self) -> Option<&Self::DecisionProof>;

    fn poll(&mut self) -> Option<MVBAOutput<Self::Message, Self::TimerEvent>>;
}

pub enum MVBAOutput<M, T> {
    Send(Outbound<M, SlotRecipients>),
    /// (Re-)schedule `timer_event` to fire once after `duration`. Arming an
    /// event already pending replaces it -- the last arm wins, as in
    /// [`super::SlotOutput::ScheduleTimer`]
    ScheduleTimer {
        duration: TimestampDelta,
        timer_event: T,
    },
}

pub struct MvbaRuntime<M, V>
where
    M: Mvba<V>,
    V: ValidateInput + Votable,
{
    mvba: M,

    outbox: VecDeque<Outbound<M::Message>>,
    timers: Timers<M::TimerEvent>,

    decisions: VecDeque<V>,
    reported: Option<V>,
}

impl<A, V> MvbaRuntime<A, V>
where
    A: Mvba<V>,
    V: ValidateInput + Votable<Entries: MvbaEntries<Kind = SlotKind>>,
    A::TimerEvent: Eq,
{
    /// A validator that is never handed an input only listens: its state
    /// machine gates voting and deciding on that input
    pub fn new(mvba: A) -> Self {
        Self {
            mvba,
            outbox: VecDeque::new(),
            timers: Timers::default(),
            decisions: VecDeque::new(),
            reported: None,
        }
    }

    fn drain(&mut self, now: Timestamp) {
        while let Some(output) = self.mvba.poll() {
            match output {
                MVBAOutput::Send(outbound) => self.send(outbound),
                MVBAOutput::ScheduleTimer {
                    duration,
                    timer_event,
                } => {
                    // the last arm of the same event wins
                    self.timers.retain(|armed| *armed != timer_event);
                    self.timers.schedule(now + duration, timer_event);
                }
            }
        }
        self.report_decision();
    }

    // the boundary of a standalone instance: its recipients get their slot here
    fn send(&mut self, outbound: Outbound<A::Message, SlotRecipients>) {
        use crate::spec::validator::ValidatorData as _;

        let Outbound { to, message, qos } = outbound;
        let to = to.at(self.mvba.id(), self.mvba.validator_data().len());
        self.outbox.push_back(Outbound { to, message, qos });
    }

    // reports the first decision, and any later one that differs from it
    fn report_decision(&mut self) {
        let Some(decision) = self.mvba.decision() else {
            return;
        };
        if self.reported.as_ref() == Some(decision) {
            return;
        }
        let decision = decision.clone();
        self.decisions.push_back(decision.clone());
        self.reported = Some(decision);
    }
}

impl<A, V> Runtime for MvbaRuntime<A, V>
where
    A: Mvba<V>,
    V: ValidateInput + Votable<Entries: MvbaEntries<Kind = SlotKind>>,
    A::TimerEvent: Eq,
{
    type Message = A::Message;
    // at most one per instance
    type LocalIn = A::Input;
    type LocalOut = V;

    fn receive(&mut self, now: Timestamp, inbound: Inbound<A::Message>) {
        let Inbound { sender, message } = inbound;
        use crate::spec::validator::ValidatorData as _;

        // the boundary of a standalone instance: a sender becomes a validator
        // index here, as in Chorus::handle_message
        let Some(sender) = self.mvba.validator_data().index_of(&sender) else {
            return;
        };
        self.mvba.handle_message(sender, message);
        self.drain(now);
    }

    fn poll_msg(&mut self) -> Option<Outbound<A::Message>> {
        self.outbox.pop_front()
    }

    fn handle_input(&mut self, now: Timestamp, input: A::Input) {
        self.mvba.propose(input);
        self.drain(now);
    }

    fn poll_output(&mut self) -> Option<V> {
        self.decisions.pop_front()
    }

    fn handle_due(&mut self, now: Timestamp) {
        while let Some(timer_event) = self.timers.pop_due(now) {
            self.mvba.handle_timer(timer_event);
            self.drain(now);
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.timers.next_due()
    }
}
