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

use std::convert::Infallible;

use alloy_rlp::{Decodable, Encodable, RlpDecodable, RlpEncodable};

use super::{
    Acs, AcsOutput, DeadlineProposal, WindowDecision,
    types::{Timestamp, TimestampDelta, ValidatorIndex, WindowId},
};

/// An ACS that never communicates: it ignores the proposed deadline and
/// decides `prev_deadline` plus one window length, alike at every validator.
pub struct NopAcs {
    window: WindowId,
    // `slots_per_window * slot_interval`
    window_length: TimestampDelta,
    decision: Option<NopDecision>,
}

/// A decision without proof: it verifies trivially
#[derive(Debug, Clone, PartialEq, Eq, RlpEncodable, RlpDecodable)]
pub struct NopDecision {
    pub window: WindowId,
    pub prev_first_deadline: Timestamp,
    pub first_deadline: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NoMessage {}

impl Acs for NopAcs {
    type Input = DeadlineProposal;
    type Decision = NopDecision;
    type Message = NoMessage;
    type Timer = Infallible;
    type Context = TimestampDelta;

    fn new(window_length: &Self::Context, window: WindowId) -> Self {
        Self {
            window,
            window_length: *window_length,
            decision: None,
        }
    }

    fn submitter(
        _window_length: &Self::Context,
        _window: WindowId,
        message: &Self::Message,
    ) -> Option<ValidatorIndex> {
        match *message {}
    }

    fn propose(&mut self, input: DeadlineProposal) {
        self.decision = Some(NopDecision {
            window: self.window,
            prev_first_deadline: input.prev_deadline,
            first_deadline: input.prev_deadline + self.window_length,
        });
    }

    fn handle_message(&mut self, _sender: ValidatorIndex, message: Self::Message) {
        match message {}
    }

    fn handle_timer(&mut self, timer: Self::Timer) {
        match timer {}
    }

    fn abandon(&mut self) {}

    fn decision(&self) -> Option<&NopDecision> {
        self.decision.as_ref()
    }

    fn has_pending_submission(&self) -> bool {
        false
    }

    fn poll(&mut self) -> Option<AcsOutput<Self::Message, Self::Timer>> {
        None
    }
}

impl WindowDecision for NopDecision {
    type Context = TimestampDelta;

    fn window(&self) -> WindowId {
        self.window
    }

    fn prev_first_deadline(&self) -> Timestamp {
        self.prev_first_deadline
    }

    fn first_deadline(&self, _window_length: &Self::Context) -> Timestamp {
        self.first_deadline
    }

    fn verify(&self, _window_length: &Self::Context) -> bool {
        true
    }
}

impl Encodable for NoMessage {
    fn encode(&self, _out: &mut dyn bytes::BufMut) {
        panic!("NoMessage cannot be encoded");
    }

    fn length(&self) -> usize {
        panic!("NoMessage has no encoded length");
    }
}

impl Decodable for NoMessage {
    fn decode(_buf: &mut &[u8]) -> alloy_rlp::Result<Self> {
        Err(alloy_rlp::Error::Custom("NoMessage has no wire messages"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decides_one_window_length_after_the_previous_deadline() {
        let window_length = TimestampDelta::from_nanos(100);
        let mut acs = NopAcs::new(&window_length, WindowId(3));
        assert_eq!(acs.decision(), None);

        // the proposed deadline is a local estimate and must not leak in
        acs.propose(DeadlineProposal {
            prev_deadline: Timestamp::from_nanos(1_000),
            deadline: Timestamp::from_nanos(5_000),
        });

        let decision = acs.decision().unwrap();
        assert!(decision.verify(&window_length));
        assert_eq!(decision.window(), WindowId(3));
        assert_eq!(decision.prev_first_deadline(), Timestamp::from_nanos(1_000));
        assert_eq!(
            decision.first_deadline(&window_length),
            Timestamp::from_nanos(1_100)
        );
        assert!(acs.poll().is_none());
    }
}
