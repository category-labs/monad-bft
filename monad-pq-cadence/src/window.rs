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

//! The agreement on the first deadline of one window: Coda with range
//! validity, then the halting gadget. It knows nothing about slots.

use std::collections::VecDeque;

use monad_pq_api::{Timestamp, ValidatorIndex};
use monad_pq_coda::{Coda, CodaConfig, CodaOutput, CodaPersist, DUMMY_VIEW, InRange, Step};

use super::{halting::HaltingGadget, message::WindowMessage, persist::WindowPersist};

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum WindowOutput {
    // record() changed; it is written before the other outputs of the same
    // call are released
    PersistChanged,
    // to every validator of the window; the own message is counted already
    Broadcast(WindowMessage),
    // the window may open; a recovered instance that had halted repeats it
    Halted,
}

pub struct WindowAgreement {
    state: State,
    outputs: VecDeque<WindowOutput>,
}

enum State {
    Running(Running),
    // what a restart needs; the received messages are gone
    Halted {
        deadline: Timestamp,
        coda: CodaPersist<Timestamp>,
    },
}

struct Running {
    coda: Coda<InRange<Timestamp>>,
    gadget: HaltingGadget<Timestamp>,
    // finalized
    deadline: Option<Timestamp>,
}

impl WindowAgreement {
    // takes part from the start, without an input
    pub fn new(config: CodaConfig) -> Self {
        Self {
            state: State::Running(Running::new(Coda::new(config), None)),
            outputs: VecDeque::new(),
        }
    }

    // broadcasts every own message again
    pub fn recover(config: CodaConfig, record: WindowPersist, now: Timestamp) -> Self {
        let mut outputs = VecDeque::new();
        let state = match record {
            WindowPersist {
                deadline: Some(deadline),
                halted: true,
                coda,
                ..
            } => {
                let sent = coda.sent.iter().cloned().map(WindowMessage::Coda);
                let messages = sent.chain([WindowMessage::Finalized(deadline)]);
                outputs.extend(messages.map(WindowOutput::Broadcast));
                outputs.push_back(WindowOutput::Halted);
                State::Halted { deadline, coda }
            }
            WindowPersist { deadline, coda, .. } => {
                let coda = Coda::recover(config, coda, now);
                let mut running = Running::new(coda, deadline);
                if let Some(deadline) = deadline {
                    running.announce(deadline, &mut outputs);
                }
                State::Running(running)
            }
        };
        let mut agreement = Self { state, outputs };
        agreement.advance();
        agreement
    }

    pub fn deadline(&self) -> Option<Timestamp> {
        match &self.state {
            State::Running(running) => running.deadline,
            State::Halted { deadline, .. } => Some(*deadline),
        }
    }

    pub fn is_halted(&self) -> bool {
        matches!(self.state, State::Halted { .. })
    }

    fn coda_record(&self) -> &CodaPersist<Timestamp> {
        match &self.state {
            State::Running(running) => running.coda.persistent(),
            State::Halted { coda, .. } => coda,
        }
    }

    // read from the record, so a restart never gives a second input
    pub fn has_input(&self) -> bool {
        let mut sent = self.coda_record().sent.iter();
        sent.any(|message| message.step == Step::Vote1 && message.view == DUMMY_VIEW)
    }

    pub fn record(&self, window: u64) -> WindowPersist {
        WindowPersist {
            window,
            coda: self.coda_record().clone(),
            deadline: self.deadline(),
            halted: self.is_halted(),
        }
    }

    pub fn start(&mut self, now: Timestamp, input: Timestamp) {
        if self.has_input() {
            return;
        }
        if let State::Running(running) = &mut self.state {
            running.coda.start(now, input);
            self.advance();
        }
    }

    // the caller authenticated the sender, a validator of the window
    pub fn handle_message(
        &mut self,
        now: Timestamp,
        sender: ValidatorIndex,
        message: WindowMessage,
    ) {
        let State::Running(running) = &mut self.state else {
            return;
        };
        // the transport loops the own broadcasts back
        if sender == running.coda.config().me {
            return;
        }
        match message {
            WindowMessage::Coda(message) => running.coda.handle_message(now, sender, message),
            WindowMessage::Finalized(deadline) => {
                running.gadget.record(sender, deadline);
            }
        }
        self.advance();
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        match &self.state {
            State::Running(running) => running.coda.next_due(),
            State::Halted { .. } => None,
        }
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        if let State::Running(running) = &mut self.state {
            running.coda.handle_due(now);
            self.advance();
        }
    }

    pub fn poll(&mut self) -> Option<WindowOutput> {
        self.outputs.pop_front()
    }

    fn advance(&mut self) {
        let State::Running(running) = &mut self.state else {
            return;
        };
        running.collect(&mut self.outputs);
        let may_halt = running.gadget.may_halt(&running.coda.config().quorums);
        if may_halt && let Some(deadline) = running.deadline {
            let coda = running.coda.persistent().clone();
            self.state = State::Halted { deadline, coda };
            self.outputs.push_back(WindowOutput::PersistChanged);
            self.outputs.push_back(WindowOutput::Halted);
        }
    }
}

impl Running {
    fn new(coda: Coda<InRange<Timestamp>>, deadline: Option<Timestamp>) -> Self {
        Self {
            coda,
            gadget: HaltingGadget::default(),
            deadline,
        }
    }

    fn collect(&mut self, outputs: &mut VecDeque<WindowOutput>) {
        while let Some(output) = self.coda.poll() {
            match output {
                CodaOutput::Broadcast(message) => {
                    let message = WindowMessage::Coda(message);
                    outputs.push_back(WindowOutput::Broadcast(message));
                }
                CodaOutput::Decide(deadline) => self.finalize(deadline, outputs),
                CodaOutput::PersistChanged => outputs.push_back(WindowOutput::PersistChanged),
            }
        }
        let finalizable = self.gadget.finalizable(&self.coda.config().quorums);
        if let Some(deadline) = finalizable {
            self.finalize(deadline, outputs);
        }
    }

    // the first value stays
    fn finalize(&mut self, deadline: Timestamp, outputs: &mut VecDeque<WindowOutput>) {
        if self.deadline.is_some() {
            return;
        }
        self.deadline = Some(deadline);
        outputs.push_back(WindowOutput::PersistChanged);
        self.announce(deadline, outputs);
    }

    fn announce(&mut self, deadline: Timestamp, outputs: &mut VecDeque<WindowOutput>) {
        self.gadget.record(self.coda.config().me, deadline);
        let message = WindowMessage::Finalized(deadline);
        outputs.push_back(WindowOutput::Broadcast(message));
    }
}

#[cfg(test)]
mod tests {
    use std::iter;

    use monad_pq_api::{Slot, TimestampDelta};
    use monad_pq_coda::{CodaMessage, Quorums};
    use monad_pq_test_util::epoch_of;

    use super::*;

    const DEADLINE: Timestamp = Timestamp::from_millis(700);

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    // of validator 0 of 4
    fn config() -> CodaConfig {
        CodaConfig {
            quorums: Quorums::new(epoch_of(4).validators_at(Slot(0)).unwrap()),
            me: ValidatorIndex::new_unchecked(0),
            delta: TimestampDelta::from_millis(50),
        }
    }

    fn deliver(agreement: &mut WindowAgreement, from: usize, message: WindowMessage) {
        agreement.handle_message(at(1), ValidatorIndex::new_unchecked(from), message);
    }

    fn drain(agreement: &mut WindowAgreement) -> Vec<WindowOutput> {
        iter::from_fn(|| agreement.poll()).collect()
    }

    fn finalized(deadline: Timestamp) -> WindowMessage {
        WindowMessage::Finalized(deadline)
    }

    fn vote(value: Timestamp) -> WindowOutput {
        let (step, view) = (Step::Vote1, DUMMY_VIEW);
        let message = CodaMessage { step, view, value };
        WindowOutput::Broadcast(WindowMessage::Coda(message))
    }

    #[test]
    fn f_plus_one_finalize_and_a_quorum_halts() {
        let mut agreement = WindowAgreement::new(config());
        deliver(&mut agreement, 1, finalized(DEADLINE));
        deliver(&mut agreement, 1, finalized(DEADLINE));
        deliver(&mut agreement, 3, finalized(at(1)));
        // the own message, looped back, counts for nobody
        deliver(&mut agreement, 0, finalized(DEADLINE));
        assert!(drain(&mut agreement).is_empty());

        // the second match finalizes; with the own one that is a quorum
        deliver(&mut agreement, 2, finalized(DEADLINE));
        let expected = vec![
            WindowOutput::PersistChanged,
            WindowOutput::Broadcast(finalized(DEADLINE)),
            WindowOutput::PersistChanged,
            WindowOutput::Halted,
        ];
        assert_eq!(drain(&mut agreement), expected);
        assert_eq!(agreement.deadline(), Some(DEADLINE));

        deliver(&mut agreement, 3, finalized(DEADLINE));
        agreement.start(at(2), at(900));
        assert!(drain(&mut agreement).is_empty());
    }

    #[test]
    fn a_decision_finalizes_without_opening_the_window() {
        let mut agreement = WindowAgreement::new(config());
        agreement.start(at(0), DEADLINE);
        for from in [1, 2] {
            for step in [Step::Vote1, Step::Vote2] {
                let view = DUMMY_VIEW;
                let value = DEADLINE;
                let message = CodaMessage { step, view, value };
                deliver(&mut agreement, from, WindowMessage::Coda(message));
            }
        }
        let outputs = drain(&mut agreement);
        assert_eq!(agreement.deadline(), Some(DEADLINE));
        assert!(!agreement.is_halted());
        let announced = WindowOutput::Broadcast(finalized(DEADLINE));
        assert_eq!(outputs.iter().filter(|out| **out == announced).count(), 1);

        // finalized and not halted: announced again, still not open
        let record = agreement.record(1);
        let mut recovered = WindowAgreement::recover(config(), record.clone(), at(5));
        let outputs = drain(&mut recovered);
        assert_eq!(outputs.iter().filter(|out| **out == announced).count(), 1);
        assert!(outputs.contains(&vote(DEADLINE)));
        assert!(!outputs.contains(&WindowOutput::Halted));
        assert_eq!(recovered.record(1), record);

        deliver(&mut recovered, 1, finalized(DEADLINE));
        assert!(!recovered.is_halted());
        deliver(&mut recovered, 2, finalized(DEADLINE));
        assert!(recovered.is_halted());
    }

    #[test]
    fn the_input_is_given_once_across_a_restart() {
        let mut agreement = WindowAgreement::new(config());
        assert!(!agreement.has_input());
        agreement.start(at(0), DEADLINE);
        agreement.start(at(1), at(900));
        let expected = vec![WindowOutput::PersistChanged, vote(DEADLINE)];
        assert_eq!(drain(&mut agreement), expected);

        let mut recovered = WindowAgreement::recover(config(), agreement.record(1), at(5));
        assert!(recovered.has_input());
        recovered.start(at(6), at(950));
        assert_eq!(drain(&mut recovered), vec![vote(DEADLINE)]);
    }

    #[test]
    fn a_halted_instance_has_no_timer_and_repeats_its_messages_after_a_restart() {
        let mut agreement = WindowAgreement::new(config());
        agreement.start(at(0), DEADLINE);
        for from in [1, 2] {
            let (step, view, value) = (Step::Safe, 1, DEADLINE);
            let message = CodaMessage { step, view, value };
            deliver(&mut agreement, from, WindowMessage::Coda(message));
        }
        // validator 0 leads view 1; its proposal and vote stop that timer
        let (step, view, value) = (Step::Safe, 2, DEADLINE);
        for from in [1, 2] {
            let message = CodaMessage { step, view, value };
            deliver(&mut agreement, from, WindowMessage::Coda(message));
        }
        assert!(agreement.next_due().is_some());
        for from in [1, 2] {
            deliver(&mut agreement, from, finalized(DEADLINE));
        }
        assert_eq!(agreement.next_due(), None);
        drain(&mut agreement);
        agreement.handle_due(at(10_000));
        assert!(drain(&mut agreement).is_empty());

        let record = agreement.record(1);
        let sent = record.coda.sent.clone();
        let mut recovered = WindowAgreement::recover(config(), record, at(5));
        assert_eq!(recovered.next_due(), None);
        let outputs = drain(&mut recovered);
        for message in sent {
            assert!(outputs.contains(&WindowOutput::Broadcast(WindowMessage::Coda(message))));
        }
        assert!(outputs.contains(&WindowOutput::Broadcast(finalized(DEADLINE))));
        assert!(outputs.contains(&WindowOutput::Halted));
    }
}
