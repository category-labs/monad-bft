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

use std::collections::HashMap;

use alloy_rlp::{RlpDecodable, RlpEncodable};

use super::{
    super::message::{Outbound, SlotRecipients},
    ConductorAlarm, ConductorConfig, ConductorError,
    acs::{Acs, AcsOutput, DeadlineProposal},
    types::{Slot, Timestamp, ValidatorIndex, WindowId},
};

#[derive(Debug, Clone, PartialEq, Eq, RlpEncodable, RlpDecodable)]
pub struct DeadlineAgreementMessage<M> {
    pub window: WindowId,
    pub acs_message: M,
}

/// What the active round hands the conductor
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgreementOutput<M, T> {
    // to validators of the first slot of the message's window
    Send(Outbound<DeadlineAgreementMessage<M>, SlotRecipients>),
    ScheduleAlarm(Timestamp, ConductorAlarm<T>),
}

struct ActiveDeadlineRound<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    target_window: WindowId,
    proposed: bool,
    acs: A,
    // Latest due time per armed timer. The runtime only schedules, so an
    // alarm from an earlier arm still fires and is filtered against this.
    armed: HashMap<A::Timer, Timestamp>,
}

impl<A> ActiveDeadlineRound<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    fn new(target_window: WindowId, context: &A::Context) -> Self {
        let acs = A::new(context, target_window);
        Self {
            target_window,
            proposed: false,
            acs,
            armed: HashMap::new(),
        }
    }

    // Window whose completion drives this round; None for the genesis round,
    // whose deadline is fixed by config and never proposed on.
    fn opened_window(&self) -> Option<WindowId> {
        self.target_window.checked_prev()
    }

    fn try_propose(
        &mut self,
        config: &ConductorConfig,
        cap: Slot,
        prev_deadline: Timestamp,
        _at: Timestamp,
    ) -> Result<(), ConductorError> {
        let Some(opened_window) = self.opened_window() else {
            return Ok(());
        };

        let sbs_slot = config.sync_boundary_slot(opened_window)?;
        if cap > sbs_slot && !self.proposed {
            // TODO: compute next deadline using at
            let deadline = config.natural_first_slot_deadline(self.target_window)?;
            tracing::info!(window = ?self.target_window, ?cap, ?prev_deadline, ?deadline, "proposing window deadline");
            self.acs.propose(DeadlineProposal {
                prev_deadline,
                deadline,
            });
            self.proposed = true;
        }
        Ok(())
    }

    fn handle_message(
        &mut self,
        sender: ValidatorIndex,
        message: DeadlineAgreementMessage<A::Message>,
    ) {
        if message.window != self.target_window {
            tracing::info!(
                ?sender,
                window = ?message.window,
                target_window = ?self.target_window,
                "ignoring deadline agreement message for inactive window"
            );
            return;
        }

        self.acs.handle_message(sender, message.acs_message);
    }

    fn handle_timer(&mut self, at: Timestamp, window: WindowId, timer: A::Timer) {
        if window != self.target_window {
            return;
        }
        // the last arm wins: an earlier arm fires before the latest due time,
        // or after the latest arm already fired and cleared the entry
        if self.armed.get(&timer).is_none_or(|due| at < *due) {
            return;
        }
        self.armed.remove(&timer);

        self.acs.handle_timer(timer);
    }

    fn poll(&mut self, at: Timestamp) -> Option<AgreementOutput<A::Message, A::Timer>> {
        let window = self.target_window;
        let wrap = |acs_message| DeadlineAgreementMessage {
            window,
            acs_message,
        };

        Some(match self.acs.poll()? {
            AcsOutput::Broadcast(message) => {
                AgreementOutput::Send(Outbound::broadcast(wrap(message)))
            }
            AcsOutput::Unicast { to, message } => {
                AgreementOutput::Send(Outbound::unicast(to, wrap(message)))
            }
            AcsOutput::ScheduleTimer { duration, timer } => {
                let due = at + duration;
                self.armed.insert(timer.clone(), due);
                AgreementOutput::ScheduleAlarm(due, ConductorAlarm::Acs { window, timer })
            }
        })
    }

    fn decision(&self) -> Option<&A::Decision> {
        // intentionally deferring the next window if local finalization hasn't
        // caught up
        if !self.proposed {
            return None;
        }

        self.acs.decision()
    }
}

pub struct DeadlineAgreementManager<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    // TODO: remove constant context, associate with window
    context: A::Context,
    // Invariant: targets the window at the conductor's open-window cap. The
    // initial round targets `WindowId::FIRST` and is transient
    active_round: ActiveDeadlineRound<A>,
}

impl<A> DeadlineAgreementManager<A>
where
    A: Acs<Input = DeadlineProposal>,
{
    pub fn new(context: A::Context) -> Self {
        let active_round = ActiveDeadlineRound::new(WindowId::FIRST, &context);
        Self {
            context,
            active_round,
        }
    }

    pub fn context(&self) -> &A::Context {
        &self.context
    }

    // `prev_deadline` is the first deadline of the newest opened window.
    pub fn handle_completion_cap_advance(
        &mut self,
        config: &ConductorConfig,
        cap: Slot,
        prev_deadline: Timestamp,
        at: Timestamp,
    ) -> Result<(), ConductorError> {
        self.active_round
            .try_propose(config, cap, prev_deadline, at)
    }

    pub fn handle_message(
        &mut self,
        sender: ValidatorIndex,
        message: DeadlineAgreementMessage<A::Message>,
    ) {
        self.active_round.handle_message(sender, message);
    }

    pub fn handle_timer(&mut self, at: Timestamp, window: WindowId, timer: A::Timer) {
        self.active_round.handle_timer(at, window, timer);
    }

    // `at` is the local time, from which timer durations count.
    pub fn poll(&mut self, at: Timestamp) -> Option<AgreementOutput<A::Message, A::Timer>> {
        self.active_round.poll(at)
    }

    pub fn decision(&self) -> Option<&A::Decision> {
        self.active_round.decision()
    }

    // Starts the round agreeing on the deadline for `target_window`, the
    // window at the conductor's open-window cap.
    pub fn start_round(&mut self, target_window: WindowId) {
        // The inert genesis round never decides; every later round must
        // decide before rotating.
        assert!(
            self.active_round.opened_window().is_none() || self.active_round.decision().is_some(),
            "next round must not start before the active round decides"
        );
        assert_eq!(
            Some(target_window),
            self.active_round.target_window.checked_next(),
            "rounds must advance one window at a time"
        );

        self.active_round = ActiveDeadlineRound::new(target_window, &self.context);
    }

    // Rotates the round after a cap jump, which skips windows and abandons an
    // undecided round.
    pub fn reset_round(&mut self, target_window: WindowId) {
        self.active_round = ActiveDeadlineRound::new(target_window, &self.context);
    }
}

#[cfg(test)]
mod tests {
    use std::{convert::Infallible, num::NonZeroU64};

    use tracing_test::traced_test;

    use super::{
        super::{acs::nop::NopDecision, types::TimestampDelta},
        *,
    };

    const GENESIS_DEADLINE: Timestamp = Timestamp::from_millis(100);
    const WINDOW_LENGTH: TimestampDelta = TimestampDelta::from_nanos(100);
    const DELTA: TimestampDelta = TimestampDelta::from_nanos(1);

    // Decides its own proposed deadline at once; a later message overrides it.
    struct ImmediateBroadcastAcs {
        window: WindowId,
        outbox: Option<Timestamp>,
        decision: Option<NopDecision>,
    }

    impl Acs for ImmediateBroadcastAcs {
        type Input = DeadlineProposal;
        type Decision = NopDecision;
        type Message = Timestamp;
        type Timer = Infallible;
        type Context = TimestampDelta;

        fn new(_ctx: &Self::Context, window: WindowId) -> Self {
            Self {
                window,
                outbox: None,
                decision: None,
            }
        }

        fn propose(&mut self, input: DeadlineProposal) {
            self.outbox = Some(input.deadline);
            self.decision = Some(NopDecision {
                window: self.window,
                prev_first_deadline: input.prev_deadline,
                first_deadline: input.deadline,
            });
        }

        fn handle_message(&mut self, _sender: ValidatorIndex, message: Self::Message) {
            if let Some(decision) = &mut self.decision {
                decision.first_deadline = message;
            }
        }

        fn handle_timer(&mut self, timer: Self::Timer) {
            match timer {}
        }

        fn abandon(&mut self) {}

        fn decision(&self) -> Option<&NopDecision> {
            self.decision.as_ref()
        }

        fn poll(&mut self) -> Option<AcsOutput<Self::Message, Self::Timer>> {
            self.outbox.take().map(AcsOutput::Broadcast)
        }
    }

    fn decided_deadline(
        manager: &DeadlineAgreementManager<ImmediateBroadcastAcs>,
    ) -> Option<Timestamp> {
        manager.decision().map(|decision| decision.first_deadline)
    }

    fn broadcast(window: WindowId, deadline: Timestamp) -> AgreementOutput<Timestamp, Infallible> {
        AgreementOutput::Send(Outbound::broadcast(DeadlineAgreementMessage {
            window,
            acs_message: deadline,
        }))
    }

    fn nz(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).unwrap()
    }

    fn config() -> ConductorConfig {
        ConductorConfig::new(
            nz(10),
            nz(8),
            TimestampDelta::from_nanos(10),
            GENESIS_DEADLINE,
            nz(10),
            DELTA,
        )
        .unwrap()
    }

    fn genesis_plus(nanos: u64) -> Timestamp {
        GENESIS_DEADLINE
            .checked_add_delta(TimestampDelta::from_nanos(nanos))
            .unwrap()
    }

    #[test]
    fn natural_deadline_is_anchored_to_genesis() {
        assert_eq!(
            config()
                .natural_first_slot_deadline(WindowId::FIRST)
                .unwrap(),
            GENESIS_DEADLINE
        );
        assert_eq!(
            config().natural_first_slot_deadline(WindowId(1)).unwrap(),
            genesis_plus(100)
        );
    }

    #[test]
    fn natural_deadline_detects_overflow() {
        let config = ConductorConfig::new(
            nz(2),
            nz(1),
            TimestampDelta::from_nanos(u64::MAX),
            GENESIS_DEADLINE,
            nz(2),
            DELTA,
        )
        .unwrap();
        assert_eq!(
            config.natural_first_slot_deadline(WindowId(1)),
            Err(ConductorError::ArithmeticOverflow)
        );
    }

    #[test]
    fn manager_routes_messages_and_completes_successive_rounds() {
        let config = config();
        let mut manager = DeadlineAgreementManager::<ImmediateBroadcastAcs>::new(WINDOW_LENGTH);
        manager.start_round(WindowId(1));

        assert_eq!(manager.decision(), None);
        let at = Timestamp::from_nanos(1_000);
        manager
            .handle_completion_cap_advance(&config, Slot(8), GENESIS_DEADLINE, at)
            .unwrap();
        assert_eq!(
            manager.poll(at),
            Some(broadcast(WindowId(1), genesis_plus(100)))
        );
        assert!(manager.poll(at).is_none());
        assert_eq!(
            manager.decision(),
            Some(&NopDecision {
                window: WindowId(1),
                prev_first_deadline: GENESIS_DEADLINE,
                first_deadline: genesis_plus(100),
            })
        );

        manager.start_round(WindowId(2));
        assert_eq!(manager.decision(), None);
        let at = Timestamp::from_nanos(2_000);
        manager
            .handle_completion_cap_advance(&config, Slot(18), genesis_plus(100), at)
            .unwrap();
        assert_eq!(
            manager.poll(at),
            Some(broadcast(WindowId(2), genesis_plus(200)))
        );
        assert_eq!(
            manager.decision(),
            Some(&NopDecision {
                window: WindowId(2),
                prev_first_deadline: genesis_plus(100),
                first_deadline: genesis_plus(200),
            })
        );
    }

    #[test]
    #[traced_test]
    fn messages_for_inactive_windows_are_ignored() {
        let config = config();
        let mut manager = DeadlineAgreementManager::<ImmediateBroadcastAcs>::new(WINDOW_LENGTH);
        manager.start_round(WindowId(1));

        manager
            .handle_completion_cap_advance(
                &config,
                Slot(8),
                GENESIS_DEADLINE,
                Timestamp::from_nanos(1_000),
            )
            .unwrap();
        assert_eq!(decided_deadline(&manager), Some(genesis_plus(100)));

        // a future-window message must not reach the ACS: a leak would
        // overwrite the decision with 220
        let sender = ValidatorIndex::new_unchecked(1);
        manager.handle_message(
            sender,
            DeadlineAgreementMessage {
                window: WindowId(2),
                acs_message: Timestamp::from_nanos(220),
            },
        );
        assert!(logs_contain(
            "ignoring deadline agreement message for inactive window"
        ));
        assert_eq!(decided_deadline(&manager), Some(genesis_plus(100)));

        // an active-window message is delivered and overrides the decision
        let round_message = DeadlineAgreementMessage {
            window: WindowId(1),
            acs_message: Timestamp::from_nanos(110),
        };
        manager.handle_message(sender, round_message.clone());
        assert_eq!(decided_deadline(&manager), Some(Timestamp::from_nanos(110)));

        // the same message targets a stale window once the round advances
        manager.start_round(WindowId(2));
        manager
            .handle_completion_cap_advance(
                &config,
                Slot(18),
                Timestamp::from_nanos(110),
                Timestamp::from_nanos(2_000),
            )
            .unwrap();
        manager.handle_message(sender, round_message);
        assert_eq!(decided_deadline(&manager), Some(genesis_plus(200)));
    }
}
