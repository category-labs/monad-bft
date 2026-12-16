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

use std::collections::{BTreeMap, VecDeque};

use monad_mcp_common::{Slot, SlotDeadline, Timestamp, ValidatorSet};

use super::Component;
use crate::{
    cadence::{
        CadenceMessage, CadenceOutput as LocalOut, CadenceRuntime, Inbound, Outbound, Runtime as _,
        SlotLifecycle, SlotManager,
        conductor::{CadenceConductor, acs::nop::NopAcs},
        slot::chorus::{
            Chorus, ChorusDACommand, ChorusDAEvent, ChorusLocalOut, ChorusMessage, SlotFinalization,
        },
    },
    epoch::EpochHandle,
    proposing::VoteReceived,
};

pub type Conductor = CadenceConductor<NopAcs<SlotDeadline>>;
pub type CadenceWireMsg = crate::cadence::CadenceWireMsg<Chorus, Conductor>;

pub enum CadenceInput {
    Message(Inbound<CadenceWireMsg>),
    DAEvent(Slot, ChorusDAEvent),
}

pub enum CadenceOutput {
    Outbound(Outbound<CadenceWireMsg>),
    Lifecycle(SlotLifecycle),
    DACommand(Slot, ChorusDACommand),
    VoteReceived(VoteReceived),
    Finalized(Timestamp, Slot, SlotFinalization),
    FastBlock(Timestamp, Slot), // demo(tx-timeline)
}

pub struct Cadence {
    runtime: CadenceRuntime<Chorus, Conductor>,
    // the time of the latest input, which stamps the commits it causes
    now: Timestamp,
    epoch_handle: EpochHandle,
    late_votes: LateVotes,
}

// A slot's instance reports the votes it gets (ChorusLocalOut::VoteReceived)
// and is closed when the slot finalizes here. The batch votes of the
// farthest validators arrive after that, and proposing learns the most from
// them (docs/0005 §5.2): they are reported from here, also once per
// validator.
#[derive(Default)]
struct LateVotes {
    // per recent slot, the validators whose vote is reported
    slots: BTreeMap<Slot, Heard>,
    // the votes to report
    pending: VecDeque<VoteReceived>,
}

#[derive(Default)]
struct Heard {
    voters: ValidatorSet,
    // finalized here: the instance is closed
    finalized: bool,
}

impl LateVotes {
    // slots this far below the cap still report their late votes: a batch
    // vote arrives up to about the deadline plus delta plus the farthest
    // one-way latency, a few slots after the cap passes a fast slot
    const SLOTS: u64 = 32;

    fn prune(&mut self, cap: Slot) {
        let keep = Slot(cap.get().saturating_sub(Self::SLOTS));
        self.slots = self.slots.split_off(&keep);
    }
}

impl Cadence {
    pub fn new(
        slot_manager: SlotManager<Chorus>,
        conductor: Conductor,
        epoch_handle: EpochHandle,
    ) -> Self {
        Self {
            runtime: CadenceRuntime::new(slot_manager, conductor, epoch_handle.clone()),
            now: Timestamp::GENESIS,
            epoch_handle,
            late_votes: LateVotes::default(),
        }
    }

    // A batch vote for a slot that finalized here, from a validator whose
    // vote the slot did not report. Like the slot, it reads the entries off
    // the message as sent.
    fn report_late_vote(&mut self, now: Timestamp, inbound: &Inbound<CadenceWireMsg>) {
        use monad_mcp_common::spec::ValidatorData as _;

        let CadenceMessage::Slot(ChorusMessage::BatchVote(vote)) = &inbound.message else {
            return;
        };
        let slot = vote.slot();
        let Some(heard) = self.late_votes.slots.get_mut(&slot) else {
            return;
        };
        if !heard.finalized {
            return;
        }
        let Ok(validators) = self.epoch_handle.validators_at(slot) else {
            return;
        };
        let Some(voter) = validators.index_of(&inbound.sender) else {
            return;
        };
        if !heard.voters.insert(voter) {
            return;
        }
        for (lane, entry) in vote.entries() {
            let entry = entry.clone();
            self.late_votes.pending.push_back(VoteReceived {
                slot,
                voter,
                lane,
                entry,
                at: now,
            });
        }
    }
}

impl Component for Cadence {
    type Input = CadenceInput;
    type Output = CadenceOutput;

    fn handle(&mut self, now: Timestamp, input: CadenceInput) {
        self.now = now;
        match input {
            CadenceInput::Message(inbound) => {
                self.report_late_vote(now, &inbound);
                self.runtime.receive(now, inbound);
            }
            CadenceInput::DAEvent(slot, event) => self.runtime.handle_input(now, (slot, event)),
        }
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.runtime.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.now = now;
        self.runtime.handle_due(now);
    }

    fn poll(&mut self) -> Option<CadenceOutput> {
        if let Some(outbound) = self.runtime.poll_msg() {
            return Some(CadenceOutput::Outbound(outbound));
        }
        if let Some(vote) = self.late_votes.pending.pop_front() {
            return Some(CadenceOutput::VoteReceived(vote));
        }
        let output = match self.runtime.poll_output()? {
            LocalOut::Lifecycle(event) => {
                if let SlotLifecycle::CapAdvance { cap } = event {
                    self.late_votes.prune(cap);
                }
                CadenceOutput::Lifecycle(event)
            }
            LocalOut::Local(slot, ChorusLocalOut::DA(command)) => {
                CadenceOutput::DACommand(slot, command)
            }
            LocalOut::Local(slot, ChorusLocalOut::VoteReceived { voter, lane, entry }) => {
                let heard = self.late_votes.slots.entry(slot).or_default();
                heard.voters.insert(voter);
                let at = self.now;
                CadenceOutput::VoteReceived(VoteReceived {
                    slot,
                    voter,
                    lane,
                    entry,
                    at,
                })
            }
            LocalOut::CommitOptimistic(slot) => CadenceOutput::FastBlock(self.now, slot),
            LocalOut::Finalized(slot, finalization) => {
                self.late_votes.slots.entry(slot).or_default().finalized = true;
                CadenceOutput::Finalized(self.now, slot, finalization)
            }
        };
        Some(output)
    }
}
