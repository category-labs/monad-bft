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

//! The fallback of a slot (Step 6): one Coda for each lane, which gives the
//! per-proposer strong unanimity, and one message for what a step sends.

use monad_pq_api::{Entry, Lane, Lanes, Metablock, Timestamp, ValidatorIndex};
use monad_pq_coda::{Choice, Coda, CodaOutput, CodaPersist, Exact};

use super::{
    super::message::{LaneMessage, SlotCodaMessage},
    context::ChorusContext,
};

type LaneRecord = CodaPersist<Choice<Entry>>;

pub(super) struct Fallback {
    lanes: Lanes<Coda<Exact<Entry>>>,
}

// what the instances produced since the last drain
#[derive(Default)]
pub(super) struct FallbackOutputs {
    pub messages: Vec<LaneMessage>,
    pub record_changed: bool,
}

impl Fallback {
    pub fn new(context: &ChorusContext) -> Self {
        Self {
            lanes: Lanes::new(context.num_lanes(), |_| Coda::new(context.coda_config())),
        }
    }

    // sends every own message of the record again
    pub fn recover(context: &ChorusContext, record: &Lanes<LaneRecord>, now: Timestamp) -> Self {
        let lanes = Lanes::new(context.num_lanes(), |lane| {
            let record = record.get(lane).cloned().unwrap_or_default();
            Coda::recover(context.coda_config(), record, now)
        });
        Self { lanes }
    }

    // the input (line input of Alg. 1); called once per slot
    pub fn start(&mut self, now: Timestamp, adopted: &Metablock) {
        for (coda, entry) in self.lanes.iter_mut().zip(adopted.iter()) {
            coda.start(now, *entry);
        }
    }

    pub fn handle_message(
        &mut self,
        now: Timestamp,
        sender: ValidatorIndex,
        lane: Lane,
        message: SlotCodaMessage,
    ) {
        if let Some(coda) = self.lanes.get_mut(lane) {
            coda.handle_message(now, sender, message);
        }
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        self.lanes.iter().filter_map(Coda::next_due).min()
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        for coda in self.lanes.iter_mut() {
            if coda.next_due().is_some_and(|due| due <= now) {
                coda.handle_due(now);
            }
        }
    }

    pub fn drain(&mut self) -> FallbackOutputs {
        let mut outputs = FallbackOutputs::default();
        let lanes: Vec<_> = self.lanes.indices().collect();
        for (lane, coda) in lanes.into_iter().zip(self.lanes.iter_mut()) {
            while let Some(output) = coda.poll() {
                match output {
                    CodaOutput::Broadcast(message) => {
                        outputs.messages.push(LaneMessage { lane, message });
                    }
                    CodaOutput::PersistChanged => outputs.record_changed = true,
                    // read from decision(), which a restart keeps
                    CodaOutput::Decide(_) => {}
                }
            }
        }
        outputs
    }

    // the metablock once every lane decided; EMPTY excludes (ALLSAFE of the
    // paper)
    pub fn decision(&self) -> Option<Metablock> {
        let decided: Option<Vec<Entry>> = self
            .lanes
            .iter()
            .map(|coda| match coda.decided()? {
                Choice::Value(entry) => Some(*entry),
                Choice::Empty => Some(Entry::Excluded),
            })
            .collect();
        Lanes::from_vec(decided?)
    }

    pub fn record(&self) -> Lanes<LaneRecord> {
        self.lanes.as_ref().map(|coda| coda.persistent().clone())
    }
}
