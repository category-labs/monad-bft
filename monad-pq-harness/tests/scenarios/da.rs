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

//! The validator set, attacked lanes and lane readers the data-availability scenarios share.

use std::{
    collections::BTreeMap,
    ops::Range,
    sync::{Arc, Mutex},
};

use monad_mcp_node::config::SourceKind;
use monad_pq_api::{ChorusDAEvent, Entry, Lane, ProposalDAEvent, ProposalScope, da::DAOutput};
use monad_pq_harness::prelude::*;

use crate::rules::{lane_of, offset_of};

pub(crate) const SEED: u64 = 0xD15A;
pub(crate) const SCHEME: Scheme = Scheme::D33LeanSig;
pub(crate) const SLOTS: u64 = 60;

pub(crate) fn base() -> Scenario {
    Scenario::new(Question::Protocol, 4)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(SCHEME)
}

// at 4 KiB one owner's chunks decode the proposal, so no relay is ever critical
pub(crate) fn large(proposer: u64) -> Scenario {
    base().node_config(proposer, |config| {
        config.node.proposal.source = SourceKind::Fixed;
        config.node.proposal.max_payload_bytes = Some(64 << 10);
    })
}

pub(crate) fn epoch() -> EpochHandle {
    crate::rules::epoch(4, SEED, SCHEME)
}

pub(crate) struct Attacked {
    pub(crate) proposer: u64,
    pub(crate) slots: Range<u64>,
}

impl Attacked {
    pub(crate) const fn hatch(&self) -> Range<Slot> {
        Slot(self.slots.start - 6)..Slot(self.slots.end + 2)
    }

    pub(crate) fn lanes(&self) -> Vec<(Slot, Lane)> {
        let epoch = epoch();
        let lanes: Vec<(Slot, Lane)> = self
            .slots
            .clone()
            .map(Slot)
            .filter_map(|slot| Some((slot, lane_of(&epoch, slot, self.proposer)?)))
            .collect();
        assert!(lanes.len() >= 5, "{lanes:?}");
        lanes
    }

    pub(crate) fn scope(&self, epoch: &EpochHandle, scope: ProposalScope) -> bool {
        self.slots.contains(&scope.slot.0)
            && lane_of(epoch, scope.slot, self.proposer) == Some(scope.lane)
    }

    pub(crate) fn chunk(&self, epoch: &EpochHandle, message: &WireMessage) -> Option<Slot> {
        let WireMessage::Chunk(_) = message else {
            return None;
        };
        let scope = da_scope(message)?;
        self.scope(epoch, scope).then_some(scope.slot)
    }

    pub(crate) fn chunks_handed(
        &self,
        node: &SimNode,
        epoch: &EpochHandle,
        to: u64,
        slot: Slot,
    ) -> Vec<Time> {
        node.sends()
            .iter()
            .filter(|sent| self.chunk(epoch, &sent.message) == Some(slot))
            .flat_map(|sent| sent.to.iter())
            .filter(|(recipient, _)| *recipient == NodeId::dummy(to))
            .map(|(_, at)| *at)
            .collect()
    }
}

pub(crate) fn voted(node: &SimNode, slot: Slot, lane: Lane) -> Option<Entry> {
    node.sent_votes()
        .into_iter()
        .find_map(|sent| match sent.message {
            CadenceWireMsg::Vote {
                slot: voted,
                entries,
                ..
            } if voted == slot => Some(entries[lane]),
            _ => None,
        })
}

pub(crate) fn committed(node: &SimNode, slot: Slot, lane: Lane) -> (Entry, CommitPath, Offset) {
    let (metablock, path, at) = node.commits().get(&slot).expect("committed");
    (metablock[lane], *path, *at)
}

pub(crate) fn pulls(node: &SimNode) -> usize {
    node.sends()
        .iter()
        .filter(|sent| sent.kind == "da-pull")
        .count()
}

pub(crate) type DaEvents = Arc<Mutex<Vec<(Offset, Slot, Lane, ProposalDAEvent)>>>;

pub(crate) fn da_events(scenario: Scenario, node: u64) -> (Scenario, DaEvents) {
    let events = DaEvents::default();
    let record = Arc::clone(&events);
    let scenario = scenario.sim_observe(node, move |now, effect| {
        if let Effect::Da(DAOutput::Consensus(slot, ChorusDAEvent { j, event })) = effect {
            let mut events = record.lock().expect("not poisoned");
            events.push((offset_of(now), *slot, *j, event.clone()));
        }
    });
    (scenario, events)
}

fn first_at(
    events: &DaEvents,
    slot: Slot,
    lane: Lane,
    of: impl Fn(&ProposalDAEvent) -> bool,
) -> Option<Offset> {
    let events = events.lock().expect("not poisoned");
    events
        .iter()
        .find_map(|(at, s, j, event)| (*s == slot && *j == lane && of(event)).then_some(*at))
}

pub(crate) fn header_at(events: &DaEvents, slot: Slot, lane: Lane) -> Option<Offset> {
    first_at(events, slot, lane, |event| {
        matches!(event, ProposalDAEvent::HeaderReceived(_))
    })
}

pub(crate) fn own_chunks_at(events: &DaEvents, slot: Slot, lane: Lane) -> Option<Offset> {
    first_at(events, slot, lane, |event| {
        matches!(event, ProposalDAEvent::ObligationFulfilled(_))
    })
}

pub(crate) fn decoded_at(events: &DaEvents, slot: Slot, lane: Lane) -> Option<Offset> {
    first_at(events, slot, lane, |event| {
        matches!(event, ProposalDAEvent::Resolved(_, Ok(_)))
    })
}

pub(crate) fn failed_to_decode(events: &DaEvents, slot: Slot, lane: Lane) -> bool {
    first_at(events, slot, lane, |event| {
        matches!(event, ProposalDAEvent::Resolved(_, Err(_)))
    })
    .is_some()
}

pub(crate) fn da_logs(
    mut scenario: Scenario,
    nodes: &[u64],
) -> (Scenario, BTreeMap<u64, DaEvents>) {
    let mut logs = BTreeMap::new();
    for node in nodes {
        let (next, events) = da_events(scenario, *node);
        scenario = next;
        logs.insert(*node, events);
    }
    (scenario, logs)
}
