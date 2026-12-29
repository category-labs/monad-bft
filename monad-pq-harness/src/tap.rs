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

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use monad_pq_api::{
    CommitPath, EpochHandle, Metablock, NodeId, Slot, Timestamp, state_sync::StateSyncOutput,
    transport::TransportInput,
};
use monad_pq_net::{network::node_ids, wire::WireMessage};
use monad_pq_node::router::{Effect, Observation, Routed, Router, Sink};

use crate::{
    lock,
    observe::{RunLog, harness_code},
    offset::{Offset, WallClock},
    recorder::{Recorder, VoteKey, vote_key},
};

pub(crate) trait Record: Send + Sync {
    fn commit(&self, slot: Slot, metablock: &Metablock, path: CommitPath, at: Offset);
    fn anchor(&self, incarnation: u32, slot: Slot);
    fn vote_sent(&self, key: VoteKey, incarnation: u32, bytes: &[u8], at: Offset);
    fn sent(&self, _message: &WireMessage, _to: &[NodeId]) {}
    fn routed(&self) {}
}

impl Record for Mutex<Recorder> {
    fn commit(&self, slot: Slot, metablock: &Metablock, path: CommitPath, at: Offset) {
        let mut recorder = lock(self);
        recorder.commit(slot, metablock.clone(), path, at);
    }

    fn anchor(&self, incarnation: u32, slot: Slot) {
        let mut recorder = lock(self);
        recorder.anchor(incarnation, slot);
    }

    fn vote_sent(&self, key: VoteKey, incarnation: u32, bytes: &[u8], at: Offset) {
        let mut recorder = lock(self);
        recorder.vote_sent(key, incarnation, bytes, at);
    }

    fn sent(&self, message: &WireMessage, to: &[NodeId]) {
        lock(self).sent(message, to);
    }
}

pub(crate) struct Observer {
    pub node: u64,
    pub incarnation: u32,
    pub run: Arc<RunLog>,
    pub recorder: Arc<dyn Record>,
    pub clock: WallClock,
    pub epoch: EpochHandle,
    pub panic_at: Option<Offset>,
}

impl Observer {
    fn routed(&mut self, routed: &Routed<WireMessage>) {
        match routed {
            Routed::Observer(Observation::Commit(slot, metablock, path)) => {
                let at = self.clock.now();
                self.recorder.commit(*slot, metablock, *path, at);
            }
            Routed::Observer(Observation::BlockEntry(entry)) => {
                self.run
                    .block_entry(self.node, entry.clone(), self.clock.now());
            }
            Routed::Transport(TransportInput::Epoch(epoch)) => self.epoch = epoch.clone(),
            Routed::Transport(TransportInput::ToWire(outbound)) => {
                if let Some(to) = node_ids(&outbound.to, &self.epoch) {
                    if let Some(key) = vote_key(&outbound.message) {
                        let bytes = outbound.message.payload();
                        let at = self.clock.now();
                        self.recorder.vote_sent(key, self.incarnation, bytes, at);
                    }
                    self.recorder.sent(&outbound.message, &to);
                }
            }
            _ => {}
        }
    }
}

pub(crate) struct Tap<R> {
    inner: R,
    observer: Observer,
}

impl<R> Tap<R> {
    pub(crate) fn new(inner: R, observer: Observer) -> Self {
        Self { inner, observer }
    }
}

struct Tapped<'a, S> {
    sink: &'a mut S,
    observer: &'a mut Observer,
}

impl<S: Sink<Routed<WireMessage>>> Sink<Routed<WireMessage>> for Tapped<'_, S> {
    fn send(&mut self, routed: Routed<WireMessage>) {
        harness_code(|| self.observer.routed(&routed));
        self.sink.send(routed);
    }
}

impl<R: Router<WireMessage>> Router<WireMessage> for Tap<R> {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        let observer = &mut self.observer;
        if let Some(at) = observer.panic_at {
            assert!(
                observer.clock.now() < at,
                "a test fault in node {}'s router",
                observer.node
            );
        }
        if let Effect::StateSync(StateSyncOutput::Anchor {
            slot,
            certified: true,
            ..
        }) = &effect
        {
            let incarnation = observer.incarnation;
            harness_code(|| observer.recorder.anchor(incarnation, *slot));
        }
        let mut tapped = Tapped { sink, observer };
        self.inner.route(now, effect, &mut tapped);
        harness_code(|| self.observer.recorder.routed());
    }
}

pub(crate) fn finality<'a>(
    recorders: impl IntoIterator<Item = &'a Recorder>,
    proposing: Duration,
) -> String {
    let (mut finality, mut slot_zero) = (Vec::new(), Vec::new());
    for (slot, (.., at)) in recorders.into_iter().flat_map(Recorder::commits) {
        let after =
            Offset::from_nanos(at.as_nanos() - (Offset::deadline(slot.0) - proposing).as_nanos());
        match slot.0 {
            0 => slot_zero.push(after),
            _ => finality.push(after),
        }
    }
    finality.sort_unstable();
    let shown = |at: Option<&Offset>| at.map_or("-".to_owned(), |at| format!("{at:?}"));
    let percentile = |p: usize| shown(finality.get(finality.len().saturating_sub(1) * p / 100));
    format!(
        "commit after its slot's proposals open: p50 {} p99 {} over slots 1 and up, slot 0 max {}",
        percentile(50),
        percentile(99),
        shown(slot_zero.iter().max())
    )
}
