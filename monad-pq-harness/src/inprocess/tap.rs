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

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use monad_pq_api::{
    EpochHandle, Timestamp, state_sync::StateSyncOutput, transport::TransportInput,
};
use monad_pq_net::{network::node_ids, wire::WireMessage};
use monad_pq_node::router::{Effect, Observation, Routed, Router, Sink};

use crate::{
    observe::RunLog,
    offset::{Offset, WallClock},
    recorder::{Recorder, vote_key},
};

pub(crate) struct Observer {
    pub node: u64,
    pub incarnation: u32,
    pub run: Arc<RunLog>,
    pub recorder: Arc<Mutex<Recorder>>,
    pub clock: WallClock,
    pub epoch: EpochHandle,
    pub panic_at: Option<Offset>,
}

impl Observer {
    fn recorder(&self) -> MutexGuard<'_, Recorder> {
        self.recorder.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn routed(&mut self, routed: &Routed<WireMessage>) {
        match routed {
            Routed::Observer(Observation::Commit(slot, metablock, path)) => {
                let at = self.clock.now();
                self.recorder().commit(*slot, metablock.clone(), *path, at);
            }
            Routed::Observer(Observation::BlockEntry(entry)) => {
                self.run
                    .block_entry(self.node, entry.clone(), self.clock.now());
            }
            Routed::Transport(TransportInput::Epoch(epoch)) => self.epoch = epoch.clone(),
            Routed::Transport(TransportInput::ToWire(outbound)) => {
                if node_ids(&outbound.to, &self.epoch).is_some()
                    && let Some(key) = vote_key(&outbound.message)
                {
                    let bytes = outbound.message.payload();
                    let at = self.clock.now();
                    self.recorder().vote_sent(key, self.incarnation, bytes, at);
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
        self.observer.routed(&routed);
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
            observer.recorder().anchor(incarnation, *slot);
        }
        let mut tapped = Tapped { sink, observer };
        self.inner.route(now, effect, &mut tapped);
    }
}
