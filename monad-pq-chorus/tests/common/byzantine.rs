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

//! A Byzantine node: a correct runtime (slots and conductor) whose every
//! outbound message a rewrite turns into arbitrary sends, slot and
//! conductor messages alike.

use std::{collections::VecDeque, convert::Infallible, sync::Arc};

use monad_mcp_cadence::stub::{Inbound, Outbound, Runtime};
use monad_mcp_common::{Timestamp, stub::NodeId};

use super::{Wire, node::NodeRuntime};

/// `(me, local now, an outbound of the correct runtime)` to the sends.
pub type Mangle =
    Arc<dyn Fn(NodeId, Timestamp, Outbound<Wire>) -> Vec<Outbound<Wire>> + Send + Sync>;

pub struct Byzantine {
    inner: NodeRuntime,
    me: NodeId,
    now: Timestamp,
    mangle: Mangle,
    out: VecDeque<Outbound<Wire>>,
}

impl Byzantine {
    pub fn new(inner: NodeRuntime, me: NodeId, mangle: Mangle) -> Self {
        Self {
            inner,
            me,
            now: Timestamp::GENESIS,
            mangle,
            out: VecDeque::new(),
        }
    }
}

impl Runtime for Byzantine {
    type Message = Wire;
    type LocalIn = Infallible;
    type LocalOut = Infallible;

    fn receive(&mut self, now: Timestamp, inbound: Inbound<Wire>) {
        self.now = now;
        self.inner.receive(now, inbound);
    }

    fn poll_msg(&mut self) -> Option<Outbound<Wire>> {
        loop {
            if let Some(outbound) = self.out.pop_front() {
                return Some(outbound);
            }
            let outbound = self.inner.poll_msg()?;
            self.out.extend((self.mangle)(self.me, self.now, outbound));
        }
    }

    fn handle_input(&mut self, _now: Timestamp, input: Infallible) {
        match input {}
    }

    fn poll_output(&mut self) -> Option<Infallible> {
        None
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.now = now;
        self.inner.handle_due(now);
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.inner.next_due()
    }
}
