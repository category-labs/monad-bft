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

//! A global stall under partial synchrony: a message sent during the stall
//! is delayed, not dropped, and arrives one latency after the stall ends
//! (GST). Any other message arrives one latency after it is sent.

use std::{ops::Range, time::Duration};

use monad_sim::Time;
use monad_sim_swarm::{Link, NetworkModel, SenderModel};
use rand_chacha::ChaChaRng;

#[derive(Clone)]
pub struct Stall {
    // [start, GST)
    pub window: Range<Time>,
    pub latency: Duration,
}

impl<Addr, Msg> NetworkModel<Addr, Msg> for Stall {
    fn sender(&self, _from: &Addr) -> Box<dyn SenderModel<Addr, Msg>> {
        Box::new(self.clone())
    }
}

impl<Addr, Msg> SenderModel<Addr, Msg> for Stall {
    fn deliveries(
        &mut self,
        link: &Link<Addr>,
        _message: &Msg,
        _rng: &mut ChaChaRng,
    ) -> Vec<Duration> {
        let held = match self.window.contains(&link.now) {
            true => self.window.end.abs_diff(link.now),
            false => Duration::ZERO,
        };
        vec![held + self.latency]
    }
}
