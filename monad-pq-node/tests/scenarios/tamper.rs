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

//! A pq node router whose effects a scenario may replace before routing,
//! and whose routed values pass through a filter before they reach the
//! components or the network.

use monad_mcp_common::Timestamp;
use monad_mcp_node::Sink;
use monad_pq_node::router::{PqEffect, PqRouted, PqRouter};

pub type PostRouteFilter = Box<dyn FnMut(PqRouted) -> Vec<PqRouted> + Send>;
// Some: the routed values in place of the inner router's; None: route as usual
pub type CustomRouter<R> =
    Box<dyn FnMut(&mut R, Timestamp, &PqEffect) -> Option<Vec<PqRouted>> + Send>;

pub struct Tampered<R> {
    inner: R,
    pub tamper: Option<CustomRouter<R>>,
    pub post_filter: Option<PostRouteFilter>,
}

impl<R> From<R> for Tampered<R> {
    fn from(inner: R) -> Self {
        Self {
            inner,
            tamper: None,
            post_filter: None,
        }
    }
}

impl<R> Tampered<R> {
    pub fn tamper<F>(mut self, tamper: F) -> Self
    where
        F: FnMut(&mut R, Timestamp, &PqEffect) -> Option<Vec<PqRouted>> + Send + 'static,
    {
        self.tamper = Some(Box::new(tamper));
        self
    }

    pub fn tamper_post<F>(mut self, post_filter: F) -> Self
    where
        F: FnMut(PqRouted) -> Vec<PqRouted> + Send + 'static,
    {
        self.post_filter = Some(Box::new(post_filter));
        self
    }
}

impl<R: PqRouter> PqRouter for Tampered<R> {
    fn route(&mut self, now: Timestamp, effect: PqEffect, sink: &mut impl Sink<PqRouted>) {
        let mut sink = FilteredSink {
            filter: &mut self.post_filter,
            sink,
        };
        let replaced = match &mut self.tamper {
            Some(tamper) => tamper(&mut self.inner, now, &effect),
            None => None,
        };
        match replaced {
            Some(routed) => routed.into_iter().for_each(|next| sink.send(next)),
            None => self.inner.route(now, effect, &mut sink),
        }
    }
}

struct FilteredSink<'a, D> {
    filter: &'a mut Option<PostRouteFilter>,
    sink: &'a mut D,
}

impl<D: Sink<PqRouted>> Sink<PqRouted> for FilteredSink<'_, D> {
    fn send(&mut self, routed: PqRouted) {
        let Some(filter) = &mut self.filter else {
            self.sink.send(routed);
            return;
        };
        for next in filter(routed) {
            self.sink.send(next);
        }
    }
}
