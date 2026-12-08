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

use crate::{config::RETRANSMIT_BACKOFF_AFTER, message::PqMessage, types::TimestampDelta};

/// The slot's alive broadcasts and its single retransmission timer chain
/// (§7). The chain is keyed by a generation, so a duplicate timer firing
/// (the runtime does not dedupe) never forks it.
///
/// While the slot makes no progress the gap between firings grows: after
/// [`RETRANSMIT_BACKOFF_AFTER`] firings at the base interval it doubles up
/// to the limit. Progress resets it, and re-arms a backed-off chain at the
/// base interval, so a peer that just reached us after a partition hears
/// back within one base interval.
pub(crate) struct Retransmit {
    alive: Vec<PqMessage>,
    generation: u32,
    armed: bool,
    base: TimestampDelta,
    limit: TimestampDelta,
    // firings since the last progress
    idle: u32,
    // the gap the armed timer was scheduled with
    armed_gap: TimestampDelta,
}

impl Retransmit {
    pub fn new(base: TimestampDelta, limit: TimestampDelta) -> Self {
        Self {
            alive: Vec::new(),
            generation: 0,
            armed: false,
            base,
            limit: limit.max(base),
            idle: 0,
            armed_gap: base,
        }
    }

    /// Keeps `message` alive; returns the generation and the gap to arm a
    /// timer for when the chain is not running yet, or runs backed off.
    pub fn add(&mut self, message: PqMessage) -> Option<(u32, TimestampDelta)> {
        self.alive.push(message);
        self.arm()
    }

    /// Runs the chain without a message to keep alive (one the runtime
    /// retransmits in its ranges): as [`Self::add`].
    pub fn arm(&mut self) -> Option<(u32, TimestampDelta)> {
        if self.armed {
            return self.progress();
        }
        self.armed = true;
        self.idle = 0;
        self.armed_gap = self.base;
        Some((self.generation, self.base))
    }

    /// The slot made progress: back to the base interval. Returns a timer
    /// to arm when the armed one is further out than that; the armed one
    /// becomes stale.
    pub fn progress(&mut self) -> Option<(u32, TimestampDelta)> {
        self.idle = 0;
        if !self.armed || self.armed_gap <= self.base {
            return None;
        }
        self.generation = self.generation.wrapping_add(1);
        self.armed_gap = self.base;
        Some((self.generation, self.base))
    }

    /// A timer fired: the messages to re-broadcast and the generation and
    /// gap to re-arm, unless the firing is stale or the chain stopped.
    pub fn fire(&mut self, generation: u32) -> Option<(u32, TimestampDelta, &[PqMessage])> {
        if !self.armed || generation != self.generation {
            return None;
        }
        self.generation = self.generation.wrapping_add(1);
        self.idle = self.idle.saturating_add(1);
        self.armed_gap = self.gap();
        Some((self.generation, self.armed_gap, &self.alive))
    }

    // base · 2^(idle − AFTER), at most the limit
    fn gap(&self) -> TimestampDelta {
        let doublings = self.idle.saturating_sub(RETRANSMIT_BACKOFF_AFTER).min(32);
        let gap = self.base.as_nanos().saturating_mul(1u64 << doublings);
        TimestampDelta::from_nanos(gap).min(self.limit)
    }

    /// `ln:rule_abandon` for Coda messages below `view`.
    pub fn abandon_coda_below(&mut self, view: u64) {
        self.alive
            .retain(|message| !matches!(message, PqMessage::Coda(coda) if coda.view() < view));
    }

    /// Halt: stop everything (D6; the node repeats Finalized).
    pub fn stop(&mut self) {
        self.alive.clear();
        self.armed = false;
    }

    #[cfg(test)]
    pub fn alive(&self) -> &[PqMessage] {
        &self.alive
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        message::CodaMessage,
        types::{CodaValue, Entry, ProposalMap},
    };

    fn echo(view: u64) -> PqMessage {
        PqMessage::Coda(CodaMessage::Echo {
            view,
            j: 0,
            v: CodaValue::Empty,
        })
    }

    const BASE: TimestampDelta = TimestampDelta::from_millis(50);

    fn chain() -> Retransmit {
        Retransmit::new(BASE, BASE * 4)
    }

    #[test]
    fn one_chain_despite_duplicate_firings() {
        let mut retransmit = chain();
        assert_eq!(retransmit.add(echo(1)), Some((0, BASE)));
        assert_eq!(retransmit.add(echo(2)), None);

        let (next, gap, alive) = retransmit.fire(0).expect("current generation");
        assert_eq!((next, gap, alive.len()), (1, BASE, 2));
        // a duplicate of the same firing is stale
        assert!(retransmit.fire(0).is_none());
        assert!(retransmit.fire(1).is_some());
    }

    #[test]
    fn abandon_and_stop() {
        let mut retransmit = chain();
        let finalized = PqMessage::Finalized(ProposalMap::new(1, |_| Entry::Bot));
        retransmit.add(finalized.clone());
        for view in 1..=4 {
            retransmit.add(echo(view));
        }
        retransmit.abandon_coda_below(3);
        assert_eq!(retransmit.alive(), &[finalized, echo(3), echo(4)]);

        retransmit.stop();
        assert!(retransmit.alive().is_empty());
        assert!(retransmit.fire(0).is_none());
    }

    // gaps of successive firings of a chain that never progresses
    fn gaps(retransmit: &mut Retransmit, mut generation: u32, firings: usize) -> Vec<u64> {
        let mut gaps = Vec::new();
        for _ in 0..firings {
            let (next, gap, _) = retransmit.fire(generation).expect("armed");
            gaps.push(gap.as_millis());
            generation = next;
        }
        gaps
    }

    #[test]
    fn an_idle_chain_backs_off_to_the_limit() {
        let mut retransmit = chain();
        retransmit.add(echo(1));
        assert_eq!(
            gaps(&mut retransmit, 0, 8),
            vec![50, 50, 50, 100, 200, 200, 200, 200]
        );
    }

    #[test]
    fn progress_resets_and_rearms_a_backed_off_chain() {
        let mut retransmit = chain();
        retransmit.add(echo(1));
        assert_eq!(gaps(&mut retransmit, 0, 4), vec![50, 50, 50, 100]);
        // armed 100 ms out at generation 4: progress re-arms at the base
        assert_eq!(retransmit.progress(), Some((5, BASE)));
        assert!(
            retransmit.fire(4).is_none(),
            "the backed-off timer is stale"
        );
        assert_eq!(gaps(&mut retransmit, 5, 4), vec![50, 50, 50, 100]);
        // a new own broadcast is progress too
        assert_eq!(retransmit.add(echo(2)), Some((10, BASE)));
        // progress at the base interval re-arms nothing
        assert_eq!(retransmit.progress(), None);
    }

    #[test]
    fn the_base_interval_as_limit_turns_backoff_off() {
        let mut retransmit = Retransmit::new(BASE, BASE);
        retransmit.add(echo(1));
        assert_eq!(gaps(&mut retransmit, 0, 6), vec![50; 6]);
        assert_eq!(retransmit.progress(), None);
    }
}
