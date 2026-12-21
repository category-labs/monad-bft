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

//! Reassembly of fragmented messages at the receiver. Everything is bounded
//! per sender: the messages in flight, their bytes, their age, and the ids
//! remembered as finished. A fragment that breaks a rule is dropped; one that
//! contradicts its message kills the message. When a sender's budget is full
//! its oldest message is evicted for the new fragment, so the orphans of
//! ordinary loss (every repeat of a message has a new id) never starve an
//! honest sender.

use std::collections::{BTreeMap, VecDeque};

use bytes::{Bytes, BytesMut};
use monad_pq_api::{NodeId, Timestamp, TimestampDelta};

use crate::wire::{FRAGMENT_PAYLOAD_LEN, Fragment, MAX_FRAGMENTS, MAX_MESSAGE_LEN, WireMessage};

pub const MAX_IN_FLIGHT: usize = 8;
pub const MAX_BYTES_PER_SENDER: usize = 256 * 1024;
// the ids of finished messages remembered per sender
pub const MAX_DEAD: usize = 32;
// a message is whole within a few round trips or lost: a small multiple of
// the repeat interval would do
pub const DEFAULT_TIMEOUT: TimestampDelta = TimestampDelta::from_millis(1_000);

struct Partial {
    first_seen: Timestamp,
    count: u16,
    inner_kind: u8,
    pieces: BTreeMap<u16, Bytes>,
    bytes: usize,
}

// what one sender has in flight
#[derive(Default)]
struct SenderState {
    partials: BTreeMap<u64, Partial>,
    // completed, killed and evicted ids, oldest first: their late fragments
    // do not start a message again
    dead: VecDeque<u64>,
    #[cfg(feature = "harness_seams")]
    evicted: Option<VecDeque<u64>>,
}

impl SenderState {
    fn bury(&mut self, msg_id: u64) {
        if self.dead.len() == MAX_DEAD {
            self.dead.pop_front();
        }
        self.dead.push_back(msg_id);
    }

    fn bytes(&self) -> usize {
        self.partials.values().map(|partial| partial.bytes).sum()
    }

    // evicts the oldest message but `keep`; false if there is none
    fn evict_oldest(&mut self, keep: u64) -> bool {
        let oldest = self
            .partials
            .iter()
            .filter(|(msg_id, _)| **msg_id != keep)
            .min_by_key(|(msg_id, partial)| (partial.first_seen, **msg_id))
            .map(|(msg_id, _)| *msg_id);
        let Some(oldest) = oldest else {
            return false;
        };
        self.partials.remove(&oldest);
        self.bury(oldest);
        #[cfg(feature = "harness_seams")]
        if let Some(evicted) = &mut self.evicted {
            if evicted.len() == MAX_DEAD {
                evicted.pop_front();
            }
            evicted.push_back(oldest);
        }
        true
    }

    fn add(&mut self, now: Timestamp, fragment: Fragment) -> Option<WireMessage> {
        let Fragment {
            msg_id,
            index,
            count,
            inner_kind,
            bytes,
        } = fragment;
        if self.dead.contains(&msg_id) {
            return None;
        }

        if let Some(partial) = self.partials.get(&msg_id) {
            if partial.count != count || partial.inner_kind != inner_kind {
                tracing::debug!(msg_id, "contradicting fragment, message dropped");
                self.partials.remove(&msg_id);
                self.bury(msg_id);
                return None;
            }
            if let Some(piece) = partial.pieces.get(&index) {
                if *piece != bytes {
                    tracing::debug!(msg_id, index, "differing fragment, message dropped");
                    self.partials.remove(&msg_id);
                    self.bury(msg_id);
                }
                return None;
            }
        } else {
            while self.partials.len() >= MAX_IN_FLIGHT {
                self.evict_oldest(msg_id);
            }
        }
        // one message is under the cap alone, so this ends
        while self.bytes() + bytes.len() > MAX_BYTES_PER_SENDER {
            if !self.evict_oldest(msg_id) {
                return None;
            }
        }

        let partial = self.partials.entry(msg_id).or_insert_with(|| Partial {
            first_seen: now,
            count,
            inner_kind,
            pieces: BTreeMap::new(),
            bytes: 0,
        });
        partial.bytes += bytes.len();
        partial.pieces.insert(index, bytes);
        if partial.pieces.len() < usize::from(count) {
            return None;
        }

        let partial = self.partials.remove(&msg_id)?;
        self.bury(msg_id);
        let mut whole = BytesMut::with_capacity(partial.bytes);
        for piece in partial.pieces.values() {
            whole.extend_from_slice(piece);
        }
        WireMessage::from_parts(partial.inner_kind, whole.freeze())
    }
}

pub(super) struct Reassembly {
    timeout: TimestampDelta,
    senders: BTreeMap<NodeId, SenderState>,
    #[cfg(feature = "harness_seams")]
    log_evictions: bool,
}

impl Reassembly {
    pub(super) fn new(timeout: TimestampDelta) -> Self {
        Self {
            timeout,
            senders: BTreeMap::new(),
            #[cfg(feature = "harness_seams")]
            log_evictions: false,
        }
    }

    #[cfg(feature = "harness_seams")]
    pub(super) fn log_evictions(&mut self) {
        self.log_evictions = true;
    }

    // the messages in flight
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.senders
            .values()
            .map(|state| state.partials.len())
            .sum()
    }

    // drops the messages older than the timeout
    pub(super) fn evict(&mut self, now: Timestamp) {
        let timeout = self.timeout;
        for state in self.senders.values_mut() {
            let expired: Vec<u64> = state
                .partials
                .iter()
                .filter(|(_, partial)| {
                    let age = now.duration_since(partial.first_seen);
                    age.is_some_and(|age| age >= timeout)
                })
                .map(|(msg_id, _)| *msg_id)
                .collect();
            for msg_id in expired {
                state.partials.remove(&msg_id);
                state.bury(msg_id);
            }
        }
    }

    #[cfg(feature = "harness_seams")]
    pub(super) fn take_evicted(&mut self) -> Vec<(NodeId, u64)> {
        let mut evicted = Vec::new();
        for (sender, state) in &mut self.senders {
            let drained = state.evicted.iter_mut().flat_map(|log| log.drain(..));
            evicted.extend(drained.map(|msg_id| (*sender, msg_id)));
        }
        evicted
    }

    // the message the fragment completes, if it does
    pub(super) fn insert(
        &mut self,
        now: Timestamp,
        sender: NodeId,
        fragment: Fragment,
    ) -> Option<WireMessage> {
        if let Err(reason) = check(&fragment) {
            tracing::debug!(?sender, reason, "bad fragment dropped");
            return None;
        }
        let state = self.senders.entry(sender).or_default();
        #[cfg(feature = "harness_seams")]
        if self.log_evictions && state.evicted.is_none() {
            state.evicted = Some(VecDeque::new());
        }
        state.add(now, fragment)
    }
}

// the rules that need no state: the shape of a message that `frames_of` makes
fn check(fragment: &Fragment) -> Result<(), &'static str> {
    let count = usize::from(fragment.count);
    let index = usize::from(fragment.index);
    if !(2..=MAX_FRAGMENTS).contains(&count) {
        return Err("count out of range");
    }
    if index >= count {
        return Err("index out of range");
    }
    if (count - 1) * FRAGMENT_PAYLOAD_LEN + 1 > MAX_MESSAGE_LEN {
        return Err("message too large");
    }
    // only a message of the fragmentable kinds
    if WireMessage::from_parts(fragment.inner_kind, Bytes::new()).is_none() {
        return Err("unknown inner kind");
    }
    let len = fragment.bytes.len();
    let full = len == FRAGMENT_PAYLOAD_LEN;
    let last = index == count - 1;
    if (!last && !full) || (last && (len == 0 || len > FRAGMENT_PAYLOAD_LEN)) {
        return Err("fragment length");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        test_util::node,
        wire::{CADENCE, CHAIN_SYNC, Frame, decode_any_frame, frames_of},
    };

    fn at(millis: u64) -> Timestamp {
        Timestamp::from_millis(millis)
    }

    fn reassembly() -> Reassembly {
        Reassembly::new(DEFAULT_TIMEOUT)
    }

    fn message(len: usize) -> WireMessage {
        let bytes: Vec<u8> = (0..len).map(|i| i as u8).collect();
        WireMessage::ChainSync(Bytes::from(bytes))
    }

    fn fragments(msg_id: u64, message: &WireMessage) -> Vec<Fragment> {
        let frames = frames_of(node(1), msg_id, message).expect("fits");
        let decoded = frames.iter().map(|frame| decode_any_frame(frame));
        decoded
            .map(|frame| match frame.expect("a frame") {
                (_, Frame::Fragment(fragment)) => fragment,
                _ => panic!("a fragment"),
            })
            .collect()
    }

    #[cfg(feature = "harness_seams")]
    fn evict_many(reassembly: &mut Reassembly, messages: u64) {
        for msg_id in 0..messages {
            let first = fragments(msg_id, &message(5000)).remove(0);
            assert_eq!(reassembly.insert(at(0), node(1), first), None);
        }
    }

    #[cfg(feature = "harness_seams")]
    #[test]
    fn the_eviction_log_is_opt_in_and_bounded() {
        let mut silent = reassembly();
        evict_many(&mut silent, 100);
        assert_eq!(silent.take_evicted(), []);

        let mut logged = reassembly();
        logged.log_evictions();
        evict_many(&mut logged, 100);
        let evicted: Vec<u64> = logged
            .take_evicted()
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        let oldest_kept = 100 - MAX_IN_FLIGHT as u64 - MAX_DEAD as u64;
        assert_eq!(
            evicted,
            (oldest_kept..oldest_kept + MAX_DEAD as u64).collect::<Vec<_>>()
        );
        assert_eq!(logged.take_evicted(), []);
        evict_many(&mut logged, 1);
        assert_eq!(logged.take_evicted().len(), 1);
    }

    #[test]
    fn the_fragment_bound_follows_the_message_bound() {
        assert_eq!(
            MAX_FRAGMENTS,
            MAX_MESSAGE_LEN.div_ceil(FRAGMENT_PAYLOAD_LEN)
        );
    }

    #[test]
    fn fragments_reassemble_in_any_order() {
        let whole = message(5000);
        let mut reassembly = reassembly();
        let mut pieces = fragments(7, &whole);
        assert_eq!(pieces.len(), 4);
        pieces.reverse();
        let mut done = None;
        for piece in pieces {
            assert!(done.is_none());
            done = reassembly.insert(at(0), node(1), piece.clone());
            // a repeated fragment changes nothing
            if done.is_none() {
                assert_eq!(reassembly.insert(at(0), node(1), piece), None);
            }
        }
        assert_eq!(done, Some(whole));
        assert_eq!(reassembly.len(), 0);
    }

    #[test]
    fn a_lost_fragment_drops_the_message_without_a_leak() {
        let mut reassembly = reassembly();
        let mut pieces = fragments(7, &message(5000));
        pieces.remove(2);
        for piece in pieces {
            assert_eq!(reassembly.insert(at(0), node(1), piece), None);
        }
        assert_eq!(reassembly.len(), 1);

        reassembly.evict(at(999));
        assert_eq!(reassembly.len(), 1);
        reassembly.evict(at(1_000));
        assert_eq!(reassembly.len(), 0);
    }

    #[test]
    fn hostile_fragments_are_dropped() {
        let mut reassembly = reassembly();
        let good = fragments(1, &message(5000));
        let shape = |f: &Fragment, edit: &dyn Fn(&mut Fragment)| {
            let mut f = f.clone();
            edit(&mut f);
            f
        };
        let hostile = [
            // count 0, 1, past the max, and a message over 64 KiB
            shape(&good[0], &|f| f.count = 0),
            shape(&good[0], &|f| f.count = 1),
            shape(&good[0], &|f| f.count = MAX_FRAGMENTS as u16 + 1),
            shape(&good[0], &|f| f.count = 60),
            // an index past the count
            shape(&good[0], &|f| f.index = 4),
            // an unknown or fragment inner kind
            shape(&good[0], &|f| f.inner_kind = 7),
            shape(&good[0], &|f| f.inner_kind = 0),
            // a short fragment that is not the last, an empty last, a long one
            shape(&good[0], &|f| f.bytes = f.bytes.slice(..10)),
            shape(&good[3], &|f| f.bytes = Bytes::new()),
            shape(&good[3], &|f| {
                f.bytes = Bytes::from(vec![0; FRAGMENT_PAYLOAD_LEN + 1])
            }),
        ];
        for fragment in hostile {
            assert_eq!(reassembly.insert(at(0), node(1), fragment), None);
        }
        assert_eq!(reassembly.len(), 0);
    }

    #[test]
    fn a_contradicting_fragment_kills_its_message() {
        let mut reassembly = reassembly();
        let good = fragments(1, &message(5000));
        reassembly.insert(at(0), node(1), good[0].clone());
        assert_eq!(reassembly.len(), 1);

        let mut wrong_count = good[1].clone();
        wrong_count.count = 5;
        reassembly.insert(at(0), node(1), wrong_count);
        assert_eq!(reassembly.len(), 0);

        let good = fragments(2, &message(5000));
        reassembly.insert(at(0), node(1), good[0].clone());
        let mut wrong_kind = good[1].clone();
        wrong_kind.inner_kind = CADENCE;
        assert_ne!(wrong_kind.inner_kind, CHAIN_SYNC);
        reassembly.insert(at(0), node(1), wrong_kind);
        assert_eq!(reassembly.len(), 0);
    }

    #[test]
    fn the_same_index_with_other_bytes_kills_the_message() {
        let mut reassembly = reassembly();
        let good = fragments(1, &message(5000));
        reassembly.insert(at(0), node(1), good[0].clone());
        let mut other = good[0].clone();
        other.bytes = Bytes::from(vec![0xee; FRAGMENT_PAYLOAD_LEN]);
        assert_ne!(other.bytes, good[0].bytes);
        reassembly.insert(at(0), node(1), other);
        assert_eq!(reassembly.len(), 0);

        // the rest of it does not bring the message back
        for piece in &good[1..] {
            assert_eq!(reassembly.insert(at(0), node(1), piece.clone()), None);
        }
        assert_eq!(reassembly.len(), 0);
    }

    #[test]
    fn late_fragments_of_a_finished_message_start_nothing() {
        let mut reassembly = reassembly();
        let good = fragments(1, &message(5000));
        let mut done = None;
        for piece in &good {
            done = reassembly.insert(at(0), node(1), piece.clone());
        }
        assert!(done.is_some());
        // a duplicate of the last fragment after completion
        assert_eq!(reassembly.insert(at(0), node(1), good[3].clone()), None);
        assert_eq!(reassembly.len(), 0);

        // an evicted message, and a timed out one, stay dead too
        let lost = fragments(2, &message(5000));
        reassembly.insert(at(0), node(1), lost[0].clone());
        reassembly.evict(at(1_000));
        assert_eq!(reassembly.insert(at(1_000), node(1), lost[1].clone()), None);
        assert_eq!(reassembly.len(), 0);

        // the memory of finished ids is bounded
        for msg_id in 100..100 + 2 * MAX_DEAD as u64 {
            for piece in fragments(msg_id, &message(3000)) {
                reassembly.insert(at(0), node(1), piece);
            }
        }
        assert!(reassembly.senders[&node(1)].dead.len() <= MAX_DEAD);
    }

    #[test]
    fn a_flood_is_bounded_per_sender() {
        let mut reassembly = reassembly();
        // many messages of one first fragment each
        for msg_id in 0..1_000 {
            let first = fragments(msg_id, &message(5000)).remove(0);
            reassembly.insert(at(0), node(1), first);
        }
        assert_eq!(reassembly.len(), MAX_IN_FLIGHT);

        // another sender has its own budget
        let first = fragments(0, &message(5000)).remove(0);
        reassembly.insert(at(0), node(2), first);
        assert_eq!(reassembly.len(), MAX_IN_FLIGHT + 1);

        // the bytes are bounded: big messages, one fragment short each
        let mut reassembly = self::reassembly();
        for msg_id in 0..100 {
            let pieces = fragments(msg_id, &message(MAX_MESSAGE_LEN));
            for piece in pieces.into_iter().skip(1) {
                reassembly.insert(at(0), node(1), piece);
            }
        }
        let held = reassembly.senders[&node(1)].bytes();
        assert!(held <= MAX_BYTES_PER_SENDER, "{held}");

        // and they all age out
        reassembly.evict(at(10_000));
        assert_eq!(reassembly.len(), 0);
    }

    // every repeat of a message has a new id, and a lost fragment leaves an
    // orphan: the orphans must not starve the next repeat
    #[test]
    fn repeats_with_losses_keep_delivering() {
        let mut reassembly = reassembly();
        let whole = message(5000);
        let mut delivered = 0;
        for repeat in 0..50u64 {
            let now = at(repeat * 10);
            let mut pieces = fragments(repeat, &whole);
            // the first 40 repeats each lose a fragment
            if repeat < 40 {
                pieces.remove((repeat % 4) as usize);
            }
            for piece in pieces {
                if reassembly.insert(now, node(1), piece) == Some(whole.clone()) {
                    delivered += 1;
                }
            }
        }
        assert_eq!(delivered, 10);
        assert!(reassembly.len() <= MAX_IN_FLIGHT);
    }

    #[test]
    fn the_largest_message_reassembles() {
        let whole = message(MAX_MESSAGE_LEN);
        let mut reassembly = reassembly();
        let mut done = None;
        for piece in fragments(3, &whole) {
            done = reassembly.insert(at(0), node(1), piece);
        }
        assert_eq!(done, Some(whole));
        assert!(frames_of(node(1), 0, &message(MAX_MESSAGE_LEN + 1)).is_none());
    }
}
