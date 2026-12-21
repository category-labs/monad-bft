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

use std::collections::BTreeMap;

use monad_pq_api::{NodeId, Timestamp, network::WireInbound};
use monad_pq_net::{
    transport::{MAX_BYTES_PER_SENDER, MAX_IN_FLIGHT},
    wire::{FRAGMENT_PAYLOAD_LEN, MAX_FRAGMENTS, WireMessage},
};
use serde::Serialize;

use crate::{
    mover::{Completion, FORGER, FragmentTrace, Mover, PartialShape, SentFragment},
    offset::Offset,
    run_record::FragmentCount,
    scenario::FragmentAttack,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct AttackTicks {
    pub ticks: u64,
    pub down: u64,
    pub observed: u64,
    pub target: Option<(u32, u64)>,
    pub spent_at: Option<Offset>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct Poisoned {
    pub ids: u64,
    pub datagrams: u64,
    pub activated: u64,
    pub other_kills: u64,
    pub honest_completions: u64,
    pub forged_completions: u64,
    pub incomplete: u64,
    pub fully_received: u64,
}

impl Poisoned {
    pub(crate) fn add(&mut self, other: &Self) {
        self.ids += other.ids;
        self.datagrams += other.datagrams;
        self.activated += other.activated;
        self.other_kills += other.other_kills;
        self.honest_completions += other.honest_completions;
        self.forged_completions += other.forged_completions;
        self.incomplete += other.incomplete;
        self.fully_received += other.fully_received;
    }

    fn count(&mut self, attack: FragmentAttack, forged: (u16, u8), trace: &FragmentTrace) {
        if trace.activated() {
            let honest = (trace.honest_fragments, trace.honest_inner_kind);
            match attack.kills_as(forged, honest) {
                true => self.activated += 1,
                false => self.other_kills += 1,
            }
        }
        match trace.completion {
            Some(Completion::Honest) => self.honest_completions += 1,
            Some(Completion::Forged) => self.forged_completions += 1,
            None => {}
        }
    }
}

fn partial_shape(attack: FragmentAttack, seen: SentFragment) -> PartialShape {
    let inner_kind = seen.inner_kind;
    match attack {
        FragmentAttack::Conflicting => PartialShape {
            inner_kind,
            count: seen.count,
            sent: 1,
        },
        FragmentAttack::CountMismatch => PartialShape {
            inner_kind,
            count: match usize::from(seen.count) < MAX_FRAGMENTS {
                true => seen.count + 1,
                false => seen.count - 1,
            },
            sent: 1,
        },
        FragmentAttack::SpamPartials => {
            let share = MAX_BYTES_PER_SENDER / MAX_IN_FLIGHT / FRAGMENT_PAYLOAD_LEN;
            let sent = u16::try_from(share.clamp(1, MAX_FRAGMENTS - 1)).expect("a fragment count");
            PartialShape {
                inner_kind,
                count: sent + 1,
                sent,
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct Attacker {
    ticks: BTreeMap<usize, AttackTicks>,
}

impl Attacker {
    pub(crate) fn tick(
        &mut self,
        op: usize,
        ahead: u64,
        mover: Option<&Mover>,
        node: u64,
        incarnation: u32,
        down: bool,
    ) -> Option<SentFragment> {
        let ticks = self.ticks.entry(op).or_default();
        ticks.ticks += 1;
        ticks.down += u64::from(down);
        let seen = mover?.last_sent(node)?;
        ticks.observed += 1;
        ticks.target = Some((incarnation, seen.msg_id.wrapping_add(ahead)));
        ticks.spent_at = None;
        Some(seen)
    }

    pub(crate) fn note_spent(&mut self, mover: &Mover, node: u64, incarnation: u32, now: Offset) {
        if self.ticks.is_empty() {
            return;
        }
        let Some(last) = mover.last_sent(node) else {
            return;
        };
        for ticks in self.ticks.values_mut() {
            let reached = ticks.target.is_some_and(|(of, target)| {
                of == incarnation && last.msg_id.wrapping_sub(target) < 1 << 63
            });
            if reached && ticks.spent_at.is_none() {
                ticks.spent_at = Some(now);
            }
        }
    }

    pub(crate) fn ticks_of(&self, op: usize) -> AttackTicks {
        self.ticks.get(&op).copied().unwrap_or_default()
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Poison {
    pub op: usize,
    pub attack: FragmentAttack,
    pub claimed: NodeId,
    pub seen: SentFragment,
    pub ahead: u64,
}

struct Poisoning {
    attack: FragmentAttack,
    claimed: NodeId,
    ids: BTreeMap<(u32, u64), (u16, u8)>,
    datagrams: u64,
    settled: Poisoned,
}

pub(crate) struct Victim {
    node: u64,
    poisoned: BTreeMap<usize, Poisoning>,
}

impl Victim {
    pub(crate) fn new(node: u64) -> Self {
        Self {
            node,
            poisoned: BTreeMap::new(),
        }
    }

    pub(crate) fn poison(
        &mut self,
        mover: &mut Mover,
        incarnation: u32,
        now: Timestamp,
        poison: Poison,
    ) -> Vec<WireInbound<WireMessage>> {
        self.settle(mover);
        let Poison {
            op,
            attack,
            claimed,
            seen,
            ahead,
        } = poison;
        let me = mover.address_of(self.node).expect("booted");
        let shape = partial_shape(attack, seen);
        let poisoning = self.poisoned.entry(op).or_insert_with(|| Poisoning {
            attack,
            claimed,
            ids: BTreeMap::new(),
            datagrams: 0,
            settled: Poisoned::default(),
        });
        let mut completed = Vec::new();
        for msg_id in (1..=ahead).map(|k| seen.msg_id.wrapping_add(k)) {
            let datagrams = mover.forge_partial(FORGER, me, claimed, msg_id, shape);
            poisoning.datagrams += datagrams.len() as u64;
            poisoning
                .ids
                .entry((incarnation, msg_id))
                .or_insert((shape.count, shape.inner_kind));
            completed.extend(
                datagrams
                    .iter()
                    .filter_map(|datagram| mover.receive(now, datagram)),
            );
        }
        completed
    }

    pub(crate) fn tally(&mut self, mover: &mut Mover, incarnation: u32, op: usize) -> Poisoned {
        self.settle(mover);
        let Some(poisoning) = self.poisoned.get(&op) else {
            return Poisoned::default();
        };
        let (node, claimed) = (self.node, poisoning.claimed);
        let mut tally = Poisoned {
            ids: poisoning.ids.len() as u64,
            datagrams: poisoning.datagrams,
            ..poisoning.settled
        };
        for ((incarnation, msg_id), forged) in &poisoning.ids {
            if let Some(trace) = mover.trace(node, *incarnation, claimed, *msg_id) {
                tally.count(poisoning.attack, *forged, &trace);
            }
        }
        for incarnation in 0..=incarnation {
            let incomplete = mover.incomplete(node, incarnation, claimed);
            tally.incomplete += incomplete.messages;
            tally.fully_received += incomplete.fully_received;
            if poisoning.attack == FragmentAttack::SpamPartials {
                let evicted = mover.evicted(node, incarnation, claimed);
                let evicted = evicted
                    .iter()
                    .filter(|msg_id| !poisoning.ids.contains_key(&(incarnation, **msg_id)));
                tally.activated += evicted.count() as u64;
            }
        }
        tally
    }

    fn settle(&mut self, mover: &mut Mover) {
        for (incarnation, claimed, msg_id, trace) in mover.take_settled(self.node) {
            for poisoning in self.poisoned.values_mut() {
                let forged = poisoning.ids.get(&(incarnation, msg_id));
                if let Some(forged) = forged.filter(|_| poisoning.claimed == claimed) {
                    poisoning.settled.count(poisoning.attack, *forged, &trace);
                }
            }
        }
    }
}

impl FragmentCount {
    pub(crate) fn new(ticks: AttackTicks, claimed_incarnation: u32) -> Self {
        Self {
            ticks,
            claimed_incarnation,
            ..Self::default()
        }
    }

    pub(crate) fn add_victim(&mut self, victim: u64, poisoned: &Poisoned, arrivals: (u64, u64)) {
        self.activated_at.insert(victim, poisoned.activated);
        self.poisoned.add(poisoned);
        self.arrived += arrivals.0;
        self.reassembled += arrivals.1;
    }
}
