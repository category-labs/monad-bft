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

//! The Coda state machine (paper Alg. 2). Every rule reads only the kept
//! received messages and the own view-specific variables; the own messages
//! count once they come back through `handle_message` (P-coda-self).

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use monad_mcp_common::{spec::Stake as _, stub::Stake};
use monad_pq_api::{Lane, Timestamp, ValidatorIndex};

use super::{
    CodaConfig, CodaMessage, CodaMetablock, CodaOutput, CodaPersist, CodaValue, CodaViewPersist,
    View,
};

// the view-specific variables of one view (persistent)
#[derive(Clone, Default)]
struct ViewState {
    guard: Option<CodaMetablock>,
    lock: Option<CodaMetablock>,
    vote1: Option<CodaMetablock>,
    vote2: Option<(Option<CodaMetablock>, CodaMetablock)>,
    echoes: BTreeSet<(Lane, CodaValue)>,
}

// the kept received messages of one view (not persistent)
#[derive(Default)]
struct Received {
    // P-coda-first-wins: the first PREPARE/VOTE-1/VOTE-2 per sender counts
    prepare: Option<CodaMetablock>,
    vote1: BTreeMap<ValidatorIndex, CodaMetablock>,
    vote2: BTreeMap<ValidatorIndex, (Option<CodaMetablock>, CodaMetablock)>,
    echoes: BTreeMap<(Lane, CodaValue), BTreeSet<ValidatorIndex>>,
    echoes_per_sender: BTreeMap<(ValidatorIndex, Lane), usize>,
}

impl Received {
    fn vote1_stake(&self, config: &CodaConfig, x: &CodaMetablock) -> Stake {
        let senders = self.vote1.iter().filter(|(_, v)| *v == x);
        config.stake_of(senders.map(|(sender, _)| sender))
    }

    fn echo_stake(&self, config: &CodaConfig, lane: Lane, value: CodaValue) -> Stake {
        self.echoes
            .get(&(lane, value))
            .map_or(Stake::ZERO, |senders| config.stake_of(senders))
    }

    fn forget(&mut self, sender: ValidatorIndex, leader: bool) {
        if leader {
            self.prepare = None;
        }
        self.vote1.remove(&sender);
        self.vote2.remove(&sender);
        self.echoes.retain(|_, senders| {
            senders.remove(&sender);
            !senders.is_empty()
        });
        self.echoes_per_sender.retain(|&(s, _), _| s != sender);
    }

    fn is_empty(&self) -> bool {
        self.prepare.is_none()
            && self.vote1.is_empty()
            && self.vote2.is_empty()
            && self.echoes.is_empty()
    }
}

pub struct Coda {
    config: CodaConfig,
    started: bool,
    view: View,
    entered_at: Timestamp,
    // the deadline of the current view has been processed
    timer_done: bool,
    decided: Option<CodaMetablock>,
    // views `view - 1` and `view` only
    views: BTreeMap<View, ViewState>,
    // views >= `view - 1`; above `view + 1` bounded by `top` (see `admit`)
    received: BTreeMap<View, Received>,
    // the highest view received from each sender
    top: BTreeMap<ValidatorIndex, View>,
    // the view whose VOTE-2 quorum decided (not persistent)
    decided_in: Option<View>,
    outputs: VecDeque<CodaOutput>,
    // outputs of the running call, released after a PersistChanged if dirty
    batch: Vec<CodaOutput>,
    dirty: bool,
}

impl Coda {
    pub fn new(config: CodaConfig) -> Self {
        assert!(config.me.get() < config.num_validators());
        let last_lane = u8::try_from(config.num_lanes.wrapping_sub(1)).ok();
        assert!(last_lane.and_then(Lane::from_u8).is_some(), "coda lanes");
        Self {
            config,
            started: false,
            view: 0,
            entered_at: Timestamp::MIN,
            timer_done: false,
            decided: None,
            views: BTreeMap::new(),
            received: BTreeMap::new(),
            top: BTreeMap::new(),
            decided_in: None,
            outputs: VecDeque::new(),
            batch: Vec::new(),
            dirty: false,
        }
    }

    pub fn start(&mut self, now: Timestamp, input: CodaMetablock) {
        assert_eq!(
            input.as_slice().len(),
            self.config.num_lanes,
            "coda input lanes"
        );
        if self.started {
            return;
        }
        self.started = true;
        self.views.entry(1).or_default().guard = Some(input);
        self.enter(now, 1);
        self.evaluate(now);
        self.flush();
    }

    pub fn handle_message(&mut self, now: Timestamp, sender: ValidatorIndex, message: CodaMessage) {
        // P-coda-before-start: nothing is kept before start; retransmission
        // delivers it again
        if !self.started || sender.get() >= self.config.num_validators() {
            return;
        }
        if !self.well_formed(&message) {
            return;
        }
        let view = message.view();
        if matches!(message, CodaMessage::Prepare { .. })
            && self.config.leader(view) != Some(sender)
        {
            return;
        }
        if !self.admit(sender, view) {
            return;
        }
        // a count of values, not of stake
        let max_echoes = self.config.num_validators() + 1;
        let received = self.received.entry(view).or_default();
        match message {
            CodaMessage::Prepare { value, .. } => {
                // P-coda-first-wins: an equivocating leader's later PREPARE is ignored
                if received.prepare.is_none() {
                    received.prepare = Some(value);
                }
            }
            CodaMessage::Vote1 { value, .. } => {
                received.vote1.entry(sender).or_insert(value);
            }
            CodaMessage::Vote2 { lock, guard, .. } => {
                received.vote2.entry(sender).or_insert((lock, guard));
            }
            CodaMessage::Echo { lane, value, .. } => {
                // deviation(F-coda-echo-cap): a correct validator echoes at
                // most |P_j| + 1 <= n + 1 values per proposer and view
                let count = received
                    .echoes_per_sender
                    .entry((sender, lane))
                    .or_default();
                if *count >= max_echoes {
                    return;
                }
                if received
                    .echoes
                    .entry((lane, value))
                    .or_default()
                    .insert(sender)
                {
                    *count += 1;
                }
            }
        }
        self.evaluate(now);
        self.flush();
    }

    pub fn next_due(&self) -> Option<Timestamp> {
        if !self.started || self.timer_done {
            return None;
        }
        Some(self.deadline())
    }

    pub fn handle_due(&mut self, now: Timestamp) {
        if !self.started {
            return;
        }
        self.evaluate(now);
        self.flush();
    }

    pub fn poll(&mut self) -> Option<CodaOutput> {
        self.outputs.pop_front()
    }

    pub fn view(&self) -> Option<View> {
        self.started.then_some(self.view)
    }

    pub fn decision(&self) -> Option<&CodaMetablock> {
        self.decided.as_ref()
    }

    pub fn persistent(&self) -> CodaPersist {
        CodaPersist {
            view: self.view,
            entered_at: self.entered_at,
            decided: self.decided.clone(),
            views: self
                .views
                .iter()
                .map(|(&view, state)| CodaViewPersist {
                    view,
                    guard: state.guard.clone(),
                    lock: state.lock.clone(),
                    vote1: state.vote1.clone(),
                    vote2: state.vote2.clone(),
                    echoes: state.echoes.iter().copied().collect(),
                })
                .collect(),
        }
    }

    // after a crash: state from persistent memory, received messages gone;
    // re-emits every own message of the kept views (retransmission resumes)
    pub fn recover(config: CodaConfig, persist: CodaPersist, now: Timestamp) -> Self {
        assert!(persist.is_valid(), "invalid coda persist");
        let mut coda = Self::new(config);
        if persist.view == 0 {
            return coda;
        }
        coda.started = true;
        coda.view = persist.view;
        coda.entered_at = persist.entered_at;
        coda.decided = persist.decided;
        for state in persist.views {
            coda.views.insert(
                state.view,
                ViewState {
                    guard: state.guard,
                    lock: state.lock,
                    vote1: state.vote1,
                    vote2: state.vote2,
                    echoes: state.echoes.into_iter().collect(),
                },
            );
        }
        let mut resend = Vec::new();
        for (&view, state) in &coda.views {
            if let Some(guard) = &state.guard
                && coda.config.leader(view) == Some(coda.config.me)
            {
                resend.push(CodaMessage::Prepare {
                    view,
                    value: guard.clone(),
                });
            }
            if let Some(value) = &state.vote1 {
                resend.push(CodaMessage::Vote1 {
                    view,
                    value: value.clone(),
                });
            }
            if let Some((lock, guard)) = &state.vote2 {
                resend.push(CodaMessage::Vote2 {
                    view,
                    lock: lock.clone(),
                    guard: guard.clone(),
                });
            }
            for &(lane, value) in &state.echoes {
                resend.push(CodaMessage::Echo { view, lane, value });
            }
        }
        coda.outputs
            .extend(resend.into_iter().map(CodaOutput::Broadcast));
        coda.evaluate(now);
        coda.flush();
        coda
    }

    // deviation(F-coda-future-dos): messages of views view-1..=view+1 are all
    // kept; of a later view only from a sender's two highest views seen, so a
    // sender holds at most two far views. Liveness (catch-up of a laggard)
    // rests on correct senders' alive messages being in their top two views:
    // argued in findings, not proved.
    fn admit(&mut self, sender: ValidatorIndex, view: View) -> bool {
        if view < self.view.saturating_sub(1) {
            return false;
        }
        let near = self.view + 1;
        if view <= near {
            return true;
        }
        let top = self.top.get(&sender).copied().unwrap_or(0);
        if view.saturating_add(1) < top {
            return false;
        }
        if view > top {
            self.top.insert(sender, view);
            if view - 1 > near + 1 {
                let leader = |v| self.config.leader(v) == Some(sender);
                for (&v, received) in self.received.range_mut(near + 1..view - 1) {
                    received.forget(sender, leader(v));
                }
                self.received
                    .retain(|&v, received| v <= near || !received.is_empty());
            }
        }
        true
    }

    #[cfg(test)]
    pub(crate) fn kept_views(&self) -> Vec<View> {
        self.received.keys().copied().collect()
    }

    #[cfg(test)]
    pub(crate) fn decided_in(&self) -> Option<View> {
        self.decided_in
    }

    fn well_formed(&self, message: &CodaMessage) -> bool {
        let lanes = self.config.num_lanes;
        let fits = |x: &CodaMetablock| x.as_slice().len() == lanes;
        // the last view has no successor to enter
        (1..View::MAX).contains(&message.view())
            && match message {
                CodaMessage::Prepare { value, .. } | CodaMessage::Vote1 { value, .. } => {
                    fits(value)
                }
                CodaMessage::Vote2 { lock, guard, .. } => {
                    fits(guard) && lock.as_ref().is_none_or(fits)
                }
                CodaMessage::Echo { lane, .. } => usize::from(*lane) < lanes,
            }
    }

    fn lanes(&self) -> impl Iterator<Item = Lane> + use<> {
        (0..self.config.num_lanes).map(|lane| Lane::new_unchecked(lane as u8))
    }

    fn deadline(&self) -> Timestamp {
        self.entered_at + self.config.view_timeout
    }

    fn broadcast(&mut self, message: CodaMessage) {
        self.batch.push(CodaOutput::Broadcast(message));
    }

    fn flush(&mut self) {
        if self.dirty {
            self.outputs.push_back(CodaOutput::PersistChanged);
            self.dirty = false;
        }
        self.outputs.extend(self.batch.drain(..));
    }

    fn enter(&mut self, now: Timestamp, view: View) {
        self.view = view;
        self.entered_at = now;
        self.timer_done = false;
        self.dirty = true;
        let keep = view.saturating_sub(1);
        self.views.retain(|&v, _| v >= keep);
        self.received.retain(|&v, _| v >= keep);
        if view >= 3 {
            self.batch.push(CodaOutput::Abandon { below_view: keep });
        }
        let state = self.views.entry(view).or_default();
        let guard = state.guard.clone().expect("a view is entered with a guard");
        if view == 1 {
            state.vote1 = Some(guard.clone());
            self.broadcast(CodaMessage::Vote1 { view, value: guard });
        } else if self.config.leader(view) == Some(self.config.me) {
            self.broadcast(CodaMessage::Prepare { view, value: guard });
        }
    }

    // runs every rule until none fires; rules are idempotent
    fn evaluate(&mut self, now: Timestamp) {
        loop {
            let timed_out = now >= self.deadline();
            if timed_out {
                self.timer_done = true;
            }
            let mut fired = self.on_prepare();
            fired |= self.on_vote1_quorum();
            fired |= self.on_vote2_quorum();
            if timed_out {
                fired |= self.on_timeout();
                fired |= self.on_view_change();
            }
            fired |= self.on_amplification();
            fired |= self.on_entry(now);
            if !fired {
                return;
            }
        }
    }

    fn on_prepare(&mut self) -> bool {
        let view = self.view;
        if view < 2 || self.views.get(&view).is_some_and(|s| s.vote1.is_some()) {
            return false;
        }
        let Some(x) = self.received.get(&view).and_then(|r| r.prepare.clone()) else {
            return false;
        };
        if !self.justified(&x) {
            return false;
        }
        self.views.entry(view).or_default().vote1 = Some(x.clone());
        self.dirty = true;
        self.broadcast(CodaMessage::Vote1 { view, value: x });
        true
    }

    // every entry of x has f+1 echoes of the previous view
    fn justified(&self, x: &CodaMetablock) -> bool {
        let Some(received) = self.received.get(&(self.view - 1)) else {
            return false;
        };
        x.indexed_iter().all(|(lane, &value)| {
            let stake = received.echo_stake(&self.config, lane, value);
            self.config.is_small(stake)
        })
    }

    fn on_vote1_quorum(&mut self) -> bool {
        let view = self.view;
        let config = &self.config;
        let state = self.views.entry(view).or_default();
        if state.vote2.is_some() {
            return false;
        }
        let Some(received) = self.received.get(&view) else {
            return false;
        };
        let Some(x) = received
            .vote1
            .values()
            .find(|x| config.is_quorum(received.vote1_stake(config, x)))
            .cloned()
        else {
            return false;
        };
        let guard = state.guard.clone().expect("the current view has a guard");
        state.lock = Some(x.clone());
        state.vote2 = Some((Some(x.clone()), guard.clone()));
        self.dirty = true;
        self.broadcast(CodaMessage::Vote2 {
            view,
            lock: Some(x),
            guard,
        });
        true
    }

    // decide on a quorum of VOTE-2 with the same lock in the current or previous view
    fn on_vote2_quorum(&mut self) -> bool {
        if self.decided.is_some() {
            return false;
        }
        let views = [self.view.saturating_sub(1), self.view];
        let decision = views.iter().find_map(|&view| {
            let received = self.received.get(&view)?;
            let locks: Vec<(&ValidatorIndex, &CodaMetablock)> = received
                .vote2
                .iter()
                .filter_map(|(sender, (lock, _))| Some((sender, lock.as_ref()?)))
                .collect();
            let stake = |x: &CodaMetablock| {
                let senders = locks.iter().filter(|(_, y)| *y == x);
                self.config.stake_of(senders.map(|(sender, _)| *sender))
            };
            locks
                .iter()
                .find(|(_, x)| self.config.is_quorum(stake(x)))
                .map(|(_, x)| (view, (*x).clone()))
        });
        let Some((view, x)) = decision else {
            return false;
        };
        self.decided_in = Some(view);
        self.decided = Some(x.clone());
        self.dirty = true;
        self.batch.push(CodaOutput::Decide(x));
        true
    }

    fn on_timeout(&mut self) -> bool {
        let view = self.view;
        let state = self.views.entry(view).or_default();
        if state.vote2.is_some() {
            return false;
        }
        let guard = state.guard.clone().expect("the current view has a guard");
        state.vote2 = Some((None, guard.clone()));
        self.dirty = true;
        self.broadcast(CodaMessage::Vote2 {
            view,
            lock: None,
            guard,
        });
        true
    }

    // the view-change rule, evaluated by the counts of app:coda:count.
    // P-coda-view-change-counts
    fn on_view_change(&mut self) -> bool {
        let view = self.view;
        let config = &self.config;
        let Some(received) = self.received.get(&view) else {
            return false;
        };
        // accepted VOTE-2: without a lock on receipt, with lock x after f+1 VOTE-1 for x
        let mut unlocked: Vec<(ValidatorIndex, &CodaMetablock)> = Vec::new();
        let mut locked: Vec<(&CodaMetablock, Stake)> = Vec::new();
        for (sender, (lock, guard)) in &received.vote2 {
            let stake = config.stake(*sender);
            match lock {
                None => unlocked.push((*sender, guard)),
                Some(lock) if config.is_small(received.vote1_stake(config, lock)) => {
                    match locked.iter_mut().find(|(l, _)| *l == lock) {
                        Some((_, sum)) => *sum = *sum + stake,
                        None => locked.push((lock, stake)),
                    }
                }
                Some(_) => {}
            }
        }
        let unlocked_stake = config.stake_of(unlocked.iter().map(|(sender, _)| sender));
        let mut echoes = Vec::new();
        // the paper's 2f+1 is more than 2/3 of the stake throughout
        // condition 1: a lock l with stake(L_l) + stake(U) a quorum
        for (lock, stake) in &locked {
            if config.is_quorum(*stake + unlocked_stake) {
                echoes.extend(lock.indexed_iter().map(|(lane, &value)| (lane, value)));
            }
        }
        for lane in self.lanes() {
            let mut stakes: BTreeMap<CodaValue, Stake> = BTreeMap::new();
            for (sender, guard) in &unlocked {
                let sum = stakes.entry(guard[lane]).or_insert(Stake::ZERO);
                *sum = *sum + config.stake(*sender);
            }
            // condition 2: a quorum unlocked, f+1 of them share the entry; two
            // entries may both qualify, both are echoed. P-coda-quorum
            if config.is_quorum(unlocked_stake) {
                echoes.extend(
                    stakes
                        .iter()
                        .filter(|&(_, &stake)| config.is_small(stake))
                        .map(|(&value, _)| (lane, value)),
                );
            }
            // condition 3, Σ_v min(S_v, F) > Q, over-approximates the paper's quorum of
            // whole validators; safe: it needs only F + B <= Q (3B < T). P-coda-stake-cond3
            let capped: Stake = stakes
                .values()
                .map(|&stake| stake.min(config.honest_threshold()))
                .sum();
            if config.is_quorum(capped) {
                echoes.push((lane, CodaValue::Empty));
            }
        }
        let mut fired = false;
        for (lane, value) in echoes {
            fired |= self.echo(view, lane, value);
        }
        fired
    }

    // Bracha amplification for the current and previous view
    fn on_amplification(&mut self) -> bool {
        let config = &self.config;
        let mut echoes = Vec::new();
        for view in [self.view.saturating_sub(1), self.view] {
            if let Some(received) = self.received.get(&view) {
                echoes.extend(
                    received
                        .echoes
                        .iter()
                        .filter(|(_, senders)| config.is_small(config.stake_of(*senders)))
                        .map(|(&(lane, value), _)| (view, lane, value)),
                );
            }
        }
        let mut fired = false;
        for (view, lane, value) in echoes {
            if view >= 1 {
                fired |= self.echo(view, lane, value);
            }
        }
        fired
    }

    fn echo(&mut self, view: View, lane: Lane, value: CodaValue) -> bool {
        if !self
            .views
            .entry(view)
            .or_default()
            .echoes
            .insert((lane, value))
        {
            return false;
        }
        self.dirty = true;
        self.broadcast(CodaMessage::Echo { view, lane, value });
        true
    }

    // a metablock whose every entry has echoes of `view` whose stake
    // `reaches`; the smallest value per lane. P-coda-entry-choice
    fn echoed_metablock(
        &self,
        view: View,
        reaches: fn(&CodaConfig, Stake) -> bool,
    ) -> Option<CodaMetablock> {
        let received = self.received.get(&view)?;
        let values: Option<Vec<CodaValue>> = self
            .lanes()
            .map(|lane| {
                received
                    .echoes
                    .iter()
                    .find(|((l, _), senders)| {
                        *l == lane && reaches(&self.config, self.config.stake_of(*senders))
                    })
                    .map(|((_, value), _)| *value)
            })
            .collect();
        CodaMetablock::from_vec(values?)
    }

    // the entry rule (a quorum of echoes of a view >= current) and the catch-up rule
    // (f+1 echoes of a later view); the highest view entered wins
    fn on_entry(&mut self, now: Timestamp) -> bool {
        let mut target: Option<(View, CodaMetablock)> = None;
        let views: Vec<View> = self.received.range(self.view..).map(|(&v, _)| v).collect();
        for view in views.into_iter().rev() {
            if target.as_ref().is_some_and(|(t, _)| *t > view + 1) {
                break;
            }
            if let Some(x) = self.echoed_metablock(view, CodaConfig::is_quorum) {
                target = Some((view + 1, x));
                break;
            }
            if view > self.view
                && target.is_none()
                && let Some(x) = self.echoed_metablock(view, CodaConfig::is_small)
            {
                target = Some((view, x));
            }
        }
        let Some((view, guard)) = target else {
            return false;
        };
        self.views.entry(view).or_default().guard = Some(guard);
        self.enter(now, view);
        true
    }
}
