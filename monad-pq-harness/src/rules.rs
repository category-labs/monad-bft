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
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::{Add, Range},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use monad_pq_api::Slot;
use monad_pq_net::wire::{FRAGMENT, HEADER_LEN};
use rapidhash::v3::{DEFAULT_RAPID_SECRETS, RapidStreamHasherV3};
use serde::Serialize;

use crate::{host::Unreleased, lock, offset::Offset, scenario::WireOp};

pub(crate) const TIMER_RESOLUTION: Duration = Duration::from_millis(1);
const SENT_HORIZON: Duration = Duration::from_secs(10);

pub(crate) fn release_gate(delta: Duration) -> Duration {
    (delta / 20).max(TIMER_RESOLUTION)
}

pub(crate) struct View<'a, M> {
    pub origin: u64,
    pub incarnation: u32,
    pub dst: u64,
    pub kind: &'static str,
    pub message: &'a M,
    pub now: Offset,
    pub bytes: &'a [u8],
    pub framing: Framing,
    pub slot: Option<Slot>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Framing {
    Whole,
    Frame,
    Fragment(FragmentHeader),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FragmentHeader {
    pub msg_id: u64,
    pub index: u16,
    pub count: u16,
}

pub(crate) fn framing(frame: &[u8]) -> Framing {
    let fragment = || {
        let (header, fields) = frame.split_first_chunk::<HEADER_LEN>()?;
        if header[HEADER_LEN - 1] != FRAGMENT {
            return None;
        }
        let (msg_id, fields) = fields.split_first_chunk::<8>()?;
        let (index, fields) = fields.split_first_chunk::<2>()?;
        let (count, _) = fields.split_first_chunk::<2>()?;
        Some(FragmentHeader {
            msg_id: u64::from_le_bytes(*msg_id),
            index: u16::from_le_bytes(*index),
            count: u16::from_le_bytes(*count),
        })
    };
    fragment().map_or(Framing::Frame, Framing::Fragment)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Drop,
    Delay(Duration),
    Hold(Hold),
    Loss { per_million: u32 },
    Jitter { delay: Duration, max: Duration },
    Duplicate { per_million: u32 },
}

impl Action {
    fn rolls(self) -> bool {
        matches!(
            self,
            Self::Loss { .. } | Self::Jitter { .. } | Self::Duplicate { .. }
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hold {
    pub until: Trigger,
    pub after: Duration,
    pub cap: Offset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Trigger {
    Booted { node: u64, incarnation: u32 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Fired {
    pub event_at: Offset,
    pub seen_at: Offset,
}

impl Fired {
    fn release(self, after: Duration) -> Offset {
        (self.event_at + after).max(self.seen_at)
    }

    pub(crate) fn lag(self) -> Duration {
        self.seen_at.since(self.event_at)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Known {
    Fired(Fired),
    Never,
    NotYet,
}

pub(crate) trait Board: Send + Sync {
    fn known(&self, trigger: Trigger) -> Known;
}

#[derive(Default)]
pub(crate) struct Boots(pub BTreeMap<Trigger, Offset>);

impl Board for Boots {
    fn known(&self, trigger: Trigger) -> Known {
        match self.0.get(&trigger) {
            Some(at) => Known::Fired(Fired {
                event_at: *at,
                seen_at: *at,
            }),
            None => Known::Never,
        }
    }
}

#[derive(Default)]
pub(crate) struct LiveBoard {
    fired: Mutex<BTreeMap<Trigger, Fired>>,
}

impl LiveBoard {
    pub(crate) fn fire(&self, trigger: Trigger, event_at: Offset, seen_at: Offset) {
        lock(&self.fired)
            .entry(trigger)
            .or_insert(Fired { event_at, seen_at });
    }

    pub(crate) fn fires(&self) -> Vec<(Trigger, Fired)> {
        lock(&self.fired)
            .iter()
            .map(|(trigger, fired)| (*trigger, *fired))
            .collect()
    }
}

impl Board for LiveBoard {
    fn known(&self, trigger: Trigger) -> Known {
        lock(&self.fired)
            .get(&trigger)
            .map_or(Known::NotYet, |fired| Known::Fired(*fired))
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Match {
    pub from: Option<BTreeSet<u64>>,
    pub to: Option<BTreeSet<u64>>,
    pub kinds: Option<BTreeSet<&'static str>>,
    pub frame: Option<FrameMatch>,
    pub about: Option<Range<Slot>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FrameMatch {
    LastFragment { every: u64 },
    LongerThan(usize),
}

impl Match {
    pub fn any() -> Self {
        Self::default()
    }

    pub fn from(mut self, nodes: impl IntoIterator<Item = u64>) -> Self {
        self.from = Some(nodes.into_iter().collect());
        self
    }

    pub fn to(mut self, nodes: impl IntoIterator<Item = u64>) -> Self {
        self.to = Some(nodes.into_iter().collect());
        self
    }

    pub fn kinds(mut self, kinds: impl IntoIterator<Item = &'static str>) -> Self {
        self.kinds = Some(kinds.into_iter().collect());
        self
    }

    pub fn frame(mut self, frame: FrameMatch) -> Self {
        self.frame = Some(frame);
        self
    }

    pub fn about(mut self, slots: Range<Slot>) -> Self {
        self.about = Some(slots);
        self
    }

    pub(crate) fn overlaps(&self, other: &Self) -> bool {
        fn meet<T: Ord>(one: &Option<BTreeSet<T>>, other: &Option<BTreeSet<T>>) -> bool {
            match (one, other) {
                (Some(one), Some(other)) => !one.is_disjoint(other),
                _ => true,
            }
        }
        let about = match (&self.about, &other.about) {
            (Some(one), Some(other)) => one.start < other.end && other.start < one.end,
            _ => true,
        };
        meet(&self.from, &other.from)
            && meet(&self.to, &other.to)
            && meet(&self.kinds, &other.kinds)
            && about
    }

    fn reaches<M>(&self, view: &View<'_, M>) -> bool {
        let within =
            |set: &Option<BTreeSet<u64>>, node| set.as_ref().is_none_or(|set| set.contains(&node));
        within(&self.from, view.origin) && within(&self.to, view.dst)
    }

    fn matches<M>(&self, view: &View<'_, M>) -> bool {
        self.reaches(view)
            && self
                .kinds
                .as_ref()
                .is_none_or(|kinds| kinds.contains(view.kind))
            && self.frame.is_none_or(|frame| match (frame, view.framing) {
                (_, Framing::Whole) => false,
                (FrameMatch::LastFragment { every }, Framing::Fragment(fragment)) => {
                    fragment.index.checked_add(1) == Some(fragment.count)
                        && fragment.msg_id.checked_rem(every) == Some(0)
                }
                (FrameMatch::LastFragment { .. }, Framing::Frame) => false,
                (FrameMatch::LongerThan(limit), Framing::Frame | Framing::Fragment(_)) => {
                    view.bytes.len() > limit
                }
            })
            && self
                .about
                .as_ref()
                .is_none_or(|about| view.slot.is_some_and(|slot| about.contains(&slot)))
    }

    fn names_any(&self, family: &[&str]) -> bool {
        self.kinds
            .as_ref()
            .is_some_and(|kinds| family.iter().any(|kind| kinds.contains(kind)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Rule {
    pub name: String,
    pub window: Range<Slot>,
    pub matcher: Match,
    pub action: Action,
}

pub(crate) type Decide<M> = Box<dyn Fn(&View<'_, M>) -> Option<Action> + Send + Sync>;

pub(crate) struct Armed<M> {
    window: Option<Range<Offset>>,
    decide: Decide<M>,
    matcher: Option<Match>,
}

impl<M> Armed<M> {
    pub(crate) fn typed(rule: &Rule) -> Self {
        let Range { start, end } = &rule.window;
        let (matcher, action) = (rule.matcher.clone(), rule.action);
        Self {
            window: Some(Offset::deadline(start.0)..Offset::deadline(end.0)),
            decide: Box::new(move |view| matcher.matches(view).then_some(action)),
            matcher: Some(rule.matcher.clone()),
        }
    }

    pub(crate) fn opaque(window: Option<Range<Offset>>, decide: Decide<M>) -> Self {
        Self {
            window,
            decide,
            matcher: None,
        }
    }

    fn within(&self, now: Offset) -> bool {
        self.window
            .as_ref()
            .is_none_or(|window| window.contains(&now))
    }

    fn act(&self, view: &View<'_, M>) -> Option<Action> {
        self.within(view.now).then(|| (self.decide)(view)).flatten()
    }

    fn blind_to(&self, view: &View<'_, M>, family: &[&str]) -> bool {
        self.matcher.as_ref().is_some_and(|matcher| {
            self.within(view.now) && matcher.names_any(family) && matcher.reaches(view)
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    Drop,
    After(Duration),
    Until(Offset, Duration),
    Wait(Wait),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Decision {
    pub fate: Fate,
    pub copy: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Wait {
    pub rule: usize,
    pub hold: Hold,
    pub then: Duration,
    pub matched: Offset,
    pub reborn: bool,
}

impl Wait {
    pub(crate) fn settle(&self, known: Known, now: Offset) -> Option<(Offset, Release)> {
        let Hold { after, cap, .. } = self.hold;
        match known {
            Known::Fired(fired) if fired.release(after) <= cap => {
                let release = match self.matched < fired.event_at && !self.reborn {
                    true => Release::ByTrigger,
                    false => Release::ByAfter,
                };
                Some((fired.release(after), release))
            }
            Known::NotYet if now < cap => None,
            Known::Fired(_) | Known::Never | Known::NotYet => Some((cap, Release::ByCap)),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Release {
    ByTrigger,
    ByAfter,
    ByCap,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Count {
    pub acted: u64,
    pub by_trigger: u64,
    pub by_after: u64,
    pub by_cap: u64,
    pub overtakes: u64,
}

impl Count {
    pub(crate) fn released(&mut self, release: Release) {
        match release {
            Release::ByTrigger => self.by_trigger += 1,
            Release::ByAfter => self.by_after += 1,
            Release::ByCap => self.by_cap += 1,
        }
    }
}

impl Add for Count {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            acted: self.acted + other.acted,
            by_trigger: self.by_trigger + other.by_trigger,
            by_after: self.by_after + other.by_after,
            by_cap: self.by_cap + other.by_cap,
            overtakes: self.overtakes + other.overtakes,
        }
    }
}

pub(crate) struct Engine<M> {
    rules: Arc<[Armed<M>]>,
    board: Arc<dyn Board>,
    counts: Vec<Count>,
    seed: u64,
    gate: Duration,
    sent: HashMap<(u64, u64, u64), (u64, Offset)>,
    swept: Offset,
    planned: HashMap<(usize, u64, u32, u64), Offset>,
    reads_slot: bool,
}

impl<M> Engine<M> {
    pub(crate) fn new(rules: Arc<[Armed<M>]>) -> Self {
        Self::watching(rules, Arc::new(Boots::default()), 0, TIMER_RESOLUTION)
    }

    pub(crate) fn watching(
        rules: Arc<[Armed<M>]>,
        board: Arc<dyn Board>,
        seed: u64,
        gate: Duration,
    ) -> Self {
        let counts = vec![Count::default(); rules.len()];
        let reads_slot = rules.iter().any(|rule| {
            let matcher = rule.matcher.as_ref();
            matcher.is_some_and(|matcher| matcher.about.is_some())
        });
        Self {
            rules,
            board,
            counts,
            seed,
            gate,
            sent: HashMap::new(),
            swept: Offset::ZERO,
            planned: HashMap::new(),
            reads_slot,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub(crate) fn reads_slot(&self) -> bool {
        self.reads_slot
    }

    fn transmission(&mut self, view: &View<'_, M>) -> u64 {
        if let Framing::Fragment(fragment) = view.framing {
            return hash(&[u64::from(view.incarnation), fragment.msg_id], &[]);
        }
        let digest = hash(&[], &[view.kind.as_bytes(), view.bytes]);
        if view.now.since(self.swept) >= SENT_HORIZON {
            let now = view.now;
            self.sent
                .retain(|_, (_, last)| now.since(*last) < SENT_HORIZON);
            self.swept = now;
        }
        let (sent, last) = self
            .sent
            .entry((view.origin, view.dst, digest))
            .or_insert((0, view.now));
        *sent += 1;
        *last = view.now;
        hash(&[digest, *sent], &[])
    }

    fn rolled(&mut self, view: &View<'_, M>, acted: Vec<(usize, Action)>) -> Vec<(usize, Action)> {
        if !acted.iter().any(|(_, action)| action.rolls()) {
            return acted;
        }
        let transmission = self.transmission(view);
        let seed = self.seed;
        let roll = |index: usize, salt: u64| {
            let words = [
                seed,
                index as u64,
                salt,
                view.origin,
                view.dst,
                transmission,
            ];
            hash(&words, &[])
        };
        acted
            .into_iter()
            .filter_map(|(index, action)| match action {
                Action::Loss { per_million } => (roll(index, 0) % 1_000_000
                    < u64::from(per_million))
                .then_some((index, Action::Drop)),
                Action::Jitter { delay, max } => {
                    let micros = roll(index, 1) % (max.as_micros() as u64 + 1);
                    let by = delay + Duration::from_micros(micros);
                    (!by.is_zero()).then_some((index, Action::Delay(by)))
                }
                Action::Duplicate { per_million } => {
                    (roll(index, 2) % 1_000_000 < u64::from(per_million)).then_some((index, action))
                }
                Action::Drop | Action::Delay(_) | Action::Hold(_) => Some((index, action)),
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn decide(&mut self, view: &View<'_, M>) -> Fate {
        self.decision(view).fate
    }

    pub(crate) fn decision(&mut self, view: &View<'_, M>) -> Decision {
        let acted: Vec<(usize, Action)> = self
            .rules
            .iter()
            .enumerate()
            .filter_map(|(index, rule)| Some((index, rule.act(view)?)))
            .collect();
        let jittered: Vec<usize> = acted
            .iter()
            .filter_map(|(index, action)| matches!(action, Action::Jitter { .. }).then_some(*index))
            .collect();
        let acted = self.rolled(view, acted);
        if acted.iter().any(|(_, action)| *action == Action::Drop) {
            for (index, action) in &acted {
                if *action == Action::Drop {
                    self.counts[*index].acted += 1;
                }
            }
            return Decision {
                fate: Fate::Drop,
                copy: false,
            };
        }
        let mut copy = false;
        for (index, action) in &acted {
            if let Action::Duplicate { .. } = action {
                self.counts[*index].acted += 1;
                copy = true;
            }
        }
        let fate = self.fate(view, &acted);
        if let Fate::After(delay) = fate {
            self.overtook(view, &jittered, view.now + delay);
        }
        Decision { fate, copy }
    }

    fn overtook(&mut self, view: &View<'_, M>, jittered: &[usize], release: Offset) {
        let first = !matches!(view.framing, Framing::Fragment(fragment) if fragment.index > 0);
        for rule in jittered {
            let latest = self
                .planned
                .entry((*rule, view.origin, view.incarnation, view.dst))
                .or_insert(release);
            if first && latest.since(release) >= self.gate {
                self.counts[*rule].overtakes += 1;
            }
            *latest = (*latest).max(release);
        }
    }

    fn fate(&mut self, view: &View<'_, M>, acted: &[(usize, Action)]) -> Fate {
        let mut delay = Duration::ZERO;
        for (index, action) in acted {
            if let Action::Delay(by) = action {
                self.counts[*index].acted += 1;
                delay += *by;
            }
        }
        let held = acted.iter().find_map(|(index, action)| match action {
            Action::Hold(hold) => Some((*index, *hold)),
            _ => None,
        });
        let Some((rule, hold)) = held else {
            return Fate::After(delay);
        };
        let now = view.now;
        let Trigger::Booted { node, incarnation } = hold.until;
        let wait = Wait {
            rule,
            hold,
            then: delay,
            matched: now,
            reborn: view.origin == node && view.incarnation >= incarnation,
        };
        match wait.settle(self.board.known(hold.until), now) {
            Some((at, _)) if at <= now => Fate::After(delay),
            Some((at, release)) => {
                let count = &mut self.counts[wait.rule];
                count.acted += 1;
                count.released(release);
                Fate::Until(at, delay)
            }
            None => {
                self.counts[wait.rule].acted += 1;
                Fate::Wait(wait)
            }
        }
    }

    pub(crate) fn counts(&self) -> &[Count] {
        &self.counts
    }

    pub(crate) fn blind_to(&self, view: &View<'_, M>, family: &[&str]) -> Vec<usize> {
        let rules = self.rules.iter().enumerate();
        let blind = rules.filter(|(_, rule)| rule.blind_to(view, family));
        blind.map(|(index, _)| index).collect()
    }
}

fn hash(words: &[u64], bytes: &[&[u8]]) -> u64 {
    let mut hasher = RapidStreamHasherV3::new(&DEFAULT_RAPID_SECRETS);
    for word in words {
        hasher.write(&word.to_le_bytes());
    }
    for bytes in bytes {
        hasher.write(bytes);
    }
    hasher.finish()
}

pub(crate) fn arm_ops<M>(rules: &mut Vec<Armed<M>>, ops: &[WireOp]) -> Vec<Range<usize>> {
    ops.iter()
        .map(|op| {
            let start = rules.len();
            rules.extend(op.rules.iter().map(Armed::typed));
            start..rules.len()
        })
        .collect()
}

pub(crate) fn summed(spans: Vec<Range<usize>>, per_node: &[Vec<Count>]) -> Vec<Count> {
    spans
        .into_iter()
        .map(|span| {
            let counts = per_node.iter().flat_map(|counts| &counts[span.clone()]);
            counts.copied().fold(Count::default(), Add::add)
        })
        .collect()
}

pub(crate) struct Pending<T> {
    queue: BTreeMap<(Instant, u64), T>,
    pushed: u64,
}

impl<T> Default for Pending<T> {
    fn default() -> Self {
        Self {
            queue: BTreeMap::new(),
            pushed: 0,
        }
    }
}

impl<T> Pending<T> {
    pub(crate) fn push(&mut self, at: Instant, item: T) {
        self.queue.insert((at, self.pushed), item);
        self.pushed += 1;
    }

    pub(crate) fn next_wake(&self) -> Option<Instant> {
        self.queue.first_key_value().map(|((at, _), _)| *at)
    }

    pub(crate) fn due(&mut self, now: Instant) -> Vec<(Instant, T)> {
        let later = self.queue.split_off(&(now, u64::MAX));
        let due = std::mem::replace(&mut self.queue, later);
        due.into_iter().map(|((at, _), item)| (at, item)).collect()
    }

    pub(crate) fn unreleased(self) -> impl Iterator<Item = (Instant, T)> {
        self.queue.into_iter().map(|((at, _), item)| (at, item))
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.queue.len()
    }
}

pub(crate) fn instant_at(at: Offset, now: Offset, instant: Instant) -> Instant {
    match at >= now {
        true => instant + at.since(now),
        false => instant.checked_sub(now.since(at)).unwrap_or(instant),
    }
}

pub(crate) struct Held<T> {
    pub due: Pending<(Option<Offset>, T)>,
    waiting: Pending<(Wait, T)>,
    fired: bool,
    released: BTreeMap<usize, Count>,
}

impl<T> Default for Held<T> {
    fn default() -> Self {
        Self {
            due: Pending::default(),
            waiting: Pending::default(),
            fired: false,
            released: BTreeMap::new(),
        }
    }
}

impl<T> Held<T> {
    pub(crate) fn wait(&mut self, board: &dyn Board, wait: Wait, item: T, now: Offset) {
        let instant = Instant::now();
        self.waiting
            .push(instant_at(wait.hold.cap, now, instant), (wait, item));
        self.fired |= matches!(board.known(wait.hold.until), Known::Fired(_));
    }

    pub(crate) fn until(&mut self, at: Offset, then: Duration, item: T, now: Offset) {
        let due = instant_at(at, now, Instant::now()) + then;
        self.due.push(due, (Some(at), item));
    }

    pub(crate) fn fired(&mut self) {
        self.fired = true;
    }

    pub(crate) fn settle(&mut self, board: &dyn Board, now: Offset) {
        let instant = Instant::now();
        let settling = match std::mem::take(&mut self.fired) {
            true => std::mem::take(&mut self.waiting).unreleased().collect(),
            false => self.waiting.due(instant),
        };
        for (cap, (wait, item)) in settling {
            let Some((at, release)) = wait.settle(board.known(wait.hold.until), now) else {
                self.waiting.push(cap, (wait, item));
                continue;
            };
            self.released
                .entry(wait.rule)
                .or_default()
                .released(release);
            let due = instant_at(at, now, instant) + wait.then;
            self.due.push(due, (Some(at), item));
        }
    }

    pub(crate) fn next_wake(&self) -> Option<Instant> {
        let caps = self.waiting.next_wake();
        caps.into_iter().chain(self.due.next_wake()).min()
    }

    pub(crate) fn released(&self, rules: usize) -> Vec<Count> {
        (0..rules)
            .map(|rule| self.released.get(&rule).copied().unwrap_or_default())
            .collect()
    }

    pub(crate) fn unreleased(
        self,
        end: Instant,
        at: impl Fn(Instant, &T) -> Instant,
    ) -> Unreleased {
        let waiting = self
            .waiting
            .unreleased()
            .map(|(cap, (_, item))| (cap, item));
        let due = waiting.chain(self.due.unreleased().map(|(at, (_, item))| (at, item)));
        Unreleased::of(due.map(|(when, item)| at(when, &item)), end)
    }

    #[cfg(test)]
    pub(crate) fn waiting(&self) -> usize {
        self.waiting.len()
    }
}

#[cfg(test)]
pub(crate) fn acted(counts: &[Count]) -> Vec<u64> {
    counts.iter().map(|count| count.acted).collect()
}

#[cfg(test)]
mod tests {
    use monad_pq_api::NodeId;
    use monad_pq_net::wire::{WireMessage, frames_of};

    use super::*;

    const VOTE: &str = "vote";

    fn ms(millis: i64) -> Offset {
        Offset::from_millis(millis)
    }

    fn view(origin: u64, dst: u64, kind: &'static str, now: Offset) -> View<'static, ()> {
        View {
            origin,
            incarnation: 0,
            dst,
            kind,
            message: &(),
            now,
            bytes: &[],
            framing: Framing::Whole,
            slot: None,
        }
    }

    fn rule(window: Range<u64>, matcher: Match, action: Action) -> Armed<()> {
        Armed::typed(&Rule {
            name: "test".to_owned(),
            window: Slot(window.start)..Slot(window.end),
            matcher,
            action,
        })
    }

    fn engine(rules: Vec<Armed<()>>) -> Engine<()> {
        Engine::new(rules.into())
    }

    #[test]
    fn a_typed_match_needs_sender_recipient_kind_and_window() {
        let delay = Action::Delay(Duration::from_millis(5));
        let mut engine = engine(vec![rule(
            2..4,
            Match::any().from([1]).to([2, 3]).kinds([VOTE]),
            delay,
        )]);
        let inside = Offset::deadline(2);
        let after = Fate::After(Duration::from_millis(5));
        assert_eq!(engine.decide(&view(1, 2, VOTE, inside)), after);
        assert_eq!(engine.decide(&view(1, 3, VOTE, inside)), after);
        for miss in [
            view(0, 2, VOTE, inside),
            view(1, 0, VOTE, inside),
            view(1, 2, "chunk", inside),
            view(1, 2, VOTE, Offset::deadline(4)),
            view(1, 2, VOTE, inside - Duration::from_nanos(1)),
        ] {
            assert_eq!(engine.decide(&miss), Fate::After(Duration::ZERO));
        }
        assert_eq!(acted(engine.counts()), [2]);
    }

    #[test]
    fn a_slot_matcher_matches_the_slot_a_message_is_about_not_its_send_time() {
        let about = |slots: Range<u64>| {
            let matcher = Match::any()
                .kinds([VOTE])
                .about(Slot(slots.start)..Slot(slots.end));
            rule(20..40, matcher, Action::Drop)
        };
        let mut engine = engine(vec![about(30..31), about(31..32)]);
        assert!(engine.reads_slot());
        let sent = Offset::deadline(26);
        let about_slot = |slot| View {
            slot,
            ..view(1, 2, VOTE, sent)
        };
        assert_eq!(engine.decide(&about_slot(Some(Slot(30)))), Fate::Drop);
        for kept in [Some(Slot(29)), Some(Slot(32)), None] {
            assert_eq!(
                engine.decide(&about_slot(kept)),
                Fate::After(Duration::ZERO)
            );
        }
        assert_eq!(acted(engine.counts()), [1, 0]);
        let unslotted = self::engine(vec![rule(20..40, Match::any(), Action::Drop)]);
        assert!(!unslotted.reads_slot());
    }

    #[test]
    fn matchers_about_disjoint_slots_do_not_overlap() {
        let votes = Match::any().kinds([VOTE]);
        let about = |slots: Range<u64>| votes.clone().about(Slot(slots.start)..Slot(slots.end));
        assert!(!about(30..31).overlaps(&about(31..32)));
        assert!(about(30..32).overlaps(&about(31..33)));
        assert!(about(30..31).overlaps(&votes));
        assert!(votes.overlaps(&about(30..31)));
    }

    #[test]
    fn any_drop_wins_and_only_the_delays_of_a_delivered_message_count() {
        let window = 0..100;
        let mut engine = engine(vec![
            rule(window.clone(), Match::any().to([3]), Action::Drop),
            rule(
                window.clone(),
                Match::any(),
                Action::Delay(Duration::from_millis(2)),
            ),
            rule(
                window.clone(),
                Match::any().from([1]),
                Action::Delay(Duration::from_millis(3)),
            ),
            rule(window, Match::any().kinds([VOTE]), Action::Drop),
        ]);
        let now = Offset::deadline(1);
        assert_eq!(
            engine.decide(&view(1, 2, "chunk", now)),
            Fate::After(Duration::from_millis(5))
        );
        assert_eq!(
            engine.decide(&view(0, 2, "chunk", now)),
            Fate::After(Duration::from_millis(2))
        );
        assert_eq!(engine.decide(&view(1, 3, VOTE, now)), Fate::Drop);
        assert_eq!(engine.decide(&view(1, 3, "chunk", now)), Fate::Drop);
        assert_eq!(acted(engine.counts()), [2, 2, 1, 1]);
    }

    #[test]
    fn an_opaque_rule_decides_its_own_action_inside_its_window() {
        let rules = vec![Armed::opaque(
            Some(ms(10)..ms(20)),
            Box::new(|view: &View<'_, ()>| {
                (view.dst == 2).then_some(Action::Delay(Duration::from_millis(view.origin)))
            }),
        )];
        let mut engine = engine(rules);
        assert_eq!(
            engine.decide(&view(7, 2, VOTE, ms(15))),
            Fate::After(Duration::from_millis(7))
        );
        assert_eq!(
            engine.decide(&view(7, 1, VOTE, ms(15))),
            Fate::After(Duration::ZERO)
        );
        assert_eq!(
            engine.decide(&view(7, 2, VOTE, ms(20))),
            Fate::After(Duration::ZERO)
        );
        assert_eq!(acted(engine.counts()), [1]);
    }

    #[test]
    fn pending_releases_in_time_order_and_fifo_within_a_time() {
        let base = Instant::now();
        let at = |millis| base + Duration::from_millis(millis);
        let mut pending = Pending::default();
        assert_eq!(pending.next_wake(), None);
        pending.push(at(20), "c");
        pending.push(at(10), "a");
        pending.push(at(10), "b");
        pending.push(at(30), "d");
        assert_eq!(pending.next_wake(), Some(at(10)));
        assert!(pending.due(at(9)).is_empty());
        assert_eq!(
            pending.due(at(20)),
            [(at(10), "a"), (at(10), "b"), (at(20), "c")]
        );
        assert_eq!(pending.next_wake(), Some(at(30)));
        pending.push(at(25), "e");
        assert_eq!(pending.due(at(26)), [(at(25), "e")]);
        let rest: Vec<(Instant, &str)> = pending.unreleased().collect();
        assert_eq!(rest, [(at(30), "d")]);
    }

    fn fragment(msg_id: u64, index: u16, count: u16) -> Framing {
        Framing::Fragment(FragmentHeader {
            msg_id,
            index,
            count,
        })
    }

    fn fates(engine: &mut Engine<()>, views: &[View<'_, ()>]) -> Vec<Fate> {
        views.iter().map(|view| engine.decide(view)).collect()
    }

    #[test]
    fn a_loss_draws_per_transmission_from_the_seed_and_a_resend_draws_again() {
        let lossy = || {
            let loss = Action::Loss {
                per_million: 500_000,
            };
            let rules = vec![rule(0..10, Match::any(), loss)];
            Engine::watching(
                rules.into(),
                Arc::new(Boots::default()),
                7,
                TIMER_RESOLUTION,
            )
        };
        let now = Offset::deadline(1);
        let resends: Vec<View<'_, ()>> = (0..64)
            .map(|_| View {
                bytes: b"same",
                ..view(1, 2, VOTE, now)
            })
            .collect();
        let first = fates(&mut lossy(), &resends);
        assert_eq!(fates(&mut lossy(), &resends), first);
        assert!(first.contains(&Fate::Drop));
        assert!(first.contains(&Fate::After(Duration::ZERO)));
        let mut engine = lossy();
        for msg_id in 0..32 {
            let pieces: Vec<View<'_, ()>> = (0..3)
                .map(|index| View {
                    framing: fragment(msg_id, index, 3),
                    ..view(1, 2, VOTE, now)
                })
                .collect();
            let fates = fates(&mut engine, &pieces);
            assert!(fates.iter().all(|fate| *fate == fates[0]), "{fates:?}");
        }
    }

    #[test]
    fn transmissions_unseen_for_the_horizon_are_forgotten() {
        let loss = Action::Loss { per_million: 1 };
        let mut engine = engine(vec![rule(0..1_000, Match::any(), loss)]);
        for dst in 0..8 {
            engine.decide(&view(1, dst, VOTE, Offset::deadline(1)));
        }
        assert_eq!(engine.sent.len(), 8);
        let later = Offset::deadline(1) + SENT_HORIZON;
        engine.decide(&view(1, 0, VOTE, later));
        assert_eq!(engine.sent.len(), 1);
    }

    #[test]
    fn a_jitter_adds_a_seeded_draw_up_to_its_max_and_a_zero_draw_delays_nothing() {
        let (delay, max) = (Duration::from_millis(5), Duration::from_millis(3));
        let jitter = rule(0..10, Match::any(), Action::Jitter { delay, max });
        let mut wide = engine(vec![jitter]);
        let mut drawn = BTreeSet::new();
        for dst in 0..32 {
            let Fate::After(by) = wide.decide(&view(1, dst, VOTE, Offset::deadline(1))) else {
                panic!("a jitter delays");
            };
            assert!((delay..=delay + max).contains(&by), "{by:?}");
            drawn.insert(by);
        }
        assert!(drawn.len() > 1);
        let max = Duration::from_micros(1);
        let jitter = Action::Jitter {
            delay: Duration::ZERO,
            max,
        };
        let mut tiny = engine(vec![rule(0..10, Match::any(), jitter)]);
        let draws = (0..32).map(|dst| tiny.decide(&view(1, dst, VOTE, Offset::deadline(1))));
        let delayed = draws.filter(|fate| *fate == Fate::After(max)).count() as u64;
        assert!(delayed < 32);
        assert_eq!(acted(tiny.counts()), [delayed]);
    }

    fn overtakes(engine: &Engine<()>) -> Vec<u64> {
        engine
            .counts()
            .iter()
            .map(|count| count.overtakes)
            .collect()
    }

    #[test]
    fn a_jitter_counts_an_overtake_only_past_the_gate_and_its_max_must_reach_it() {
        let gate = Duration::from_millis(1);
        let jittered = |max| {
            let jitter = Action::Jitter {
                delay: Duration::from_millis(5),
                max,
            };
            let rules = vec![rule(0..10, Match::any(), jitter)];
            let mut engine = Engine::watching(rules.into(), Arc::new(Boots::default()), 3, gate);
            for _ in 0..64 {
                engine.decide(&view(1, 2, VOTE, Offset::deadline(1)));
            }
            overtakes(&engine)[0]
        };
        assert_eq!(jittered(gate - Duration::from_micros(1)), 0);
        assert!(jittered(Duration::from_millis(100)) > 0);
    }

    static PAD: [u8; 64] = [0; 64];

    fn delayed_by_length(also: Vec<(Match, Action)>, board: Arc<dyn Board>) -> Engine<()> {
        let by_length: Decide<()> = Box::new(|view| {
            Some(Action::Jitter {
                delay: Duration::from_millis(view.bytes.len() as u64),
                max: Duration::ZERO,
            })
        });
        let mut rules = vec![Armed::opaque(None, by_length)];
        rules.extend(also.into_iter().map(|(matcher, action)| {
            Armed::opaque(
                None,
                Box::new(move |view| matcher.matches(view).then_some(action)),
            )
        }));
        Engine::watching(rules.into(), board, 0, Duration::from_millis(5))
    }

    fn sent(at: i64, dst: u64, kind: &'static str, delay: usize) -> View<'static, ()> {
        View {
            bytes: &PAD[..delay],
            ..view(1, dst, kind, ms(at))
        }
    }

    #[test]
    fn an_overtake_is_a_later_message_planned_to_release_the_gate_before_an_earlier_one() {
        let mut engine = delayed_by_length(Vec::new(), Arc::new(Boots::default()));
        for (at, dst, delay) in [(0, 2, 20), (1, 2, 15), (2, 2, 13), (3, 2, 30), (4, 3, 1)] {
            engine.decide(&sent(at, dst, VOTE, delay));
        }
        assert_eq!(overtakes(&engine), [1]);
    }

    #[test]
    fn dropped_and_waiting_messages_neither_overtake_nor_are_overtaken() {
        let mut engine = delayed_by_length(
            vec![
                (Match::any().kinds(["drop"]), Action::Drop),
                (Match::any().kinds(["hold"]), hold(50, 400)),
            ],
            Arc::new(LiveBoard::default()),
        );
        assert_eq!(engine.decide(&sent(0, 2, "drop", 50)), Fate::Drop);
        assert!(matches!(
            engine.decide(&sent(1, 2, "hold", 40)),
            Fate::Wait(_)
        ));
        engine.decide(&sent(2, 2, VOTE, 10));
        assert_eq!(overtakes(&engine), [0, 0, 0]);
        engine.decide(&sent(3, 2, "hold", 0));
        engine.decide(&sent(4, 2, VOTE, 1));
        assert_eq!(overtakes(&engine), [1, 0, 0]);
    }

    #[test]
    fn the_fragments_of_one_message_overtake_once() {
        let mut engine = delayed_by_length(Vec::new(), Arc::new(Boots::default()));
        engine.decide(&sent(0, 2, VOTE, 20));
        for index in 0..3 {
            engine.decide(&View {
                framing: fragment(7, index, 3),
                ..sent(1, 2, VOTE, 2)
            });
        }
        assert_eq!(overtakes(&engine), [1]);
    }

    #[test]
    fn a_duplicate_draws_per_transmission_and_every_fragment_shares_it() {
        let duplicating = || {
            let duplicate = Action::Duplicate {
                per_million: 500_000,
            };
            let rules = vec![rule(0..10, Match::any(), duplicate)];
            Engine::watching(
                rules.into(),
                Arc::new(Boots::default()),
                7,
                TIMER_RESOLUTION,
            )
        };
        let now = Offset::deadline(1);
        let resends: Vec<View<'_, ()>> = (0..64)
            .map(|_| View {
                bytes: b"same",
                ..view(1, 2, VOTE, now)
            })
            .collect();
        let mut engine = duplicating();
        let first: Vec<bool> = resends
            .iter()
            .map(|view| engine.decision(view).copy)
            .collect();
        let mut again = duplicating();
        let second: Vec<bool> = resends
            .iter()
            .map(|view| again.decision(view).copy)
            .collect();
        assert_eq!(first, second);
        assert!(first.contains(&true) && first.contains(&false));
        let copied = first.iter().filter(|copied| **copied).count() as u64;
        assert_eq!(acted(engine.counts()), [copied]);
        for msg_id in 0..32 {
            let copies: Vec<bool> = (0..3)
                .map(|index| {
                    let view = View {
                        framing: fragment(msg_id, index, 3),
                        ..view(1, 2, VOTE, now)
                    };
                    engine.decision(&view).copy
                })
                .collect();
            assert!(copies.iter().all(|copy| *copy == copies[0]), "{copies:?}");
        }
    }

    #[test]
    fn a_drop_beats_a_duplicate_and_a_copy_shares_the_hold_and_delays() {
        let always = Action::Duplicate {
            per_million: 1_000_000,
        };
        let mut engine = held(
            booted_at(100),
            vec![
                (Match::any(), always),
                (Match::any(), hold(50, 400)),
                (Match::any(), Action::Delay(Duration::from_millis(5))),
                (Match::any().to([3]), Action::Drop),
            ],
        );
        let held = Decision {
            fate: Fate::Until(ms(150), Duration::from_millis(5)),
            copy: true,
        };
        assert_eq!(engine.decision(&view(1, 2, VOTE, ms(20))), held);
        let dropped = Decision {
            fate: Fate::Drop,
            copy: false,
        };
        assert_eq!(engine.decision(&view(1, 3, VOTE, ms(20))), dropped);
        assert_eq!(acted(engine.counts()), [1, 1, 1, 1]);
    }

    #[test]
    fn frame_matchers_need_a_frame_and_judge_its_header_or_length() {
        let now = Offset::deadline(1);
        let mut engine = engine(vec![
            rule(
                0..10,
                Match::any().frame(FrameMatch::LastFragment { every: 2 }),
                Action::Drop,
            ),
            rule(
                0..10,
                Match::any().frame(FrameMatch::LongerThan(3)),
                Action::Delay(Duration::from_millis(1)),
            ),
        ]);
        let framed = |framing, bytes| View {
            framing,
            bytes,
            ..view(1, 2, VOTE, now)
        };
        assert_eq!(engine.decide(&framed(fragment(8, 2, 3), b"ab")), Fate::Drop);
        for kept in [
            framed(fragment(8, 1, 3), b"ab"),
            framed(fragment(9, 2, 3), b"ab"),
            framed(fragment(8, u16::MAX, 0), b"ab"),
            framed(Framing::Whole, b"abcd"),
            framed(Framing::Frame, b"abc"),
        ] {
            assert_eq!(engine.decide(&kept), Fate::After(Duration::ZERO));
        }
        assert_eq!(
            engine.decide(&framed(Framing::Frame, b"abcd")),
            Fate::After(Duration::from_millis(1))
        );
        assert_eq!(acted(engine.counts()), [1, 1]);
    }

    #[test]
    fn a_fragment_header_is_read_from_the_frame() {
        let message = WireMessage::SignedHeader(vec![7; 4_000].into());
        let frames = frames_of(NodeId::dummy(3), 42, &message).expect("it frames");
        let Framing::Fragment(header) = framing(frames.last().expect("fragments")) else {
            panic!("a fragment");
        };
        assert_eq!((header.msg_id, header.index + 1), (42, header.count));
        let small = frames_of(NodeId::dummy(3), 43, &WireMessage::Pull(vec![1; 10].into()));
        assert_eq!(framing(&small.expect("it frames")[0]), Framing::Frame);
    }

    const BOOTED: Trigger = Trigger::Booted {
        node: 2,
        incarnation: 1,
    };

    fn hold(after: i64, cap: i64) -> Action {
        Action::Hold(Hold {
            until: BOOTED,
            after: Duration::from_millis(after as u64),
            cap: ms(cap),
        })
    }

    fn held(board: Arc<dyn Board>, rules: Vec<(Match, Action)>) -> Engine<()> {
        let armed = rules
            .into_iter()
            .map(|(matcher, action)| {
                Armed::opaque(
                    None,
                    Box::new(move |view| matcher.matches(view).then_some(action)),
                )
            })
            .collect::<Vec<_>>();
        Engine::watching(armed.into(), board, 0, TIMER_RESOLUTION)
    }

    fn booted_at(at: i64) -> Arc<dyn Board> {
        Arc::new(Boots(BTreeMap::from([(BOOTED, ms(at))])))
    }

    #[test]
    fn a_known_trigger_releases_at_its_event_plus_after_then_adds_the_delays() {
        let mut engine = held(
            booted_at(100),
            vec![
                (Match::any(), hold(50, 400)),
                (
                    Match::any().from([1]),
                    Action::Delay(Duration::from_millis(5)),
                ),
                (Match::any(), hold(500, 900)),
            ],
        );
        assert_eq!(
            engine.decide(&view(1, 2, VOTE, ms(20))),
            Fate::Until(ms(150), Duration::from_millis(5))
        );
        assert_eq!(
            engine.decide(&view(0, 2, VOTE, ms(140))),
            Fate::Until(ms(150), Duration::ZERO)
        );
        assert_eq!(
            engine.decide(&view(0, 2, VOTE, ms(150))),
            Fate::After(Duration::ZERO)
        );
        let counts = engine.counts();
        assert_eq!(
            counts[0],
            Count {
                acted: 2,
                by_trigger: 1,
                by_after: 1,
                by_cap: 0,
                overtakes: 0,
            }
        );
        assert_eq!(counts[2], Count::default());
    }

    #[test]
    fn a_trigger_that_fires_after_the_cap_or_never_releases_at_the_cap() {
        for board in [booted_at(500), Arc::new(Boots::default()) as Arc<dyn Board>] {
            let mut engine = held(board, vec![(Match::any(), hold(50, 300))]);
            assert_eq!(
                engine.decide(&view(1, 2, VOTE, ms(100))),
                Fate::Until(ms(300), Duration::ZERO)
            );
            assert_eq!(
                engine.decide(&view(1, 2, VOTE, ms(300))),
                Fate::After(Duration::ZERO)
            );
            let by_cap = Count {
                acted: 1,
                by_cap: 1,
                ..Count::default()
            };
            assert_eq!(engine.counts(), [by_cap]);
        }
    }

    #[test]
    fn a_drop_wins_over_a_hold() {
        let mut engine = held(
            booted_at(100),
            vec![(Match::any(), hold(50, 400)), (Match::any(), Action::Drop)],
        );
        assert_eq!(engine.decide(&view(1, 2, VOTE, ms(20))), Fate::Drop);
        assert_eq!(acted(engine.counts()), [0, 1]);
    }

    #[test]
    fn an_unfired_live_trigger_waits_and_settles_on_its_first_fire_or_cap() {
        let board = Arc::new(LiveBoard::default());
        let mut engine = held(
            Arc::clone(&board) as Arc<dyn Board>,
            vec![
                (Match::any(), hold(50, 400)),
                (Match::any(), Action::Delay(Duration::from_millis(5))),
            ],
        );
        let Fate::Wait(wait) = engine.decide(&view(1, 2, VOTE, ms(20))) else {
            panic!("an unfired trigger waits");
        };
        assert_eq!(wait.then, Duration::from_millis(5));
        assert_eq!(wait.settle(board.known(BOOTED), ms(399)), None);
        assert_eq!(
            wait.settle(board.known(BOOTED), ms(400)),
            Some((ms(400), Release::ByCap))
        );
        let late = Wait {
            matched: ms(120),
            ..wait
        };
        board.fire(BOOTED, ms(100), ms(180));
        board.fire(BOOTED, ms(200), ms(200));
        assert_eq!(
            late.settle(board.known(BOOTED), ms(180)),
            Some((ms(180), Release::ByAfter))
        );
        assert_eq!(
            wait.settle(board.known(BOOTED), ms(180)),
            Some((ms(180), Release::ByTrigger))
        );
        assert_eq!(
            engine.decide(&view(1, 2, VOTE, ms(400))),
            Fate::After(Duration::from_millis(5))
        );
        assert_eq!(acted(engine.counts()), [1, 2]);
    }

    #[test]
    fn a_trigger_seen_too_late_for_its_release_to_beat_the_cap_releases_at_the_cap() {
        let board = Arc::new(LiveBoard::default());
        let mut engine = held(
            Arc::clone(&board) as Arc<dyn Board>,
            vec![(Match::any(), hold(50, 400))],
        );
        let Fate::Wait(wait) = engine.decide(&view(1, 2, VOTE, ms(20))) else {
            panic!("an unfired trigger waits");
        };
        board.fire(BOOTED, ms(380), ms(390));
        assert_eq!(
            wait.settle(board.known(BOOTED), ms(390)),
            Some((ms(400), Release::ByCap))
        );
    }

    #[test]
    fn a_match_from_the_rebooted_incarnation_itself_releases_after_not_by_the_trigger() {
        let mut engine = held(booted_at(100), vec![(Match::any(), hold(50, 400))]);
        for incarnation in [1, 2, 0] {
            let view = View {
                incarnation,
                ..view(2, 1, VOTE, ms(20))
            };
            engine.decide(&view);
        }
        let count = Count {
            acted: 3,
            by_trigger: 1,
            by_after: 2,
            by_cap: 0,
            overtakes: 0,
        };
        assert_eq!(engine.counts(), [count]);
    }

    #[test]
    fn matches_only_after_the_trigger_fired_release_nothing_by_it() {
        let mut engine = held(booted_at(100), vec![(Match::any(), hold(50, 400))]);
        for at in [100, 120, 140] {
            assert_eq!(
                engine.decide(&view(1, 2, VOTE, ms(at))),
                Fate::Until(ms(150), Duration::ZERO)
            );
        }
        let after = Count {
            acted: 3,
            by_after: 3,
            ..Count::default()
        };
        assert_eq!(engine.counts(), [after]);
    }
}
