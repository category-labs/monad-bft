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
    collections::{BTreeMap, BTreeSet},
    ops::{Add, Range},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use monad_pq_api::Slot;

use crate::{host::Unreleased, lock, offset::Offset, scenario::WireOp};

pub(crate) const TIMER_RESOLUTION: Duration = Duration::from_millis(1);

pub(crate) struct View<'a, M> {
    pub origin: u64,
    pub incarnation: Option<u32>,
    pub dst: u64,
    pub kind: &'static str,
    pub message: &'a M,
    pub now: Offset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Drop,
    Delay(Duration),
    Hold(Hold),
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

    pub(crate) fn overlaps(&self, other: &Self) -> bool {
        fn meet<T: Ord>(one: &Option<BTreeSet<T>>, other: &Option<BTreeSet<T>>) -> bool {
            match (one, other) {
                (Some(one), Some(other)) => !one.is_disjoint(other),
                _ => true,
            }
        }
        meet(&self.from, &other.from)
            && meet(&self.to, &other.to)
            && meet(&self.kinds, &other.kinds)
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
    Wait(Wait),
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
        }
    }
}

pub(crate) struct Engine<M> {
    rules: Arc<[Armed<M>]>,
    board: Arc<dyn Board>,
    counts: Vec<Count>,
}

impl<M> Engine<M> {
    pub(crate) fn new(rules: Arc<[Armed<M>]>) -> Self {
        Self::watching(rules, Arc::new(Boots::default()))
    }

    pub(crate) fn watching(rules: Arc<[Armed<M>]>, board: Arc<dyn Board>) -> Self {
        let counts = vec![Count::default(); rules.len()];
        Self {
            rules,
            board,
            counts,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub(crate) fn decide(&mut self, view: &View<'_, M>) -> Fate {
        let acted: Vec<(usize, Action)> = self
            .rules
            .iter()
            .enumerate()
            .filter_map(|(index, rule)| Some((index, rule.act(view)?)))
            .collect();
        if acted.iter().any(|(_, action)| *action == Action::Drop) {
            for (index, action) in &acted {
                if *action == Action::Drop {
                    self.counts[*index].acted += 1;
                }
            }
            return Fate::Drop;
        }
        let mut delay = Duration::ZERO;
        for (index, action) in &acted {
            if let Action::Delay(by) = action {
                self.counts[*index].acted += 1;
                delay += *by;
            }
        }
        let held = acted.iter().find_map(|(index, action)| match action {
            Action::Hold(hold) => Some((*index, *hold)),
            Action::Drop | Action::Delay(_) => None,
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
            reborn: view.origin == node && view.incarnation.is_some_and(|own| own >= incarnation),
        };
        match wait.settle(self.board.known(hold.until), now) {
            Some((at, _)) if at <= now => Fate::After(delay),
            Some((at, release)) => {
                let count = &mut self.counts[wait.rule];
                count.acted += 1;
                count.released(release);
                Fate::After(at.since(now) + delay)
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

pub(crate) struct Pending<A, T> {
    queue: BTreeMap<(A, u64), T>,
    pushed: u64,
}

impl<A, T> Default for Pending<A, T> {
    fn default() -> Self {
        Self {
            queue: BTreeMap::new(),
            pushed: 0,
        }
    }
}

impl<A: Copy + Ord, T> Pending<A, T> {
    pub(crate) fn push(&mut self, at: A, item: T) {
        self.queue.insert((at, self.pushed), item);
        self.pushed += 1;
    }

    pub(crate) fn next_wake(&self) -> Option<A> {
        self.queue.first_key_value().map(|((at, _), _)| *at)
    }

    pub(crate) fn due(&mut self, now: A) -> Vec<(A, T)> {
        let later = self.queue.split_off(&(now, u64::MAX));
        let due = std::mem::replace(&mut self.queue, later);
        due.into_iter().map(|((at, _), item)| (at, item)).collect()
    }

    pub(crate) fn unreleased(self) -> impl Iterator<Item = (A, T)> {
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
    pub due: Pending<Instant, T>,
    waiting: Pending<Instant, (Wait, T)>,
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
            self.due
                .push(instant_at(at, now, instant) + wait.then, item);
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
        let due = waiting.chain(self.due.unreleased());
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
    use super::*;

    const VOTE: &str = "vote";

    fn ms(millis: i64) -> Offset {
        Offset::from_millis(millis)
    }

    fn view(origin: u64, dst: u64, kind: &'static str, now: Offset) -> View<'static, ()> {
        View {
            origin,
            incarnation: None,
            dst,
            kind,
            message: &(),
            now,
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
        let mut pending = Pending::default();
        assert_eq!(pending.next_wake(), None);
        pending.push(ms(20), "c");
        pending.push(ms(10), "a");
        pending.push(ms(10), "b");
        pending.push(ms(30), "d");
        assert_eq!(pending.next_wake(), Some(ms(10)));
        assert!(pending.due(ms(9)).is_empty());
        assert_eq!(
            pending.due(ms(20)),
            [(ms(10), "a"), (ms(10), "b"), (ms(20), "c")]
        );
        assert_eq!(pending.next_wake(), Some(ms(30)));
        pending.push(ms(25), "e");
        assert_eq!(pending.due(ms(26)), [(ms(25), "e")]);
        let rest: Vec<(Offset, &str)> = pending.unreleased().collect();
        assert_eq!(rest, [(ms(30), "d")]);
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
        Engine::watching(armed.into(), board)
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
            Fate::After(Duration::from_millis(135))
        );
        assert_eq!(
            engine.decide(&view(0, 2, VOTE, ms(140))),
            Fate::After(Duration::from_millis(10))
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
                by_cap: 0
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
                Fate::After(Duration::from_millis(200))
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
        for incarnation in [Some(1), Some(2), Some(0), None] {
            let view = View {
                incarnation,
                ..view(2, 1, VOTE, ms(20))
            };
            engine.decide(&view);
        }
        let count = Count {
            acted: 4,
            by_trigger: 2,
            by_after: 2,
            by_cap: 0,
        };
        assert_eq!(engine.counts(), [count]);
    }

    #[test]
    fn matches_only_after_the_trigger_fired_release_nothing_by_it() {
        let mut engine = held(booted_at(100), vec![(Match::any(), hold(50, 400))]);
        for at in [100, 120, 140] {
            assert!(matches!(
                engine.decide(&view(1, 2, VOTE, ms(at))),
                Fate::After(by) if by > Duration::ZERO
            ));
        }
        let after = Count {
            acted: 3,
            by_after: 3,
            ..Count::default()
        };
        assert_eq!(engine.counts(), [after]);
    }
}
