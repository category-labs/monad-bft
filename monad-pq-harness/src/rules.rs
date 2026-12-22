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
    ops::Range,
    sync::Arc,
    time::Duration,
};

use monad_pq_api::Slot;

use crate::{offset::Offset, scenario::WireOp};

pub(crate) const TIMER_RESOLUTION: Duration = Duration::from_millis(1);

pub(crate) struct View<'a, M> {
    pub origin: u64,
    pub dst: u64,
    pub kind: &'static str,
    pub message: &'a M,
    pub now: Offset,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Drop,
    Delay(Duration),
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

    fn matches<M>(&self, view: &View<'_, M>) -> bool {
        let within =
            |set: &Option<BTreeSet<u64>>, node| set.as_ref().is_none_or(|set| set.contains(&node));
        within(&self.from, view.origin)
            && within(&self.to, view.dst)
            && self
                .kinds
                .as_ref()
                .is_none_or(|kinds| kinds.contains(view.kind))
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
}

impl<M> Armed<M> {
    pub(crate) fn typed(rule: &Rule) -> Self {
        let Range { start, end } = &rule.window;
        let (matcher, action) = (rule.matcher.clone(), rule.action);
        Self {
            window: Some(Offset::deadline(start.0)..Offset::deadline(end.0)),
            decide: Box::new(move |view| matcher.matches(view).then_some(action)),
        }
    }

    pub(crate) fn opaque(window: Option<Range<Offset>>, decide: Decide<M>) -> Self {
        Self { window, decide }
    }

    fn act(&self, view: &View<'_, M>) -> Option<Action> {
        let within = self
            .window
            .as_ref()
            .is_none_or(|window| window.contains(&view.now));
        within.then(|| (self.decide)(view)).flatten()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    Drop,
    After(Duration),
}

pub(crate) struct Engine<M> {
    rules: Arc<[Armed<M>]>,
    counts: Vec<u64>,
}

impl<M> Engine<M> {
    pub(crate) fn new(rules: Arc<[Armed<M>]>) -> Self {
        let counts = vec![0; rules.len()];
        Self { rules, counts }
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
        let dropped = acted.iter().any(|(_, action)| *action == Action::Drop);
        let mut delay = Duration::ZERO;
        for (index, action) in acted {
            match action {
                Action::Drop => self.counts[index] += 1,
                Action::Delay(by) if !dropped => {
                    self.counts[index] += 1;
                    delay += by;
                }
                Action::Delay(_) => {}
            }
        }
        match dropped {
            true => Fate::Drop,
            false => Fate::After(delay),
        }
    }

    pub(crate) fn counts(&self) -> &[u64] {
        &self.counts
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

pub(crate) fn summed(spans: Vec<Range<usize>>, per_node: &[Vec<u64>]) -> Vec<u64> {
    spans
        .into_iter()
        .map(|span| {
            let counts = per_node.iter().flat_map(|counts| &counts[span.clone()]);
            counts.sum()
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
        assert_eq!(engine.counts(), [2]);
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
        assert_eq!(engine.counts(), [2, 2, 1, 1]);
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
        assert_eq!(engine.counts(), [1]);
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
}
