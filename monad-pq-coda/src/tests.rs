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

//! The rules on one instance, and whole networks in a seeded simulation.

use monad_pq_api::{Timestamp, TimestampDelta};
use monad_pq_test_util::keeps_own_view;

use super::{
    coda::CodaConfig,
    message::{CodaMessage, CodaPersist, Step, View},
    quorum::tests::{index, quorums},
};

const DELTA_MS: u64 = 100;

fn ms(millis: u64) -> Timestamp {
    Timestamp::from_millis(millis)
}

fn config(stakes: &[u64], me: usize) -> CodaConfig {
    CodaConfig {
        quorums: quorums(stakes),
        me: index(me),
        delta: TimestampDelta::from_millis(DELTA_MS),
    }
}

fn message<V>(step: Step, view: View, value: V) -> CodaMessage<V> {
    CodaMessage { step, view, value }
}

fn keeps<V>(record: &CodaPersist<V>, view: View) -> bool {
    let recorded = record.sent.iter().map(CodaMessage::source_view);
    keeps_own_view(record.view, recorded, view)
}

mod rules {
    use super::*;
    use crate::{
        coda::{Coda, CodaOutput},
        message::{
            Choice, CountedVote, DUMMY_VIEW,
            Step::{Candidate, Proposal, Safe, Vote1, Vote2},
        },
        rule::{Exact, InRange, Rule},
    };

    const A: Choice<u64> = Choice::Value(1);
    const B: Choice<u64> = Choice::Value(2);
    const C: Choice<u64> = Choice::Value(3);
    const EMPTY: Choice<u64> = Choice::Empty;

    type Sent<V> = Vec<CodaMessage<V>>;

    // One instance and its clock. The leader of view v is validator v - 1.
    struct Probe<R: Rule> {
        coda: Coda<R>,
        now: Timestamp,
    }

    impl<R: Rule> Probe<R> {
        fn with_stakes(stakes: &[u64], me: usize) -> Self {
            Self {
                coda: Coda::new(config(stakes, me)),
                now: ms(0),
            }
        }

        // PersistChanged is first, and there exactly if the record changed
        fn call(&mut self, call: impl FnOnce(&mut Coda<R>, Timestamp)) -> Sent<R::Value> {
            let before = self.coda.persistent().clone();
            call(&mut self.coda, self.now);
            let outputs: Vec<_> = std::iter::from_fn(|| self.coda.poll()).collect();
            let record = self.coda.persistent().clone();
            let changed = before != record;
            assert_eq!(outputs.is_empty(), !changed);

            let mut sent = Vec::new();
            let mut decided = Vec::new();
            for (position, output) in outputs.into_iter().enumerate() {
                match output {
                    CodaOutput::PersistChanged => assert_eq!(position, 0),
                    CodaOutput::Broadcast(message) => sent.push(message),
                    CodaOutput::Decide(value) => decided.push(value),
                }
                assert!(changed);
            }
            // the record holds what was sent, up to what was discarded
            let kept = before.sent.iter().chain(&sent);
            let kept = kept.filter(|message| keeps(&record, message.source_view()));
            assert_eq!(kept.collect::<Vec<_>>(), Vec::from_iter(&record.sent));
            let newly_decided = record.decided.filter(|_| before.decided.is_none());
            assert_eq!(decided, Vec::from_iter(newly_decided));
            self.coda.assert_nothing_left(self.now);
            sent
        }

        fn start(&mut self, input: R::Input) -> Sent<R::Value> {
            self.call(|coda, now| coda.start(now, input))
        }

        fn hear(
            &mut self,
            senders: impl IntoIterator<Item = usize>,
            step: Step,
            view: View,
            value: R::Value,
        ) -> Sent<R::Value> {
            let mut sent = Vec::new();
            for sender in senders {
                let message = message(step, view, value.clone());
                sent.extend(
                    self.call(|coda, now| coda.handle_message(now, index(sender), message)),
                );
            }
            sent
        }

        fn fire(&mut self, at: u64) -> Sent<R::Value> {
            self.now = ms(at);
            self.call(|coda, now| coda.handle_due(now))
        }

        fn view(&self) -> View {
            self.coda.persistent().view
        }

        // what the recovered instance puts out: everything again
        fn restart(&mut self) {
            let record = self.coda.persistent().clone();
            let config = self.coda.config().clone();
            self.coda = Coda::recover(config, record.clone(), self.now);
            let outputs: Vec<_> = std::iter::from_fn(|| self.coda.poll()).collect();
            let sent = record.sent.iter().cloned().map(CodaOutput::Broadcast);
            let decided = record.decided.clone().map(CodaOutput::Decide);
            assert_eq!(outputs, Vec::from_iter(sent.chain(decided)));
            assert_eq!(self.coda.persistent(), &record);
            self.coda.assert_nothing_left(self.now);
        }
    }

    fn exact(n: usize, me: usize) -> Probe<Exact<u64>> {
        Probe::with_stakes(&vec![1; n], me)
    }

    // validator 3 of 4, in the view at time 0, without a word of its leader
    fn in_view(view: View) -> Probe<Exact<u64>> {
        let mut probe = exact(4, 3);
        let leader = (view as usize - 1) % 4;
        let others = (0..3).filter(|sender| *sender != leader).take(2);
        assert_eq!(probe.hear(others, Safe, view, A), [message(Safe, view, A)]);
        assert_eq!(probe.view(), view);
        probe
    }

    // L15-17
    #[test]
    fn the_input_is_voted_for_once() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.coda.next_due(), None);
        probe.now = ms(30);
        assert_eq!(probe.start(1), [message(Vote1, DUMMY_VIEW, A)]);
        assert_eq!(probe.coda.next_due(), Some(ms(230)));
        probe.now = ms(40);
        assert_eq!(probe.start(2), []);
        probe.restart();
        assert_eq!(probe.start(2), []);
        assert_eq!(probe.coda.next_due(), Some(ms(230)));
    }

    #[test]
    fn a_node_takes_part_before_its_start() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0], Vote1, 0, A), []);
        assert_eq!(probe.hear([1], Vote1, 0, A), [message(Candidate, 1, A)]);
        assert_eq!(probe.hear([2], Vote1, 0, A), [message(Vote2, 0, A)]);
        // the dummy timer does not run
        assert_eq!(probe.hear([0, 1, 2], Candidate, 1, A), []);
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.fire(1000), []);
        assert_eq!(probe.start(2), [message(Vote1, 0, B)]);
        assert_eq!(probe.coda.next_due(), Some(ms(1200)));
        assert_eq!(probe.fire(1200), [message(Safe, 1, A)]);
    }

    #[test]
    fn a_start_after_the_dummy_view_sends_nothing() {
        let mut probe = in_view(1);
        let due = probe.coda.next_due();
        assert!(!probe.coda.persistent().started);
        probe.now = ms(50);
        assert_eq!(probe.start(2), []);
        assert!(probe.coda.persistent().started);
        assert_eq!(probe.coda.next_due(), due);
        probe.restart();
        assert_eq!(probe.start(2), []);
    }

    // L18-23
    #[test]
    fn a_view_takes_2f_plus_1_matching_safe() {
        let mut probe = exact(7, 6);
        assert_eq!(probe.hear([0, 1], Safe, 3, A), []);
        assert_eq!(probe.hear([2, 3], Safe, 3, B), []);
        // the relay; the own SAFE counts
        assert_eq!(probe.hear([2], Safe, 3, A), [message(Safe, 3, A)]);
        assert_eq!(probe.view(), DUMMY_VIEW);
        probe.now = ms(70);
        assert_eq!(probe.hear([3], Safe, 3, A), []);
        assert_eq!(probe.view(), 3);
        // validator 2 leads it and was heard
        assert_eq!(probe.coda.next_due(), Some(ms(570)));
        let record = probe.coda.persistent();
        assert_eq!(record.entry_value, Some(A));
    }

    #[test]
    fn a_node_skips_to_the_newest_view_and_never_goes_back() {
        let mut probe = exact(4, 3);
        probe.start(1);
        assert_eq!(probe.hear([1, 2], Safe, 9, A), [message(Safe, 9, A)]);
        assert_eq!(probe.view(), 9);
        // view 8 is led by this node
        assert_eq!(probe.hear(0..3, Safe, 8, A), []);
        assert_eq!(probe.view(), 9);
        assert_eq!(probe.coda.num_views(), 1);
    }

    #[test]
    fn the_leader_proposes_and_votes_at_the_entry() {
        let mut probe = exact(4, 0);
        assert_eq!(probe.hear([1], Safe, 1, A), []);
        let expected = [Safe, Proposal, Vote1].map(|step| message(step, 1, A));
        assert_eq!(probe.hear([2], Safe, 1, A), expected);
        assert_eq!(probe.coda.next_due(), Some(ms(500)));
        // a second safe value is not proposed
        assert_eq!(probe.hear([1, 2, 3], Safe, 1, B), [message(Safe, 1, B)]);
    }

    #[test]
    fn an_entry_discards_every_lower_view() {
        let mut probe = exact(4, 3);
        probe.start(1);
        probe.hear([0, 1], Vote1, 0, A);
        probe.hear([0], Vote2, 0, A);
        probe.hear([1, 2], Safe, 1, B);
        probe.hear([1], Vote2, 1, B);
        probe.now = ms(10);
        // without validator 1, which leads view 2
        probe.hear([0, 2], Safe, 2, A);
        assert_eq!(probe.view(), 2);
        assert_eq!(probe.coda.num_views(), 1);
        let record = probe.coda.persistent();
        assert_eq!(record.sent, [message(Safe, 2, A)]);
        assert_eq!(record.counted, []);
        assert_eq!(probe.coda.next_due(), Some(ms(210)));

        // whatever is said about them, a CANDIDATE for view 2 included
        for step in [Proposal, Vote1, Vote2, Candidate, Safe] {
            for view in 0..=1 {
                assert_eq!(probe.hear(0..3, step, view, A), []);
            }
        }
        assert_eq!(probe.hear(0..3, Candidate, 2, B), []);
        assert_eq!(probe.coda.decided(), None);
        assert_eq!(probe.coda.num_views(), 1);
        assert_eq!(probe.fire(210), [message(Vote1, 2, A)]);
    }

    #[test]
    fn the_votes_of_a_future_view_wait_for_its_entry() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear(0..3, Vote1, 1, B), []);
        assert_eq!(probe.hear(0..3, Vote2, 1, B), []);
        assert_eq!(probe.hear(0..3, Candidate, 2, B), []);
        assert_eq!(probe.coda.decided(), None);
        assert_eq!(probe.hear([1], Safe, 1, A), []);
        assert_eq!(
            probe.hear([2], Safe, 1, A),
            [
                message(Safe, 1, A),
                message(Vote2, 1, B),
                message(Candidate, 2, B),
            ]
        );
        assert_eq!(probe.coda.decided(), Some(&B));
        // and SAFE for the timer
        let expected = [message(Vote1, 1, A), message(Safe, 2, B)];
        assert_eq!(probe.fire(200), expected);
    }

    // L23: nothing else runs the rule, for this node sends no VOTE-2
    #[test]
    fn an_entry_decides_on_the_second_votes_that_wait() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear(0..3, Vote2, 1, B), []);
        assert_eq!(probe.coda.decided(), None);
        assert_eq!(probe.hear([1, 2], Safe, 1, A), [message(Safe, 1, A)]);
        assert_eq!(probe.view(), 1);
        assert_eq!(probe.coda.decided(), Some(&B));
    }

    // L24-26
    #[test]
    fn a_proposal_and_its_safe_messages_come_in_any_order() {
        // before the entry, for which the seven validators need five SAFE
        let voted = [message(Safe, 5, A), message(Vote1, 5, A)];
        let mut probe = exact(7, 6);
        probe.hear([4], Proposal, 5, A);
        assert_eq!(probe.hear([1, 2], Safe, 5, A), []);
        assert_eq!(probe.hear([3], Safe, 5, A), voted);
        assert_eq!(probe.view(), DUMMY_VIEW);

        let mut probe = exact(7, 6);
        assert_eq!(probe.hear([1, 2, 3], Safe, 5, A), voted[..1]);
        assert_eq!(probe.hear([4], Proposal, 5, A), voted[1..]);

        // the entry keeps the early vote, and gives no second one
        probe.hear([5], Safe, 5, A);
        assert_eq!(probe.view(), 5);
        assert_eq!(probe.coda.persistent().sent, voted);
        assert_eq!(probe.coda.next_due(), Some(ms(500)));
        assert_eq!(probe.fire(500), []);
        assert!(probe.coda.persistent().expired);
    }

    #[test]
    fn a_proposal_without_safe_messages_gets_no_vote() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0], Proposal, 1, B), []);
        assert_eq!(probe.hear([1, 2], Safe, 1, A), [message(Safe, 1, A)]);
        assert_eq!(probe.fire(200), [message(Vote1, 1, A)]);
    }

    #[test]
    fn only_the_leader_proposes_and_only_once() {
        let mut probe = in_view(1);
        assert_eq!(probe.hear([1, 2], Proposal, 1, A), []);
        // the first proposal counts, whatever follows
        assert_eq!(probe.hear([0], Proposal, 1, B), []);
        assert_eq!(probe.hear([0], Proposal, 1, A), []);
        assert_eq!(
            probe.hear([1, 2], Safe, 1, B),
            [message(Safe, 1, B), message(Vote1, 1, B)]
        );
    }

    // L27-29
    #[test]
    fn one_first_vote_per_view() {
        let mut probe = in_view(1);
        // a later safe value does not replace the one of the entry
        probe.hear([1, 2], Safe, 1, B);
        assert_eq!(probe.fire(199), []);
        assert_eq!(probe.fire(200), [message(Vote1, 1, A)]);
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.fire(900), []);
        assert_eq!(probe.hear([0], Proposal, 1, B), []);

        // and none after a restart
        probe.restart();
        assert_eq!(probe.hear([0], Proposal, 1, B), []);
        assert_eq!(probe.hear([1, 2], Safe, 1, B), []);
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.fire(1000), []);
    }

    #[test]
    fn the_timer_runs_on_after_the_first_vote() {
        let mut probe = in_view(1);
        probe.now = ms(100);
        assert_eq!(probe.hear([0], Proposal, 1, A), [message(Vote1, 1, A)]);
        assert_eq!(probe.coda.next_due(), Some(ms(500)));
        assert_eq!(probe.hear(0..3, Candidate, 2, A), []);
        assert_eq!(probe.fire(499), []);
        assert_eq!(probe.fire(500), [message(Safe, 2, A)]);
        // expired until a higher view
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.view(), 1);
        probe.hear([0, 2], Safe, 2, A);
        assert_eq!(probe.view(), 2);
        assert_eq!(probe.coda.next_due(), Some(ms(700)));
    }

    // L7
    #[test]
    fn messages_of_the_instant_of_the_timer_go_first() {
        let mut probe = exact(4, 3);
        probe.start(1);
        probe.now = ms(200);
        assert_eq!(probe.hear(0..3, Candidate, 1, B), []);
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
        assert_eq!(probe.fire(200), [message(Safe, 1, B)]);
    }

    // rule C
    #[test]
    fn only_a_safe_of_the_leader_breaks_its_silence() {
        for step in [Proposal, Vote1, Vote2, Candidate, Safe] {
            // C is not safe, so that a proposal of it gets no vote
            let due = if step == Safe { 500 } else { 200 };
            let mut after = in_view(1);
            assert_eq!(after.coda.next_due(), Some(ms(200)));
            after.now = ms(200);
            after.hear([0], step, 1, C);
            assert_eq!(after.coda.next_due(), Some(ms(due)), "{step:?}");
            assert_eq!(after.fire(due - 1), []);
            assert_eq!(after.fire(due), [message(Vote1, 1, A)]);

            let mut before = exact(4, 3);
            before.hear([0], step, 1, C);
            before.hear([1, 2], Safe, 1, A);
            assert_eq!(before.coda.next_due(), Some(ms(due)), "{step:?}");
        }
    }

    #[test]
    fn a_safe_of_the_leader_for_another_view_is_silence() {
        let mut probe = exact(4, 3);
        probe.hear([0], Safe, 2, A);
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
    }

    #[test]
    fn the_silence_of_the_leader_lets_safe_out_early() {
        let mut probe = in_view(1);
        probe.hear(0..3, Candidate, 2, A);
        let expected = [message(Vote1, 1, A), message(Safe, 2, A)];
        assert_eq!(probe.fire(200), expected);
    }

    // L30-33
    #[test]
    fn matching_second_votes_decide_once() {
        let mut probe = exact(4, 3);
        probe.start(1);
        assert_eq!(probe.hear([0], Vote1, 0, A), [message(Candidate, 1, A)]);
        // the own first and second vote count
        assert_eq!(probe.hear([1], Vote1, 0, A), [message(Vote2, 0, A)]);
        probe.hear([0], Vote2, 0, A);
        assert_eq!(probe.coda.decided(), None);
        probe.hear([2], Vote2, 0, B);
        assert_eq!(probe.coda.decided(), None);
        probe.hear([1], Vote2, 0, A);
        assert_eq!(probe.coda.decided(), Some(&A));

        // the node goes on, and a second quorum is no second decision
        assert_eq!(probe.hear([0, 1], Safe, 1, B), [message(Safe, 1, B)]);
        probe.hear([0, 1, 2], Vote2, 1, B);
        assert_eq!(probe.coda.decided(), Some(&A));
        assert_eq!(probe.fire(500), [message(Vote1, 1, B)]);
    }

    #[test]
    fn second_votes_of_different_views_do_not_add_up() {
        let mut probe = exact(4, 3);
        probe.hear([0, 1], Vote2, 0, A);
        probe.hear([2], Vote2, 1, A);
        assert_eq!(probe.coda.decided(), None);
    }

    #[test]
    fn a_validator_alone_decides_and_goes_on() {
        for stakes in [vec![1], vec![9, 1, 1]] {
            let mut probe = Probe::<Exact<u64>>::with_stakes(&stakes, 0);
            let votes = |view| {
                [
                    message(Vote1, view, A),
                    message(Vote2, view, A),
                    message(Candidate, view + 1, A),
                ]
            };
            assert_eq!(probe.start(1), votes(0));
            assert_eq!(probe.coda.decided(), Some(&A));
            probe.restart();
            // one view for each expiry
            let entered = [message(Safe, 1, A), message(Proposal, 1, A)];
            assert_eq!(probe.fire(200), [&entered[..], &votes(1)].concat());
            assert_eq!(probe.coda.next_due(), Some(ms(700)));
        }
    }

    // L34-35
    #[test]
    fn different_inputs_support_empty() {
        let mut probe = exact(4, 3);
        probe.start(1);
        assert_eq!(probe.hear([0], Vote1, 0, B), []);
        assert_eq!(probe.hear([1], Vote1, 0, C), [message(Candidate, 1, EMPTY)]);
        let last = Choice::Value(4);
        assert_eq!(probe.hear([2], Vote1, 0, last), [message(Vote2, 0, EMPTY)]);
    }

    #[test]
    fn the_range_rule_suggests_the_middle() {
        let mut probe = Probe::<InRange<u64>>::with_stakes(&[1; 4], 3);
        probe.start(3);
        assert_eq!(probe.hear([0], Vote1, 0, 8), []);
        assert_eq!(probe.hear([1], Vote1, 0, 5), [message(Candidate, 1, 5)]);
        // 8 qualifies as the votes grow
        assert_eq!(probe.hear([2], Vote1, 0, 9), [message(Candidate, 1, 8)]);
    }

    #[test]
    fn stake_counts_and_not_heads() {
        // total 10: f+1 is above 3, 2f+1 above 6
        let stakes = [4, 1, 1, 1, 3];
        let mut probe = Probe::<Exact<u64>>::with_stakes(&stakes, 1);
        assert_eq!(probe.hear([2, 3], Vote1, 0, B), []);
        assert_eq!(probe.hear([0], Vote1, 0, A), [message(Candidate, 1, A)]);
        assert_eq!(probe.hear([4], Vote1, 0, A), [message(Vote2, 0, A)]);
        probe.hear([2, 3], Vote2, 0, A);
        assert_eq!(probe.coda.decided(), None);
        probe.hear([0], Vote2, 0, A);
        assert_eq!(probe.coda.decided(), Some(&A));
    }

    // L36-37
    #[test]
    fn safe_takes_the_expiry_and_2f_plus_1_candidates_in_either_order() {
        for view in [0, 1] {
            let next = view + 1;
            let waiting = || match view {
                0 => {
                    let mut probe = exact(4, 3);
                    probe.start(1);
                    probe
                }
                _ => in_view(1),
            };

            let mut probe = waiting();
            assert_eq!(probe.hear(0..3, Candidate, next, B), []);
            assert_eq!(probe.hear(0..2, Candidate, next, A), []);
            let sent = probe.fire(200);
            assert_eq!(sent.last(), Some(&message(Safe, next, B)));
            assert!(!sent.contains(&message(Safe, next, A)));

            let mut probe = waiting();
            let sent = probe.fire(200);
            assert!(sent.iter().all(|message| message.step != Safe));
            assert_eq!(probe.hear([0, 1], Candidate, next, B), []);
            assert_eq!(probe.hear([2], Candidate, next, A), []);
            let safe = |value| [message(Safe, next, value)];
            assert_eq!(probe.hear([2], Candidate, next, B), safe(B));
            // several values may be safe, each is said once
            assert_eq!(probe.hear([0, 1], Candidate, next, A), safe(A));
            assert_eq!(probe.hear([1], Safe, next, A), []);
        }
    }

    #[test]
    fn a_candidate_counts_in_its_source_view_only() {
        let mut probe = in_view(1);
        probe.fire(200);
        assert_eq!(probe.hear(0..3, Candidate, 1, A), []);
        assert_eq!(probe.hear(0..3, Candidate, 3, A), []);
        assert_eq!(probe.hear(0..3, Candidate, 2, A), [message(Safe, 2, A)]);
    }

    // L38-39
    #[test]
    fn the_relay_does_not_wait_and_reaches_any_view() {
        let mut probe = in_view(1);
        assert_eq!(probe.hear([1, 2], Safe, 1, B), [message(Safe, 1, B)]);
        let mut probe = exact(7, 6);
        for view in [1, 40] {
            assert_eq!(probe.hear([0, 1], Safe, view, A), []);
            assert_eq!(probe.hear([2], Safe, view, A), [message(Safe, view, A)]);
        }
        assert_eq!(probe.view(), DUMMY_VIEW);
    }

    // L41
    #[test]
    fn a_first_vote_that_is_not_followed_counts_for_both() {
        // the own first vote may differ from the second
        let mut probe = exact(4, 3);
        probe.start(2);
        assert_eq!(probe.hear([0, 1], Vote1, 0, A), [message(Candidate, 1, A)]);
        assert_eq!(probe.hear([2], Vote1, 0, A), [message(Vote2, 0, A)]);
        // the same quorums, repeated, send nothing again
        assert_eq!(probe.hear(0..3, Vote1, 0, A), []);
    }

    // L43
    #[test]
    fn the_two_highest_future_views_of_a_sender_are_kept() {
        let heard_five = || {
            let mut probe = exact(4, 3);
            for view in [3, 2, 5, 6, 4] {
                assert_eq!(probe.hear([0], Safe, view, A), []);
            }
            assert_eq!(probe.coda.num_views(), 3);
            probe
        };
        for view in 5..=6 {
            let sent = heard_five().hear([1], Safe, view, A);
            assert_eq!(sent[0], message(Safe, view, A));
        }
        // the others were evicted, and are refused while those are kept
        for view in 2..=4 {
            assert_eq!(heard_five().hear([1, 0], Safe, view, A), []);
        }

        // a CANDIDATE is of the view before the one it names
        assert_eq!(heard_five().hear([0], Candidate, 5, A), []);
        let mut probe = heard_five();
        probe.hear([0], Candidate, 6, A);
        probe.hear([1, 2], Safe, 5, A);
        assert_eq!(probe.view(), 5);
        assert!(probe.fire(500).contains(&message(Vote1, 5, A)));
        assert_eq!(probe.hear([1], Candidate, 6, A), []);
        // the relay needs only validator 0 and one more
        assert_eq!(probe.hear([1], Safe, 6, A), [message(Safe, 6, A)]);

        // the current view is stored besides
        let mut probe = in_view(1);
        for view in [2, 3, 1] {
            probe.hear([0], Vote1, view, A);
        }
        assert_eq!(probe.hear([1], Vote1, 1, A), [message(Candidate, 2, A)]);
    }

    #[test]
    fn an_eviction_takes_every_message_of_the_sender() {
        let mut probe = exact(4, 3);
        for step in [Proposal, Vote1, Vote2, Safe] {
            probe.hear([0], step, 1, A);
        }
        probe.hear([0], Candidate, 2, A);
        probe.hear([2], Vote1, 1, B);
        for view in 2..=3 {
            probe.hear([0], Safe, view, A);
        }
        // the entry takes two more SAFE than the one of the leader
        assert_eq!(probe.hear([1], Safe, 1, A), []);
        assert_eq!(probe.hear([2], Safe, 1, A), [message(Safe, 1, A)]);
        // the proposal is gone, and the leader is not heard
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
        assert_eq!(probe.hear([1], Vote1, 1, A), []);
    }

    #[test]
    fn a_sender_that_names_ever_higher_views_takes_no_more_memory() {
        let mut probe = exact(4, 3);
        for view in 1..2000 {
            for step in [Vote1, Vote2, Candidate, Safe] {
                probe.hear([0], step, view, A);
            }
            assert!(probe.coda.num_views() <= 3);
        }
        assert!(probe.coda.persistent().sent.is_empty());
    }

    // L44
    #[test]
    fn a_sender_names_at_most_four_values_of_exact() {
        let value = Choice::Value;
        let mut probe = exact(4, 3);
        probe.start(1);
        probe.fire(200);
        for step in [Safe, Candidate] {
            for named in 10..16 {
                probe.hear([0], step, 1, value(named));
            }
        }
        assert_eq!(probe.hear([1, 2], Candidate, 1, value(14)), []);
        assert_eq!(probe.hear([1], Safe, 1, value(14)), []);
        let safe = |named| [message(Safe, 1, value(named))];
        assert_eq!(probe.hear([1, 2], Candidate, 1, value(13)), safe(13));
        assert_eq!(probe.hear([1], Safe, 1, value(12)), safe(12));
    }

    #[test]
    fn a_sender_names_at_most_n_and_2n_values_of_a_range() {
        let mut probe = Probe::<InRange<u64>>::with_stakes(&[1; 4], 3);
        probe.start(1);
        probe.fire(200);
        for step in [Safe, Candidate] {
            for named in 10..20 {
                probe.hear([0], step, 1, named);
            }
        }
        assert_eq!(probe.hear([1, 2], Candidate, 1, 14), []);
        assert_eq!(probe.hear([1], Safe, 1, 18), []);
        let safe = |named| [message(Safe, 1, named)];
        assert_eq!(probe.hear([1, 2], Candidate, 1, 13), safe(13));
        assert_eq!(probe.hear([1], Safe, 1, 17), safe(17));
    }

    #[test]
    fn the_first_message_of_a_sender_wins() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 0, 0], Vote1, 0, A), []);
        assert_eq!(probe.hear([0], Vote1, 0, B), []);
        assert_eq!(probe.hear([1], Vote1, 0, B), []);
        assert_eq!(probe.hear([2], Vote1, 0, B), [message(Candidate, 1, B)]);

        probe.hear([0, 0, 0], Vote2, 0, A);
        probe.hear([1, 2], Vote2, 0, B);
        probe.hear([0], Vote2, 0, B);
        assert_eq!(probe.coda.decided(), None);

        probe.start(1);
        probe.fire(200);
        assert_eq!(probe.hear([0, 0, 0], Candidate, 1, A), []);
        assert_eq!(probe.hear([0, 0, 0], Safe, 1, A), []);
    }

    #[test]
    fn own_messages_are_not_counted_twice() {
        let mut probe = exact(4, 3);
        probe.start(1);
        assert_eq!(probe.hear([3], Vote1, 0, A), []);
        assert_eq!(probe.hear([3, 0], Safe, 1, B), []);
        assert_eq!(probe.hear([0], Vote1, 0, A), [message(Candidate, 1, A)]);
    }

    // L5
    #[test]
    fn malformed_messages_of_the_dummy_view_are_ignored() {
        let mut probe = exact(4, 3);
        for step in [Proposal, Candidate, Safe] {
            assert_eq!(probe.hear(0..3, step, 0, A), []);
        }
        assert_eq!(probe.hear(0..3, Vote1, 0, EMPTY), []);
        // and use up no vote
        assert_eq!(probe.hear([0, 1], Vote1, 0, A), [message(Candidate, 1, A)]);
        // EMPTY is a value in every other place
        probe.hear(0..3, Vote2, 0, EMPTY);
        assert_eq!(probe.coda.decided(), Some(&EMPTY));
        let sent = probe.hear([1, 2], Safe, 1, EMPTY);
        assert_eq!(sent, [message(Safe, 1, EMPTY)]);
        assert_eq!(probe.fire(200), [message(Vote1, 1, EMPTY)]);
        assert_eq!(
            probe.hear([0], Vote1, 1, EMPTY),
            [message(Candidate, 2, EMPTY)]
        );
    }

    // Validator 9 of 10, with SAFE of its own for views 5 and 8, for which
    // four others were enough.
    fn far_ahead() -> Probe<Exact<u64>> {
        let mut probe = exact(10, 9);
        for view in [5, 8] {
            assert_eq!(probe.hear(0..4, Safe, view, A), [message(Safe, view, A)]);
        }
        probe
    }

    // L45
    #[test]
    fn a_view_below_both_own_future_views_is_skipped_for_good() {
        let mut probe = far_ahead();
        // these have named no other view
        assert_eq!(probe.hear(4..9, Safe, 3, A), []);
        assert_eq!(probe.hear([2], Proposal, 3, A), []);
        assert_eq!(probe.coda.num_views(), 3);
        // after a restart all of them may name it, and it is not entered
        probe.restart();
        assert_eq!(probe.hear(0..9, Safe, 3, A), []);
        assert_eq!(probe.view(), DUMMY_VIEW);
        // nor is the next view prepared, though the timer expired
        probe.start(1);
        assert_eq!(probe.hear(0..9, Candidate, 1, A), []);
        assert_eq!(probe.fire(200), []);
        assert_eq!(probe.hear(0..9, Safe, 1, A), []);
        assert_eq!(probe.view(), DUMMY_VIEW);
        // the current view goes on
        assert_eq!(
            probe.hear(0..6, Vote1, 0, A),
            [message(Candidate, 1, A), message(Vote2, 0, A)]
        );
        // the next view in line is entered
        assert_eq!(probe.hear(0..6, Safe, 5, A), []);
        assert_eq!(probe.view(), 5);
    }

    #[test]
    fn a_new_future_view_discards_the_lowest_own_one_and_its_vote() {
        let mut probe = far_ahead();
        assert_eq!(probe.hear([4], Proposal, 5, A), [message(Vote1, 5, A)]);
        assert_eq!(probe.hear(4..8, Safe, 6, A), [message(Safe, 6, A)]);
        let kept = [message(Safe, 8, A), message(Safe, 6, A)];
        assert_eq!(probe.coda.persistent().sent, kept);
        // no second vote in view 5, and no entry
        for _ in 0..2 {
            assert_eq!(probe.hear([4], Proposal, 5, B), []);
            assert_eq!(probe.hear(0..9, Safe, 5, B), []);
            assert_eq!(probe.view(), DUMMY_VIEW);
            probe.restart();
        }
    }

    #[test]
    fn the_last_view_overflows_nothing() {
        // led by validator 2
        let last = View::MAX;
        let mut probe = exact(4, 3);
        for step in [Proposal, Vote1, Vote2, Candidate, Safe] {
            probe.hear([0], step, last, A);
        }
        assert_eq!(probe.hear([1, 2], Vote1, last, A), []);
        // the entry; there is no next view for a CANDIDATE
        let expected = [Safe, Vote2].map(|step| message(step, last, A));
        assert_eq!(probe.hear([1], Safe, last, A), expected);
        assert_eq!(probe.fire(200), [message(Vote1, last, A)]);
        assert_eq!(probe.hear([1], Vote1, 1, A), []);
        probe.hear([1], Vote2, last, A);
        assert_eq!(probe.coda.decided(), Some(&A));
        probe.restart();
    }

    // L40
    #[test]
    fn a_vote_behind_a_candidate_survives_a_restart() {
        let vote = |sender, value| CountedVote {
            sender: index(sender),
            value,
        };
        let mut probe = exact(4, 3);
        probe.start(3);
        probe.hear([0], Vote1, 0, A);
        assert!(probe.coda.persistent().counted.is_empty());
        // the own vote is among the messages sent
        assert_eq!(probe.hear([1], Vote1, 0, A), [message(Candidate, 1, A)]);
        let recorded = [vote(0, A), vote(1, A)];
        assert_eq!(probe.coda.persistent().counted, recorded);

        // what the senders say now does not count
        probe.restart();
        assert_eq!(probe.hear([0, 1], Vote1, 0, B), []);
        assert_eq!(probe.coda.persistent().counted, recorded);
        // a vote without a CANDIDATE is not recorded, and may change
        assert_eq!(probe.hear([2], Vote1, 0, B), [message(Candidate, 1, EMPTY)]);
        let recorded = [&recorded[..], &[vote(2, B)]].concat();
        assert_eq!(probe.coda.persistent().counted, recorded);
    }

    #[test]
    fn a_recorded_vote_counts_though_its_sender_is_silent() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 1], Vote1, 0, A), [message(Candidate, 1, A)]);
        probe.restart();
        assert_eq!(probe.hear([2], Vote1, 0, A), [message(Vote2, 0, A)]);
    }

    #[test]
    fn votes_that_change_over_a_restart_contradict_no_second_vote() {
        let mut probe = exact(4, 3);
        let sent = probe.hear(0..3, Vote1, 0, A);
        assert_eq!(sent, [message(Candidate, 1, A), message(Vote2, 0, A)]);
        assert_eq!(probe.coda.persistent().counted.len(), 3);
        probe.restart();
        assert_eq!(probe.hear(0..3, Vote1, 0, B), []);
        assert_eq!(probe.start(2), [message(Vote1, 0, B)]);
    }

    #[test]
    fn votes_that_change_over_a_restart_contradict_no_candidate() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 1], Vote1, 0, B), [message(Candidate, 1, B)]);
        probe.restart();
        // three validators name A now, and two of them did not before
        assert_eq!(probe.hear(0..3, Vote1, 0, A), []);
        // two against two: more CANDIDATE, but no VOTE-2
        assert_eq!(
            probe.start(1),
            [
                message(Vote1, 0, A),
                message(Candidate, 1, A),
                message(Candidate, 1, EMPTY),
            ]
        );
        // so do the votes of a range, in every order
        let mut probe = Probe::<InRange<u64>>::with_stakes(&[1; 4], 3);
        assert_eq!(probe.hear([0, 1], Vote1, 0, 5), [message(Candidate, 1, 5)]);
        probe.restart();
        assert_eq!(probe.hear(0..3, Vote1, 0, 9), []);
        assert_eq!(
            probe.start(9),
            [message(Vote1, 0, 9), message(Candidate, 1, 9)]
        );
    }

    #[test]
    fn a_recorded_vote_of_an_unknown_validator_is_ignored() {
        let record = CodaPersist {
            counted: vec![CountedVote {
                sender: index(4),
                value: A,
            }],
            ..CodaPersist::default()
        };
        let mut coda = Coda::<Exact<u64>>::recover(config(&[1; 4], 3), record, ms(0));
        coda.handle_message(ms(0), index(0), message(Vote1, 0, A));
        assert_eq!(coda.poll(), None);
    }

    #[test]
    fn a_restart_repeats_no_statement() {
        let mut probe = exact(4, 0);
        probe.start(1);
        probe.hear([1, 2], Vote1, 0, A);
        probe.hear([1, 2], Vote2, 0, A);
        probe.hear([1, 2], Candidate, 1, A);
        probe.fire(200);
        let steps = |probe: &Probe<Exact<u64>>| {
            let sent = probe.coda.persistent().sent.iter();
            sent.map(|message| message.step).collect::<Vec<_>>()
        };
        assert_eq!(steps(&probe), [Vote1, Candidate, Vote2, Safe]);
        assert_eq!(probe.coda.decided(), Some(&A));

        // the same messages again
        probe.restart();
        assert_eq!(probe.hear([1, 2], Vote1, 0, A), []);
        assert_eq!(probe.hear([1, 2], Vote2, 0, A), []);
        assert_eq!(probe.hear([1, 2], Candidate, 1, A), []);
        let entered = [message(Proposal, 1, A), message(Vote1, 1, A)];
        assert_eq!(probe.hear([1, 2], Safe, 1, A), entered);
        assert_eq!(steps(&probe), [Safe, Proposal, Vote1]);

        // and a quorum for another proposal
        probe.restart();
        assert_eq!(probe.hear(1..4, Safe, 1, B), [message(Safe, 1, B)]);
    }

    #[test]
    fn a_restart_keeps_the_view_and_the_start_of_the_timer() {
        let mut probe = in_view(1);
        probe.hear([0], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), Some(ms(500)));
        probe.now = ms(150);
        probe.restart();
        assert_eq!(probe.view(), 1);
        // that the leader spoke is forgotten
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
        probe.hear([0], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), Some(ms(500)));

        // the timer ran out while the node was down
        probe.now = ms(900);
        probe.restart();
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
        assert_eq!(probe.hear(0..3, Candidate, 2, A), []);
        let expected = [message(Vote1, 1, A), message(Safe, 2, A)];
        assert_eq!(probe.fire(900), expected);
        assert_eq!(probe.coda.next_due(), None);
    }

    #[test]
    fn a_restart_keeps_the_expiry() {
        let mut probe = in_view(1);
        probe.fire(200);
        probe.restart();
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.hear(0..3, Candidate, 2, A), [message(Safe, 2, A)]);
    }

    // Validator 3 is faulty and votes differently after each restart of
    // validator 0, then goes silent. The CANDIDATE that the others need must
    // not be behind more values than they keep.
    #[test]
    fn restarts_do_not_add_candidates() {
        let mut nodes: Vec<_> = (0..3)
            .map(|me| Probe::<InRange<u64>>::with_stakes(&[1; 4], me))
            .collect();
        for (node, input) in [(0, 10), (1, 50), (2, 100)] {
            nodes[node].start(input);
        }
        for lie in 0..12 {
            nodes[0].hear([3], Vote1, 0, 60 + lie);
            nodes[0].hear([2], Vote1, 0, 100);
            nodes[0].restart();
        }
        let sent = &nodes[0].coda.persistent().sent;
        let candidates = sent.iter().filter(|said| said.step == Candidate);
        assert!(candidates.count() <= 2);
        for round in 1..=20 {
            for from in 0..3 {
                for said in nodes[from].coda.persistent().sent.clone() {
                    for node in &mut nodes {
                        node.hear([from], said.step, said.view, said.value);
                    }
                }
            }
            for node in &mut nodes {
                node.fire(round * 1000);
            }
        }
        for node in &nodes {
            assert_eq!(node.coda.decided(), Some(&50));
        }
    }
}

mod network {
    use std::collections::BTreeMap;

    use monad_pq_api::ValidatorSet;

    use super::*;
    use crate::{
        coda::{Coda, CodaOutput},
        message::{Choice, DUMMY_VIEW},
        rule::{Exact, InRange, Rule},
    };

    const EQUAL_4: [u64; 4] = [1; 4];
    const EQUAL_7: [u64; 7] = [1; 7];
    const WEIGHTED: [u64; 6] = [3, 2, 2, 1, 1, 1];

    // ms between two broadcasts of the same message
    const REPEAT: u64 = 3 * DELTA_MS;

    // SplitMix64
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn below(&mut self, bound: u64) -> u64 {
            self.next() % bound
        }

        fn one_in(&mut self, n: u64) -> bool {
            self.below(n) == 0
        }

        fn pick<T: Clone>(&mut self, items: &[T]) -> T {
            items[self.below(items.len() as u64) as usize].clone()
        }
    }

    #[derive(Clone)]
    enum Role<T> {
        Correct(T),
        Faulty,
        Offline,
    }

    // Before the stabilization the faulty validators bring f+1 correct ones,
    // whom no other hears, to a view, and one of them as far as they can.
    // Then they go silent.
    #[derive(Clone)]
    struct Push<V> {
        ahead: Vec<usize>,
        favoured: usize,
        to: View,
        value: V,
    }

    // Before the stabilization the victim restarts again and again in the
    // dummy view and hears only f correct validators and the faulty ones, who
    // change their VOTE-1 each time. Then they go silent.
    #[derive(Clone)]
    struct Flap<V> {
        victim: usize,
        near: Vec<usize>,
        lies: Vec<V>,
    }

    // The faulty validators and f+1 correct ones are close to each other, and
    // all other links are slow. The faulty ones help the group to pass its
    // views and vote for nothing. In each three validators from 1 on one is
    // close, one is not, and one is faulty.
    #[derive(Clone, Copy, Debug)]
    struct Near {
        // the correct ones of a view are its leader and those after it
        rotates: bool,
        // ms
        close: u64,
        far: u64,
        // the slow links of a sender take their own part of `far`, so that the
        // views in which a far receiver hears two senders do not overlap
        uneven: bool,
    }

    impl Near {
        fn is_near(self, n: usize, node: usize, view: View) -> bool {
            let is_faulty = |node: usize| node > 0 && node.is_multiple_of(3);
            if !self.rotates || is_faulty(node) {
                return node % 3 != 2;
            }
            let leader = view.saturating_sub(1) as usize % n;
            let correct = (leader..leader + n)
                .map(|i| i % n)
                .filter(|i| !is_faulty(*i));
            correct.take(n / 3 + 1).any(|near| near == node)
        }

        // the group of a view also hears the one before
        fn is_close(self, n: usize, from: usize, to: usize, view: View) -> bool {
            let is_sender = |view| self.is_near(n, from, view);
            self.is_near(n, to, view) && (is_sender(view) || is_sender(view.saturating_sub(1)))
        }
    }

    // what the faulty validators and the network do
    #[derive(Clone)]
    enum Attack<V> {
        Equivocate,
        Push(Push<V>),
        Flap(Flap<V>),
        Near(Near),
    }

    #[derive(Clone)]
    struct Setup<R: Rule> {
        attack: Attack<R::Value>,
        stakes: Vec<u64>,
        roles: Vec<Role<R::Input>>,
        // the values the faulty validators name
        palette: Vec<R::Value>,
        // ms; before it messages are lost or slow
        stabilization: u64,
        // ms; random up to Delta if None
        delay: Option<u64>,
        // ms
        repeat: u64,
        // Every message has this chance, one in so many, to be lost after the
        // stabilization too. That breaks the model of the sheet.
        loss: Option<u64>,
        crashes: bool,
        late_starts: bool,
        // slow: every rule on every view before and after every call
        checks_rules: bool,
        seed: u64,
    }

    enum Event<V> {
        Start(usize),
        Deliver {
            from: usize,
            to: usize,
            message: CodaMessage<V>,
        },
        Repeat(usize),
        // around the next change of the record
        Crash(usize),
        // at once
        Kill(usize),
        Recover(usize),
    }

    #[derive(Clone, Copy)]
    enum CrashPoint {
        // the change is lost, and so is every output of the call
        BeforeWrite,
        AfterWrite,
        // the call may have more to send
        AfterBroadcast,
    }

    struct Node<R: Rule> {
        // None while it is down
        coda: Option<Coda<R>>,
        disk: CodaPersist<R::Value>,
        // everything it ever broadcast, which the record forgets
        log: Vec<CodaMessage<R::Value>>,
        input: R::Input,
        crash_next: Option<CrashPoint>,
        // Decide came out of the running process
        announced: bool,
        decision: Option<(Timestamp, R::Value)>,
    }

    struct Network<R: Rule> {
        setup: Setup<R>,
        rng: Rng,
        now: Timestamp,
        next_event: u64,
        queue: BTreeMap<(Timestamp, u64), Event<R::Value>>,
        nodes: Vec<Option<Node<R>>>,
        restarts: usize,
        // crashes that lost a change, and that cut the messages of a call
        lost_writes: usize,
        cut_calls: usize,
        // the highest view a correct validator ever entered, and the same at
        // the stabilization
        entered: View,
        entered_unstable: View,
    }

    impl<R: Rule> Network<R> {
        fn new(setup: Setup<R>) -> Self {
            let nodes = setup.roles.iter().enumerate().map(|(me, role)| {
                let Role::Correct(input) = role else {
                    return None;
                };
                Some(Node {
                    coda: Some(Coda::new(config(&setup.stakes, me))),
                    disk: CodaPersist::default(),
                    log: Vec::new(),
                    input: input.clone(),
                    crash_next: None,
                    announced: false,
                    decision: None,
                })
            });
            let mut network = Self {
                nodes: nodes.collect(),
                rng: Rng(setup.seed),
                now: ms(0),
                next_event: 0,
                queue: BTreeMap::new(),
                restarts: 0,
                lost_writes: 0,
                cut_calls: 0,
                entered: DUMMY_VIEW,
                entered_unstable: DUMMY_VIEW,
                setup,
            };
            for node in 0..network.nodes.len() {
                if network.nodes[node].is_some() {
                    network.schedule_node(node);
                }
            }
            network
        }

        fn schedule_node(&mut self, node: usize) {
            let start = if self.setup.late_starts {
                self.rng.below(5 * DELTA_MS)
            } else {
                0
            };
            self.schedule(start, Event::Start(node));
            let phase = match self.setup.attack {
                Attack::Near(Near { uneven: true, .. }) => node * 100 / self.nodes.len(),
                _ => 0,
            };
            let repeat = self.setup.repeat * (100 + phase as u64) / 100;
            self.schedule(repeat, Event::Repeat(node));
            // the others repeat their VOTE-1 within each of these periods
            if matches!(&self.setup.attack, Attack::Flap(flap) if flap.victim == node) {
                for at in (0..self.setup.stabilization).step_by(4 * DELTA_MS as usize) {
                    self.schedule(at, Event::Kill(node));
                }
            }
            if self.setup.crashes {
                for _ in 0..self.rng.below(3) {
                    let at = self.rng.below(self.setup.stabilization + 10 * DELTA_MS);
                    self.schedule(at, Event::Crash(node));
                }
            }
        }

        fn schedule(&mut self, after_ms: u64, event: Event<R::Value>) {
            let at = self.now + TimestampDelta::from_millis(after_ms);
            self.queue.insert((at, self.next_event), event);
            self.next_event += 1;
        }

        fn transmit(&mut self, from: usize, to: usize, message: CodaMessage<R::Value>) {
            let unstable = self.is_unstable();
            if let Some(loss) = self.setup.loss
                && self.rng.one_in(loss)
            {
                return;
            }
            let is_faulty = |node: usize| self.nodes[node].is_none();
            // before the stabilization the links that an attack leaves
            let is_up = match &self.setup.attack {
                Attack::Push(push) if unstable => {
                    let is_near = |node| push.ahead.contains(&node) || is_faulty(node);
                    Some(is_near(from) && is_near(to))
                }
                Attack::Flap(flap) if unstable => {
                    let is_heard = flap.near.contains(&from) || is_faulty(from);
                    Some(to == flap.victim && is_heard)
                }
                _ => None,
            };
            let delay = match (is_up, &self.setup.attack) {
                (Some(false), _) => return,
                (Some(true), _) => 1 + self.rng.below(DELTA_MS / 4),
                (None, Attack::Near(near)) => {
                    let n = self.nodes.len();
                    if near.is_close(n, from, to, message.view) {
                        near.close
                    } else if unstable {
                        return;
                    } else if near.uneven {
                        near.far * (from as u64 + 1) / n as u64
                    } else {
                        near.far
                    }
                }
                _ if unstable && self.rng.one_in(3) => return,
                _ => match self.setup.delay {
                    Some(delay) => delay,
                    None if unstable => 1 + self.rng.below(8 * DELTA_MS),
                    None => 1 + self.rng.below(DELTA_MS),
                },
            };
            self.schedule(delay, Event::Deliver { from, to, message });
        }

        fn broadcast(&mut self, from: usize, message: &CodaMessage<R::Value>) {
            for to in 0..self.nodes.len() {
                if to != from {
                    self.transmit(from, to, message.clone());
                }
            }
        }

        fn is_unstable(&self) -> bool {
            self.now < ms(self.setup.stabilization)
        }

        // what the faulty validators do about a message of a correct one
        fn answer(&mut self, author: usize, seen: &CodaMessage<R::Value>) {
            let unstable = self.is_unstable();
            match self.setup.attack.clone() {
                Attack::Equivocate => self.equivocate(seen),
                Attack::Flap(flap) => {
                    let is_vote = (seen.step, seen.view) == (Step::Vote1, DUMMY_VIEW);
                    if unstable && author == flap.victim && is_vote {
                        self.change_votes(&flap);
                    }
                }
                Attack::Push(push) => {
                    if unstable && push.ahead.contains(&author) {
                        self.push(&push, seen);
                    }
                }
                Attack::Near(near) => {
                    if seen.step == Step::Candidate {
                        self.help(near, seen);
                    }
                }
            }
        }

        // all that the group needs to pass the view, but no vote
        fn help(&mut self, near: Near, seen: &CodaMessage<R::Value>) {
            let n = self.nodes.len();
            let leader = config(&self.setup.stakes, 0).leader(seen.view);
            for from in 0..n {
                if !matches!(self.setup.roles[from], Role::Faulty) {
                    continue;
                }
                let proposal = (leader == Some(index(from))).then_some(Step::Proposal);
                for step in [Step::Candidate, Step::Safe].into_iter().chain(proposal) {
                    for to in (0..n).filter(|to| near.is_near(n, *to, seen.view)) {
                        self.transmit(from, to, message(step, seen.view, seen.value.clone()));
                    }
                }
            }
        }

        fn change_votes(&mut self, flap: &Flap<R::Value>) {
            for from in 0..self.nodes.len() {
                if matches!(self.setup.roles[from], Role::Faulty) {
                    let lie = self.rng.pick(&flap.lies);
                    let vote = message(Step::Vote1, DUMMY_VIEW, lie);
                    self.transmit(from, flap.victim, vote);
                }
            }
        }

        // the votes that are missing for a quorum of the f+1 ahead
        fn push(&mut self, push: &Push<R::Value>, seen: &CodaMessage<R::Value>) {
            let config = config(&self.setup.stakes, 0);
            let (steps, receivers): (&[Step], _) = match seen.step {
                Step::Vote1 => (&[Step::Vote1], push.ahead.clone()),
                Step::Candidate if seen.view <= push.to => {
                    (&[Step::Candidate, Step::Safe], push.ahead.clone())
                }
                Step::Candidate => (&[Step::Candidate, Step::Safe], vec![push.favoured]),
                _ => return,
            };
            for from in 0..self.nodes.len() {
                if !matches!(self.setup.roles[from], Role::Faulty) {
                    continue;
                }
                let leads = config.leader(seen.view) == Some(index(from));
                let proposal = (leads && seen.step == Step::Candidate).then_some(Step::Proposal);
                for step in steps.iter().copied().chain(proposal) {
                    for to in &receivers {
                        self.transmit(from, *to, message(step, seen.view, push.value.clone()));
                    }
                }
            }
        }

        // Every message of a correct validator is answered with another
        // value to each validator, in the same step and view.
        fn equivocate(&mut self, seen: &CodaMessage<R::Value>) {
            let config = config(&self.setup.stakes, 0);
            for from in 0..self.nodes.len() {
                if !matches!(self.setup.roles[from], Role::Faulty) {
                    continue;
                }
                let leads = config.leader(seen.view) == Some(index(from));
                for to in 0..self.nodes.len() {
                    let mut lie = |step, view| {
                        let value = self.rng.pick(&self.setup.palette);
                        self.transmit(from, to, message(step, view, value));
                    };
                    lie(seen.step, seen.view);
                    if leads {
                        lie(Step::Proposal, seen.view);
                    }
                    if self.rng.one_in(4) {
                        let steps = [Step::Vote1, Step::Vote2, Step::Candidate, Step::Safe];
                        let step = self.rng.pick(&steps);
                        let ahead = self.rng.below(8);
                        let view = self
                            .rng
                            .pick(&[seen.view + 1, seen.view + ahead, View::MAX]);
                        let value = self.rng.pick(&self.setup.palette);
                        self.transmit(from, to, message(step, view, value));
                    }
                }
            }
        }

        fn call(&mut self, node: usize, call: impl FnOnce(&mut Coda<R>, Timestamp)) {
            let now = self.now;
            if let Some(coda) = self.node(node).coda.as_mut() {
                call(coda, now);
                self.release(node, false);
            }
            let checks_rules = self.setup.checks_rules;
            if let Some(coda) = self.node(node).coda.as_mut().filter(|_| checks_rules) {
                coda.assert_nothing_left(now);
            }
        }

        fn node(&mut self, node: usize) -> &mut Node<R> {
            self.nodes[node].as_mut().expect("a correct validator")
        }

        // writes the record, then lets the other outputs out
        fn release(&mut self, index: usize, replays: bool) {
            let now = self.now;
            // as the call found it
            let before = self.node(index).disk.clone();
            let coda = self.node(index).coda.as_ref();
            let current = coda.map(|coda| coda.persistent().view);
            self.entered = self.entered.max(current.expect("it is up"));
            if self.is_unstable() {
                self.entered_unstable = self.entered;
            }
            while let Some(output) = self.node(index).coda.as_mut().and_then(Coda::poll) {
                let node = self.node(index);
                let crash = node.crash_next;
                match output {
                    CodaOutput::PersistChanged => {
                        if matches!(crash, Some(CrashPoint::BeforeWrite)) {
                            self.lost_writes += 1;
                            self.crash(index);
                            continue;
                        }
                        let coda = node.coda.as_ref().expect("it is up");
                        node.disk = coda.persistent().clone();
                        if matches!(crash, Some(CrashPoint::AfterWrite)) {
                            self.crash(index);
                        }
                    }
                    CodaOutput::Broadcast(message) => {
                        // the same call may discard the view again
                        let view = message.source_view();
                        let is_discarded = keeps(&before, view) && !keeps(&node.disk, view);
                        assert!(
                            node.disk.sent.contains(&message) || is_discarded,
                            "sent before written: {message:?}"
                        );
                        if !node.log.contains(&message) {
                            node.log.push(message.clone());
                        } else {
                            assert!(replays, "{message:?} is sent twice");
                        }
                        // so two future views of a sender hold all that matters
                        assert!(message.view <= self.entered + 1, "{message:?} runs ahead");
                        self.broadcast(index, &message);
                        self.answer(index, &message);
                        if matches!(crash, Some(CrashPoint::AfterBroadcast)) {
                            let next = self.node(index).coda.as_mut().and_then(Coda::poll);
                            self.cut_calls += usize::from(next.is_some());
                            self.crash(index);
                        }
                    }
                    CodaOutput::Decide(value) => {
                        assert_eq!(node.disk.decided.as_ref(), Some(&value));
                        assert!(!node.announced, "decided twice");
                        node.announced = true;
                        let decision = node.decision.get_or_insert((now, value.clone()));
                        assert_eq!(decision.1, value);
                    }
                }
            }
        }

        fn crash(&mut self, index: usize) {
            let node = self.node(index);
            node.crash_next = None;
            node.coda = None;
            let downtime = 1 + self.rng.below(5 * DELTA_MS);
            self.schedule(downtime, Event::Recover(index));
        }

        fn recover(&mut self, index: usize) {
            let now = self.now;
            let config = config(&self.setup.stakes, index);
            let node = self.node(index);
            let bytes = alloy_rlp::encode(&node.disk);
            let record = alloy_rlp::decode_exact(&bytes).expect("a record");
            node.coda = Some(Coda::recover(config, record, now));
            node.announced = false;
            let input = node.input.clone();
            self.restarts += 1;
            self.release(index, true);
            self.call(index, |coda, now| coda.start(now, input));
        }

        fn handle(&mut self, event: Event<R::Value>) {
            match event {
                Event::Start(node) => {
                    let input = self.node(node).input.clone();
                    self.call(node, |coda, now| coda.start(now, input));
                }
                Event::Deliver { from, to, message } => {
                    if self.nodes[to].is_some() {
                        self.call(to, |coda, now| {
                            coda.handle_message(now, index(from), message);
                        });
                    }
                }
                Event::Repeat(node) => {
                    if self.node(node).coda.is_some() {
                        for message in self.node(node).disk.sent.clone() {
                            self.broadcast(node, &message);
                        }
                    }
                    self.schedule(self.setup.repeat, Event::Repeat(node));
                }
                Event::Crash(node) => {
                    let point = self.rng.pick(&[
                        CrashPoint::BeforeWrite,
                        CrashPoint::AfterWrite,
                        CrashPoint::AfterBroadcast,
                    ]);
                    self.node(node).crash_next = Some(point);
                }
                Event::Kill(node) => {
                    self.node(node).coda = None;
                    self.schedule(1, Event::Recover(node));
                }
                Event::Recover(node) => self.recover(node),
            }
        }

        fn first_due(&self) -> Option<(Timestamp, usize)> {
            let nodes = self.nodes.iter().enumerate();
            nodes
                .filter_map(|(index, node)| {
                    let due = node.as_ref()?.coda.as_ref()?.next_due()?;
                    Some((due, index))
                })
                .min()
        }

        // One event. L7: every delivery of an instant goes before its timers.
        fn step(&mut self) {
            let (at, _) = *self.queue.keys().next().expect("nodes repeat forever");
            if let Some((due, node)) = self.first_due().filter(|(due, _)| *due < at) {
                self.now = self.now.max(due);
                self.call(node, |coda, now| coda.handle_due(now));
                return;
            }
            let (_, event) = self.queue.pop_first().expect("it has a key");
            self.now = at;
            self.handle(event);
        }

        fn all_decided(&self) -> bool {
            self.nodes
                .iter()
                .flatten()
                .all(|node| node.decision.is_some())
        }

        // where every correct validator stands, for the report of a stall
        fn standing(&self) -> String {
            let nodes = self.nodes.iter().enumerate();
            let lines = nodes.filter_map(|(index, node)| {
                let node = node.as_ref()?;
                let record = &node.disk;
                Some(format!(
                    "\n{index}: view {} expired {} decided {:?} sent {:?}",
                    record.view, record.expired, record.decided, record.sent
                ))
            });
            lines.collect()
        }

        // false if some correct validator has not decided 100 Delta after the
        // stabilization
        fn run_to_decision(&mut self) -> bool {
            let horizon = ms(self.setup.stabilization + 100 * DELTA_MS);
            while !self.all_decided() && self.now < horizon {
                self.step();
            }
            self.all_decided()
        }

        // until every correct validator decided, and for some views more
        fn run(mut self) -> Outcome<R::Value> {
            let seed = self.setup.seed;
            let decided = self.run_to_decision();
            assert!(decided, "seed {seed}: no decision{}", self.standing());
            let last_view = self.last_view();
            let end = self.now + TimestampDelta::from_millis(30 * DELTA_MS);
            let end_view = self.entered + 10;
            while self.now < end && self.entered < end_view {
                self.step();
            }
            let nodes = self.nodes.iter().flatten();
            let decisions: Vec<_> = nodes
                .clone()
                .filter_map(|node| node.decision.clone())
                .collect();
            for node in nodes {
                check_sending_rules(&node.log);
            }
            let (_, value) = decisions[0].clone();
            for (_, other) in &decisions {
                assert_eq!(*other, value, "seed {seed}: two decisions");
            }
            self.check_quorums(&value);
            let last = decisions.iter().map(|(at, _)| *at).max();
            Outcome {
                value,
                last: last.expect("a correct validator"),
                last_view,
                views_after: self.last_view() - last_view,
                restarts: self.restarts,
                lost_writes: self.lost_writes,
                cut_calls: self.cut_calls,
                entered_unstable: self.entered_unstable,
            }
        }

        // No view has VOTE-2 for another value that a quorum could complete:
        // the faulty validators may vote for anything, at any time.
        fn check_quorums(&self, decided: &R::Value) {
            let quorums = config(&self.setup.stakes, 0).quorums;
            let faulty = (0..self.nodes.len()).filter(|node| self.nodes[*node].is_none());
            let faulty: ValidatorSet = faulty.map(index).collect();
            let mut votes: Vec<((View, &R::Value), ValidatorSet)> = Vec::new();
            for (node, state) in self.nodes.iter().enumerate() {
                let sent = state.iter().flat_map(|state| &state.log);
                for vote in sent.filter(|message| message.step == Step::Vote2) {
                    let key = (vote.view, &vote.value);
                    match votes.iter_mut().find(|(seen, _)| *seen == key) {
                        Some((_, voters)) => {
                            voters.insert(index(node));
                        }
                        None => {
                            let voters = faulty.iter().chain([index(node)]);
                            votes.push((key, voters.collect()));
                        }
                    }
                }
            }
            for ((view, value), voters) in votes {
                assert!(
                    value == decided || !quorums.is_strong(&voters),
                    "{decided:?} is decided, and view {view} may decide {value:?}"
                );
            }
        }

        fn last_view(&self) -> View {
            let sent = self.nodes.iter().flatten().flat_map(|node| &node.log);
            let votes = sent.filter(|message| message.step == Step::Vote2);
            votes.map(|message| message.view).max().unwrap_or(0)
        }
    }

    struct Outcome<V> {
        value: V,
        // when the last correct validator decided
        last: Timestamp,
        // the highest view with a VOTE-2 of a correct validator then
        last_view: View,
        // how many views the run went on
        views_after: View,
        restarts: usize,
        lost_writes: usize,
        cut_calls: usize,
        entered_unstable: View,
    }

    // L41, on everything one validator ever sent
    fn check_sending_rules<V: PartialEq + std::fmt::Debug>(sent: &[CodaMessage<V>]) {
        for (position, one) in sent.iter().enumerate() {
            for other in &sent[position + 1..] {
                assert_ne!(one, other, "sent twice");
                let once = matches!(one.step, Step::Proposal | Step::Vote1 | Step::Vote2);
                let same = one.step == other.step && one.view == other.view;
                assert!(!(once && same), "{one:?} and {other:?}");
                for (vote, candidate) in [(one, other), (other, one)] {
                    let conflict = vote.step == Step::Vote2
                        && candidate.step == Step::Candidate
                        && candidate.view == vote.view + 1
                        && candidate.value != vote.value;
                    assert!(!conflict, "{vote:?} and {candidate:?}");
                }
            }
        }
    }

    fn random_inputs(rng: &mut Rng, n: usize) -> Vec<u64> {
        match rng.below(3) {
            0 => vec![20; n],
            1 => (0..n).map(|_| 20 + rng.below(2)).collect(),
            _ => (0..n as u64).map(|i| 20 + 2 * i).collect(),
        }
    }

    // as many faulty validators as the stake allows, at random places
    fn random_roles(rng: &mut Rng, stakes: &[u64]) -> Vec<Role<u64>> {
        let inputs = random_inputs(rng, stakes.len());
        let mut roles: Vec<_> = inputs.into_iter().map(Role::Correct).collect();
        let most = stakes.iter().sum::<u64>().div_ceil(3) - 1;
        let mut faulty = 0;
        for _ in 0..2 * stakes.len() {
            let place = rng.below(stakes.len() as u64) as usize;
            if matches!(roles[place], Role::Correct(_)) && faulty + stakes[place] <= most {
                faulty += stakes[place];
                roles[place] = if rng.one_in(4) {
                    Role::Offline
                } else {
                    Role::Faulty
                };
            }
        }
        roles
    }

    fn random_setup<R: Rule<Input = u64>>(
        stakes: &[u64],
        palette: &[R::Value],
        seed: u64,
    ) -> Setup<R> {
        let mut rng = Rng(!seed);
        Setup {
            attack: Attack::Equivocate,
            stakes: stakes.to_vec(),
            roles: random_roles(&mut rng, stakes),
            palette: palette.to_vec(),
            stabilization: rng.pick(&[0, 5, 20]) * DELTA_MS,
            delay: None,
            repeat: REPEAT,
            loss: None,
            crashes: rng.one_in(2),
            late_starts: rng.one_in(2),
            checks_rules: false,
            seed,
        }
    }

    fn correct_inputs<R: Rule<Input = u64>>(setup: &Setup<R>) -> Vec<u64> {
        let correct = setup.roles.iter().filter_map(|role| match role {
            Role::Correct(input) => Some(*input),
            _ => None,
        });
        correct.collect()
    }

    fn all_equal(inputs: &[u64]) -> bool {
        inputs.iter().all(|input| *input == inputs[0])
    }

    // Obligation: a decided value is the input of a correct validator. So
    // with equal inputs only EMPTY could break unanimity.
    fn is_valid_exact(value: &Choice<u64>, inputs: &[u64]) -> bool {
        match value {
            Choice::Value(value) => inputs.contains(value),
            Choice::Empty => !all_equal(inputs),
        }
    }

    fn is_valid_range(value: &u64, inputs: &[u64]) -> bool {
        (inputs.iter().min()..=inputs.iter().max()).contains(&Some(value))
    }

    // the inputs of random_inputs, EMPTY, and a value no correct one has
    fn exact_palette() -> Vec<Choice<u64>> {
        let values = [20, 21, 22, 24, 99].map(Choice::Value);
        values.into_iter().chain([Choice::Empty]).collect()
    }

    const RANGE_PALETTE: [u64; 7] = [0, 19, 20, 21, 23, 25, 99];

    // stakes, and the number of seeds
    const TABLES: [(&[u64], u64); 5] = [
        (&EQUAL_4, 400),
        (&EQUAL_7, 400),
        (&WEIGHTED, 400),
        (&[1; 10], 60),
        (&[1; 13], 30),
    ];

    // Of n = 3f+1 validators f are faulty. They lead the views after `to`,
    // as far as they are enough for that.
    fn push_setup<R: Rule<Input = u64>>(f: usize, to: View, seed: u64) -> Setup<R> {
        let mut rng = Rng(!seed);
        let n = 3 * f + 1;
        let mut roles: Vec<_> = (0..n as u64)
            .map(|i| Role::Correct(20 + 2 * (1 + i) * rng.below(2)))
            .collect();
        let first = to as usize;
        roles[first..]
            .iter_mut()
            .take(f)
            .for_each(|role| *role = Role::Faulty);

        let correct = (0..n).filter(|node| !matches!(roles[*node], Role::Faulty));
        let mut ahead: Vec<_> = correct.collect();
        while ahead.len() > f + 1 {
            ahead.remove(rng.below(ahead.len() as u64) as usize);
        }
        let favoured = rng.pick(&ahead);
        roles[favoured] = Role::Correct(20);
        Setup {
            attack: Attack::Push(Push {
                ahead,
                favoured,
                to,
                value: R::from_input(20),
            }),
            stakes: vec![1; n],
            roles,
            palette: Vec::new(),
            stabilization: 30 * DELTA_MS,
            delay: None,
            repeat: REPEAT,
            loss: None,
            crashes: rng.one_in(3),
            late_starts: false,
            checks_rules: false,
            seed,
        }
    }

    fn check_push<R: Rule<Input = u64>>(is_valid: impl Fn(&R::Value, &[u64]) -> bool) {
        let mut pushed = [0; 4];
        for f in 1..=4 {
            for to in 1..=3 {
                for seed in 0..20 {
                    let setup = push_setup::<R>(f, to, seed);
                    let inputs = correct_inputs(&setup);
                    let outcome = Network::new(setup).run();
                    assert!(
                        is_valid(&outcome.value, &inputs),
                        "f {f} to {to} seed {seed}"
                    );
                    pushed[to as usize] += usize::from(outcome.entered_unstable >= to);
                }
            }
        }
        // the push succeeds in most of the 80 runs each
        assert!(pushed[1..].iter().all(|runs| *runs > 40), "{pushed:?}");
    }

    // More than one view behind the others, a validator gets no CANDIDATE
    // for its inputs from them: only SAFE brings it on.
    #[test]
    fn validators_left_behind_catch_up() {
        check_push::<Exact<u64>>(is_valid_exact);
        check_push::<InRange<u64>>(is_valid_range);
    }

    // The victim has the lowest input, and the lies lie between it and the
    // others: with f higher votes the highest lie is the middle.
    fn flap_setup(f: usize, seed: u64) -> Setup<InRange<u64>> {
        let mut rng = Rng(!seed);
        let n = 3 * f + 1;
        let mut order: Vec<_> = (0..n).collect();
        for last in (1..n).rev() {
            order.swap(last, rng.below(last as u64 + 1) as usize);
        }
        let mut roles: Vec<_> = (0..n as u64).map(|i| Role::Correct(1000 + i)).collect();
        let victim = order[0];
        roles[victim] = Role::Correct(0);
        for faulty in &order[1..=f] {
            roles[*faulty] = Role::Faulty;
        }
        Setup {
            attack: Attack::Flap(Flap {
                victim,
                near: order[f + 1..=2 * f].to_vec(),
                lies: (1..1000).collect(),
            }),
            stakes: vec![1; n],
            roles,
            palette: Vec::new(),
            stabilization: 4 * DELTA_MS * (3 * n as u64),
            delay: None,
            repeat: REPEAT,
            loss: None,
            crashes: false,
            late_starts: false,
            checks_rules: false,
            seed,
        }
    }

    #[test]
    fn restarts_under_changing_votes_do_not_stall() {
        for f in 1..=3 {
            for seed in 0..20 {
                let setup = flap_setup(f, seed);
                let inputs = correct_inputs(&setup);
                let outcome = Network::new(setup).run();
                assert!(is_valid_range(&outcome.value, &inputs), "f {f} seed {seed}");
                // more often than a sender may name values
                assert!(outcome.restarts > 2 * (3 * f + 1));
                assert_eq!(outcome.entered_unstable, DUMMY_VIEW);
            }
        }
    }

    // Every link is within Delta all the time, or from the stabilization on.
    fn near_setup<R: Rule<Input = u64>>(
        attack: Near,
        f: usize,
        input: fn(u64) -> u64,
        stabilization: u64,
    ) -> Setup<R> {
        let mut roles: Vec<_> = (0..3 * f as u64 + 1)
            .map(|i| Role::Correct(20 + input(i)))
            .collect();
        for i in 1..=f {
            roles[3 * i] = Role::Faulty;
        }
        let mut setup = steady::<R>(roles, &[], attack.far);
        setup.attack = Attack::Near(attack);
        setup.stabilization = stabilization;
        setup
    }

    // equal inputs, others from afar, two camps, all different
    const PATTERNS: [fn(u64) -> u64; 4] = [|_| 0, |i| i % 3 / 2, |i| i % 2, |i| i];

    fn check_near<R: Rule<Input = u64>>(attack: Near) {
        for f in 1..=4 {
            for (pattern, input) in PATTERNS.into_iter().enumerate() {
                for stabilization in [0, 2 * DELTA_MS] {
                    let setup = near_setup::<R>(attack, f, input, stabilization);
                    let outcome = Network::new(setup).run();
                    assert!(
                        outcome.last <= ms(stabilization + 10 * DELTA_MS),
                        "{attack:?} f {f} pattern {pattern}: decided at {:?}",
                        outcome.last
                    );
                    if pattern == 0 {
                        assert!(outcome.value == R::from_input(20));
                    }
                }
            }
        }
    }

    // The group is ready to pass its views before the votes of the others
    // arrive, and the timer holds it back.
    #[test]
    fn votes_from_afar_decide() {
        far_groups(false).for_each(check_near_both);
    }

    #[test]
    fn votes_from_afar_decide_with_changing_groups() {
        far_groups(true).for_each(check_near_both);
    }

    fn check_near_both(near: Near) {
        check_near::<Exact<u64>>(near);
        check_near::<InRange<u64>>(near);
    }

    fn far_groups(rotates: bool) -> impl Iterator<Item = Near> {
        [false, true].into_iter().flat_map(move |uneven| {
            [(1, 60), (1, DELTA_MS), (5, DELTA_MS)].map(|(close, far)| Near {
                rotates,
                close,
                far,
                uneven,
            })
        })
    }

    // what the random runs covered, so that they cannot go soft unnoticed
    #[derive(Default)]
    struct Coverage {
        restarts: usize,
        lost_writes: usize,
        cut_calls: usize,
        decided_late: usize,
        decided_empty: usize,
        views_after: View,
    }

    impl Coverage {
        fn add<V>(&mut self, outcome: &Outcome<V>) {
            self.restarts += outcome.restarts;
            self.lost_writes += outcome.lost_writes;
            self.cut_calls += outcome.cut_calls;
            self.decided_late += usize::from(outcome.last_view > 1);
            self.views_after += outcome.views_after;
        }

        // of 1290 runs
        fn check(&self) {
            assert!(self.restarts > 100);
            assert!(self.lost_writes > 100);
            assert!(self.cut_calls > 100);
            assert!(self.decided_late > 100);
            assert!(self.views_after > 1290);
        }
    }

    #[test]
    fn exact_agrees_terminates_and_is_valid() {
        let mut coverage = Coverage::default();
        for (stakes, seeds) in TABLES {
            for seed in 0..seeds {
                let setup = random_setup::<Exact<u64>>(stakes, &exact_palette(), seed);
                let inputs = correct_inputs(&setup);
                let outcome = Network::new(setup).run();
                assert!(is_valid_exact(&outcome.value, &inputs), "seed {seed}");
                coverage.decided_empty += usize::from(outcome.value == Choice::Empty);
                coverage.add(&outcome);
            }
        }
        coverage.check();
        assert!(coverage.decided_empty > 100);
    }

    #[test]
    fn in_range_agrees_terminates_and_stays_in_the_range() {
        let mut coverage = Coverage::default();
        for (stakes, seeds) in TABLES {
            for seed in 0..seeds {
                let setup = random_setup::<InRange<u64>>(stakes, &RANGE_PALETTE, seed);
                let inputs = correct_inputs(&setup);
                let outcome = Network::new(setup).run();
                assert!(is_valid_range(&outcome.value, &inputs), "seed {seed}");
                coverage.add(&outcome);
            }
        }
        coverage.check();
    }

    fn check_rules<R: Rule<Input = u64>>(palette: &[R::Value]) {
        let mut restarts = 0;
        for (stakes, _) in TABLES {
            for seed in 0..12 {
                let mut setup = random_setup::<R>(stakes, palette, seed);
                setup.checks_rules = true;
                restarts += Network::new(setup).run().restarts;
            }
        }
        for seed in 0..4 {
            let mut setup = push_setup::<R>(2, 3, seed);
            setup.checks_rules = true;
            restarts += Network::new(setup).run().restarts;
        }
        assert!(restarts > 20);
    }

    #[test]
    fn a_call_leaves_no_rule_to_apply() {
        check_rules::<Exact<u64>>(&exact_palette());
        check_rules::<InRange<u64>>(&RANGE_PALETTE);
    }

    #[test]
    #[should_panic(expected = "view 3 may decide")]
    fn a_faulty_validator_may_complete_a_quorum() {
        let mut roles = vec![Role::Correct(20); 4];
        roles[0] = Role::Faulty;
        let mut network = Network::new(steady::<InRange<u64>>(roles, &[], 1));
        for node in [1, 2] {
            let vote = message(Step::Vote2, 3, 21);
            network.node(node).log.push(vote);
        }
        network.check_quorums(&20);
    }

    #[test]
    fn a_run_is_deterministic() {
        let run = || {
            let setup = random_setup::<Exact<u64>>(&EQUAL_7, &exact_palette(), 5);
            let outcome = Network::new(setup).run();
            (outcome.value, outcome.last)
        };
        assert_eq!(run(), run());
    }

    fn steady<R: Rule>(roles: Vec<Role<R::Input>>, palette: &[R::Value], delay: u64) -> Setup<R> {
        Setup {
            attack: Attack::Equivocate,
            stakes: vec![1; roles.len()],
            roles,
            palette: palette.to_vec(),
            stabilization: 0,
            delay: Some(delay),
            repeat: REPEAT,
            loss: None,
            crashes: false,
            late_starts: false,
            checks_rules: false,
            seed: 1,
        }
    }

    #[test]
    fn equal_inputs_decide_after_two_message_delays() {
        for (n, f) in [(4, 1), (7, 2)] {
            let mut roles = vec![Role::Correct(20); n];
            roles[..f].fill(Role::Faulty);
            for delay in [1, DELTA_MS] {
                let exact = steady::<Exact<u64>>(roles.clone(), &exact_palette(), delay);
                let outcome = Network::new(exact).run();
                assert_eq!(outcome.value, Choice::Value(20));
                assert_eq!(
                    (outcome.last, outcome.last_view),
                    (ms(2 * delay), DUMMY_VIEW)
                );

                let range = steady::<InRange<u64>>(roles.clone(), &RANGE_PALETTE, delay);
                let outcome = Network::new(range).run();
                assert_eq!(outcome.value, 20);
                assert_eq!(
                    (outcome.last, outcome.last_view),
                    (ms(2 * delay), DUMMY_VIEW)
                );
            }
        }
    }

    #[test]
    fn an_offline_leader_costs_two_delta() {
        let delay = 10;
        // the dummy timer, and SAFE leads to the entry of view 1
        let entry = 2 * DELTA_MS + delay;
        let decided_at = |offline: usize| {
            let mut roles = vec![Role::Correct(20); 4];
            roles[3] = Role::Correct(21);
            roles[offline] = Role::Offline;
            let setup = steady::<Exact<u64>>(roles, &[], delay);
            let outcome = Network::new(setup).run();
            assert_eq!(outcome.value, Choice::Value(20));
            assert_eq!(outcome.last_view, 1);
            outcome.last
        };
        // VOTE-1 at the timeout of rule C, and VOTE-2
        assert_eq!(decided_at(0), ms(entry + 2 * DELTA_MS + 2 * delay));
        // with its leader: PROPOSAL, VOTE-1 and VOTE-2
        assert_eq!(decided_at(1), ms(entry + 3 * delay));
    }

    // how long after the stabilization the last correct validator decided
    #[derive(Default)]
    struct Latencies {
        // ms
        decided: Vec<u64>,
        stalls: Vec<String>,
    }

    impl Latencies {
        fn add<R: Rule>(&mut self, name: String, setup: Setup<R>) {
            let stable = setup.stabilization;
            let mut network = Network::new(setup);
            if !network.run_to_decision() {
                self.stalls.push(name);
                return;
            }
            let nodes = network.nodes.iter().flatten();
            let decided = nodes.filter_map(|node| Some(node.decision.as_ref()?.0));
            let last = decided.max().expect("a correct validator");
            let since = last.saturating_sub_delta(TimestampDelta::from_millis(stable));
            self.decided.push((since.as_nanos() / 1_000_000) as u64);
        }

        fn print(mut self, name: &str) {
            self.decided.sort_unstable();
            let at = |percent: usize| self.decided[(self.decided.len() - 1) * percent / 100];
            println!(
                "{name}: {} decided, in ms: median {} p99 {} max {}; {} stalls {:?}",
                self.decided.len(),
                at(50),
                at(99),
                at(100),
                self.stalls.len(),
                self.stalls.iter().take(5).collect::<Vec<_>>()
            );
        }
    }

    // mcp_test repeats every 500 ms with a Delta of 150 ms
    #[test]
    #[ignore = "a measurement: --ignored --nocapture"]
    fn latency_by_repeat_interval_and_loss() {
        for loss in [None, Some(50), Some(10), Some(5)] {
            for repeat in [REPEAT, 34 * DELTA_MS / 10] {
                let name = |attack: &str| format!("loss {loss:?} repeat {repeat} {attack}");
                measure::<Exact<u64>>(&name("exact"), &exact_palette(), repeat, loss);
                measure::<InRange<u64>>(&name("range"), &RANGE_PALETTE, repeat, loss);
                let mut flap = Latencies::default();
                for f in 1..=3 {
                    for seed in 0..20 {
                        let setup = flap_setup(f, seed);
                        let setup = Setup {
                            repeat,
                            loss,
                            ..setup
                        };
                        flap.add(format!("f {f} seed {seed}"), setup);
                    }
                }
                flap.print(&name("range flap"));
            }
        }
    }

    fn measure<R: Rule<Input = u64>>(
        name: &str,
        palette: &[R::Value],
        repeat: u64,
        loss: Option<u64>,
    ) {
        let mut random = Latencies::default();
        for (stakes, seeds) in TABLES {
            for seed in 0..seeds {
                let setup = random_setup::<R>(stakes, palette, seed);
                let setup = Setup {
                    repeat,
                    loss,
                    ..setup
                };
                random.add(format!("{stakes:?} seed {seed}"), setup);
            }
        }
        random.print(&format!("{name} random"));

        let mut push = Latencies::default();
        for f in 1..=4 {
            for to in 1..=3 {
                for seed in 0..20 {
                    let setup = push_setup::<R>(f, to, seed);
                    let setup = Setup {
                        repeat,
                        loss,
                        ..setup
                    };
                    push.add(format!("f {f} to {to} seed {seed}"), setup);
                }
            }
        }
        push.print(&format!("{name} push"));

        let mut near = Latencies::default();
        for attack in far_groups(false).chain(far_groups(true)) {
            for f in 1..=4 {
                for (pattern, input) in PATTERNS.into_iter().enumerate() {
                    for stabilization in [0, 2 * DELTA_MS] {
                        let setup = near_setup::<R>(attack, f, input, stabilization);
                        let setup = Setup {
                            repeat,
                            loss,
                            ..setup
                        };
                        let name = format!("{attack:?} f {f} pattern {pattern} {stabilization}");
                        near.add(name, setup);
                    }
                }
            }
        }
        near.print(&format!("{name} near"));
    }
}

mod cost {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::{coda::Coda, message::DUMMY_VIEW, rule::InRange};

    const N: usize = 200;
    const FAULTY: usize = 66;
    const FAR: View = 1000;

    fn time_of(coda: &mut Coda<InRange<u64>>, sender: usize, said: CodaMessage<u64>) -> Duration {
        let start = Instant::now();
        coda.handle_message(ms(0), index(sender), said);
        start.elapsed()
    }

    // the mean over 40 correct senders
    fn mean_time_of(coda: &mut Coda<InRange<u64>>, step: Step, view: View) -> Duration {
        let senders = 100..140;
        let times = senders.map(|sender| time_of(coda, sender, message(step, view, 7)));
        times.sum::<Duration>() / 40
    }

    // Each faulty validator names as many values as it can in the future
    // views it can keep, views of its own or the same for all.
    #[test]
    #[ignore = "a measurement: --ignored --nocapture"]
    fn one_message_under_a_flood() {
        for shared in [false, true] {
            let mut coda = Coda::new(config(&[1; N], N - 1));
            let start = Instant::now();
            let mut flood = 0;
            let mut last = Duration::ZERO;
            'fill: for value in 0..2 * N {
                for sender in 0..FAULTY {
                    for view in 0..2 {
                        for (step, ahead) in [(Step::Candidate, 1), (Step::Safe, 0)] {
                            let own = if shared { 0 } else { 2 * sender };
                            let view = FAR + (own + view) as View + ahead;
                            let value = (1000 * value + sender) as u64 + 8;
                            last = time_of(&mut coda, sender, message(step, view, value));
                            flood += 1;
                        }
                    }
                }
                if start.elapsed() > Duration::from_secs(60) {
                    break 'fill;
                }
            }
            println!(
                "shared {shared}: {flood} messages in {:?}, the last {last:?}",
                start.elapsed()
            );
            for (step, view) in [
                (Step::Vote2, DUMMY_VIEW),
                (Step::Safe, FAR),
                (Step::Candidate, FAR + 1),
            ] {
                let mean = mean_time_of(&mut coda, step, view);
                println!("  a correct {step:?} of view {view}: {mean:?}");
            }
        }
    }
}
