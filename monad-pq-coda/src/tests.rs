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

use super::{
    coda::CodaConfig,
    message::{CodaMessage, Step, View},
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

mod rules {
    use super::*;
    use crate::{
        coda::{Coda, CodaOutput},
        message::{
            Choice, CodaPersist, CountedVote, DUMMY_VIEW,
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
            let changed = before != *self.coda.persistent();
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
            let recorded = &self.coda.persistent().sent;
            assert_eq!(recorded[before.sent.len()..], sent);
            let newly_decided = self.coda.decided().filter(|_| before.decided.is_none());
            assert_eq!(
                decided.iter().collect::<Vec<_>>(),
                Vec::from_iter(newly_decided)
            );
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

        // what the recovered instance puts out: everything again
        fn restart(&mut self) {
            let record = self.coda.persistent().clone();
            self.recover(record);
        }

        fn restart_without_counted_votes(&mut self) {
            let mut record = self.coda.persistent().clone();
            record.counted.clear();
            self.recover(record);
        }

        fn recover(&mut self, record: CodaPersist<R::Value>) {
            let config = self.coda.config().clone();
            self.coda = Coda::recover(config, record.clone(), self.now);
            let outputs: Vec<_> = std::iter::from_fn(|| self.coda.poll()).collect();
            let sent = record.sent.iter().cloned().map(CodaOutput::Broadcast);
            let decided = record.decided.clone().map(CodaOutput::Decide);
            assert_eq!(outputs, Vec::from_iter(sent.chain(decided)));
            assert_eq!(self.coda.persistent(), &record);
        }
    }

    fn exact(n: usize, me: usize) -> Probe<Exact<u64>> {
        Probe::with_stakes(&vec![1; n], me)
    }

    #[test]
    fn the_input_is_voted_for_once() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.start(1), [message(Vote1, DUMMY_VIEW, A)]);
        assert_eq!(probe.start(2), []);
        probe.restart();
        assert_eq!(probe.start(2), []);
    }

    #[test]
    fn a_node_takes_part_before_its_start() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0], Vote1, 0, A), []);
        assert_eq!(probe.hear([1], Vote1, 0, A), [message(Candidate, 1, A)]);
        assert_eq!(probe.hear([2], Vote1, 0, A), [message(Vote2, 0, A)]);
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.fire(200), [message(Vote1, 1, A)]);
        assert_eq!(probe.start(2), [message(Vote1, 0, B)]);
    }

    #[test]
    fn a_late_start_still_votes_and_decides_in_the_dummy_view() {
        let mut probe = exact(4, 3);
        probe.hear([0, 1], Safe, 5, A);
        probe.hear([0], Vote1, 0, B);
        assert_eq!(
            probe.start(2),
            [message(Vote1, 0, B), message(Candidate, 1, B)]
        );
        assert_eq!(probe.hear([1], Vote1, 0, B), [message(Vote2, 0, B)]);
        probe.hear([0, 1], Vote2, 0, B);
        assert_eq!(probe.coda.decided(), Some(&B));
    }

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

        // a second quorum, of a later view, is no second decision
        probe.hear([0, 1], Safe, 1, A);
        probe.hear([0, 1, 2], Vote2, 1, A);
        assert_eq!(probe.coda.decided(), Some(&A));
    }

    #[test]
    fn second_votes_of_different_views_do_not_add_up() {
        let mut probe = exact(4, 3);
        probe.hear([0, 1], Vote2, 0, A);
        probe.hear([2], Vote2, 1, A);
        assert_eq!(probe.coda.decided(), None);
    }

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

    #[test]
    fn a_validator_alone_decides_and_stops() {
        for stakes in [vec![1], vec![9, 1, 1]] {
            let mut probe = Probe::<Exact<u64>>::with_stakes(&stakes, 0);
            let sent = probe.start(1);
            assert!(sent.contains(&message(Vote2, 0, A)));
            assert_eq!(probe.coda.decided(), Some(&A));
            assert_eq!(probe.coda.next_due(), None);
            probe.restart();
        }
    }

    #[test]
    fn safe_follows_2f_plus_1_candidates() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 1], Candidate, 1, A), []);
        assert_eq!(probe.hear([2], Candidate, 1, B), []);
        assert_eq!(probe.hear([2], Candidate, 1, A), [message(Safe, 1, A)]);
        // several values may be safe, each is said once
        assert_eq!(probe.hear([0, 1], Candidate, 1, B), [message(Safe, 1, B)]);
        assert_eq!(probe.hear([1, 2], Safe, 1, A), []);
    }

    #[test]
    fn safe_follows_f_plus_1_safe() {
        let mut probe = exact(7, 6);
        assert_eq!(probe.hear([0, 1], Safe, 1, A), []);
        assert_eq!(probe.hear([2, 3], Safe, 1, B), []);
        assert_eq!(probe.hear([2], Safe, 1, A), [message(Safe, 1, A)]);
        assert_eq!(probe.coda.next_due(), None);
        // the own SAFE is the fifth
        probe.hear([3], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), Some(ms(400)));
    }

    #[test]
    fn the_leader_proposes_and_votes_at_the_entry() {
        let mut probe = exact(4, 0);
        assert_eq!(probe.hear([1], Safe, 1, A), []);
        let expected = [Safe, Proposal, Vote1].map(|step| message(step, 1, A));
        assert_eq!(probe.hear([2], Safe, 1, A), expected);
        assert_eq!(probe.coda.next_due(), None);
        // a second safe value is not proposed
        assert_eq!(probe.hear([1, 2, 3], Safe, 1, B), [message(Safe, 1, B)]);
    }

    #[test]
    fn a_proposal_and_its_safe_messages_come_in_any_order() {
        // before the entry, for which the seven validators need five SAFE
        let voted = [message(Safe, 1, A), message(Vote1, 1, A)];
        let mut probe = exact(7, 6);
        probe.hear([0], Proposal, 1, A);
        assert_eq!(probe.hear([1, 2], Safe, 1, A), []);
        assert_eq!(probe.hear([3], Safe, 1, A), voted);

        let mut probe = exact(7, 6);
        assert_eq!(probe.hear([1, 2, 3], Safe, 1, A), voted[..1]);
        assert_eq!(probe.hear([0], Proposal, 1, A), voted[1..]);

        // no timer after the first vote
        probe.hear([4, 5], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), None);
    }

    #[test]
    fn a_proposal_without_safe_messages_gets_no_vote() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0], Proposal, 1, B), []);
        assert_eq!(probe.hear([1, 2], Safe, 1, A), [message(Safe, 1, A)]);
        assert_eq!(probe.fire(400), [message(Vote1, 1, A)]);
    }

    #[test]
    fn only_the_leader_proposes_and_only_once() {
        let mut probe = exact(4, 3);
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.hear([1, 2], Proposal, 1, A), []);
        // the first proposal counts, whatever follows
        assert_eq!(probe.hear([0], Proposal, 1, B), []);
        assert_eq!(probe.hear([0], Proposal, 1, A), []);
        assert_eq!(
            probe.hear([1, 2], Safe, 1, B),
            [message(Safe, 1, B), message(Vote1, 1, B)]
        );
    }

    #[test]
    fn one_first_vote_per_view() {
        let mut probe = exact(4, 3);
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.fire(200), [message(Vote1, 1, A)]);
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.fire(400), []);
        assert_eq!(probe.hear([0], Proposal, 1, A), []);

        // and none after a restart, though the view is entered again
        probe.restart();
        assert_eq!(probe.hear([0], Proposal, 1, B), []);
        assert_eq!(probe.hear([1, 2], Safe, 1, B), [message(Safe, 1, B)]);
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.fire(1000), []);
    }

    #[test]
    fn a_silent_leader_costs_two_delta() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.coda.next_due(), None);
        assert_eq!(probe.fire(50), []);
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), Some(ms(250)));
        // a later safe value does not replace the one of the entry
        probe.hear([1, 2], Safe, 1, B);
        assert_eq!(probe.fire(249), []);
        assert_eq!(probe.fire(250), [message(Vote1, 1, A)]);
        assert_eq!(probe.coda.next_due(), None);
    }

    #[test]
    fn a_leader_heard_in_the_view_has_four_delta() {
        for step in [Proposal, Vote1, Vote2, Safe] {
            // C is not safe, so that a proposal of it gets no vote
            let mut after = exact(4, 3);
            after.hear([1, 2], Safe, 1, A);
            assert_eq!(after.coda.next_due(), Some(ms(200)));
            after.hear([0], step, 1, C);
            assert_eq!(after.coda.next_due(), Some(ms(400)), "{step:?}");
            assert_eq!(after.fire(399), []);
            assert_eq!(after.fire(400), [message(Vote1, 1, A)]);

            let mut before = exact(4, 3);
            before.hear([0], step, 1, C);
            before.hear([1, 2], Safe, 1, A);
            assert_eq!(before.coda.next_due(), Some(ms(400)), "{step:?}");
        }
    }

    #[test]
    fn a_leader_heard_only_outside_the_view_is_silent() {
        let mut probe = exact(4, 3);
        probe.hear([0], Vote1, 0, A);
        probe.hear([0], Vote2, 0, A);
        probe.hear([0], Candidate, 1, A);
        probe.hear([0], Safe, 2, A);
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
    }

    #[test]
    fn the_previous_view_stays_live() {
        let mut probe = exact(4, 3);
        probe.hear([1, 2], Safe, 1, A);
        probe.now = ms(50);
        probe.hear([2, 0], Safe, 2, B);
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
        assert_eq!(probe.fire(200), [message(Vote1, 1, A)]);
        assert_eq!(probe.coda.next_due(), Some(ms(250)));
        assert_eq!(
            probe.hear([0, 1], Vote1, 1, A),
            [message(Candidate, 2, A), message(Vote2, 1, A)]
        );
        probe.hear([0, 1], Vote2, 1, A);
        assert_eq!(probe.coda.decided(), Some(&A));
    }

    #[test]
    fn the_previous_view_may_be_entered_late() {
        let mut probe = exact(4, 0);
        probe.hear([1, 2], Safe, 2, A);
        let expected = [Safe, Proposal, Vote1].map(|step| message(step, 1, B));
        assert_eq!(probe.hear([1, 2], Safe, 1, B), expected);
        // the current view is still 2: a message for view 1 counts
        assert_eq!(probe.hear([1], Vote1, 1, B), [message(Candidate, 2, B)]);
    }

    #[test]
    fn a_view_far_behind_stays_open() {
        let mut probe = exact(4, 3);
        probe.hear([1, 2], Safe, 1, A);
        probe.now = ms(10);
        for view in [2, 3, 50] {
            probe.hear([0, 1], Safe, view, B);
        }
        // its timer runs, its votes count, and it decides
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
        assert_eq!(probe.fire(200), [message(Vote1, 1, A)]);
        assert_eq!(probe.coda.next_due(), Some(ms(210)));
        assert_eq!(
            probe.hear([0, 1], Vote1, 1, A),
            [message(Candidate, 2, A), message(Vote2, 1, A)]
        );
        probe.hear([0, 1], Vote2, 1, A);
        assert_eq!(probe.coda.decided(), Some(&A));
    }

    #[test]
    fn a_view_jumped_over_works_like_any_other() {
        let mut probe = exact(4, 3);
        probe.hear([0, 1], Safe, 50, A);
        // this node leads view 4
        let expected = [Safe, Proposal, Vote1].map(|step| message(step, 4, B));
        assert_eq!(probe.hear([0, 1], Safe, 4, B), expected);
        probe.hear([1], Proposal, 6, B);
        let expected = [Safe, Vote1].map(|step| message(step, 6, B));
        assert_eq!(probe.hear([0, 1], Safe, 6, B), expected);
        assert_eq!(probe.hear([0], Vote1, 20, B), []);
        assert_eq!(probe.hear([1], Vote1, 20, B), [message(Candidate, 21, B)]);
        assert_eq!(probe.coda.current_view(), 50);
        // and has no limit of views per sender
        for view in 1..50 {
            probe.hear([0], Vote2, view, A);
        }
        probe.hear([1, 2], Vote2, 1, A);
        assert_eq!(probe.coda.decided(), Some(&A));
    }

    #[test]
    fn a_view_that_was_reached_is_not_evicted() {
        let mut probe = exact(4, 3);
        for view in 1..=4 {
            probe.hear([0], Vote2, view, A);
        }
        probe.hear([1, 2], Safe, 4, A);
        for view in 5..=9 {
            probe.hear([0], Vote2, view, A);
        }
        probe.hear([1, 2], Vote2, 1, A);
        assert_eq!(probe.coda.decided(), Some(&A));
    }

    #[test]
    fn a_jump_frees_every_vote_up_to_the_next_view() {
        let mut probe = exact(4, 3);
        for view in [3, 4, 5, 6] {
            assert_eq!(probe.hear(0..3, Vote1, view, A), []);
        }
        let voted = |view| [message(Vote2, view, A), message(Candidate, view + 1, A)];
        let sent = probe.hear([0, 1], Safe, 4, A);
        // this node leads view 4
        let entered = [Safe, Proposal, Vote1].map(|step| message(step, 4, A));
        assert_eq!(sent.len(), entered.len() + 6);
        for said in [&entered[..], &voted(3), &voted(4), &voted(5)].concat() {
            assert!(sent.contains(&said), "{said:?}");
        }
    }

    #[test]
    fn a_node_jumps_to_the_newest_view() {
        let mut probe = exact(4, 3);
        probe.start(1);
        for view in 1..9 {
            probe.hear([0], Safe, view, A);
        }
        assert_eq!(probe.hear([0], Safe, 9, A), []);
        assert_eq!(probe.hear([1], Safe, 9, A), [message(Safe, 9, A)]);
        // validator 0 leads view 9 and was heard
        assert_eq!(probe.coda.next_due(), Some(ms(400)));
        // view 8 is led by this node
        let expected = [Safe, Proposal, Vote1].map(|step| message(step, 8, A));
        assert_eq!(probe.hear([1], Safe, 8, A), expected);
        // what was evicted counts when it is repeated
        assert_eq!(probe.hear([1], Safe, 2, A), []);
        assert_eq!(probe.hear([0], Safe, 2, A), [message(Safe, 2, A)]);
    }

    #[test]
    fn the_highest_four_future_views_of_a_sender_are_kept() {
        let heard_five = || {
            let mut probe = exact(4, 3);
            for view in [3, 2, 5, 6, 4] {
                assert_eq!(probe.hear([0], Safe, view, A), []);
            }
            assert_eq!(probe.coda.num_views(), 4);
            probe
        };
        for view in 3..=6 {
            let sent = heard_five().hear([1], Safe, view, A);
            assert_eq!(sent[0], message(Safe, view, A));
        }
        // view 2 was evicted, and is refused while the others are kept
        assert_eq!(heard_five().hear([1, 0], Safe, 2, A), []);

        // the limit is on views, not on messages, and on each sender
        let mut probe = heard_five();
        assert_eq!(probe.hear([0, 1], Candidate, 3, A), []);
        assert_eq!(probe.hear([2], Candidate, 3, A)[0], message(Safe, 3, A));
    }

    #[test]
    fn votes_reach_one_view_above_the_current_one() {
        let mut probe = exact(4, 3);
        // in view 1 before any entry
        let sent = probe.hear(0..3, Vote1, 1, A);
        assert_eq!(sent, [message(Candidate, 2, A), message(Vote2, 1, A)]);

        // in view 2 everything waits
        assert_eq!(probe.hear(0..3, Vote1, 2, A), []);
        assert_eq!(probe.hear([1], Proposal, 2, B), []);
        assert_eq!(probe.hear([1], Safe, 1, A), []);
        // until view 1 is entered
        assert_eq!(
            probe.hear([2], Safe, 1, A),
            [
                message(Safe, 1, A),
                message(Vote2, 2, A),
                message(Candidate, 3, A),
            ]
        );
    }

    #[test]
    fn no_vote_for_a_proposal_two_views_ahead() {
        let mut probe = exact(7, 6);
        probe.hear([1], Proposal, 2, A);
        assert_eq!(probe.hear([1, 2, 3], Safe, 2, A), [message(Safe, 2, A)]);
        // the entry of view 1, whose leader is silent, frees the vote
        assert_eq!(probe.hear([1, 2, 3], Safe, 1, B), [message(Safe, 1, B)]);
        assert_eq!(probe.hear([4], Safe, 1, B), [message(Vote1, 2, A)]);
    }

    #[test]
    fn second_votes_decide_in_any_view_kept() {
        let mut probe = exact(4, 3);
        probe.hear(0..3, Vote2, 4, A);
        assert_eq!(probe.coda.decided(), Some(&A));
    }

    #[test]
    fn an_eviction_takes_every_message_of_the_sender() {
        let mut probe = exact(4, 3);
        for step in [Proposal, Vote1, Vote2, Candidate, Safe] {
            probe.hear([0], step, 1, A);
        }
        probe.hear([2], Vote1, 1, B);
        for view in 2..=5 {
            probe.hear([0], Safe, view, A);
        }
        for step in [Vote1, Candidate, Safe] {
            assert_eq!(probe.hear([1], step, 1, A), []);
        }
        // the proposal is gone, and the leader is not heard
        assert_eq!(probe.hear([2], Safe, 1, A), [message(Safe, 1, A)]);
        assert_eq!(probe.coda.next_due(), Some(ms(200)));
    }

    #[test]
    fn a_sender_that_names_ever_higher_views_takes_no_more_memory() {
        let mut probe = exact(4, 3);
        for view in 1..2000 {
            for step in [Vote1, Vote2, Candidate, Safe] {
                probe.hear([0], step, view, A);
            }
            assert!(probe.coda.num_views() <= 4);
        }
        assert!(probe.coda.persistent().sent.is_empty());
    }

    #[test]
    fn the_last_view_overflows_nothing() {
        let last = View::MAX;
        let mut probe = exact(4, 3);
        for step in [Proposal, Vote1, Vote2, Candidate, Safe] {
            probe.hear([0], step, last, A);
        }
        assert_eq!(probe.hear([1, 2], Vote1, last, A), []);
        // the entry; there is no next view for a CANDIDATE
        let expected = [Safe, Vote2].map(|step| message(step, last, A));
        assert_eq!(probe.hear([1], Safe, last, A), expected);
        assert!(probe.coda.next_due().is_some());
        assert_eq!(probe.fire(400), [message(Vote1, last, A)]);
        assert_eq!(probe.hear([1], Vote1, 1, A), []);
        probe.hear([1], Vote2, last, A);
        assert_eq!(probe.coda.decided(), Some(&A));
        probe.restart();
    }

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
        assert_eq!(
            probe.hear(0..2, Vote1, 1, EMPTY),
            [message(Candidate, 2, EMPTY)]
        );
        probe.hear(0..3, Vote2, 0, EMPTY);
        assert_eq!(probe.coda.decided(), Some(&EMPTY));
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

        assert_eq!(probe.hear([0, 0, 0], Candidate, 1, A), []);
        assert_eq!(probe.hear([0, 0, 0], Safe, 1, A), []);
    }

    #[test]
    fn own_messages_are_not_counted_twice() {
        let mut probe = exact(4, 3);
        probe.start(1);
        assert_eq!(probe.hear([3], Vote1, 0, A), []);
        assert_eq!(probe.hear([3], Vote1, 1, B), []);
        assert_eq!(probe.hear([0], Vote1, 1, B), []);
        assert_eq!(probe.hear([0], Vote1, 0, A), [message(Candidate, 1, A)]);
    }

    // The conflict takes a first vote that changes at a restart, one behind
    // no CANDIDATE. The short way there is to lose all the counted votes.
    #[test]
    fn no_second_vote_against_an_own_candidate() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 1], Vote1, 0, B), [message(Candidate, 1, B)]);
        probe.restart_without_counted_votes();
        // two candidates are allowed, the VOTE-2 is not
        assert_eq!(probe.hear(0..3, Vote1, 0, A), [message(Candidate, 1, A)]);

        // now every value has another one against it
        probe.restart_without_counted_votes();
        assert_eq!(probe.hear(0..3, Vote1, 0, B), []);
    }

    #[test]
    fn a_vote_behind_a_candidate_survives_a_restart() {
        let vote = |view, sender, value| CountedVote {
            view,
            sender: index(sender),
            value,
        };
        let mut probe = exact(4, 3);
        probe.start(3);
        probe.hear([0], Vote1, 0, A);
        assert!(probe.coda.persistent().counted.is_empty());
        // the own vote is among the messages sent
        assert_eq!(probe.hear([1], Vote1, 0, A), [message(Candidate, 1, A)]);
        let recorded = [vote(0, 0, A), vote(0, 1, A)];
        assert_eq!(probe.coda.persistent().counted, recorded);

        // what the senders say now does not count
        probe.restart();
        assert_eq!(probe.hear([0, 1], Vote1, 0, B), []);
        assert_eq!(probe.coda.persistent().counted, recorded);
        // a vote without a CANDIDATE is not recorded, and may change
        assert_eq!(probe.hear([2], Vote1, 0, B), [message(Candidate, 1, EMPTY)]);
        let recorded = [&recorded[..], &[vote(0, 2, B)]].concat();
        assert_eq!(probe.coda.persistent().counted, recorded);
        // other views are not concerned
        assert_eq!(probe.hear([0, 1], Vote1, 1, B), [message(Candidate, 2, B)]);
        let recorded = [&recorded[..], &[vote(1, 0, B), vote(1, 1, B)]].concat();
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
    fn a_recorded_vote_survives_an_eviction() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 1], Vote1, 1, A), [message(Candidate, 2, A)]);
        for view in 2..=5 {
            probe.hear([0], Vote1, view, A);
        }
        // the entry of view 1 makes room for its votes again
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.hear([0], Vote1, 1, B), []);
        assert_eq!(probe.hear([2], Vote1, 1, A), [message(Vote2, 1, A)]);
        assert_eq!(probe.coda.persistent().counted.len(), 2);
    }

    #[test]
    fn a_recorded_vote_of_an_unknown_validator_is_ignored() {
        let mut probe = exact(4, 3);
        probe.recover(CodaPersist {
            counted: vec![CountedVote {
                view: 0,
                sender: index(4),
                value: A,
            }],
            ..CodaPersist::default()
        });
        assert_eq!(probe.coda.num_views(), 0);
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
        let sent = &nodes[0].coda.persistent().sent;
        let candidates = sent
            .iter()
            .filter(|said| (said.step, said.view) == (Candidate, 1));
        assert!(candidates.count() <= 4);
    }

    #[test]
    fn a_sender_names_at_most_2n_values() {
        let mut probe = exact(4, 3);
        for value in 0..9 {
            probe.hear([0], Safe, 1, Choice::Value(value));
        }
        let last = Choice::Value(7);
        assert_eq!(probe.hear([1], Safe, 1, last)[0], message(Safe, 1, last));
        assert_eq!(probe.hear([1], Safe, 1, Choice::Value(8)), []);
    }

    #[test]
    fn a_second_vote_for_the_own_candidate_is_allowed() {
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 1], Vote1, 0, B), [message(Candidate, 1, B)]);
        probe.restart();
        assert_eq!(probe.hear(0..3, Vote1, 0, B), [message(Vote2, 0, B)]);
    }

    #[test]
    fn no_candidate_against_the_own_second_vote() {
        let mut probe = exact(4, 3);
        let sent = probe.hear(0..3, Vote1, 0, A);
        assert_eq!(sent, [message(Candidate, 1, A), message(Vote2, 0, A)]);
        probe.restart_without_counted_votes();
        assert_eq!(probe.hear(0..3, Vote1, 0, B), []);

        // EMPTY is another value too
        probe.restart_without_counted_votes();
        probe.hear([0], Vote1, 0, A);
        probe.hear([1], Vote1, 0, B);
        assert_eq!(probe.hear([2], Vote1, 0, C), []);
    }

    #[test]
    fn the_conflict_is_between_neighbouring_views_only() {
        let mut probe = exact(4, 3);
        probe.hear(0..3, Vote1, 0, A);
        assert_eq!(probe.hear([0, 1], Vote1, 1, B), [message(Candidate, 2, B)]);
        let mut probe = exact(4, 3);
        assert_eq!(probe.hear([0, 1], Vote1, 0, B), [message(Candidate, 1, B)]);
        let sent = probe.hear(0..3, Vote1, 1, A);
        assert_eq!(sent, [message(Candidate, 2, A), message(Vote2, 1, A)]);
    }

    #[test]
    fn a_restart_repeats_no_statement() {
        let mut probe = exact(4, 0);
        probe.start(1);
        probe.hear([1, 2], Vote1, 0, A);
        probe.hear([1, 2], Vote2, 0, A);
        probe.hear([1, 2], Candidate, 1, A);
        probe.hear([1, 2], Safe, 1, A);
        let steps: Vec<_> = probe
            .coda
            .persistent()
            .sent
            .iter()
            .map(|m| m.step)
            .collect();
        assert_eq!(steps, [Vote1, Candidate, Vote2, Safe, Proposal, Vote1]);
        assert_eq!(probe.coda.decided(), Some(&A));

        // the same messages again, and a quorum for another proposal
        probe.restart();
        assert_eq!(probe.hear([1, 2], Vote1, 0, A), []);
        assert_eq!(probe.hear([1, 2], Vote2, 0, A), []);
        assert_eq!(probe.hear([1, 2], Candidate, 1, A), []);
        assert_eq!(probe.hear(1..4, Safe, 1, B), [message(Safe, 1, B)]);
    }

    #[test]
    fn a_restart_counts_the_own_messages_and_the_time_from_the_new_entry() {
        let mut probe = exact(4, 3);
        probe.hear([1, 2], Safe, 1, A);
        probe.now = ms(150);
        probe.restart();
        assert_eq!(probe.coda.next_due(), None);
        probe.now = ms(170);
        // with the own SAFE there are three
        probe.hear([1, 2], Safe, 1, A);
        assert_eq!(probe.coda.next_due(), Some(ms(370)));
    }

    #[test]
    fn a_restart_far_from_the_dummy_view_catches_up() {
        let mut probe = exact(4, 3);
        probe.hear([1, 2], Safe, 5, A);
        assert_eq!(probe.fire(400), [message(Vote1, 5, A)]);
        probe.restart();
        assert_eq!(probe.coda.current_view(), 0);
        // view 5 is out of reach of its votes until it is entered again
        assert_eq!(probe.hear([1, 2], Vote1, 5, A), []);
        assert_eq!(probe.hear([1], Safe, 5, A), []);
        // then the own VOTE-1 counts, and is not repeated
        let expected = [message(Vote2, 5, A), message(Candidate, 6, A)];
        assert_eq!(probe.hear([2], Safe, 5, A), expected);
        assert_eq!(probe.coda.next_due(), None);
    }

    // Validators 1, 2, 3 and 12 are faulty and lead views 2 to 4. They let
    // validator 4 alone pass those views, and then go silent. If votes ran
    // ahead with it, their senders would fill the four views that are kept,
    // and the validators behind would drop the SAFE of view 1.
    #[test]
    fn validators_behind_faulty_leaders_in_a_row_catch_up() {
        let ahead = [0, 4, 5, 6, 7];
        let behind = [8, 9, 10, 11];
        let faulty = [1, 2, 3, 12];
        let favoured = 4;
        let mut nodes: Vec<_> = (0..13).map(|me| exact(13, me)).collect();
        for node in ahead {
            nodes[node].start(1);
        }
        for node in behind {
            nodes[node].start(2);
        }
        // each sender repeats all it sent, in order
        let repeat = |nodes: &mut Vec<Probe<Exact<u64>>>, among: &[usize]| {
            for from in among {
                for said in nodes[*from].coda.persistent().sent.clone() {
                    for to in among {
                        nodes[*to].hear([*from], said.step, said.view, said.value);
                    }
                }
            }
        };

        for _ in 0..10 {
            repeat(&mut nodes, &ahead);
            for to in ahead {
                nodes[to].hear(behind, Vote1, 0, B);
                for view in 0..=4 {
                    nodes[to].hear(faulty, Vote1, view, A);
                }
                nodes[to].hear(faulty, Candidate, 1, A);
                nodes[to].hear(faulty, Safe, 1, A);
            }
            for view in 2..=4 {
                nodes[favoured].hear(faulty, Candidate, view, A);
                nodes[favoured].hear(faulty, Safe, view, A);
                nodes[favoured].hear([view as usize - 1], Proposal, view, A);
            }
        }
        for node in ahead {
            assert_eq!(nodes[node].coda.current_view(), 1);
        }
        for node in behind {
            assert_eq!(nodes[node].coda.current_view(), 0);
        }

        let correct = [ahead.as_slice(), &behind].concat();
        for round in 1..=20 {
            repeat(&mut nodes, &correct);
            for node in &correct {
                nodes[*node].fire(round * 1000);
            }
        }
        for node in correct {
            assert_eq!(nodes[node].coda.decided(), Some(&A), "validator {node}");
        }
    }
}

mod network {
    use std::collections::BTreeMap;

    use monad_pq_api::ValidatorSet;

    use super::*;
    use crate::{
        coda::{Coda, CodaOutput},
        message::{Choice, CodaPersist, DUMMY_VIEW},
        rule::{Exact, InRange, Rule},
    };

    const EQUAL_4: [u64; 4] = [1; 4];
    const EQUAL_7: [u64; 7] = [1; 7];
    const WEIGHTED: [u64; 6] = [3, 2, 2, 1, 1, 1];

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
        crashes: bool,
        late_starts: bool,
        // slow: every rule on every view after every call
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
            let repeat = 3 * DELTA_MS * (100 + phase as u64) / 100;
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
            let checks_rules = self.setup.checks_rules;
            if let Some(coda) = self.node(node).coda.as_mut() {
                // a restarted one is new
                if checks_rules {
                    coda.check_rules(now);
                }
                call(coda, now);
                self.release(node);
            }
        }

        fn node(&mut self, node: usize) -> &mut Node<R> {
            self.nodes[node].as_mut().expect("a correct validator")
        }

        // writes the record, then lets the other outputs out
        fn release(&mut self, index: usize) {
            let now = self.now;
            let coda = self.node(index).coda.as_ref();
            let current = coda.map(Coda::current_view).expect("it is up");
            self.entered = self.entered.max(current);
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
                        assert!(node.disk.sent.contains(&message), "sent before written");
                        // so four future views hold all that matters
                        assert!(message.view <= self.entered + 2, "{message:?} runs ahead");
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
            self.release(index);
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
                    self.schedule(3 * DELTA_MS, Event::Repeat(node));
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

        // One event; a delivery goes before a timer of the same time.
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

        // until every correct validator decided, and for some views more
        fn run(mut self) -> Outcome<R::Value> {
            let seed = self.setup.seed;
            let horizon = ms(self.setup.stabilization + 100 * DELTA_MS);
            while !self.all_decided() {
                assert!(self.now < horizon, "seed {seed}: no decision");
                self.step();
            }
            let last_view = self.last_view();
            let end = self.now + TimestampDelta::from_millis(10 * DELTA_MS);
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
                check_sending_rules(&node.disk.sent);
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
                let sent = state.iter().flat_map(|state| &state.disk.sent);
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
            let sent = self.nodes.iter().flatten().flat_map(|node| &node.disk.sent);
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

    // the last rules of the sheet, on everything one validator ever sent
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
        check_push::<Exact<u64>>(|value, inputs| match value {
            Choice::Value(value) => inputs.contains(value),
            Choice::Empty => !all_equal(inputs),
        });
        check_push::<InRange<u64>>(|value, inputs| {
            (inputs.iter().min()..=inputs.iter().max()).contains(&Some(value))
        });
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
                let range = inputs.iter().min()..=inputs.iter().max();
                assert!(range.contains(&Some(&outcome.value)), "f {f} seed {seed}");
                // more often than a sender may name values
                assert!(outcome.restarts > 2 * (3 * f + 1));
                assert_eq!(outcome.entered_unstable, DUMMY_VIEW);
            }
        }
    }

    // Every link is within Delta all the time, or from the stabilization on.
    fn check_near<R: Rule<Input = u64>>(attack: Near) {
        for f in 1..=4 {
            // equal inputs, others from afar, two camps, all different
            let patterns = [|_| 0, |i| i % 3 / 2, |i| i % 2, |i| i];
            for (pattern, input) in patterns.into_iter().enumerate() {
                for stabilization in [0, 2 * DELTA_MS] {
                    let mut roles: Vec<_> = (0..3 * f as u64 + 1)
                        .map(|i| Role::Correct(20 + input(i)))
                        .collect();
                    for i in 1..=f {
                        roles[3 * i] = Role::Faulty;
                    }
                    let mut setup = steady::<R>(roles, &[], attack.far);
                    setup.attack = Attack::Near(attack);
                    setup.stabilization = stabilization;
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

    // The group passes views before the votes of the others arrive.
    #[test]
    fn votes_from_afar_decide_past_views() {
        check_far_votes(false);
    }

    #[test]
    fn votes_from_afar_decide_past_views_of_changing_groups() {
        check_far_votes(true);
    }

    fn check_far_votes(rotates: bool) {
        for uneven in [false, true] {
            for (close, far) in [(1, 60), (1, DELTA_MS), (5, DELTA_MS)] {
                let near = Near {
                    rotates,
                    close,
                    far,
                    uneven,
                };
                check_near::<Exact<u64>>(near);
                check_near::<InRange<u64>>(near);
            }
        }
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
                match outcome.value {
                    // a value has f+1 first votes in its view, so one of a
                    // correct validator, and so on down to the inputs
                    Choice::Value(value) => assert!(inputs.contains(&value), "seed {seed}"),
                    Choice::Empty => {
                        assert!(!all_equal(&inputs), "seed {seed}");
                        coverage.decided_empty += 1;
                    }
                }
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
                let range = inputs.iter().min()..=inputs.iter().max();
                assert!(range.contains(&Some(&outcome.value)), "seed {seed}");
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
    fn a_view_that_is_not_marked_has_nothing_to_do() {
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
            network.node(node).disk.sent.push(vote);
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
        // VOTE-1, CANDIDATE and SAFE lead to the entry of view 1
        let entry = 3 * delay;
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
        // VOTE-1 at the quick timeout, and VOTE-2
        assert_eq!(decided_at(0), ms(entry + 2 * DELTA_MS + 2 * delay));
        // with its leader: PROPOSAL, VOTE-1 and VOTE-2
        assert_eq!(decided_at(1), ms(entry + 3 * delay));
    }
}

mod cost {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::{
        coda::Coda,
        message::Choice::{self, Value},
        rule::Exact,
    };

    const N: usize = 200;
    const FAULTY: usize = 66;
    const FAR: View = 1000;

    fn time_of(
        coda: &mut Coda<Exact<u64>>,
        sender: usize,
        said: CodaMessage<Choice<u64>>,
    ) -> Duration {
        let start = Instant::now();
        coda.handle_message(ms(0), index(sender), said);
        start.elapsed()
    }

    // the mean over 40 correct senders
    fn mean_time_of(coda: &mut Coda<Exact<u64>>, step: Step, view: View) -> Duration {
        let senders = 100..140;
        let times = senders.map(|sender| time_of(coda, sender, message(step, view, Value(7))));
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
                    for view in 0..4 {
                        for step in [Step::Candidate, Step::Safe] {
                            let own = if shared { 0 } else { 4 * sender };
                            let view = FAR + (own + view) as View;
                            let value = Value((1000 * value + sender) as u64 + 8);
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
            for (step, view) in [(Step::Vote2, 1), (Step::Safe, FAR), (Step::Candidate, FAR)] {
                let mean = mean_time_of(&mut coda, step, view);
                println!("  a correct {step:?} of view {view}: {mean:?}");
            }
        }
    }
}
