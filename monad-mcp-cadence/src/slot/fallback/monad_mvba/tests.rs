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

use super::{
    super::{
        super::{
            fast::CertifiedEntry,
            types::{HeaderAuth, Lane, Lanes, ProposalScope, RepeatUntil, Slot, VoteMsg},
        },
        FallbackView, MVBAOutput, Metablock, Mvba, MvbaScope,
    },
    messages::FallbackCommitVote,
    test_helpers::*,
};

#[test]
fn decides_along_the_happy_path() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];
    assert_ne!(leader_of(view(1)), follower, "test assumes a follower");

    let mut instance = started(follower, &block, &validator_data);
    let startup = drain(&mut instance);
    assert_eq!(
        scheduled_timers(&startup),
        vec![TimerEvent::ViewTimeout(view(1))],
    );
    assert!(
        broadcasts(&startup).is_empty(),
        "a follower proposes nothing"
    );

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);
    assert_eq!(prepared_entries(&outputs), Some(block.entries()));

    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    let outputs = drain(&mut instance);
    assert_eq!(committed_entries(&outputs), Some(block.entries()));
    assert!(instance.decision().is_none());

    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    let outputs = drain(&mut instance);

    assert_eq!(
        instance.decision(),
        Some(&block),
        "the block came with the proposal this validator accepted"
    );
    let decision_proof = instance
        .decision_proof()
        .expect("a decision comes with its certificate");
    assert_eq!(decision_proof.verdict.0, block.entries());
    assert!(
        decided_commit_qc(&outputs),
        "the certificate is passed on so others can decide"
    );
    assert!(
        requested_entries(&outputs).is_empty(),
        "nothing to fetch: the accepted proposal carried the block"
    );
}

/// A commit quorum can complete before this validator has even seen a prepare
/// certificate; the certificate alone decides
#[test]
fn a_commit_quorum_decides_while_still_preparing() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);
    assert_eq!(prepared_entries(&outputs), Some(block.entries()));

    // no prepare votes arrive: the commit quorum alone decides
    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    let outputs = drain(&mut instance);

    assert_eq!(instance.decision(), Some(&block));
    assert!(decided_commit_qc(&outputs));
}

#[test]
fn a_quorum_that_arrives_before_the_proposal_fires_on_arrival() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    // a different input, so this validator holds no metablock with the voted
    // entries until something carries one to it
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    let outputs = drain(&mut instance);
    assert!(broadcasts(&outputs).is_empty());

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);

    assert_eq!(prepared_entries(&outputs), Some(block.entries()));
    assert_eq!(
        committed_entries(&outputs),
        Some(block.entries()),
        "the prepare certificate forms in the same call"
    );

    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    drain(&mut instance);
    assert_eq!(instance.decision(), Some(&block));
}

#[test]
fn commit_votes_decide_once_the_block_is_fetched() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    // it never saw the pre-prepare and its own input is a different metablock,
    // so the certificate settles entries whose block it does not hold
    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    let outputs = drain(&mut instance);

    assert_eq!(
        requested_entries(&outputs),
        vec![block.entries()],
        "agreement is done; the block behind the entries is not here yet"
    );
    assert!(instance.decision().is_none());
    assert!(instance.decision_proof().is_none());

    instance.handle_message(dummy_index(nodes()[1]), block_response(block.clone()));
    let outputs = drain(&mut instance);

    assert_eq!(instance.decision(), Some(&block));
    assert_eq!(
        instance
            .decision_proof()
            .expect("a decision comes with its certificate")
            .verdict
            .0,
        block.entries()
    );
    assert!(
        decided_commit_qc(&outputs),
        "the certificate goes out with the decision, after retrieval"
    );
}

#[test]
fn a_proposal_that_breaks_the_lock_is_ignored() {
    let validator_data = validator_data();
    let locked = metablock(1, &validator_data);
    let other = metablock(2, &validator_data);

    let follower = nodes()[0];
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    let tc = timeout_certificate(view(1), Some(qc), &validator_data);

    let (_, proposal) = pre_prepare(view(2), &other, Some(tc.clone()));
    assert!(
        delivered(proposal).is_none(),
        "a leader may not replace the locked value"
    );

    let mut instance = started(follower, &locked, &validator_data);
    drain(&mut instance);
    let (leader, proposal) = pre_prepare(view(2), &locked, Some(tc));
    let proposal = delivered(proposal).expect("a proposal that keeps the lock decodes");
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);

    assert_eq!(prepared_entries(&outputs), Some(locked.entries()));
}

#[test]
fn a_stale_validator_jumps_views_on_a_carried_certificate() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let tc = timeout_certificate(view(2), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(3), &block, Some(tc));
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(3))),
        "entering a view restarts its timer"
    );
    assert_eq!(
        prepared_entries(&outputs),
        Some(block.entries()),
        "the jumped-to view's proposal is accepted in the same call"
    );
}

#[test]
fn a_refused_proposal_still_yields_the_certificate_it_carried() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // a view-1 certificate justifies view 2, not view 3, so the proposal is
    // refused -- but the certificate it carried is evidence in its own right
    // and the view it certifies has still been left
    let tc = timeout_certificate(view(1), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(3), &block, Some(tc));
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))),
        "the harvested certificate advances the view it certifies"
    );
    assert_eq!(
        prepared_entries(&outputs),
        None,
        "the proposal itself is refused, so nothing is voted on"
    );
}

#[test]
fn f_plus_one_timeouts_pull_this_validator_into_timing_out() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // two of four validators is f+1 here, and the timer has not fired
    feed_timeouts(&mut instance, view(1), None, &nodes()[1..3]);
    let outputs = drain(&mut instance);

    assert_eq!(timed_out_view(&outputs), Some(view(1)));
}

#[test]
fn a_timeout_quorum_advances_the_view_and_the_new_leader_proposes() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);

    let next_leader = leader_of(view(2));
    let mut instance = started(next_leader, &block, &validator_data);
    drain(&mut instance);

    feed_timeouts(&mut instance, view(1), None, &quorum());
    let outputs = drain(&mut instance);

    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))));
    let proposal = proposed(&outputs).expect("the leader of view 2 proposes on entering it");
    assert_eq!(proposal.view, view(2));
    assert_eq!(
        proposal.value, block,
        "nothing is locked, so the leader proposes its own input"
    );
    assert!(
        proposal.tc.is_some(),
        "the timeout certificate justifies this view"
    );
}

#[test]
fn the_view_1_leader_proposes_its_input_unjustified() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);

    let leader = leader_of(view(1));
    let mut instance = mvba(leader, &validator_data);
    instance.propose(block.clone());
    let outputs = drain(&mut instance);

    let proposal = proposed(&outputs).expect("the leader of view 1 proposes as soon as it can");
    assert_eq!(proposal.view, view(1));
    assert_eq!(proposal.value, block);
    assert!(
        proposal.tc.is_none(),
        "view 1 has no timeout certificate to be justified by"
    );
}

#[test]
fn a_proposal_carrying_a_timeout_certificate_for_another_slot_is_rejected() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);

    // genuinely aggregated, and verifiable against the slot it names -- which
    // is not this one. neither harvested nor taken as justification
    let foreign = timeout_certificate_in(Slot(SLOT.get() + 1), view(1), None, &validator_data);
    let (_, proposal) = pre_prepare(view(2), &block, Some(foreign));

    assert!(
        delivered(proposal).is_none(),
        "another slot's certificate is no justification for this slot's view"
    );
}

#[test]
fn a_leader_proposes_once_in_a_view() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);

    let leader = leader_of(view(1));
    let mut instance = started(leader, &block, &validator_data);
    let outputs = drain(&mut instance);
    proposed(&outputs).expect("the leader of view 1 proposes on entering it");

    // its own pre-prepare comes back to it, and the votes for it follow: every
    // one of them runs the state machine again
    let (_, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    let outputs = drain(&mut instance);

    assert!(
        proposed(&outputs).is_none(),
        "the proposer check ran on entering the view and does not run again"
    );
}

#[test]
fn a_locked_leader_fetches_the_block_before_reproposing_it() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let locked = metablock(2, &validator_data);

    let next_leader = leader_of(view(2));
    let mut instance = started(next_leader, &own, &validator_data);
    drain(&mut instance);

    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc), &quorum());
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))),
        "the view is entered either way"
    );
    // the prefetch on adopting the lock is the one request; `want` dedups the
    // passes that follow, and the retransmit timer carries it from here
    assert_eq!(
        requested_entries(&outputs),
        vec![locked.entries()],
        "the lock names entries whose block the leader does not hold"
    );
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::BlockRetransmit(locked.entries())));
    assert!(
        proposed(&outputs).is_none(),
        "it may only propose the locked value, and does not have it yet"
    );

    instance.handle_message(dummy_index(nodes()[1]), block_response(locked.clone()));
    let outputs = drain(&mut instance);

    let proposal = proposed(&outputs).expect("the block landed, so the leader can propose");
    assert_eq!(proposal.view, view(2));
    assert_eq!(
        proposal.value.entries(),
        locked.entries(),
        "the leader is bound to the value the previous view may have locked"
    );
    assert_eq!(
        proposal.value, locked,
        "and it proposes the retrieved block verbatim"
    );
}

/// `Accepted_i`: a prepare certificate can form out of this validator's sight
/// and surface in any later view, when its signers alone hold the block
#[test]
fn a_block_prepared_in_an_unlocked_view_is_still_held_when_a_later_view_locks_on_it() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let prepared = metablock(2, &validator_data);

    let later_leader = leader_of(view(3));
    let mut instance = started(later_leader, &own, &validator_data);

    let (leader, proposal) = pre_prepare(view(1), &prepared, None);
    instance.handle_message(dummy_index(leader), proposal);
    assert_eq!(
        prepared_entries(&drain(&mut instance)),
        Some(prepared.entries())
    );

    feed_timeouts(&mut instance, view(1), None, &quorum());
    assert!(
        scheduled_timers(&drain(&mut instance)).contains(&TimerEvent::ViewTimeout(view(2))),
        "view 1 ends on a certificate that locks nothing"
    );

    let asker = nodes()[1];
    instance.handle_message(dummy_index(asker), block_request(&prepared.entries()));
    assert_eq!(
        unicasts(&drain(&mut instance)),
        vec![(dummy_index(asker), &block_response(prepared.clone()))],
        "a signer of a prepare certificate serves the block behind it"
    );

    let qc = prepare_qc(view(1), &prepared.entries(), &validator_data);
    feed_timeouts(&mut instance, view(2), Some(qc), &quorum());
    let outputs = drain(&mut instance);

    assert!(
        requested_entries(&outputs).is_empty(),
        "it prepared these entries, so it never let go of their block"
    );
    let proposal = proposed(&outputs).expect("the locked block is held, so the leader proposes");
    assert_eq!(proposal.view, view(3));
    assert_eq!(proposal.value, prepared);
}

#[test]
fn a_formed_commit_certificate_is_final_against_later_votes() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let other = metablock(2, &validator_data);

    let mut collectors = ViewCollectors::new(SLOT, view(1), &validator_data);
    for node in quorum() {
        let msg = VoteMsg::new_signed(
            MvbaScope::new(SLOT, view(1)),
            FallbackCommitVote(block.entries()),
            &node.keypair(),
        );
        collectors.store_commit_vote(dummy_index(node), msg);
    }
    let first = collectors
        .try_form_commit_qc()
        .expect("a supermajority forms the certificate");

    // a late vote, even one for other entries, changes nothing: the pool is
    // sealed by the first quorum
    let late = nodes()[3];
    let msg = VoteMsg::new_signed(
        MvbaScope::new(SLOT, view(1)),
        FallbackCommitVote(other.entries()),
        &late.keypair(),
    );
    collectors.store_commit_vote(dummy_index(late), msg);

    assert_eq!(
        collectors.try_form_commit_qc(),
        Some(first),
        "the sealed certificate is what every later call returns"
    );
}

/// Timeouts abandoning the same view while holding different locks still
/// aggregate: the quorum is over all of them, and each lock is its own group
#[test]
fn timeouts_claiming_different_locks_aggregate_into_one_certificate() {
    let validator_data = validator_data();
    let locked = metablock(2, &validator_data);
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);

    let mut collectors = ViewCollectors::new(SLOT, view(2), &validator_data);
    for (i, node) in quorum().into_iter().enumerate() {
        // one of the three holds the lock; the other two hold none
        let carried = (i == 2).then(|| qc.clone());
        collectors.store_timeout(
            dummy_index(node),
            TimeoutMsg::new_signed(SLOT, view(2), carried, &node.keypair()),
        );
    }

    let tc = collectors
        .try_form_tc()
        .expect("three of four is a supermajority however they are split");

    assert_eq!(tc.groups.len(), 2, "one signature collection per claim");
    assert_eq!(
        tc.high_prep_qc,
        Some(qc),
        "the highest lock any group claims rides along"
    );
    assert!(tc.verify(&validator_data));
}

/// A well-formed signature that does not verify is not aggregated, so the
/// certificate a validator forms locally is one every receiver accepts
#[test]
fn a_timeout_signed_with_garbage_is_left_out_of_the_certificate() {
    let validator_data = validator_data();

    let mut collectors = ViewCollectors::new(SLOT, view(2), &validator_data);
    for node in nodes() {
        let mut msg = TimeoutMsg::new_signed(SLOT, view(2), None, &node.keypair());
        if node == nodes()[3] {
            msg.vote.signature.make_invalid();
        }
        collectors.store_timeout(dummy_index(node), msg);
    }

    let tc = collectors
        .try_form_tc()
        .expect("the three honest timeouts are a supermajority on their own");

    assert_eq!(tc.groups.len(), 1);
    assert!(
        tc.verify(&validator_data),
        "a certificate carrying an unverifiable signature would be refused by every receiver"
    );
}

/// A correct validator rebuilds its retransmitted timeout around the lock it
/// holds now, so a later timeout claiming a higher lock displaces the one the
/// receiver stored -- otherwise the certificate would bind the next leader to
/// less than the network provably knows
#[test]
fn a_later_timeout_claiming_a_higher_lock_replaces_the_first() {
    let validator_data = validator_data();
    let locked = metablock(2, &validator_data);
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);

    let mut collectors = ViewCollectors::new(SLOT, view(2), &validator_data);
    for node in quorum() {
        collectors.store_timeout(
            dummy_index(node),
            TimeoutMsg::new_signed(SLOT, view(2), None, &node.keypair()),
        );
    }

    let raised = quorum()[2];
    collectors.store_timeout(
        dummy_index(raised),
        TimeoutMsg::new_signed(SLOT, view(2), Some(qc.clone()), &raised.keypair()),
    );

    let tc = collectors
        .try_form_tc()
        .expect("the three senders are a supermajority however they are split");

    assert_eq!(
        tc.groups.len(),
        2,
        "the sender left the lockless group for one of its own"
    );
    assert_eq!(
        tc.high_prep_qc,
        Some(qc),
        "the raised lock is what the certificate binds the next leader to"
    );
    assert!(tc.verify(&validator_data));
}

/// Replacement is unconditional: a retraction moves the sender to the lockless
/// group, but the lock still rides on the other claimants, and repeating the
/// same claim changes nothing. Only the retractor's own claim is lost, which
/// it could as well have withheld from the start
#[test]
fn a_later_timeout_replaces_the_first_whatever_it_claims() {
    let validator_data = validator_data();
    let locked = metablock(2, &validator_data);
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);

    // `None` is the retraction, the same certificate again the no-op repeat
    for retransmission in [None, Some(qc.clone())] {
        let mut collectors = ViewCollectors::new(SLOT, view(2), &validator_data);
        for node in quorum() {
            collectors.store_timeout(
                dummy_index(node),
                TimeoutMsg::new_signed(SLOT, view(2), Some(qc.clone()), &node.keypair()),
            );
        }

        let sender = quorum()[2];
        let retracted = retransmission.is_none();
        collectors.store_timeout(
            dummy_index(sender),
            TimeoutMsg::new_signed(SLOT, view(2), retransmission, &sender.keypair()),
        );

        let tc = collectors
            .try_form_tc()
            .expect("the three senders are a supermajority however they are split");

        assert_eq!(
            tc.groups.len(),
            if retracted { 2 } else { 1 },
            "a retraction moves the sender to the lockless group, a repeat is a no-op"
        );
        assert_eq!(
            tc.high_prep_qc,
            Some(qc.clone()),
            "the other senders still claim the lock"
        );
        assert!(tc.verify(&validator_data));
    }
}

/// The prepare certificate a timeout carries is verified at ingress, so it is
/// taken as a lock right away rather than waiting for the timeout certificate
/// that will eventually carry it
#[test]
fn a_carried_certificate_raises_this_validator_lock_on_arrival() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let locked = metablock(2, &validator_data);
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);

    let follower = nodes()[0];
    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    // a single timeout: below f+1, so nothing here pulls the validator into
    // timing out and only the carried certificate can have any effect
    feed_timeouts(&mut instance, view(1), Some(qc.clone()), &nodes()[1..2]);
    assert!(timed_out_view(&drain(&mut instance)).is_none());

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);

    let timeout = timeout_message(&outputs).expect("the timer fires this validator's own timeout");
    assert_eq!(
        timeout.high_prep_qc,
        Some(qc),
        "the lock arrived on someone else's timeout and was taken as this validator's own"
    );
}

#[test]
fn the_view_timer_makes_this_validator_time_out() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(7)));
    assert!(drain(&mut instance).is_empty());

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(timed_out_view(&outputs), Some(view(1)));

    // a further fire in the timed-out view retransmits the timeout: the
    // timeout protocol is its own recovery path, so a lost one is re-sent
    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(timed_out_view(&outputs), Some(view(1)));
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(1))));
}

#[test]
fn timing_out_re_arms_the_view_timer() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);

    assert_eq!(timed_out_view(&outputs), Some(view(1)));
    assert_eq!(
        scheduled_timers(&outputs),
        vec![TimerEvent::ViewTimeout(view(1))],
        "the fire it consumed is replaced, so retransmission keeps running"
    );
}

#[test]
fn an_echo_triggered_timeout_re_arms_the_view_timer() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // f+1 stake timed out; this validator owes its own timeout without its
    // timer having fired
    feed_timeouts(&mut instance, view(1), None, &nodes()[1..3]);
    let outputs = drain(&mut instance);

    assert_eq!(timed_out_view(&outputs), Some(view(1)));
    assert_eq!(
        scheduled_timers(&outputs),
        vec![TimerEvent::ViewTimeout(view(1))],
        "the arm replaces the view's still-pending timer, keeping one live"
    );

    // that timer is what drives the first retransmission
    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(timed_out_view(&outputs), Some(view(1)));
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(1))));
}

#[test]
fn the_echo_never_retransmits() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    drain(&mut instance);

    feed_timeouts(&mut instance, view(1), None, &nodes()[1..3]);

    assert!(
        timed_out_view(&drain(&mut instance)).is_none(),
        "only a timer fire retransmits; the echo condition never clears"
    );
}

#[test]
fn retransmission_repeats_pending_block_requests() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    let outputs = drain(&mut instance);
    assert_eq!(requested_entries(&outputs), vec![block.entries()]);
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::BlockRetransmit(block.entries())));

    instance.handle_timer(TimerEvent::BlockRetransmit(block.entries()));
    let outputs = drain(&mut instance);
    assert_eq!(requested_entries(&outputs), vec![block.entries()]);
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::BlockRetransmit(block.entries())));

    // fetching runs on its own cadence: a view that runs out re-sends this
    // validator's timeout and nothing else
    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(timed_out_view(&outputs), Some(view(1)));
    assert!(requested_entries(&outputs).is_empty());
}

#[test]
fn a_retransmitted_timeout_carries_the_current_lock() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(
        timeout_message(&outputs)
            .expect("the timer fires this validator's timeout")
            .high_prep_qc,
        None,
        "nothing is locked yet"
    );

    let qc = prepare_qc(view(1), &block.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc.clone()), &nodes()[1..2]);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(
        timeout_message(&outputs)
            .expect("the retransmission repeats the broadcast")
            .high_prep_qc,
        Some(qc),
        "the retransmission is rebuilt around the lock held now"
    );
}

#[test]
fn a_lookback_view_timeout_still_raises_the_lock() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    feed_timeouts(&mut instance, view(1), None, &quorum());
    drain(&mut instance);

    // one view behind now, and carrying a lock this node never saw
    let qc = prepare_qc(view(1), &block.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc.clone()), &nodes()[3..4]);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(2)));
    let outputs = drain(&mut instance);
    assert_eq!(
        timeout_message(&outputs)
            .expect("the timer fires this validator's timeout")
            .high_prep_qc,
        Some(qc),
        "adoption is a monotone max, so a lookback-view carrier still raises it"
    );
}

/// No timeout of view `v` can carry a certificate of a later view, so a lock
/// learned from a later view's timeout is taken only on reaching that view
#[test]
fn a_lagging_validator_takes_a_later_view_s_lock_only_on_reaching_that_view() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let locked = metablock(2, &validator_data);
    let ahead = prepare_qc(view(2), &locked.entries(), &validator_data);

    let follower = nodes()[0];
    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    // a single view-2 timeout: below f+1, and no certificate to follow
    feed_timeouts(&mut instance, view(2), Some(ahead.clone()), &nodes()[1..2]);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let timeout = timeout_message(&drain(&mut instance))
        .expect("the timer fires this validator's timeout")
        .clone();
    assert_eq!(timeout.view(), view(1));
    assert!(
        delivered(Message::Timeout(timeout)).is_some(),
        "a peer decodes the view-1 timeout"
    );

    feed_timeouts(&mut instance, view(1), None, &quorum());
    assert!(scheduled_timers(&drain(&mut instance)).contains(&TimerEvent::ViewTimeout(view(2))));

    instance.handle_timer(TimerEvent::ViewTimeout(view(2)));
    let timeout = timeout_message(&drain(&mut instance))
        .expect("the timer fires this validator's timeout")
        .clone();
    assert_eq!(timeout.view(), view(2));
    assert_eq!(
        timeout.high_prep_qc,
        Some(ahead),
        "reaching view 2 takes the lock its timeout carried"
    );
    assert!(delivered(Message::Timeout(timeout)).is_some());
}

#[test]
fn advancing_views_stops_retransmitting_the_old_view() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    drain(&mut instance);

    feed_timeouts(&mut instance, view(1), None, &quorum());
    let outputs = drain(&mut instance);
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))));

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    assert!(
        drain(&mut instance).is_empty(),
        "a left view is never retransmitted for"
    );
}

#[test]
fn a_certificate_preempts_a_retransmission_in_the_same_pass() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    drain(&mut instance);

    feed_timeouts(&mut instance, view(1), None, &quorum());
    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);

    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))));
    assert_eq!(
        timed_out_view(&outputs),
        None,
        "the view it would retransmit for is already left"
    );
}

#[test]
fn a_second_proposal_cannot_displace_the_first() {
    let validator_data = validator_data();
    let first = metablock(1, &validator_data);
    let second = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &first, &validator_data);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &second, None);
    instance.handle_message(dummy_index(leader), proposal);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &first, None);
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);

    assert_eq!(
        prepared_entries(&outputs),
        None,
        "the view has already voted, and it voted for what arrived first"
    );
}

#[test]
fn a_proposal_from_the_wrong_sender_is_discarded() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    let impostor = nodes()
        .into_iter()
        .find(|node| *node != leader && *node != follower)
        .expect("the cluster has more than two validators");

    instance.handle_message(dummy_index(impostor), proposal);
    let outputs = drain(&mut instance);

    assert_eq!(prepared_entries(&outputs), None);
}

#[test]
fn a_received_certificate_decides_once_its_block_is_retrieved() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    // this validator saw neither the proposal nor the votes: the certificate
    // settles the entries, and block sync has to supply the rest
    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    let outputs = drain(&mut instance);

    assert_eq!(requested_entries(&outputs), vec![block.entries()]);
    assert!(instance.decision().is_none());
    assert!(
        !decided_commit_qc(&outputs),
        "a certificate this validator cannot complete is not passed on"
    );

    instance.handle_message(dummy_index(nodes()[2]), block_response(block.clone()));
    let outputs = drain(&mut instance);

    assert_eq!(instance.decision(), Some(&block));
    assert!(instance.decision_proof().is_some());
    assert!(decided_commit_qc(&outputs));
}

#[test]
fn a_bogus_block_response_is_ignored() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let other = metablock(3, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    assert_eq!(
        requested_entries(&drain(&mut instance)),
        vec![block.entries()]
    );

    instance.handle_message(dummy_index(nodes()[1]), block_response(other));
    assert!(drain(&mut instance).is_empty());
    assert!(instance.decision().is_none());

    // the entries asked for, carried by certificates bound to another slot:
    // the entries a `FastQc` certifies are its verdict, so tampering with its
    // scope leaves the identity of the block intact
    let block_entries = block.entries();
    let forged = Metablock::new(Lanes::new(NUM_LANES, |j| {
        let entry = block_entries[j].clone();
        CertifiedEntry::FastQc(strong_qc(
            ProposalScope::new(Slot(SLOT.get() + 1), j),
            entry,
            &quorum(),
            &validator_data,
        ))
    }));
    assert_eq!(
        forged.entries(),
        block.entries(),
        "the test needs a response that matches the request"
    );

    instance.handle_message(dummy_index(nodes()[1]), block_response(forged));
    assert!(drain(&mut instance).is_empty());
    assert!(
        instance.decision().is_none(),
        "a certified entry that is not bound to this slot is no proof"
    );

    instance.handle_message(dummy_index(nodes()[1]), block_response(block.clone()));
    drain(&mut instance);
    assert_eq!(instance.decision(), Some(&block));
}

#[test]
fn an_in_process_metablock_whose_later_lane_entry_is_out_of_place_is_invalid() {
    let validator_data = validator_data();
    let header_auth = HeaderAuth::new(|_| false);
    let block = metablock(1, &validator_data);
    assert!(block.is_valid(SLOT, NUM_LANES, &header_auth, &validator_data));

    let lane = Lane::new_unchecked(1);
    let other_slot = ProposalScope::new(Slot(SLOT.get() + 1), lane);
    let other_proposer = ProposalScope::new(SLOT, Lane::new_unchecked(0));
    let block_entries = block.entries();
    for scope in [other_slot, other_proposer] {
        let misplaced = Metablock::new(Lanes::new(NUM_LANES, |j| {
            let scope = if j == lane {
                scope
            } else {
                ProposalScope::new(SLOT, j)
            };
            CertifiedEntry::FastQc(strong_qc(
                scope,
                block_entries[j].clone(),
                &quorum(),
                &validator_data,
            ))
        }));
        assert!(
            !misplaced.is_valid(SLOT, NUM_LANES, &header_auth, &validator_data),
            "{scope:?}"
        );
    }
}

#[test]
fn an_unsolicited_block_response_is_ignored() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    // valid in every way, but nothing asked for it: taking it in would be a
    // way to fill this instance's store
    instance.handle_message(dummy_index(nodes()[1]), block_response(block.clone()));
    assert!(drain(&mut instance).is_empty());

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    let outputs = drain(&mut instance);

    assert_eq!(requested_entries(&outputs), vec![block.entries()]);
    assert!(instance.decision().is_none());
}

#[test]
fn a_holder_answers_a_block_request_with_a_unicast() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let asker = nodes()[1];
    instance.handle_message(dummy_index(asker), block_request(&block.entries()));
    let outputs = drain(&mut instance);

    assert_eq!(
        unicasts(&outputs),
        vec![(dummy_index(asker), &block_response(block))],
        "the block goes back to the sender alone"
    );
    assert!(broadcasts(&outputs).is_empty());

    let other = metablock(2, &validator_data);
    instance.handle_message(dummy_index(asker), block_request(&other.entries()));
    assert!(drain(&mut instance).is_empty());
}

#[test]
fn a_block_is_only_requested_once() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    assert_eq!(
        requested_entries(&drain(&mut instance)),
        vec![block.entries()]
    );

    instance.handle_message(
        dummy_index(nodes()[2]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    let outputs = drain(&mut instance);

    assert!(
        requested_entries(&outputs).is_empty(),
        "one request is outstanding; repeating it would flood the network"
    );
}

#[test]
fn each_want_arms_its_own_retransmit_timer() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let locked = metablock(3, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    let outputs = drain(&mut instance);
    assert_eq!(requested_entries(&outputs), vec![block.entries()]);
    assert_eq!(
        scheduled_timers(&outputs),
        vec![TimerEvent::BlockRetransmit(block.entries())],
        "a want arms the timer that re-drives it"
    );

    // a lock on a second missing block: its own want on its own timer, so a
    // request registered late is never paced by one registered early
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc), &nodes()[1..2]);
    let outputs = drain(&mut instance);

    assert_eq!(requested_entries(&outputs), vec![locked.entries()]);
    assert_eq!(
        scheduled_timers(&outputs),
        vec![TimerEvent::BlockRetransmit(locked.entries())],
        "the second want arms a timer of its own"
    );
}

#[test]
fn the_retransmit_timer_re_arms_while_its_request_is_pending() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    drain(&mut instance);

    for _ in 0..2 {
        instance.handle_timer(TimerEvent::BlockRetransmit(block.entries()));
        let outputs = drain(&mut instance);

        assert_eq!(requested_entries(&outputs), vec![block.entries()]);
        assert_eq!(
            scheduled_timers(&outputs),
            vec![TimerEvent::BlockRetransmit(block.entries())],
            "the request is still outstanding, so the timer stays alive"
        );
    }
}

#[test]
fn the_retransmit_timer_dies_once_its_block_arrives() {
    let validator_data = validator_data();
    let locked = metablock(3, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    // a lock, not a commit QC: the fetch completes without deciding, so the
    // fire lands on a running instance that no longer wants the block
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc), &nodes()[1..2]);
    assert_eq!(
        requested_entries(&drain(&mut instance)),
        vec![locked.entries()]
    );

    instance.handle_message(dummy_index(nodes()[1]), block_response(locked.clone()));
    drain(&mut instance);
    assert_eq!(instance.decision(), None);

    // the trailing fire the response could not cancel
    instance.handle_timer(TimerEvent::BlockRetransmit(locked.entries()));
    let outputs = drain(&mut instance);

    assert!(requested_entries(&outputs).is_empty());
    assert!(
        scheduled_timers(&outputs).is_empty(),
        "the block is held, so the timer is not re-armed"
    );
}

#[test]
fn a_fire_retransmits_only_its_own_block() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let locked = metablock(3, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc), &nodes()[1..2]);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::BlockRetransmit(block.entries()));
    let outputs = drain(&mut instance);

    assert_eq!(
        requested_entries(&outputs),
        vec![block.entries()],
        "one fire re-sends one request; the other want keeps its own schedule"
    );
    assert_eq!(
        scheduled_timers(&outputs),
        vec![TimerEvent::BlockRetransmit(block.entries())],
    );
}

#[test]
fn a_decided_instance_lets_the_retransmit_timer_die() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let locked = metablock(3, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // a lock on a block this validator never gets, so the fetch outlives the
    // decision it does reach
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc), &nodes()[1..2]);
    assert_eq!(
        requested_entries(&drain(&mut instance)),
        vec![locked.entries()]
    );

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    drain(&mut instance);
    assert_eq!(instance.decision(), Some(&block));

    instance.handle_timer(TimerEvent::BlockRetransmit(locked.entries()));
    let outputs = drain(&mut instance);

    assert!(requested_entries(&outputs).is_empty());
    assert!(
        scheduled_timers(&outputs).is_empty(),
        "a decided instance stops fetching: it holds the one block it needed"
    );
}

#[test]
fn abandon_silences_the_block_retransmit() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    drain(&mut instance);

    instance.abandon();
    instance.handle_timer(TimerEvent::BlockRetransmit(block.entries()));

    assert!(drain(&mut instance).is_empty());
}

#[test]
fn a_decided_instance_ignores_everything_after() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let other = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    drain(&mut instance);
    assert!(instance.decision().is_some());

    let tc = timeout_certificate(view(1), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(2), &other, Some(tc));
    instance.handle_message(dummy_index(leader), proposal);
    feed_timeouts(&mut instance, view(1), None, &quorum());
    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));

    // a decided instance takes no catch-up either: the window stays hard
    let far = timeout_certificate(view(12), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(13), &other, Some(far));
    instance.handle_message(dummy_index(leader), proposal);

    assert!(drain(&mut instance).is_empty(), "a decision is terminal");
    assert_eq!(instance.decision(), Some(&block), "and it never changes");
}

#[test]
fn abandon_stops_this_instance_sending() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    instance.abandon();
    assert!(drain(&mut instance).is_empty(), "pending sends are dropped");

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    assert!(drain(&mut instance).is_empty());
    assert!(instance.decision().is_none());
}

#[test]
fn a_certificate_arriving_before_propose_is_fetched_once_it_does() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);
    let follower = nodes()[0];
    assert_ne!(leader_of(view(1)), follower, "test assumes a follower");

    let mut instance = mvba(follower, &validator_data);

    // the certificate is recorded -- it is valid evidence whenever it arrives --
    // but an instance with no input does not participate, so it sends nothing,
    // not even a block request
    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &block, &validator_data),
    );
    assert!(drain(&mut instance).is_empty());
    assert!(instance.decision().is_none());

    instance.propose(own);
    let outputs = drain(&mut instance);

    assert_eq!(
        requested_entries(&outputs),
        vec![block.entries()],
        "the fetch waits for participation, not for a fresh certificate"
    );
    assert!(
        instance.decision().is_none(),
        "the block is not here yet, so there is nothing to hand on"
    );

    instance.handle_message(dummy_index(nodes()[1]), block_response(block.clone()));
    let outputs = drain(&mut instance);

    assert_eq!(instance.decision(), Some(&block));
    assert!(decided_commit_qc(&outputs));
}

#[test]
fn a_certificate_over_this_validators_own_input_decides_on_propose() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = mvba(follower, &validator_data);

    instance.handle_message(
        dummy_index(nodes()[1]),
        commit_qc_message(view(1), &own, &validator_data),
    );
    assert!(drain(&mut instance).is_empty());

    // the certificate settled the entries of this validator's own input, so
    // proposing hands the block to the store and the decision falls out of the
    // same call: nothing is fetched
    instance.propose(own.clone());
    let outputs = drain(&mut instance);

    assert_eq!(instance.decision(), Some(&own));
    assert!(decided_commit_qc(&outputs));
    assert!(requested_entries(&outputs).is_empty());
}

#[test]
fn nothing_is_sent_before_propose() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);

    let mut instance = mvba(leader_of(view(1)), &validator_data);

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    assert!(drain(&mut instance).is_empty());

    instance.propose(block.clone());
    let outputs = drain(&mut instance);
    assert_eq!(prepared_entries(&outputs), Some(block.entries()));
}

#[test]
fn views_are_one_indexed() {
    assert_eq!(FallbackView::FIRST, view(1));
    assert!(FallbackView::GENESIS < FallbackView::FIRST);
}

#[test]
fn a_timed_out_view_neither_votes_nor_raises_its_lock() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);
    assert_eq!(
        prepared_entries(&outputs),
        Some(block.entries()),
        "it voted to prepare before the view ran out"
    );

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(timed_out_view(&outputs), Some(view(1)));

    feed_prepare_votes(&mut instance, view(1), &block.entries(), &quorum());
    let outputs = drain(&mut instance);
    assert!(
        committed_entries(&outputs).is_none(),
        "a validator that has sent its timeout casts no further vote in the view"
    );

    // the lock it reports is the one it held when it timed out: adopting a
    // certificate formed afterwards would put the view's timeout certificate
    // below what a commit quorum there could have been built on
    feed_timeouts(&mut instance, view(1), None, &quorum());
    drain(&mut instance);
    instance.handle_timer(TimerEvent::ViewTimeout(view(2)));
    let outputs = drain(&mut instance);

    let timeout = timeout_message(&outputs).expect("the next view runs out too");
    assert_eq!(timeout.view(), view(2));
    assert!(
        timeout.high_prep_qc.is_none(),
        "the certificate that completed after the timeout did not become its lock"
    );
}

#[test]
fn a_timed_out_view_still_decides_what_it_accepted() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    // not this validator's own input, so nothing but the accepted phase keeps
    // the block reachable once the view times out
    let block = metablock(2, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(timed_out_view(&outputs), Some(view(1)));

    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    let outputs = drain(&mut instance);

    assert_eq!(
        instance.decision(),
        Some(&block),
        "timing out stops this validator voting, never deciding"
    );
    assert!(
        decided_commit_qc(&outputs),
        "and the certificate is passed on as from any other phase"
    );
}

/// A receiver that stored a sender's lockless timeout still gets its raised
/// claim into the certificate, whatever order the quorum completes in
#[test]
fn a_retransmitted_timeout_with_a_raised_lock_reaches_the_certificate() {
    let validator_data = validator_data();
    let locked = metablock(2, &validator_data);
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);

    let mut collectors = ViewCollectors::new(SLOT, view(2), &validator_data);
    for node in &quorum()[..2] {
        collectors.store_timeout(
            dummy_index(node),
            TimeoutMsg::new_signed(SLOT, view(2), None, &node.keypair()),
        );
    }

    let raised = quorum()[0];
    collectors.store_timeout(
        dummy_index(raised),
        TimeoutMsg::new_signed(SLOT, view(2), Some(qc.clone()), &raised.keypair()),
    );

    let last = quorum()[2];
    collectors.store_timeout(
        dummy_index(last),
        TimeoutMsg::new_signed(SLOT, view(2), None, &last.keypair()),
    );

    let tc = collectors
        .try_form_tc()
        .expect("three of four is a supermajority");

    assert_eq!(
        tc.high_prep_qc,
        Some(qc),
        "the next leader is bound to the newest lock the retransmission spread"
    );
    assert!(tc.verify(&validator_data));
}

// ---------------- adopting a lock ----------------

#[test]
fn adopting_a_lock_requests_the_block_behind_it() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let locked = metablock(2, &validator_data);
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);

    let follower = nodes()[0];
    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    // a single timeout: below f+1, so nothing here pulls this validator into
    // timing out and only the carried certificate can have any effect
    feed_timeouts(&mut instance, view(1), Some(qc), &nodes()[1..2]);
    let outputs = drain(&mut instance);

    assert_eq!(
        requested_entries(&outputs),
        vec![locked.entries()],
        "a lock is fetched when it is adopted, not when a view forces the question"
    );
}

#[test]
fn an_adopted_lock_over_a_held_block_requests_nothing() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let qc = prepare_qc(view(1), &own.entries(), &validator_data);

    let follower = nodes()[0];
    let mut instance = started(follower, &own, &validator_data);
    drain(&mut instance);

    feed_timeouts(&mut instance, view(1), Some(qc), &nodes()[1..2]);
    let outputs = drain(&mut instance);

    assert!(
        requested_entries(&outputs).is_empty(),
        "the lock names this validator's own input; there is nothing to fetch"
    );
}

// ---------------- the decision, once broadcast ----------------

/// The whole recovery loop: the one-shot broadcast on decide is the discovery
/// step, and the block half stays pull-based behind it
#[test]
fn a_laggard_catches_up_on_the_decision_broadcast() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let own = metablock(2, &validator_data);

    let mut decider = decided(nodes()[0], &block, &validator_data);
    let outputs = drain(&mut decider);
    let decision = broadcasts(&outputs)
        .into_iter()
        .find(|message| matches!(message, Message::CommitQc(_)))
        .expect("deciding broadcasts the certificate")
        .clone();

    // it holds a different input and never saw the proposal or the votes, so
    // nothing it holds says the slot was settled
    let laggard_id = nodes()[2];
    let mut laggard = started(laggard_id, &own, &validator_data);
    drain(&mut laggard);
    assert!(laggard.decision().is_none());

    laggard.handle_message(dummy_index(nodes()[0]), decision);
    let outputs = drain(&mut laggard);
    assert_eq!(
        requested_entries(&outputs),
        vec![block.entries()],
        "the certificate settles the entries; the block is asked for"
    );

    decider.handle_message(dummy_index(laggard_id), block_request(&block.entries()));
    let outputs = drain(&mut decider);
    let (to, response) = unicasts(&outputs)
        .into_iter()
        .next()
        .expect("a decided instance answers block requests in every phase");
    assert_eq!(to, dummy_index(laggard_id));
    let response = response.clone();

    laggard.handle_message(dummy_index(nodes()[0]), response);
    drain(&mut laggard);

    assert_eq!(laggard.decision(), Some(&block));
    assert!(laggard.decision_proof().is_some());
}

/// The slot kind keeps sending its commit certificate until the cap passes
/// the slot
#[test]
fn the_slot_kind_repeats_its_decision_until_the_cap_advances() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);

    let mut decider = decided(nodes()[0], &block, &validator_data);
    let repeats: Vec<_> = drain(&mut decider)
        .into_iter()
        .filter_map(|output| match output {
            MVBAOutput::Send(outbound) if matches!(outbound.message, Message::CommitQc(_)) => {
                Some(outbound.qos.repeat_until)
            }
            _ => None,
        })
        .collect();
    assert_eq!(repeats, vec![Some(RepeatUntil::CapAdvanced(SLOT))]);
}

/// Abandoning is what ends the instance: the fast path taking the slot over
/// silences everything the decision still had queued
#[test]
fn abandon_silences_a_decided_instance() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);

    let mut instance = decided(nodes()[0], &block, &validator_data);
    instance.abandon();

    assert!(drain(&mut instance).is_empty());
}

// ---------------- admission window ----------------

#[test]
fn a_pre_prepare_beyond_the_window_catches_a_lagging_node_up() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // 13 is past view 1 + MAX_FUTURE_VIEWS, but the certificate it carries is
    // proof the views below it were left
    let tc = timeout_certificate(view(12), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(13), &block, Some(tc));
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(13))),
        "the certificate jumps this instance to the proposal's view"
    );
    assert_eq!(
        prepared_entries(&outputs),
        Some(block.entries()),
        "the jump and the proposal acceptance land in the same call"
    );
}

#[test]
fn a_refused_far_ahead_proposal_still_yields_its_certificate() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // a view-12 certificate justifies view 13, not 14; both are past the window
    let tc = timeout_certificate(view(12), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(14), &block, Some(tc));
    instance.handle_message(dummy_index(leader), proposal);
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(13))),
        "the harvested certificate advances the view it certifies"
    );
    assert_eq!(
        prepared_entries(&outputs),
        None,
        "the proposal itself is refused, so nothing is voted on"
    );
}

#[test]
fn a_commit_quorum_completing_after_a_view_change_still_decides() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_timeouts(&mut instance, view(1), None, &quorum());
    let outputs = drain(&mut instance);
    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))),
        "the certificate for view 1 moves this instance on"
    );

    // votes cast before the view change are still in flight when it happens
    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    let outputs = drain(&mut instance);

    assert_eq!(instance.decision(), Some(&block));
    assert!(
        decided_commit_qc(&outputs),
        "the quorum completed one view back, and still decides"
    );
}

#[test]
fn commit_votes_two_views_back_are_beyond_the_lookback() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_timeouts(&mut instance, view(1), None, &quorum());
    feed_timeouts(&mut instance, view(2), None, &quorum());
    drain(&mut instance);

    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    let outputs = drain(&mut instance);

    assert!(
        instance.decision().is_none(),
        "the lookback is one view, not an unbounded tail"
    );
    assert!(!decided_commit_qc(&outputs));
}

#[test]
fn a_pre_input_instance_buffers_a_catch_up_only_inside_the_window() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    // nothing consumes an out-of-window certificate before `propose`, so the
    // window stays hard here
    let mut instance = mvba(follower, &validator_data);
    let tc = timeout_certificate(view(12), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(13), &block, Some(tc));
    instance.handle_message(dummy_index(leader), proposal);

    instance.propose(block);
    let outputs = drain(&mut instance);

    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(1))));
    assert!(
        !scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(13))),
        "an instance that cannot advance stores nothing above its window"
    );
}

#[test]
fn a_buffered_in_window_certificate_jumps_at_propose() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = mvba(follower, &validator_data);
    let tc = timeout_certificate(view(5), None, &validator_data);
    let (leader, proposal) = pre_prepare(view(6), &block, Some(tc));
    instance.handle_message(dummy_index(leader), proposal);

    instance.propose(block.clone());
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(6))),
        "in-window buffering still cascades once the instance can run"
    );
    assert_eq!(prepared_entries(&outputs), Some(block.entries()));
}

#[test]
fn a_signer_in_two_groups_invalidates_the_certificate() {
    let validator_data = validator_data();
    let locked = metablock(2, &validator_data);
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    let with_lock = timeout_certificate(view(2), Some(qc.clone()), &validator_data);
    let without = timeout_certificate(view(2), None, &validator_data);
    assert!(with_lock.verify(&validator_data) && without.verify(&validator_data));

    // every signer now backs both the lockless and the locked claim
    let mut groups = without.groups;
    groups.extend(with_lock.groups.iter().cloned());
    let tc = TimeoutCertificate {
        id: SLOT,
        view: view(2),
        groups,
        high_prep_qc: Some(qc),
    };

    assert!(
        !tc.verify(&validator_data),
        "a signer in two groups is equivocation, not extra stake"
    );
}

#[test]
fn a_timeout_whose_claim_disagrees_with_its_certificate_does_not_decode() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let node = nodes()[0];
    let qc = prepare_qc(view(1), &block.entries(), &validator_data);

    let locked = TimeoutMsg::new_signed(SLOT, view(2), Some(qc), &node.keypair());
    assert!(delivered(Message::Timeout(locked.clone())).is_some());

    let unbacked = TimeoutMsg {
        high_prep_qc: None,
        ..locked
    };
    // a timeout for view 1 cannot carry a certificate of view 2
    let ahead = prepare_qc(view(2), &block.entries(), &validator_data);
    let from_the_future = TimeoutMsg::new_signed(SLOT, view(1), Some(ahead), &node.keypair());
    for timeout in [unbacked, from_the_future] {
        assert!(delivered(Message::Timeout(timeout)).is_none());
    }
}

#[test]
fn an_ill_formed_timeout_delivered_in_process_is_dropped() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let qc = prepare_qc(view(1), &block.entries(), &validator_data);

    let follower = nodes()[0];
    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // f+1 timeouts claiming a lock none of them carries
    for node in &nodes()[1..3] {
        let locked = TimeoutMsg::new_signed(SLOT, view(1), Some(qc.clone()), &node.keypair());
        let unbacked = TimeoutMsg {
            high_prep_qc: None,
            ..locked
        };
        instance.handle_message(dummy_index(node), Message::Timeout(unbacked));
    }
    assert!(
        timed_out_view(&drain(&mut instance)).is_none(),
        "no echo: neither timeout was stored"
    );
}

#[test]
fn a_timeout_certificate_whose_claims_disagree_with_its_lock_does_not_decode() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let qc = prepare_qc(view(1), &block.entries(), &validator_data);
    let locked = timeout_certificate(view(1), Some(qc.clone()), &validator_data);
    let unlocked = timeout_certificate(view(1), None, &validator_data);
    let carried = |tc: TimeoutCertificate| {
        let (_, proposal) = pre_prepare(view(2), &block, Some(tc));
        delivered(proposal)
    };
    assert!(carried(locked.clone()).is_some());
    assert!(carried(unlocked.clone()).is_some());

    let claimed_but_dropped = TimeoutCertificate {
        high_prep_qc: None,
        ..locked
    };
    let unclaimed_but_carried = TimeoutCertificate {
        high_prep_qc: Some(qc),
        ..unlocked
    };
    for tc in [claimed_but_dropped, unclaimed_but_carried] {
        assert!(carried(tc).is_none());
    }
}

#[test]
fn a_pre_prepare_whose_justification_does_not_fit_its_view_does_not_decode() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let tc_1 = timeout_certificate(view(1), None, &validator_data);

    let (_, view_1_with_tc) = pre_prepare_justified(view(1), &block, Some(tc_1.clone()));
    let (_, view_2_without_tc) = pre_prepare_justified(view(2), &block, None);
    let (_, view_3_with_tc_1) = pre_prepare_justified(view(3), &block, Some(tc_1));
    for proposal in [view_1_with_tc, view_2_without_tc, view_3_with_tc_1] {
        assert!(delivered(proposal).is_none());
    }
}

#[test]
fn an_ill_formed_pre_prepare_delivered_in_process_is_dropped() {
    let validator_data = validator_data();
    let locked = metablock(1, &validator_data);
    let other = metablock(2, &validator_data);
    let follower = nodes()[0];
    assert_ne!(leader_of(view(2)), follower, "test assumes a follower");

    // a view-2 proposal carrying no certificate, received ahead of view 2
    let mut instance = started(follower, &locked, &validator_data);
    drain(&mut instance);
    let (leader, unjustified) = pre_prepare_justified(view(2), &locked, None);
    instance.handle_message(dummy_index(leader), unjustified);
    feed_timeouts(&mut instance, view(1), None, &quorum());
    let outputs = drain(&mut instance);
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))));
    assert_eq!(
        prepared_entries(&outputs),
        None,
        "view 2 is reached with no proposal stored for it"
    );

    // so it does not hold the place of the justified one
    let unlocked = timeout_certificate(view(1), None, &validator_data);
    let (leader, justified) = pre_prepare(view(2), &other, Some(unlocked));
    instance.handle_message(dummy_index(leader), justified);
    assert_eq!(
        prepared_entries(&drain(&mut instance)),
        Some(other.entries())
    );

    // a value other than the one its certificate locks
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    let tc = timeout_certificate(view(1), Some(qc), &validator_data);
    let mut instance = started(follower, &locked, &validator_data);
    drain(&mut instance);
    let (leader, lock_breaking) = pre_prepare_justified(view(2), &other, Some(tc));
    instance.handle_message(dummy_index(leader), lock_breaking);
    let outputs = drain(&mut instance);
    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))),
        "the certificate it carries is genuine, and is acted on"
    );
    assert_eq!(
        prepared_entries(&outputs),
        None,
        "a leader may not replace the locked value"
    );
}

#[test]
fn an_ill_formed_certificate_delivered_in_process_is_dropped() {
    let validator_data = validator_data();
    let locked = metablock(1, &validator_data);
    let other = metablock(2, &validator_data);
    let follower = nodes()[0];
    assert_ne!(leader_of(view(2)), follower, "test assumes a follower");

    // its signers claim a lock it no longer carries, which would free the next leader
    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    let stripped = TimeoutCertificate {
        high_prep_qc: None,
        ..timeout_certificate(view(1), Some(qc), &validator_data)
    };
    assert!(
        stripped.verify(&validator_data),
        "its signatures are genuine: only its shape is wrong"
    );

    let mut instance = started(follower, &locked, &validator_data);
    drain(&mut instance);
    instance.handle_message(dummy_index(nodes()[1]), Message::Tc(stripped.clone()));
    assert!(
        drain(&mut instance).is_empty(),
        "on its own it advances nothing"
    );

    let (leader, proposal) = pre_prepare_justified(view(2), &other, Some(stripped));
    instance.handle_message(dummy_index(leader), proposal);
    assert!(
        drain(&mut instance).is_empty(),
        "nor does the proposal it would unlock"
    );
}

#[test]
fn a_scope_without_a_real_view_does_not_decode() {
    let decode = |scope: MvbaScope<Slot>| {
        alloy_rlp::decode_exact::<MvbaScope<Slot>>(alloy_rlp::encode(scope)).ok()
    };
    let real = MvbaScope::new(SLOT, view(1));
    assert_eq!(decode(real), Some(real));
    assert_eq!(decode(MvbaScope::new(SLOT, FallbackView::GENESIS)), None);
    assert_eq!(decode(MvbaScope::new(SLOT, FallbackView(u64::MAX))), None);
}

#[test]
fn a_timeout_certificate_needs_one_group_per_distinct_vote() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let tc = timeout_certificate(view(1), None, &validator_data);
    let mut groups = tc.groups.clone();
    groups.extend(tc.groups.iter().cloned());
    let repeated = TimeoutCertificate {
        groups,
        ..tc.clone()
    };
    let empty = TimeoutCertificate {
        groups: Vec::new(),
        ..tc
    };
    for tc in [repeated, empty] {
        let (_, proposal) = pre_prepare(view(2), &block, Some(tc));
        assert!(delivered(proposal).is_none());
    }
}

// ---------------- standalone timeout certificates ----------------

#[test]
fn a_standalone_certificate_advances_the_view() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let tc = timeout_certificate(view(1), None, &validator_data);
    let message = delivered(Message::Tc(tc)).expect("a timeout certificate travels on its own");
    instance.handle_message(dummy_index(nodes()[1]), message);
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(2))),
        "the certificate alone is evidence the view was left; no proposal is needed"
    );
}

#[test]
fn advancing_a_view_forwards_its_certificate_once() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    feed_timeouts(&mut instance, view(1), None, &quorum());
    assert_eq!(
        forwarded_certificates(&drain(&mut instance)),
        vec![view(1)],
        "the certificate this validator formed goes out with the advance"
    );

    // the view it certifies is already left, however the certificate comes back
    let tc_1 = timeout_certificate(view(1), None, &validator_data);
    instance.handle_message(dummy_index(nodes()[1]), Message::Tc(tc_1.clone()));
    let (leader, proposal) = pre_prepare(view(2), &block, Some(tc_1));
    instance.handle_message(dummy_index(leader), proposal);
    assert!(forwarded_certificates(&drain(&mut instance)).is_empty());

    // a received certificate is forwarded on the advance it causes, and only then
    let tc_2 = timeout_certificate(view(2), None, &validator_data);
    instance.handle_message(dummy_index(nodes()[1]), Message::Tc(tc_2.clone()));
    instance.handle_message(dummy_index(nodes()[2]), Message::Tc(tc_2));
    assert_eq!(forwarded_certificates(&drain(&mut instance)), vec![view(2)]);
}

#[test]
fn a_certificate_for_a_view_already_left_is_not_forwarded() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    let tc_2 = timeout_certificate(view(2), None, &validator_data);
    instance.handle_message(dummy_index(nodes()[1]), Message::Tc(tc_2));
    let outputs = drain(&mut instance);
    assert!(scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(3))));
    assert_eq!(forwarded_certificates(&outputs), vec![view(2)]);

    // one below the window, one inside its lookback: neither moves this
    // validator, so neither is passed on
    for v in [1, 2] {
        let stale = timeout_certificate(view(v), None, &validator_data);
        instance.handle_message(dummy_index(nodes()[1]), Message::Tc(stale));
        assert!(
            drain(&mut instance).is_empty(),
            "a certificate that advances nothing is not forwarded"
        );
    }
}

#[test]
fn a_view_timeout_re_sends_the_certificate_that_entered_the_view() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    let outputs = drain(&mut instance);
    assert_eq!(timed_out_view(&outputs), Some(view(1)));
    assert!(
        forwarded_certificates(&outputs).is_empty(),
        "view 1 is entered on no certificate"
    );

    let tc_1 = timeout_certificate(view(1), None, &validator_data);
    instance.handle_message(dummy_index(nodes()[1]), Message::Tc(tc_1.clone()));
    assert!(scheduled_timers(&drain(&mut instance)).contains(&TimerEvent::ViewTimeout(view(2))));

    for _ in 0..2 {
        instance.handle_timer(TimerEvent::ViewTimeout(view(2)));
        let outputs = drain(&mut instance);
        assert_eq!(timed_out_view(&outputs), Some(view(2)));
        let resent: Vec<_> = broadcasts(&outputs)
            .into_iter()
            .filter(|message| matches!(message, Message::Tc(_)))
            .collect();
        assert_eq!(resent, vec![&Message::Tc(tc_1.clone())]);
    }
}

#[test]
fn a_standalone_certificate_before_propose_jumps_at_propose() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];
    assert_ne!(leader_of(view(6)), follower, "test assumes a follower");

    let mut instance = mvba(follower, &validator_data);
    let tc = timeout_certificate(view(5), None, &validator_data);
    instance.handle_message(dummy_index(nodes()[1]), Message::Tc(tc));
    assert!(
        drain(&mut instance).is_empty(),
        "an instance with no input sends nothing"
    );

    instance.propose(block);
    let outputs = drain(&mut instance);

    assert!(
        scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(view(6))),
        "the buffered certificate is acted on once the instance can run"
    );
    assert_eq!(forwarded_certificates(&outputs), vec![view(5)]);
}

#[test]
fn a_standalone_certificate_with_a_bad_signature_is_dropped() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];

    let mut instance = started(follower, &block, &validator_data);
    drain(&mut instance);

    // view 1's signatures presented as view 2's certificate
    let genuine = timeout_certificate(view(1), None, &validator_data);
    let forged = TimeoutCertificate {
        view: view(2),
        ..genuine
    };
    let message =
        delivered(Message::Tc(forged)).expect("well-formed: only its signatures are wrong");
    instance.handle_message(dummy_index(nodes()[1]), message);

    assert!(
        drain(&mut instance).is_empty(),
        "an unverified certificate neither advances the view nor is forwarded"
    );
}

// ---------------- the view timeout ----------------

#[test]
fn the_view_timeout_is_seven_delta() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];
    // Δ_R = 2Δ, plus 4Δ, plus max(Δ, Δ_sync) = Δ
    let seven_delta = DELTA.checked_mul(7).expect("a small duration");

    let mut instance = started(follower, &block, &validator_data);
    assert_eq!(
        timer_durations(&drain(&mut instance)),
        vec![(TimerEvent::ViewTimeout(view(1)), seven_delta)]
    );

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    assert_eq!(
        timer_durations(&drain(&mut instance)),
        vec![(TimerEvent::ViewTimeout(view(1)), seven_delta)],
        "the re-armed timer that paces timeout retransmission has the same period"
    );

    feed_timeouts(&mut instance, view(1), None, &quorum());
    assert!(
        timer_durations(&drain(&mut instance))
            .contains(&(TimerEvent::ViewTimeout(view(2)), seven_delta))
    );
}

// ---------------- entry: start and set_input ----------------

#[test]
fn a_started_instance_without_a_value_votes_and_times_out() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let follower = nodes()[0];
    assert_ne!(leader_of(view(1)), follower, "test assumes a follower");

    let mut instance = mvba(follower, &validator_data);
    instance.start();
    let outputs = drain(&mut instance);
    assert_eq!(
        scheduled_timers(&outputs),
        vec![TimerEvent::ViewTimeout(view(1))]
    );
    assert!(broadcasts(&outputs).is_empty());

    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    assert_eq!(
        prepared_entries(&drain(&mut instance)),
        Some(block.entries()),
        "preparing a leader's value needs no value of this validator's"
    );

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    assert_eq!(timed_out_view(&drain(&mut instance)), Some(view(1)));
}

#[test]
fn a_started_leader_proposes_as_soon_as_a_value_is_offered() {
    let validator_data = validator_data();
    let block = mixed_evidence_metablock(1, &validator_data);

    for v in [view(1), view(2)] {
        let mut instance = mvba(leader_of(v), &validator_data);
        instance.start();
        let mut outputs = drain(&mut instance);
        if v != view(1) {
            feed_timeouts(&mut instance, view(1), None, &quorum());
            outputs = drain(&mut instance);
        }

        assert!(
            scheduled_timers(&outputs).contains(&TimerEvent::ViewTimeout(v)),
            "the view runs, timer and all"
        );
        assert!(
            proposed(&outputs).is_none(),
            "nothing was offered for an unlocked view yet"
        );

        instance.set_input(block.clone());
        let outputs = drain(&mut instance);

        let proposal = proposed(&outputs).expect("the offer releases the waiting leader");
        assert_eq!(proposal.view, v);
        assert_eq!(proposal.value, block);
        assert_eq!(
            proposal.tc.as_ref().map(|tc| tc.view.next()),
            (v != view(1)).then_some(v)
        );
        assert!(
            delivered(Message::PrePrepare(proposal.clone())).is_some(),
            "and peers admit what it sent"
        );
    }
}

#[test]
fn a_timed_out_leader_does_not_propose_on_offer() {
    let validator_data = validator_data();
    let block = mixed_evidence_metablock(1, &validator_data);

    let mut instance = mvba(leader_of(view(1)), &validator_data);
    instance.start();
    drain(&mut instance);

    instance.handle_timer(TimerEvent::ViewTimeout(view(1)));
    assert_eq!(timed_out_view(&drain(&mut instance)), Some(view(1)));

    instance.set_input(block);
    assert!(
        proposed(&drain(&mut instance)).is_none(),
        "a leader that has timed out in its view proposes nothing there"
    );
}

#[test]
fn the_latest_offer_is_the_one_proposed() {
    let validator_data = validator_data();
    let non_fast = mixed_evidence_metablock(2, &validator_data);
    let fast = metablock(3, &validator_data);

    // what the leader of view 2 proposes there, after registering `input`, if
    // any, and having each of `offers` set in view 1
    let proposed_in_view_2 = |input: Option<&Metablock>, offers: &[&Metablock]| {
        let mut instance = mvba(leader_of(view(2)), &validator_data);
        match input {
            Some(input) => instance.propose(input.clone()),
            None => instance.start(),
        }
        for value in offers {
            instance.set_input((*value).clone());
        }
        drain(&mut instance);

        feed_timeouts(&mut instance, view(1), None, &quorum());
        proposed(&drain(&mut instance))
            .expect("the view-2 leader holds an offer")
            .value
            .clone()
    };

    assert_eq!(proposed_in_view_2(None, &[&non_fast, &fast]), fast);
    assert_eq!(
        proposed_in_view_2(None, &[&fast, &non_fast]),
        non_fast,
        "the order decides, not the kind of value"
    );
    assert_eq!(
        proposed_in_view_2(Some(&non_fast), &[&fast]),
        fast,
        "an offer displaces the input `propose` registered"
    );

    // a leader that has proposed in its view does not propose there again
    let mut instance = mvba(leader_of(view(1)), &validator_data);
    instance.propose(non_fast.clone());
    assert_eq!(
        proposed(&drain(&mut instance)).map(|proposal| &proposal.value),
        Some(&non_fast)
    );
    instance.set_input(fast);
    assert!(
        proposed(&drain(&mut instance)).is_none(),
        "a later offer is not proposed in a view already proposed in"
    );
}

#[test]
fn an_invalid_offer_is_ignored() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    // the same entries, certified for another slot
    let block_entries = block.entries();
    let elsewhere = Metablock::new(Lanes::new(NUM_LANES, |j| {
        CertifiedEntry::FastQc(strong_qc(
            ProposalScope::new(Slot(SLOT.get() + 1), j),
            block_entries[j].clone(),
            &quorum(),
            &validator_data,
        ))
    }));

    let mut instance = mvba(leader_of(view(1)), &validator_data);
    instance.start();
    drain(&mut instance);

    instance.set_input(elsewhere);
    assert!(
        proposed(&drain(&mut instance)).is_none(),
        "an invalid value is no proposal"
    );

    instance.set_input(block.clone());
    let outputs = drain(&mut instance);
    assert_eq!(
        proposed(&outputs).map(|proposal| &proposal.value),
        Some(&block),
        "and it does not hold the place of a valid one"
    );
}

#[test]
fn an_offer_after_deciding_is_ignored() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    let other = metablock(2, &validator_data);
    let follower = nodes()[0];
    assert_ne!(leader_of(view(1)), follower, "test assumes a follower");

    let mut instance = mvba(follower, &validator_data);
    instance.start();
    let (leader, proposal) = pre_prepare(view(1), &block, None);
    instance.handle_message(dummy_index(leader), proposal);
    feed_commit_votes(&mut instance, view(1), &block, &quorum());
    drain(&mut instance);
    assert_eq!(instance.decision(), Some(&block));

    instance.set_input(other);
    assert!(drain(&mut instance).is_empty());
    assert!(
        instance.input.is_none(),
        "a decided instance keeps no offer"
    );
    assert_eq!(instance.decision(), Some(&block));
}

#[test]
fn a_second_propose_proposes_nothing_more() {
    let validator_data = validator_data();
    let first = metablock(1, &validator_data);
    let second = metablock(2, &validator_data);

    let mut instance = mvba(leader_of(view(1)), &validator_data);
    instance.propose(first.clone());
    let outputs = drain(&mut instance);
    assert_eq!(
        proposed(&outputs).map(|proposal| &proposal.value),
        Some(&first)
    );
    instance.propose(second.clone());
    assert!(drain(&mut instance).is_empty(), "one input per instance");

    // nor does the second input surface in a later view this validator leads
    let mut instance = mvba(leader_of(view(2)), &validator_data);
    instance.propose(first.clone());
    instance.propose(second);
    drain(&mut instance);
    feed_timeouts(&mut instance, view(1), None, &quorum());
    let outputs = drain(&mut instance);
    assert_eq!(
        proposed(&outputs).map(|proposal| &proposal.value),
        Some(&first)
    );
}

#[test]
fn a_propose_after_an_invalid_one_is_ignored() {
    let validator_data = validator_data();
    let block = metablock(1, &validator_data);
    // the same entries, certified for another slot
    let block_entries = block.entries();
    let elsewhere = Metablock::new(Lanes::new(NUM_LANES, |j| {
        CertifiedEntry::FastQc(strong_qc(
            ProposalScope::new(Slot(SLOT.get() + 1), j),
            block_entries[j].clone(),
            &quorum(),
            &validator_data,
        ))
    }));

    let mut instance = mvba(leader_of(view(1)), &validator_data);
    instance.propose(elsewhere);
    instance.propose(block);
    assert!(
        proposed(&drain(&mut instance)).is_none(),
        "the first propose started the instance; the second is no input"
    );
    assert!(instance.input.is_none());
}

#[test]
fn a_locked_leader_proposes_the_locked_block_not_its_offer() {
    let validator_data = validator_data();
    let own = metablock(1, &validator_data);
    let locked = metablock(2, &validator_data);

    let mut instance = started(leader_of(view(2)), &own, &validator_data);
    let (leader, proposal) = pre_prepare(view(1), &locked, None);
    instance.handle_message(dummy_index(leader), proposal);
    assert_eq!(
        prepared_entries(&drain(&mut instance)),
        Some(locked.entries())
    );

    let qc = prepare_qc(view(1), &locked.entries(), &validator_data);
    feed_timeouts(&mut instance, view(1), Some(qc), &quorum());
    let outputs = drain(&mut instance);

    let proposal = proposed(&outputs).expect("the locked block is held, so the leader proposes");
    assert_eq!(proposal.view, view(2));
    assert_eq!(
        proposal.value, locked,
        "the lock binds the leader, whatever it was offered"
    );
}

// ---------------- the genericity pin ----------------

/// A second value type, with nothing of a metablock about it: its projection is
/// a bare integer and its validation context is `()`
///
/// The suite above only ever instantiates the MVBA at `V = Metablock`, so it
/// cannot notice a metablock-specific assumption creeping back into the generic
/// code. Instantiating it here at a value type that shares none of those
/// properties is what does
mod toy_value {
    use std::sync::Arc;

    use super::{
        super::{
            super::{
                super::types::{NodeId, ValidatorData, VoteMsg},
                MVBAOutput, Mvba, MvbaEntries, SlotKind, ValidateInput, Votable,
            },
            MonadMvba, MvbaContext, TimerEvent,
            messages::{FallbackCommitVote, MvbaMessage, PrePrepareMsg, PrepareVote},
            test_helpers::{
                DELTA, SLOT, dummy_index, leader_of, nodes, quorum, validator_data, view,
            },
        },
        MvbaScope,
    };

    #[derive(Clone, PartialEq, Eq, Hash, Debug)]
    struct TestValue(u64);

    impl ValidateInput for TestValue {
        /// Nothing about a slot or a validator set: the context is the value
        /// type's business, and this value type needs none
        type Context = ();

        fn validate(&self, (): &Self::Context) -> bool {
            true
        }
    }

    impl Votable for TestValue {
        type Entries = u64;

        fn entries(&self) -> Self::Entries {
            self.0
        }
    }

    impl MvbaEntries for u64 {
        type Kind = SlotKind;
    }

    fn instance(node: NodeId, validator_data: &Arc<ValidatorData>) -> MonadMvba<TestValue> {
        MonadMvba::new(
            MvbaContext {
                id: SLOT,
                self_index: dummy_index(node),
                key: Arc::new(node.keypair()),
                validator_data: validator_data.clone(),
                delta: DELTA,
            },
            (),
        )
    }

    // the messages that the outputs send
    fn sent<M, T>(outputs: Vec<MVBAOutput<M, T>>) -> Vec<M> {
        let mut sent = Vec::new();
        for output in outputs {
            if let MVBAOutput::Send(outbound) = output {
                sent.push(outbound.message);
            }
        }
        sent
    }

    /// The happy path at a value type that is not a metablock: a proposal is
    /// accepted, prepare and commit quorums form over the projection, and the
    /// decision hands back the value itself
    #[test]
    fn a_second_value_type_reaches_a_decision() {
        let validator_data = validator_data();
        let leader = leader_of(view(1));
        let follower = *nodes()
            .iter()
            .find(|node| **node != leader)
            .expect("four validators, one leader");
        let value = TestValue(7);

        let mut instance = instance(follower, &validator_data);
        instance.propose(value.clone());
        drain(&mut instance);

        let proposal =
            PrePrepareMsg::new_signed(SLOT, view(1), value.clone(), None, &leader.keypair());
        instance.handle_message(dummy_index(leader), MvbaMessage::PrePrepare(proposal));
        let prepares = sent(drain(&mut instance));
        let mut prepares = prepares.iter();
        assert!(
            prepares.any(|message| matches!(message, MvbaMessage::Prepare(_))),
            "an accepted proposal is voted to prepare"
        );

        for node in quorum() {
            let msg = VoteMsg::new_signed(
                MvbaScope::new(SLOT, view(1)),
                PrepareVote::<<TestValue as Votable>::Entries>(value.entries()),
                &node.keypair(),
            );
            instance.handle_message(dummy_index(node), MvbaMessage::Prepare(msg));
        }
        let commits = sent(drain(&mut instance));
        let mut commits = commits.iter();
        assert!(
            commits.any(|message| matches!(message, MvbaMessage::Commit(_))),
            "a prepare certificate over the projection is voted to commit"
        );

        for node in quorum() {
            let msg = VoteMsg::new_signed(
                MvbaScope::new(SLOT, view(1)),
                FallbackCommitVote::<<TestValue as Votable>::Entries>(value.entries()),
                &node.keypair(),
            );
            instance.handle_message(dummy_index(node), MvbaMessage::Commit(msg));
        }

        assert_eq!(
            instance.decision(),
            Some(&value),
            "the decision is the value itself, not a projection of it"
        );
        assert!(instance.decision_proof().is_some());
    }

    /// `drain`, for this instantiation: the shared helper is typed at
    /// `V = Metablock`
    fn drain(
        instance: &mut MonadMvba<TestValue>,
    ) -> Vec<MVBAOutput<MvbaMessage<TestValue>, TimerEvent<TestValue>>> {
        std::iter::from_fn(|| instance.poll()).collect()
    }
}
