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

use std::collections::VecDeque;

use bytes::Bytes;
use monad_mcp_common::{
    TimestampDelta, ValidatorIndex, ValidatorSet,
    spec::ProposalHeader as _,
    stub::{NodeId, Scheme},
};
use monad_mcp_da::stub::{DAMessage, DAOutbound, FirstHopDissemination, InvalidEncoding, taint};
use monad_pq_api::{
    ChorusDACommand, Component, EpochHandle, Inbound, Lane, Proposal, ProposalDAEvent,
    ProposalScope, SignedProposalHeader, Slot, SlotLifecycle, Timestamp, WirePriority,
    chain_sync::ChainSyncMessage,
    da::{DAInput, DAOutput},
};
use monad_pq_net::wire::{Fits as _, WireMessage};
use monad_pq_test_util::{SCHEME, credential, epoch_of, header, header_by};

use super::{Da, KEEP_AFTER_CAP, MAX_PROPOSAL_LEN, ProposalCheck, check_proposal};

const N: u64 = 4;
const SLOT: Slot = Slot(5);
const LANE: Lane = Lane::new_unchecked(0);
const SCOPE: ProposalScope = ProposalScope::new(SLOT, LANE);
// validator 0 proposes on lane 0 (epoch_of)
const PROPOSER: u64 = 0;
const DELTA: TimestampDelta = TimestampDelta::from_millis(100);
const MESSAGE_LEN: usize = 20_000;

fn payload() -> Bytes {
    (0..MESSAGE_LEN).map(|i| (i * 31 % 251) as u8).collect()
}

fn da(validator: u64, epoch: &EpochHandle) -> Da {
    Da::new(DELTA, credential(NodeId::dummy(validator)), epoch.clone())
}

fn open(da: &mut Da, slot: Slot, deadline: Timestamp) {
    let opened = SlotLifecycle::Opened { slot, deadline };
    da.handle(Timestamp::GENESIS, DAInput::Lifecycle(opened));
}

fn propose(da: &mut Da, now: Timestamp, payload: Bytes) {
    let proposal = Proposal {
        slot: SLOT,
        lane: LANE,
        payload,
    };
    let propose = DAInput::Propose {
        scheme: SCHEME,
        proposal,
    };
    da.handle(now, propose);
}

fn outputs(da: &mut Da) -> Vec<DAOutput> {
    std::iter::from_fn(|| da.poll()).collect()
}

fn nodes(ids: impl IntoIterator<Item = u64>) -> Vec<NodeId> {
    ids.into_iter().map(NodeId::dummy).collect()
}

fn index_of(node: &NodeId) -> usize {
    (0..N as usize)
        .find(|&i| NodeId::dummy(i as u64) == *node)
        .expect("a validator")
}

fn first_hop(
    scheme: Scheme,
    scope: ProposalScope,
    payload: &Bytes,
    author: u64,
    epoch: &EpochHandle,
) -> FirstHopDissemination {
    let validators = epoch.validators_at(scope.slot).expect("in the epoch");
    let author = credential(NodeId::dummy(author));
    FirstHopDissemination::build(scheme, scope, payload, &author, &validators).expect("fits")
}

fn deliver(da: &mut Da, now: Timestamp, sender: u64, message: DAMessage) {
    let sender = NodeId::dummy(sender);
    da.handle(now, DAInput::Message(Inbound { sender, message }));
}

fn pin_all(das: &mut [Da], now: Timestamp, header: &SignedProposalHeader) {
    let holders = ValidatorSet::from_iter([ValidatorIndex::new_unchecked(PROPOSER as usize)]);
    for da in das {
        let pin = ChorusDACommand::Pin {
            j: LANE,
            pid: header.pid(),
            holders,
        };
        da.handle(now, DAInput::Command(SLOT, pin));
    }
}

fn resolutions(reports: &[Report]) -> Vec<(ProposalScope, SignedProposalHeader, Option<Bytes>)> {
    reports
        .iter()
        .filter_map(|report| match report {
            Report::Resolved {
                scope,
                header,
                message,
            } => Some((*scope, header.clone(), message.clone())),
            Report::Event(_) => None,
        })
        .collect()
}

#[test]
fn a_proposal_sends_its_signed_header_before_its_chunks() {
    let epoch = epoch_of(N);
    let mut proposer = da(PROPOSER, &epoch);
    open(&mut proposer, SLOT, Timestamp::GENESIS);
    propose(&mut proposer, Timestamp::GENESIS, payload());

    let sends: Vec<DAOutbound> = outputs(&mut proposer)
        .into_iter()
        .filter_map(|output| match output {
            DAOutput::Send(outbound) => Some(outbound),
            _ => None,
        })
        .collect();
    let validators = epoch.validators_at(SLOT).expect("in the epoch");
    let expected = FirstHopDissemination::build(
        SCHEME,
        SCOPE,
        &payload(),
        &credential(NodeId::dummy(PROPOSER)),
        &validators,
    )
    .expect("fits");
    let owners: Vec<NodeId> = expected
        .into_disseminations(&[])
        .into_iter()
        .map(|(owner, _)| owner)
        .collect();
    assert!(!owners.is_empty());
    assert!(sends.len() > owners.len());

    // every other validator gets the proposer's signed header first
    let DAMessage::SignedHeader(signed_header) = &sends[0].message else {
        panic!("the signed header leads");
    };
    assert_eq!(sends[0].to, nodes(1..N));
    assert_eq!(sends[0].qos.priority, WirePriority::High);
    let expected_header = header(&epoch, SCOPE, &payload());
    assert_eq!(signed_header.signed_header, expected_header);

    // then each owner its chunks, one by one
    let first_hop = &sends[1..=owners.len()];
    for (outbound, owner) in first_hop.iter().zip(&owners) {
        assert_eq!(outbound.to, vec![*owner]);
        assert_ne!(*owner, NodeId::dummy(PROPOSER));
        assert_eq!(outbound.qos.priority, WirePriority::High);
        let DAMessage::Dissemination(dissemination) = &outbound.message else {
            panic!("chunks follow the header");
        };
        assert_eq!(dissemination.header, expected_header.header);
    }
    let later_headers = sends[1..]
        .iter()
        .filter(|outbound| matches!(outbound.message, DAMessage::SignedHeader(_)));
    assert_eq!(later_headers.count(), 0);
}

// what one node reported, in order
enum Report {
    Event(ProposalDAEvent),
    Resolved {
        scope: ProposalScope,
        header: SignedProposalHeader,
        message: Option<Bytes>,
    },
}

// Runs the nodes until no message is in flight; every send arrives at once,
// unless `lost` drops it. Returns the number of pulls sent.
fn exchange(
    das: &mut [Da],
    now: Timestamp,
    reports: &mut [Vec<Report>],
    lost: impl Fn(&NodeId, &DAMessage) -> bool,
) -> usize {
    let mut in_flight = VecDeque::new();
    let mut pulls = 0;
    loop {
        for (i, da) in das.iter_mut().enumerate() {
            for output in outputs(da) {
                match output {
                    DAOutput::Send(outbound) => in_flight.push_back((i, outbound)),
                    DAOutput::Consensus(slot, event) => {
                        assert_eq!((slot, event.j), (SLOT, LANE));
                        reports[i].push(Report::Event(event.event));
                    }
                    DAOutput::Resolved {
                        scope,
                        header,
                        message,
                    } => reports[i].push(Report::Resolved {
                        scope,
                        header,
                        message,
                    }),
                }
            }
        }
        let Some((from, outbound)) = in_flight.pop_front() else {
            return pulls;
        };
        if matches!(outbound.message, DAMessage::Pull(_)) {
            pulls += 1;
        }
        let sender = NodeId::dummy(from as u64);
        for to in &outbound.to {
            if lost(to, &outbound.message) {
                continue;
            }
            let message = outbound.message.clone();
            let input = DAInput::Message(Inbound { sender, message });
            das[index_of(to)].handle(now, input);
        }
    }
}

#[test]
fn four_nodes_resolve_a_proposal_with_its_header_one_by_a_pull() {
    let epoch = epoch_of(N);
    let mut das: Vec<Da> = (0..N).map(|i| da(i, &epoch)).collect();
    let mut reports: Vec<Vec<Report>> = (0..N).map(|_| Vec::new()).collect();
    let deadline = Timestamp::GENESIS + DELTA;
    for da in &mut das {
        open(da, SLOT, deadline);
    }

    // validator 3 gets the signed header, but no chunk before the deadline
    let late = NodeId::dummy(3);
    let chunks_to_late = |to: &NodeId, message: &DAMessage| {
        *to == late && matches!(message, DAMessage::Dissemination(_))
    };
    propose(&mut das[PROPOSER as usize], Timestamp::GENESIS, payload());
    let pulls = exchange(&mut das, Timestamp::GENESIS, &mut reports, chunks_to_late);
    assert_eq!(pulls, 0);
    let has_resolved = |reports: &[Report]| {
        reports
            .iter()
            .any(|report| matches!(report, Report::Resolved { .. }))
    };
    assert!(!has_resolved(&reports[3]));
    assert!(reports[..3].iter().all(|reports| has_resolved(reports)));

    // at the deadline consensus pins the proposal, and validator 3 pulls it
    let expected = header(&epoch, SCOPE, &payload());
    let holders = ValidatorSet::from_iter([ValidatorIndex::new_unchecked(PROPOSER as usize)]);
    let before_pin = reports[3].len();
    for da in &mut das {
        let pin = ChorusDACommand::Pin {
            j: LANE,
            pid: expected.pid(),
            holders,
        };
        da.handle(deadline, DAInput::Command(SLOT, pin));
    }
    let first_pull = deadline + DELTA;
    for da in &mut das {
        da.handle_due(first_pull);
    }
    let pulls = exchange(&mut das, first_pull, &mut reports, |_, _| false);
    assert!(pulls > 0);
    assert!(has_resolved(&reports[3]));

    for (i, reports) in reports.iter().enumerate() {
        let position = |wanted: &dyn Fn(&Report) -> bool| {
            let found = reports.iter().position(wanted);
            found.unwrap_or_else(|| panic!("validator {i} misses a report"))
        };
        let received = position(
            &|report| matches!(report, Report::Event(ProposalDAEvent::HeaderReceived(h)) if *h == expected),
        );
        let fulfilled = position(&|report| {
            matches!(report, Report::Event(ProposalDAEvent::ObligationFulfilled(pid))
                if *pid == expected.pid())
        });
        let resolved_event = position(&|report| {
            matches!(report, Report::Event(ProposalDAEvent::Resolved(pid, Ok(message)))
                if *pid == expected.pid() && *message == payload())
        });
        let resolved = position(&|report| matches!(report, Report::Resolved { .. }));
        let Report::Resolved {
            scope,
            header,
            message,
        } = &reports[resolved]
        else {
            unreachable!();
        };
        assert_eq!(*scope, SCOPE);
        assert_eq!(*header, expected);
        assert_eq!(message.as_ref(), Some(&payload()));

        assert!(received < fulfilled && fulfilled < resolved_event);
        if i == 3 {
            assert!(received < before_pin && fulfilled >= before_pin);
        }
        // the resolution leads the consensus event that carries it
        assert_eq!(resolved + 1, resolved_event);
        let resolutions = reports
            .iter()
            .filter(|report| matches!(report, Report::Resolved { .. }));
        assert_eq!(resolutions.count(), 1);
    }
}

#[test]
fn an_equivocated_lane_resolves_with_the_pinned_header() {
    let epoch = epoch_of(N);
    let mut das: Vec<Da> = (0..N).map(|i| da(i, &epoch)).collect();
    let mut reports: Vec<Vec<Report>> = (0..N).map(|_| Vec::new()).collect();
    let deadline = Timestamp::GENESIS + DELTA;
    for da in &mut das {
        open(da, SLOT, deadline);
    }

    // validator 3 first gets the proposer's header over other bytes
    let other = Bytes::from(vec![0x5a; MESSAGE_LEN]);
    let first = first_hop(SCHEME, SCOPE, &other, PROPOSER, &epoch).signed_header_msg();
    let first_header = first.signed_header.clone();
    deliver(
        &mut das[3],
        Timestamp::GENESIS,
        PROPOSER,
        DAMessage::SignedHeader(first),
    );

    // then the header of what the proposer's DA proposes, but no chunk
    let late = NodeId::dummy(3);
    let chunks_to_late = |to: &NodeId, message: &DAMessage| {
        *to == late && matches!(message, DAMessage::Dissemination(_))
    };
    propose(&mut das[PROPOSER as usize], Timestamp::GENESIS, payload());
    exchange(&mut das, Timestamp::GENESIS, &mut reports, chunks_to_late);
    let pinned = header(&epoch, SCOPE, &payload());
    assert_ne!(first_header.pid(), pinned.pid());
    let received: Vec<&SignedProposalHeader> = reports[3]
        .iter()
        .filter_map(|report| match report {
            Report::Event(ProposalDAEvent::HeaderReceived(header)) => Some(header),
            _ => None,
        })
        .collect();
    assert_eq!(received, [&first_header, &pinned]);
    assert!(resolutions(&reports[3]).is_empty());

    // consensus pins the second, and validator 3 pulls it
    pin_all(&mut das, deadline, &pinned);
    let first_pull = deadline + DELTA;
    for da in &mut das {
        da.handle_due(first_pull);
    }
    let pulls = exchange(&mut das, first_pull, &mut reports, |_, _| false);
    assert!(pulls > 0);
    assert_eq!(resolutions(&reports[3]), [(SCOPE, pinned, Some(payload()))]);
}

#[test]
fn an_invalid_encoding_resolves_without_a_message() {
    let epoch = epoch_of(N);
    let mut das: Vec<Da> = (0..N).map(|i| da(i, &epoch)).collect();
    let mut reports: Vec<Vec<Report>> = (0..N).map(|_| Vec::new()).collect();
    for da in &mut das {
        open(da, SLOT, Timestamp::GENESIS + DELTA);
    }

    // a Byzantine proposer's tainted hollow proposal: its chunks are valid
    // under its root; hollow messages are shared by root, so no other test's payload
    let tainted = Bytes::from(vec![0x53; MESSAGE_LEN]);
    let first_hop = first_hop(Scheme::D33HollowSecp, SCOPE, &tainted, PROPOSER, &epoch);
    taint(first_hop.header());
    let signed_header = first_hop.signed_header_msg();
    let expected = signed_header.signed_header.clone();

    // delivered as Da::propose sends it
    let now = Timestamp::GENESIS;
    let proposer = &mut das[PROPOSER as usize];
    deliver(
        proposer,
        now,
        PROPOSER,
        DAMessage::SignedHeader(signed_header.clone()),
    );
    deliver(
        proposer,
        now,
        PROPOSER,
        DAMessage::Dissemination(first_hop.whole()),
    );
    for peer in 1..N {
        let message = DAMessage::SignedHeader(signed_header.clone());
        deliver(&mut das[peer as usize], now, PROPOSER, message);
    }
    for (owner, chunks) in first_hop.into_disseminations(&[]) {
        let message = DAMessage::Dissemination(chunks);
        deliver(&mut das[index_of(&owner)], now, PROPOSER, message);
    }
    exchange(&mut das, now, &mut reports, |_, _| false);

    for reports in &reports {
        assert_eq!(resolutions(reports), [(SCOPE, expected.clone(), None)]);
        let invalid = |report: &Report| {
            matches!(report, Report::Event(ProposalDAEvent::Resolved(pid, Err(InvalidEncoding)))
                if *pid == expected.pid())
        };
        assert!(reports.iter().any(invalid));
    }
}

#[test]
fn headers_are_dropped_with_the_slots_the_runtime_closes() {
    let epoch = epoch_of(N);
    let mut proposer = da(PROPOSER, &epoch);
    // validator 1 proposes on lane 1 below; 2 proposes on no lane
    let mut peer = da(2, &epoch);
    for slot in [Slot(5), Slot(6), Slot(7)] {
        open(&mut peer, slot, Timestamp::GENESIS);
        open(&mut proposer, slot, Timestamp::GENESIS);
        let scope = ProposalScope::new(slot, LANE);
        let proposal = Proposal {
            slot,
            lane: LANE,
            payload: payload(),
        };
        proposer.handle(
            Timestamp::GENESIS,
            DAInput::Propose {
                scheme: SCHEME,
                proposal,
            },
        );
        let signed_header = outputs(&mut proposer)
            .into_iter()
            .find_map(|output| match output {
                DAOutput::Send(outbound) => match outbound.message {
                    DAMessage::SignedHeader(message) => Some(message),
                    _ => None,
                },
                _ => None,
            })
            .expect("a signed header");
        assert_eq!(signed_header.signed_header.scope(), scope);
        let input = DAInput::Message(Inbound {
            sender: NodeId::dummy(PROPOSER),
            message: DAMessage::SignedHeader(signed_header),
        });
        peer.handle(Timestamp::GENESIS, input);
    }
    let cached = |da: &Da| da.headers.keys().copied().collect::<Vec<_>>();
    assert_eq!(cached(&peer), [Slot(5), Slot(6), Slot(7)]);

    // execution does not bear on what DA keeps
    let executed = SlotLifecycle::ExecAgreed { cap: Slot(7) };
    peer.handle(Timestamp::GENESIS, DAInput::Lifecycle(executed));
    assert_eq!(cached(&peer), [Slot(5), Slot(6), Slot(7)]);

    // a cap more than KEEP_AFTER_CAP past slot 5 drops it, and keeps slot 6
    let agreed = SlotLifecycle::CapAgreed {
        cap: Slot(6 + KEEP_AFTER_CAP),
    };
    peer.handle(Timestamp::GENESIS, DAInput::Lifecycle(agreed));
    assert_eq!(cached(&peer), [Slot(6), Slot(7)]);
    outputs(&mut peer);

    // and so does the runtime: a header for closed slot 5 yields nothing
    let lane_1 = Lane::new_unchecked(1);
    for (slot, kept) in [(Slot(5), false), (Slot(6), true)] {
        let scope = ProposalScope::new(slot, lane_1);
        let message = first_hop(SCHEME, scope, &payload(), 1, &epoch).signed_header_msg();
        let expected = message.signed_header.clone();
        deliver(
            &mut peer,
            Timestamp::GENESIS,
            1,
            DAMessage::SignedHeader(message),
        );
        let outputs = outputs(&mut peer);
        let reported = outputs.iter().any(|output| {
            matches!(output, DAOutput::Consensus(s, event)
                if *s == slot && event.event == ProposalDAEvent::HeaderReceived(expected.clone()))
        });
        assert_eq!(reported, kept, "{slot:?}");
        assert_eq!(outputs.is_empty(), !kept, "{slot:?}");
    }
    assert_eq!(cached(&peer), [Slot(6), Slot(7)]);
}

#[test]
fn a_proposal_matches_its_header() {
    let epoch = epoch_of(N);
    let header = header(&epoch, SCOPE, &payload());
    assert_eq!(
        check_proposal(&epoch, SCOPE, &header, &payload()),
        ProposalCheck::Matches
    );
}

#[test]
fn a_secp_proposal_matches_its_header() {
    let epoch = epoch_of(N);
    let header = first_hop(Scheme::D33Secp, SCOPE, &payload(), PROPOSER, &epoch)
        .signed_header_msg()
        .signed_header;
    assert_eq!(
        check_proposal(&epoch, SCOPE, &header, &payload()),
        ProposalCheck::Matches
    );
}

#[test]
fn other_bytes_do_not_match() {
    let epoch = epoch_of(N);
    let header = header(&epoch, SCOPE, &payload());

    let mut same_len = payload().to_vec();
    same_len[MESSAGE_LEN / 2] ^= 1;
    let same_len = Bytes::from(same_len);
    assert_eq!(
        check_proposal(&epoch, SCOPE, &header, &same_len),
        ProposalCheck::Mismatch
    );
    let shorter = payload().slice(1..);
    assert_eq!(
        check_proposal(&epoch, SCOPE, &header, &shorter),
        ProposalCheck::Mismatch
    );
}

#[test]
fn a_header_of_another_scope_does_not_match() {
    let epoch = epoch_of(N);
    let header = header(&epoch, SCOPE, &payload());
    let other_lane = ProposalScope::new(SLOT, Lane::new_unchecked(1));
    let other_slot = ProposalScope::new(Slot(6), LANE);
    for scope in [other_lane, other_slot] {
        assert_eq!(
            check_proposal(&epoch, scope, &header, &payload()),
            ProposalCheck::Mismatch
        );
    }
}

#[test]
fn a_header_not_of_the_lanes_proposer_does_not_match() {
    let epoch = epoch_of(N);
    // validator 2 proposes on no lane
    let forged = header_by(NodeId::dummy(2), &epoch, SCOPE, &payload());
    assert_eq!(
        check_proposal(&epoch, SCOPE, &forged, &payload()),
        ProposalCheck::Mismatch
    );

    // the proposer's header under another's signature
    let mut resigned = header(&epoch, SCOPE, &payload());
    resigned.sig = forged.sig;
    assert_eq!(
        check_proposal(&epoch, SCOPE, &resigned, &payload()),
        ProposalCheck::Mismatch
    );
}

#[test]
fn a_hollow_header_matches_only_its_bytes() {
    let epoch = epoch_of(N);
    let hollow = first_hop(
        Scheme::D33HollowLeanSig,
        SCOPE,
        &payload(),
        PROPOSER,
        &epoch,
    )
    .signed_header_msg()
    .signed_header;
    assert_eq!(
        check_proposal(&epoch, SCOPE, &hollow, &payload()),
        ProposalCheck::Matches
    );
    let mut other = payload().to_vec();
    other[0] ^= 1;
    assert_eq!(
        check_proposal(&epoch, SCOPE, &hollow, &Bytes::from(other)),
        ProposalCheck::Mismatch
    );
}

fn payload_of(len: usize) -> Bytes {
    (0..len).map(|i| (i * 31 % 251) as u8).collect()
}

// what the proposer's own DA reports for its proposal: to Chain Sync, to Cadence
fn own_verdicts(len: usize) -> (Option<bool>, Option<bool>) {
    let epoch = epoch_of(N);
    let mut proposer = da(PROPOSER, &epoch);
    open(&mut proposer, SLOT, Timestamp::GENESIS);
    propose(&mut proposer, Timestamp::GENESIS, payload_of(len));
    let mut to_chain_sync = None;
    let mut to_cadence = None;
    for output in outputs(&mut proposer) {
        match output {
            DAOutput::Resolved { message, .. } => to_chain_sync = Some(message.is_some()),
            DAOutput::Consensus(_, event) => {
                if let ProposalDAEvent::Resolved(_, resolved) = event.event {
                    to_cadence = Some(resolved.is_ok());
                }
            }
            _ => {}
        }
    }
    (to_chain_sync, to_cadence)
}

#[test]
fn a_proposal_over_the_size_limit_is_invalid() {
    assert_eq!(own_verdicts(MAX_PROPOSAL_LEN), (Some(true), Some(true)));
    assert_eq!(
        own_verdicts(MAX_PROPOSAL_LEN + 1),
        (Some(false), Some(false))
    );
}

// the reason for the limit: Chain Sync serves a proposal in one message
#[test]
fn a_proposal_response_at_the_size_limit_fits_the_transport() {
    let epoch = epoch_of(N);
    let largest = payload_of(MAX_PROPOSAL_LEN);
    let response = ChainSyncMessage::ProposalResp {
        scope: SCOPE,
        header: header(&epoch, SCOPE, &largest),
        bytes: largest,
    };
    let wire = WireMessage::ChainSync(alloy_rlp::encode(&response).into());
    assert!(wire.fits());
}

#[test]
fn a_pulled_proposal_over_the_size_limit_does_not_match() {
    let epoch = epoch_of(N);
    let large = payload_of(MAX_PROPOSAL_LEN + 1);
    let header = header(&epoch, SCOPE, &large);
    assert_eq!(
        check_proposal(&epoch, SCOPE, &header, &large),
        ProposalCheck::Mismatch
    );
}
