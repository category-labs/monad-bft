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

//! Broken bytes into every decoder of the wire messages. The valid messages
//! are what the validators of a short run send, with colluding validators and
//! one validator cut off for a while, and built ones for the kinds that such
//! a run does not need. No input may panic a decoder, a valid message decodes
//! to itself, and bytes that decode at all are the encoding of what they
//! decode to: the dedup of the votes and of the repeater goes by bytes.
//!
//! The runs of the campaign with `Arms::mutate` put such bytes into the
//! receive path of running validators.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use bytes::Bytes;
use monad_mcp_common::spec::ProposalHeader as _;
use monad_mcp_node::da;
use monad_pq_api::{
    NodeId, Slot, Timestamp,
    chain_sync::{ChainHash, ChainSyncMessage},
    da::Scheme,
    ledger::{ExecState, ExecStateData, StateRoot},
    state_sync::{StateSyncMessage, StateSyncRequest, StateSyncResponse},
};
use monad_pq_net::wire::{Wire, WireMessage};
use monad_pq_node::{NodeOutput, router::NodeMessage};

use crate::{
    colluder::{Arms, EnvelopeLog, Plot, colluder},
    harness::{
        SimNode, at_deadline, end_of, factory, isolate, node_config, reliable, start_swarm,
        wire_kind, with_windows,
    },
    sweep::Draw,
};

const SEED: u64 = 0xB17E;
const VALIDATORS: u64 = 4;
const SLOTS: u64 = 40;
const PER_KIND: usize = 40;
const MUTANTS: u64 = 500_000;

// `bytes` with bits flipped, a byte set, cut, extended, a range removed or
// repeated, or its head or tail replaced by that of `other`
pub fn mutate(bytes: &[u8], other: &[u8], draw: &mut Draw) -> Vec<u8> {
    let mut mutant = bytes.to_vec();
    let len = mutant.len() as u64;
    if len == 0 {
        return vec![draw.next() as u8];
    }
    let at = draw.within(0..len) as usize;
    let end = draw.within(at as u64..len + 1) as usize;
    match draw.within(0..9) {
        // most of a message is near its start: the lengths and the tags
        0 => {
            for _ in 0..draw.within(1..4) {
                let at = draw.within(0..len.min(16)) as usize;
                mutant[at] ^= 1 << draw.within(0..8);
            }
        }
        1 => {
            for _ in 0..draw.within(1..4) {
                let at = draw.within(0..len) as usize;
                mutant[at] ^= 1 << draw.within(0..8);
            }
        }
        2 => mutant[at] = [0, 0x7F, 0x80, 0x81, 0xB8, 0xC0, 0xF8, 0xFF][draw.within(0..8) as usize],
        3 => mutant.truncate(at),
        4 => mutant.extend((0..draw.within(1..40)).map(|_| draw.next() as u8)),
        5 => {
            mutant.drain(at..end);
        }
        6 => {
            let range = mutant[at..end].to_vec();
            mutant.splice(at..at, range);
        }
        7 => {
            let from = at.min(other.len());
            mutant.truncate(at);
            mutant.extend_from_slice(&other[from..]);
        }
        _ => mutant.insert(at, draw.next() as u8),
    }
    mutant
}

type Corpus = Arc<Mutex<BTreeMap<&'static str, Vec<WireMessage>>>>;

// validator 0 colludes with nobody, and validator 1 is cut off for 15 slots
fn corpus() -> BTreeMap<&'static str, Vec<WireMessage>> {
    let corpus = Corpus::default();
    let member = NodeId::dummy(0);
    let ids: Vec<NodeId> = (0..VALIDATORS).map(NodeId::dummy).collect();
    let config_of = |id| {
        let mut config = node_config(SEED, id, VALIDATORS);
        config.node.proposal.encoding_scheme = Scheme::D33HollowSecp;
        with_windows(config, 15, 10)
    };
    let config = config_of(0);
    let plot = Plot {
        seed: SEED,
        members: BTreeSet::from([member]),
        others: ids[1..].to_vec(),
        epoch: config.node.epoch_manager().expect("epoch").genesis(),
        credentials: BTreeMap::from([(member, config.node.credential())]),
        scheme: config.node.proposal.encoding_scheme,
        delta: config.node.cadence.delta,
        latency: None,
        lead: config.node.proposal.propose_before_deadline,
        arms: Arms {
            taint: false,
            ..Arms::ALL
        },
        log: EnvelopeLog::default(),
        mutants: Arc::default(),
    };
    let mut nodes = vec![colluder(member, move || config_of(0), Arc::new(plot))];
    nodes.extend((1..VALIDATORS).map(|id| {
        let factory = factory(move || config_of(id));
        SimNode::new(NodeId::dummy(id), factory)
    }));
    let nodes = nodes.into_iter().map(|node| {
        let corpus = corpus.clone();
        node.tap_outputs(move |_, _, output| {
            if let NodeOutput::Transport(outbound) = output {
                let mut corpus = corpus.lock().expect("not poisoned");
                let kept = corpus.entry(wire_kind(&outbound.message)).or_default();
                if kept.len() < PER_KIND && !kept.contains(&outbound.message) {
                    kept.push(outbound.message.clone());
                }
            }
        })
    });
    let cut = at_deadline(10)..at_deadline(25);
    let network = isolate(reliable(), ids[1], ids.iter().copied(), cut);
    let mut swarm = start_swarm(SEED, network, nodes.collect(), None);
    swarm.run_until_time(end_of(SLOTS));

    let mut corpus = corpus.lock().expect("not poisoned").clone();
    let state = ExecState {
        slot: Slot(7),
        state_root: StateRoot([2; 32]),
        chain_hash: ChainHash([1; 32]),
    };
    let request = StateSyncMessage::StateReq(StateSyncRequest { slot: Slot(300) });
    let data = ExecStateData { state };
    let response = StateSyncMessage::StateResp(StateSyncResponse { data });
    let mut built = Vec::new();
    for message in [request, response] {
        built.push(WireMessage::StateSync(alloy_rlp::encode(message).into()));
    }
    let WireMessage::SignedHeader(frame) = &corpus["da-signed-header"][0] else {
        panic!("not a signed header");
    };
    let header = da::SignedHeaderMsg::read(frame.clone()).expect("valid");
    let header = header.signed_header;
    let (scope, pid) = (header.header.scope, header.header.pid());
    let response = |bytes| ChainSyncMessage::ProposalResp {
        scope,
        header: header.clone(),
        bytes,
    };
    let messages = [
        ChainSyncMessage::ProposalReq { scope, pid },
        response(Bytes::from_static(b"some payload")),
        response(Bytes::new()),
    ];
    for message in messages {
        built.push(WireMessage::ChainSync(alloy_rlp::encode(message).into()));
    }
    for message in built {
        let kept = corpus.entry(wire_kind(&message)).or_default();
        kept.push(message);
    }
    corpus
}

pub fn decode(wire: WireMessage) -> Option<NodeMessage> {
    <WireMessage as Wire<NodeMessage>>::from_wire(wire).ok()
}

fn encode(message: &NodeMessage) -> Vec<WireMessage> {
    <WireMessage as Wire<NodeMessage>>::to_wire(message).collect()
}

#[test]
fn every_decoder_takes_broken_bytes() {
    let corpus = corpus();
    let kinds: Vec<&str> = corpus.keys().copied().collect();
    let expected = [
        "chain-vote",
        "coda",
        "da-chunk",
        "da-pull",
        "da-signed-header",
        "finalized",
        "metablock-req",
        "metablock-resp",
        "path-vote",
        "proposal-req",
        "proposal-resp",
        "state-req",
        "state-resp",
        "state-vote",
        "vote",
        "window-coda",
        "window-finalized",
    ];
    for kind in expected {
        assert!(kinds.contains(&kind), "no {kind} in {kinds:?}");
    }
    let valid: Vec<&WireMessage> = corpus.values().flatten().collect();
    for message in &valid {
        let decoded = decode((*message).clone()).expect("a valid message decodes");
        assert_eq!(encode(&decoded), [(*message).clone()]);
    }

    let mut draw = Draw(SEED);
    // per kind: the mutants, those that decode, those that are not the
    // encoding of what they decode to
    let mut counts: BTreeMap<&str, [u64; 3]> = BTreeMap::new();
    let mut second_forms: BTreeMap<&str, (WireMessage, NodeMessage)> = BTreeMap::new();
    for _ in 0..MUTANTS {
        let kind = kinds[draw.within(0..kinds.len() as u64) as usize];
        let messages = &corpus[kind];
        let message = &messages[draw.within(0..messages.len() as u64) as usize];
        let other = valid[draw.within(0..valid.len() as u64) as usize];
        let mut bytes = mutate(message.payload(), other.payload(), &mut draw);
        while draw.one_in(3) {
            bytes = mutate(&bytes, other.payload(), &mut draw);
        }
        let mutant = WireMessage::from_parts(message.tag(), Bytes::from(bytes));
        let counts = counts.entry(kind).or_default();
        counts[0] += 1;
        let Some(decoded) = decode(mutant.clone()) else {
            continue;
        };
        counts[1] += 1;
        if encode(&decoded) != std::slice::from_ref(&mutant) {
            counts[2] += 1;
            second_forms.entry(kind).or_insert((mutant, decoded));
        }
    }
    eprintln!("mutants, decoded, in a second form: {counts:?}");
    assert!(second_forms.is_empty(), "{second_forms:?}");
    // the mutants are not all noise
    let decoded = counts.values().filter(|counts| counts[1] > 0);
    assert_eq!(decoded.count(), kinds.len(), "{counts:?}");
}

// a mutator that changes nothing would test nothing
#[test]
fn most_mutants_differ() {
    let mut draw = Draw(1);
    let bytes = alloy_rlp::encode(Timestamp::from_nanos(123_456_789));
    let mutants = (0..1000).map(|_| mutate(&bytes, b"other bytes", &mut draw));
    assert!(mutants.filter(|mutant| *mutant != bytes).count() > 800);
}
