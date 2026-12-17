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

//! The hosted-in-child node: the harness binary re-executed as a child that
//! runs the real node boot path (`run_node_with`) under a recording tap, and
//! streams JSONL events to the parent over stdout.

use std::{
    collections::{BTreeMap, BTreeSet},
    hash::{DefaultHasher, Hash, Hasher},
    io::{self, BufRead as _, Write as _},
    net::SocketAddr,
    path::PathBuf,
    sync::mpsc,
    time::{Duration, Instant},
};

use monad_mcp_common::{Inbound, Timestamp, TimestampDelta, spec::KeyPair as _};
use monad_mcp_node::{
    RunError, Sink,
    common::ProposalKeyPair,
    config::{SourceKind, ValidatorConfig},
    network::{NetworkInput, NetworkOutput, WireAppMessage},
};
use monad_pq_chorus::PqMessage;
use monad_pq_node::{
    cadence::CadenceMessage,
    common::{KeyPair, NodeId},
    component::{PqCadenceInput, PqCadenceOutput},
    config::{PqNodeConfig, SignatureKind},
    harness::{StartTransport, run_node_over, run_node_with},
    router::{PqEffect, PqRouted, PqRouter},
    wire::{self, FRAGMENT_MARKER, PqAppMessage},
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio::task::JoinSet;

#[derive(Clone, Serialize, Deserialize)]
pub struct NodeSpec {
    pub id: u64,
    pub listen_port: u16,
    pub addresses: Vec<SocketAddr>,
    pub ledger_dir: PathBuf,
    pub ml_dsa: bool,
    #[serde(default)]
    pub repeater: Option<(u64, u64)>,
    #[serde(default)]
    pub node_workers: Option<usize>,
}

impl NodeSpec {
    pub fn config(&self, genesis: Timestamp) -> PqNodeConfig {
        let id = self.id;
        let mut config = PqNodeConfig::single_node(self.listen_port, genesis, &self.ledger_dir);
        let base = &mut config.base;
        base.node_id = NodeId::dummy(id);
        base.proposal_key_pair = ProposalKeyPair::dummy(NodeId::dummy(id));
        base.cadence_key_pair = KeyPair::dummy(id);
        base.validators = self
            .addresses
            .iter()
            .enumerate()
            .map(|(v, address)| ValidatorConfig {
                node_id: NodeId::dummy(v as u64),
                stake: 1,
                chorus_pubkey: KeyPair::dummy(v as u64).pubkey(),
                address: *address,
            })
            .collect();
        base.proposal.source = SourceKind::Random;
        base.proposal.max_payload_bytes = Some(2_000);
        base.proposal.num_lanes = 5;
        config.proposal_key = id;
        config.quantum.retransmit_interval = Some(50);
        config.quantum.decode_grace = Some(25);
        if self.ml_dsa {
            config.quantum.signature = SignatureKind::MlDsa44;
        }
        if let (Some((interval_ms, retention)), Some(repeater)) =
            (self.repeater, config.base.repeater.as_mut())
        {
            repeater.interval = TimestampDelta::from_millis(interval_ms);
            repeater.certificate_retention = retention;
        }
        config
    }
}

#[derive(Default, Clone, Copy)]
struct LinkCounts {
    frames_in: u64,
    fragments_in: u64,
    first_fragments_in: u64,
    last_fragments_in: u64,
    received: u64,
    decoded: u64,
    decoded_from_fragments: u64,
}

pub type Event = (usize, u32, serde_json::Value);

#[derive(Clone)]
pub struct Out {
    tx: mpsc::Sender<Event>,
    node: usize,
    incarnation: u32,
}

impl Out {
    pub fn emit(&self, value: serde_json::Value) {
        emit(self, value);
    }

    pub fn new(tx: mpsc::Sender<Event>, node: usize, incarnation: u32) -> Self {
        Self {
            tx,
            node,
            incarnation,
        }
    }
}

pub struct Tap<R> {
    inner: R,
    me: NodeId,
    out: Out,
    links: BTreeMap<u64, LinkCounts>,
    votes: BTreeSet<(u64, &'static str, u64, bool)>,
    emitted_at: Option<Timestamp>,
}

fn emit(out: &Out, value: serde_json::Value) {
    let _ = out.tx.send((out.node, out.incarnation, value));
}

fn fragment(payload: &[u8]) -> Option<(u8, u8)> {
    (payload.first() == Some(&FRAGMENT_MARKER) && payload.len() > wire::FRAGMENT_HEADER_LEN)
        .then(|| (payload[5], payload[6]))
}

fn hash_of(value: &impl Hash) -> u64 {
    let mut hasher = DefaultHasher::new();
    value.hash(&mut hasher);
    hasher.finish()
}

struct Probe<'a, S> {
    sink: &'a mut S,
    me: NodeId,
    out: &'a Out,
    links: &'a mut BTreeMap<u64, LinkCounts>,
    from_fragment: bool,
    sent: bool,
}

impl<S: Sink<PqRouted>> Sink<PqRouted> for Probe<'_, S> {
    fn send(&mut self, routed: PqRouted) {
        match &routed {
            PqRouted::Cadence(PqCadenceInput::Message(Inbound { sender, .. }))
                if *sender != self.me =>
            {
                let link = self.links.entry(u64::from(*sender)).or_default();
                link.decoded += 1;
                if self.from_fragment {
                    link.decoded_from_fragments += 1;
                }
            }
            PqRouted::Network(NetworkInput::Send(_)) => self.sent = true,
            PqRouted::Ledger(finalized) => {
                let pids = finalized.pids();
                let lanes: Vec<bool> = pids.clone().into_iter().map(|p| p.is_some()).collect();
                emit(
                    self.out,
                    json!({
                        "ev": "fin",
                        "slot": finalized.slot.0,
                        "at_ns": finalized.at.as_nanos().to_string(),
                        "deadline_ns": finalized.deadline.map(|d| d.as_nanos().to_string()),
                        "path": format!("{:?}", finalized.path),
                        "lanes": lanes.len(),
                        "bot": lanes.iter().filter(|c| !**c).count(),
                        "pids": hash_of(&format!("{pids:?}")),
                    }),
                );
            }
            PqRouted::Evidence(slot, evidence) => emit(
                self.out,
                json!({
                    "ev": "evidence",
                    "slot": slot.0,
                    "kind": evidence.kind(),
                    "culprit": evidence.culprit().map(u64::from),
                }),
            ),
            _ => {}
        }
        self.sink.send(routed);
    }
}

impl<R> Tap<R> {
    pub fn new(inner: R, me: NodeId, out: Out) -> Self {
        Self {
            inner,
            me,
            out,
            links: BTreeMap::new(),
            votes: BTreeSet::new(),
            emitted_at: None,
        }
    }

    fn emit_counts(&mut self, now: Timestamp) {
        let due = self.emitted_at.is_none_or(|at| {
            now.duration_since(at)
                .is_some_and(|d| d >= TimestampDelta::from_millis(200))
        });
        if !due {
            return;
        }
        self.emitted_at = Some(now);
        let links: BTreeMap<String, _> = self
            .links
            .iter()
            .map(|(sender, c)| {
                (
                    sender.to_string(),
                    json!({
                        "frames_in": c.frames_in,
                        "fragments_in": c.fragments_in,
                        "first_fragments_in": c.first_fragments_in,
                        "last_fragments_in": c.last_fragments_in,
                        "received": c.received,
                        "decoded": c.decoded,
                        "decoded_from_fragments": c.decoded_from_fragments,
                    }),
                )
            })
            .collect();
        emit(
            &self.out,
            json!({"ev": "counts", "now_ns": now.as_nanos().to_string(), "links": links}),
        );
    }
}

fn vote_of(effect: &PqEffect) -> Option<(u64, &'static str, u64)> {
    let PqEffect::Cadence(PqCadenceOutput::Outbound(outbound)) = effect else {
        return None;
    };
    let CadenceMessage::Slot(slot_message) = &outbound.message else {
        return None;
    };
    let hash = match &slot_message.message {
        PqMessage::Vote(signed) => hash_of(&signed.body),
        PqMessage::PathVote(signed) => hash_of(&signed.body),
        PqMessage::Coda(coda) => hash_of(coda),
        PqMessage::Finalized(_) => return None,
    };
    Some((slot_message.slot.0, wire::kind(&outbound.message), hash))
}

impl<R: PqRouter> PqRouter for Tap<R> {
    fn route(&mut self, now: Timestamp, effect: PqEffect, sink: &mut impl Sink<PqRouted>) {
        let mut from_fragment = false;
        match &effect {
            PqEffect::Transport(inbound) => {
                let link = self.links.entry(u64::from(inbound.sender)).or_default();
                link.frames_in += 1;
                if let WireAppMessage::Cadence(payload) = &inbound.message
                    && let Some((idx, count)) = fragment(payload)
                {
                    link.fragments_in += 1;
                    link.first_fragments_in += u64::from(idx == 0);
                    link.last_fragments_in += u64::from(idx + 1 == count);
                }
            }
            PqEffect::Network(NetworkOutput::Received(inbound)) => {
                if let PqAppMessage::Cadence(payload) = &inbound.message {
                    self.links
                        .entry(u64::from(inbound.sender))
                        .or_default()
                        .received += 1;
                    from_fragment = fragment(payload).is_some();
                }
            }
            _ => {}
        }
        let vote = vote_of(&effect);
        let mut probe = Probe {
            sink,
            me: self.me,
            out: &self.out,
            links: &mut self.links,
            from_fragment,
            sent: false,
        };
        self.inner.route(now, effect, &mut probe);
        let sent = probe.sent;
        if let Some((slot, kind, hash)) = vote
            && self.votes.insert((slot, kind, hash, sent))
        {
            emit(
                &self.out,
                json!({"ev": "vote", "slot": slot, "kind": kind, "hash": hash.to_string(), "sent": sent, "now_ns": now.as_nanos().to_string()}),
            );
        }
        self.emit_counts(now);
    }
}

fn writer(rx: mpsc::Receiver<Event>) {
    let stdout = io::stdout();
    while let Ok((_, _, line)) = rx.recv() {
        let mut out = stdout.lock();
        let _ = writeln!(out, "{line}");
        while let Ok((_, _, line)) = rx.try_recv() {
            let _ = writeln!(out, "{line}");
        }
        let _ = out.flush();
    }
}

async fn canary(out: Out) {
    let period = Duration::from_millis(10);
    let mut samples = Vec::new();
    let mut window = Instant::now();
    loop {
        let target = tokio::time::Instant::now() + period;
        tokio::time::sleep_until(target).await;
        samples.push(target.elapsed().as_micros() as u64);
        if window.elapsed() >= Duration::from_secs(1) {
            emit(
                &out,
                json!({"ev": "canary", "lag_us": std::mem::take(&mut samples)}),
            );
            window = Instant::now();
        }
    }
}

// one node under the tap, with its canary, until it exits or is dropped
pub async fn host(
    config: PqNodeConfig,
    me: NodeId,
    out: Out,
    transport: Option<StartTransport>,
) -> Result<(), RunError> {
    let mut side = JoinSet::new();
    side.spawn(canary(out.clone()));
    let tap_out = out.clone();
    let tap = move |router| Tap::new(router, me, tap_out);
    let result = match transport {
        Some(transport) => run_node_over(config, tap, transport).await,
        None => run_node_with(config, tap).await,
    };
    emit(
        &out,
        json!({"ev": "exited", "error": result.as_ref().err().map(|e| e.to_string())}),
    );
    result
}

pub fn main(spec: &str) -> Result<(), String> {
    let spec: NodeSpec = serde_json::from_str(spec).map_err(|e| e.to_string())?;
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_ansi(false)
        .with_max_level(tracing_subscriber::filter::LevelFilter::INFO)
        .init();
    let (tx, rx) = mpsc::channel();
    let tx = Out::new(tx, spec.id as usize, 0);
    let writer = std::thread::spawn(move || writer(rx));
    emit(&tx, json!({"ev": "ready", "pid": std::process::id()}));
    let mut line = String::new();
    io::stdin()
        .lock()
        .read_line(&mut line)
        .map_err(|e| e.to_string())?;
    let genesis: u128 = line
        .trim()
        .parse()
        .map_err(|_| format!("bad genesis {line:?}"))?;
    let config = spec.config(Timestamp::from_nanos(genesis));
    let runtime = match spec.node_workers {
        Some(0) => tokio::runtime::Builder::new_current_thread(),
        Some(workers) => {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(workers);
            builder
        }
        None => tokio::runtime::Builder::new_multi_thread(),
    }
    .enable_all()
    .build()
    .map_err(|e| e.to_string())?;
    emit(
        &tx,
        json!({"ev": "starting", "workers": runtime.metrics().num_workers()}),
    );
    let me = NodeId::dummy(spec.id);
    let result = runtime.block_on(host(config, me, tx, None));
    drop(runtime);
    let _ = writer.join();
    result.map_err(|e| e.to_string())
}
