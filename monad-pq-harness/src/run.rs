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

//! One run: leases, mux, hosted-in-child nodes, readiness genesis, the
//! timeline, teardown, and the summary of what the network did.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufRead as _, BufReader, Write as _},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    os::unix::process::{CommandExt as _, ExitStatusExt as _},
    path::PathBuf,
    process::{Child, ChildStdin, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use monad_mcp_common::Timestamp;
use monad_pq_node::common::NodeId;
use serde_json::{Value, json};

use crate::{
    child::{self, Event, NodeSpec, Out},
    inproc::{self, Ended, Host, Hub, Mode},
    lease::{BlockLease, Leases, PortLease},
    mux::{Mux, Rule},
    procfs,
    timeline::{Timeline, unix_nanos},
};

pub const SLOT_NS: u128 = 100_000_000;
pub const DELTA_MS: u64 = 50;
const WARMUP_SLOTS: u64 = 10;

pub struct RunOpts {
    pub label: String,
    pub n: usize,
    pub slots: u64,
    pub ml_dsa: bool,
    pub direct: bool,
    pub rule: Option<Rule>,
    pub genesis_lead_ms: u64,
    pub out: PathBuf,
    pub keep: bool,
    pub fail_writes: Option<(usize, PathBuf)>,
    pub repeater: Option<(u64, u64)>,
    pub in_process: Option<Mode>,
    pub node_workers: Option<usize>,
}

#[derive(Clone)]
pub struct NodeEvent {
    pub node: usize,
    pub incarnation: u32,
    pub t_ms: f64,
    pub value: Value,
}

struct Node {
    spec: NodeSpec,
    child: Option<Child>,
    stdin: Option<ChildStdin>,
    reader: Option<JoinHandle<()>>,
    incarnation: u32,
    pid: u32,
    exited_with_error: bool,
}

struct InProc {
    hub: Arc<Hub>,
    host: Host,
    events: Option<mpsc::Sender<Event>>,
    reader: Option<JoinHandle<()>>,
}

pub struct Run {
    pub opts: RunOpts,
    pub dir: PathBuf,
    pub timeline: Arc<Timeline>,
    pub events: Arc<Mutex<Vec<NodeEvent>>>,
    nodes: Vec<Node>,
    pub mux: Option<Mux>,
    inproc: Option<InProc>,
    _ports: Vec<PortLease>,
    _block: Option<BlockLease>,
    pub collisions_skipped: u64,
    pub genesis_ns: u128,
    ready: (mpsc::Sender<usize>, mpsc::Receiver<usize>),
    canary_stop: Arc<AtomicBool>,
    canary: Option<JoinHandle<Vec<u32>>>,
    phases: BTreeMap<&'static str, f64>,
    pub extra: BTreeMap<String, Value>,
    load_start: String,
    cpu_at_kill: BTreeMap<String, f64>,
    user_system_at_kill: (f64, f64),
}

fn parent_canary(stop: Arc<AtomicBool>) -> Vec<u32> {
    let mut lags = Vec::new();
    while !stop.load(Ordering::Relaxed) {
        let target = Instant::now() + Duration::from_millis(10);
        std::thread::sleep(Duration::from_millis(10));
        lags.push(target.elapsed().as_micros() as u32);
    }
    lags
}

pub fn percentiles(mut values: Vec<f64>) -> Value {
    if values.is_empty() {
        return json!({"n": 0});
    }
    values.sort_by(f64::total_cmp);
    let at = |q: f64| values[((values.len() - 1) as f64 * q).round() as usize];
    json!({"n": values.len(), "p50": at(0.5), "p90": at(0.9), "p99": at(0.99), "max": at(1.0)})
}

fn ns(value: &Value) -> Option<u128> {
    value.as_str()?.parse().ok()
}

impl Run {
    pub fn start(opts: RunOpts) -> Result<Self, String> {
        let t0 = Instant::now();
        let load_start = procfs::loadavg();
        let dir = opts.out.join(format!(
            "{}-{}-{}",
            opts.label,
            std::process::id(),
            unix_nanos() % 1_000_000_000
        ));
        fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let timeline =
            Arc::new(Timeline::create(&dir.join("timeline.jsonl")).map_err(|e| e.to_string())?);
        let n = opts.n;
        let mut leases = Leases {
            collisions_skipped: 0,
        };
        let muxed = !opts.direct && opts.in_process.is_none();
        let wanted = if muxed { 2 * n } else { n };
        let mut ports = leases.ports(wanted).map_err(|e| e.to_string())?;
        let block = muxed
            .then(|| leases.block())
            .transpose()
            .map_err(|e| e.to_string())?;
        let node_ports: Vec<u16> = ports[..n].iter().map(|l| l.port).collect();
        let listen: Vec<SocketAddr> = node_ports
            .iter()
            .map(|p| SocketAddr::from((Ipv4Addr::LOCALHOST, *p)))
            .collect();
        let (addresses, mux) = match &block {
            None => (listen, None),
            Some(block) => {
                let wire: Vec<SocketAddrV4> = ports[n..]
                    .iter_mut()
                    .enumerate()
                    .map(|(i, lease)| SocketAddrV4::new(block.address(i), lease.hand_off()))
                    .collect();
                let mux = Mux::start(&wire, &listen, opts.rule.clone())
                    .map_err(|e| format!("mux bind: {e}"))?;
                (wire.into_iter().map(SocketAddr::V4).collect(), Some(mux))
            }
        };
        timeline.record("harness", json!({"ev": "leased", "node_ports": node_ports, "addresses": addresses.iter().map(|a| a.to_string()).collect::<Vec<_>>(), "block": block.as_ref().map(|b| b.block), "collisions_skipped": leases.collisions_skipped}));
        let leased = json!({
            "node_ports": node_ports,
            "wire_addresses": addresses.iter().map(|a| a.to_string()).collect::<Vec<_>>(),
            "block": block.as_ref().map(|b| b.block),
        });
        let nodes = (0..n)
            .map(|i| Node {
                spec: NodeSpec {
                    id: i as u64,
                    listen_port: node_ports[i],
                    addresses: addresses.clone(),
                    ledger_dir: dir.join(format!("ledger-{i}")),
                    ml_dsa: opts.ml_dsa,
                    repeater: opts.repeater,
                    node_workers: opts.node_workers,
                },
                child: None,
                stdin: None,
                reader: None,
                incarnation: 0,
                pid: 0,
                exited_with_error: false,
            })
            .collect();
        let events: Arc<Mutex<Vec<NodeEvent>>> = Arc::default();
        let inproc = match opts.in_process {
            Some(mode) => Some(InProc::start(&opts, &dir, mode, &timeline, &events)?),
            None => None,
        };
        let canary_stop = Arc::new(AtomicBool::new(false));
        let stop = canary_stop.clone();
        let mut run = Self {
            opts,
            dir,
            timeline,
            events,
            nodes,
            mux,
            inproc,
            _ports: ports,
            _block: block,
            collisions_skipped: leases.collisions_skipped,
            genesis_ns: 0,
            ready: mpsc::channel(),
            canary_stop,
            canary: Some(std::thread::spawn(move || parent_canary(stop))),
            phases: BTreeMap::new(),
            extra: BTreeMap::from([("leases".to_string(), leased)]),
            load_start,
            cpu_at_kill: BTreeMap::new(),
            user_system_at_kill: (0.0, 0.0),
        };
        run.phases
            .insert("lease_and_mux_ms", t0.elapsed().as_secs_f64() * 1e3);
        for lease in &mut run._ports[..n] {
            lease.hand_off();
        }
        let spawned = Instant::now();
        for i in 0..n {
            run.spawn(i)?;
        }
        for _ in 0..n {
            run.ready
                .1
                .recv_timeout(Duration::from_secs(10))
                .map_err(|_| "a child never became ready".to_string())?;
        }
        run.phases
            .insert("spawn_to_ready_ms", spawned.elapsed().as_secs_f64() * 1e3);
        run.genesis_ns = unix_nanos() + u128::from(run.opts.genesis_lead_ms) * 1_000_000;
        run.timeline.record(
            "harness",
            json!({"ev": "genesis", "genesis_ns": run.genesis_ns.to_string()}),
        );
        for i in 0..n {
            run.send_genesis(i)?;
        }
        let mut bound_at = vec![None; n];
        let deadline = Instant::now() + Duration::from_secs(5);
        while bound_at.iter().any(Option::is_none) && Instant::now() < deadline {
            if run.inproc.is_some() {
                for event in run.node_events("transport") {
                    bound_at[event.node] = ns(&event.value["unix_ns"]);
                }
            } else {
                for (i, at) in bound_at.iter_mut().enumerate() {
                    if at.is_none() && procfs::bound_wildcard(run.nodes[i].spec.listen_port) {
                        *at = Some(unix_nanos());
                    }
                }
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let margins: Vec<f64> = bound_at
            .iter()
            .map(|at| at.map_or(f64::NAN, |at| (run.genesis_ns as f64 - at as f64) / 1e6))
            .collect();
        run.timeline.record(
            "harness",
            json!({"ev": "bound", "margin_before_genesis_ms": margins}),
        );
        if bound_at.iter().any(Option::is_none) {
            return Err("a node never bound its port".into());
        }
        run.phases.insert(
            "min_bind_margin_before_genesis_ms",
            margins.iter().copied().fold(f64::INFINITY, f64::min),
        );
        Ok(run)
    }

    pub fn fail_trigger(&self, i: usize) -> PathBuf {
        self.dir.join(format!("fail-writes-{i}"))
    }

    fn spawn(&mut self, i: usize) -> Result<(), String> {
        if self.inproc.is_some() {
            let _ = self.ready.0.send(i);
            self.timeline.record(
                "harness",
                json!({"ev": "spawned", "node": i, "in_process": true, "inc": self.nodes[i].incarnation}),
            );
            return Ok(());
        }
        let spec = serde_json::to_string(&self.nodes[i].spec).map_err(|e| e.to_string())?;
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.dir.join(format!("node-{i}.log")))
            .map_err(|e| e.to_string())?;
        let mut command = Command::new(std::env::current_exe().map_err(|e| e.to_string())?);
        command
            .arg("child")
            .arg(spec)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(log);
        if let Some((node, shim)) = &self.opts.fail_writes
            && *node == i
        {
            command
                .env("LD_PRELOAD", shim)
                .env("PQ_FAIL_DIR", &self.nodes[i].spec.ledger_dir)
                .env("PQ_FAIL_TRIGGER", self.fail_trigger(i));
        }
        // SAFETY: prctl is async-signal-safe; the child dies with the harness
        unsafe {
            command.pre_exec(|| {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
                Ok(())
            });
        }
        let mut child = command.spawn().map_err(|e| e.to_string())?;
        let node = &mut self.nodes[i];
        node.pid = child.id();
        node.stdin = child.stdin.take();
        let stdout = child.stdout.take().expect("piped");
        let incarnation = node.incarnation;
        let (timeline, events, ready) = (
            self.timeline.clone(),
            self.events.clone(),
            self.ready.0.clone(),
        );
        node.reader = Some(std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                let Ok(value) = serde_json::from_str::<Value>(&line) else {
                    continue;
                };
                let value = record(&timeline, &events, i, incarnation, value);
                if value["ev"] == "ready" {
                    let _ = ready.send(i);
                }
            }
        }));
        node.child = Some(child);
        self.timeline.record(
            "harness",
            json!({"ev": "spawned", "node": i, "pid": node.pid, "inc": incarnation}),
        );
        Ok(())
    }

    fn send_genesis(&mut self, i: usize) -> Result<(), String> {
        if let Some(inproc) = &mut self.inproc {
            let node = &self.nodes[i];
            let events = inproc.events.clone().ok_or("in-process events closed")?;
            let out = Out::new(events, i, node.incarnation);
            let started = out.clone();
            let transport = inproc::transport(inproc.hub.clone(), i, move || {
                started.emit(json!({"ev": "transport"}));
            });
            let config = node.spec.config(Timestamp::from_nanos(self.genesis_ns));
            let me = NodeId::dummy(i as u64);
            return inproc
                .host
                .start(i, async move {
                    let _ = child::host(config, me, out, Some(transport)).await;
                })
                .map_err(|e| e.to_string());
        }
        let stdin = self.nodes[i].stdin.as_mut().ok_or("no stdin")?;
        writeln!(stdin, "{}", self.genesis_ns).map_err(|e| e.to_string())?;
        stdin.flush().map_err(|e| e.to_string())
    }

    pub fn slot_time_ns(&self, slot: u64) -> u128 {
        self.genesis_ns + u128::from(slot) * SLOT_NS
    }

    pub fn wait_until_ns(&self, at: u128) {
        loop {
            let now = unix_nanos();
            if now >= at {
                return;
            }
            self.timeline.flush();
            std::thread::sleep(Duration::from_nanos(((at - now) as u64).min(250_000_000)));
        }
    }

    pub fn wait_slot(&self, slot: u64) {
        self.wait_until_ns(self.slot_time_ns(slot));
    }

    pub fn kill(&mut self, i: usize) {
        if let Some(inproc) = &mut self.inproc {
            let ended = inproc.host.stop(i);
            self.nodes[i].exited_with_error |= ended.is_some();
            self.timeline.record(
                "harness",
                json!({"ev": "killed", "node": i, "in_process": true, "ended_before": ended.map(Ended::label)}),
            );
            return;
        }
        let node = &mut self.nodes[i];
        if let Some((user, system)) = procfs::cpu_user_system(node.pid) {
            *self.cpu_at_kill.entry(i.to_string()).or_default() += user + system;
            self.user_system_at_kill.0 += user;
            self.user_system_at_kill.1 += system;
        }
        let mut ended_before = None;
        if let Some(mut child) = node.child.take() {
            ended_before = child.try_wait().ok().flatten();
            let _ = child.kill();
            if let Ok(status) = child.wait() {
                node.exited_with_error |= ended_before.is_some()
                    || status.code().is_some_and(|c| c != 0)
                    || status.signal().is_some_and(|s| s != libc::SIGKILL);
            }
        }
        node.stdin = None;
        if let Some(reader) = node.reader.take() {
            let _ = reader.join();
        }
        self.timeline.record(
            "harness",
            json!({"ev": "killed", "node": i, "signal": "SIGKILL", "ended_before": ended_before.map(|s| s.to_string())}),
        );
    }

    pub fn ledger_dir(&self, i: usize) -> PathBuf {
        self.nodes[i].spec.ledger_dir.clone()
    }

    pub fn restart(&mut self, i: usize) -> Result<(), String> {
        let up = match &self.inproc {
            Some(inproc) => inproc.host.running(i),
            None => self.nodes[i].child.is_some(),
        };
        if up {
            return Err(format!(
                "restart of node {i}, which is still up: kill it first"
            ));
        }
        self.nodes[i].incarnation += 1;
        self.spawn(i)?;
        self.ready
            .1
            .recv_timeout(Duration::from_secs(10))
            .map_err(|_| "a restarted child never became ready".to_string())?;
        self.send_genesis(i)?;
        self.timeline.record(
            "harness",
            json!({"ev": "restarted", "node": i, "inc": self.nodes[i].incarnation}),
        );
        Ok(())
    }

    // freeze the mux, let the taps report their last counts, then kill
    pub fn finish(&mut self) -> Value {
        let teardown = Instant::now();
        if let Some(mux) = &self.mux {
            mux.shared.freeze();
        }
        if let Some(inproc) = &self.inproc {
            inproc.hub.freeze();
        }
        self.timeline.record("harness", json!({"ev": "frozen"}));
        std::thread::sleep(Duration::from_millis(400));
        let node_drops: Vec<u64> = self
            .nodes
            .iter()
            .map(|n| procfs::drops_on(n.spec.listen_port))
            .collect();
        let mux_drops: u64 = self.mux.as_ref().map_or(0, |m| {
            m.local_ports().into_iter().map(procfs::drops_on).sum()
        });
        let threads = json!({
            "harness": procfs::threads(std::process::id()),
            "nodes": self.nodes.iter().filter_map(|n| n.child.as_ref().and_then(|_| procfs::threads(n.pid))).sum::<u64>(),
        });
        for i in 0..self.nodes.len() {
            self.kill(i);
        }
        let inproc = self.inproc.take().map(InProc::finish);
        self.canary_stop.store(true, Ordering::SeqCst);
        let parent_lags = self
            .canary
            .take()
            .map(|c| c.join().unwrap_or_default())
            .unwrap_or_default();
        let mux_report = self.mux.take().map(Mux::stop);
        self.phases
            .insert("teardown_ms", teardown.elapsed().as_secs_f64() * 1e3);
        let mut summary = self.summarize();
        let mux = mux_report.map(|report| {
            json!({
                "totals": report.totals,
                "links": report.links,
                "release_lag_us": percentiles(report.lag_us.iter().map(|v| f64::from(*v)).collect()),
                "kernel_drops_mux_sockets": mux_drops,
            })
        });
        summary["mux"] = json!(mux);
        summary["kernel_drops_node_sockets"] = json!(node_drops);
        summary["parent_canary_lag_us"] =
            percentiles(parent_lags.iter().map(|v| f64::from(*v)).collect());
        summary["phases"] = json!(self.phases);
        summary["inproc"] = json!(inproc);
        summary["threads_before_kill"] = threads;
        summary["rusage"] = json!({
            "self": procfs::rusage(false),
            "children": procfs::rusage(true),
        });
        summary["tap_frames_in"] = json!(
            self.last_counts()
                .values()
                .filter_map(Value::as_object)
                .flat_map(|links| links.values())
                .filter_map(|link| link["frames_in"].as_u64())
                .sum::<u64>()
        );
        summary["cpu_seconds"] = json!(self.cpu_at_kill);
        summary["harness_cpu_seconds"] = json!(procfs::cpu_seconds(std::process::id()));
        let (user, system) = self.user_system_at_kill;
        summary["cpu_user_system_seconds"] = json!({
            "nodes": [user, system],
            "harness": procfs::cpu_user_system(std::process::id()),
        });
        summary["load_start"] = json!(self.load_start);
        summary["load_end"] = json!(procfs::loadavg());
        summary["collisions_skipped"] = json!(self.collisions_skipped);
        summary["exited_with_error"] =
            json!(self.nodes.iter().filter(|n| n.exited_with_error).count());
        for (k, v) in &self.extra {
            summary[k.as_str()] = v.clone();
        }
        self.timeline.record(
            "harness",
            json!({"ev": "summary", "summary": summary.clone()}),
        );
        self.timeline.flush();
        summary
    }
}

impl Run {
    pub fn node_events(&self, kind: &str) -> Vec<NodeEvent> {
        self.events
            .lock()
            .expect("events lock")
            .iter()
            .filter(|e| e.value["ev"] == kind)
            .cloned()
            .collect()
    }

    // the last cumulative tap counts per (node, incarnation)
    pub fn last_counts(&self) -> BTreeMap<(usize, u32), Value> {
        let mut last = BTreeMap::new();
        for event in self.node_events("counts") {
            last.insert(
                (event.node, event.incarnation),
                event.value["links"].clone(),
            );
        }
        last
    }

    fn summarize(&self) -> Value {
        let canary_events = self.node_events("canary");
        let lags = |steady: bool| -> Vec<f64> {
            canary_events
                .iter()
                .filter(|e| {
                    !steady
                        || ns(&e.value["unix_ns"])
                            .is_some_and(|at| at > self.genesis_ns + 1_500_000_000)
                })
                .flat_map(|e| e.value["lag_us"].as_array().cloned().unwrap_or_default())
                .filter_map(|v| v.as_f64())
                .collect()
        };
        let (evidence, evidence_after_end): (Vec<Value>, Vec<Value>) = self
            .node_events("evidence")
            .iter()
            .map(|e| json!({"node": e.node, "inc": e.incarnation, "slot": e.value["slot"], "kind": e.value["kind"], "culprit": e.value["culprit"]}))
            .partition(|e| e["slot"].as_u64().is_some_and(|slot| slot < self.opts.slots));
        let mut summary = json!({
            "label": self.opts.label,
            "n": self.nodes.len(),
            "slots": self.opts.slots,
            "ml_dsa": self.opts.ml_dsa,
            "direct": self.opts.direct,
            "in_process": self.opts.in_process.map(|m| m.label()),
            "node_workers": self.opts.node_workers,
            "repeater_ms_retention": self.opts.repeater,
            "tokio_worker_threads": std::env::var("TOKIO_WORKER_THREADS").ok(),
            "cores": procfs::cores(),
            "dir": self.dir,
            "child_canary_lag_us": percentiles(lags(false)),
            "child_canary_lag_us_after_genesis_1500ms": percentiles(lags(true)),
            "evidence": evidence,
            "evidence_after_end_slot": evidence_after_end,
        });
        let tally = tally_fins(&self.node_events("fin"), self.nodes.len(), self.opts.slots);
        if let (Some(summary), Value::Object(tally)) = (summary.as_object_mut(), tally) {
            summary.extend(tally);
        }
        summary
    }
}

fn tally_fins(fins: &[NodeEvent], n: usize, slots: u64) -> Value {
    let mut by_slot: BTreeMap<u64, BTreeMap<usize, Vec<u64>>> = BTreeMap::new();
    let mut latency = Vec::new();
    let mut paths = BTreeMap::<String, u64>::new();
    let (mut lanes, mut bot) = (0u64, 0u64);
    let mut per_node = vec![0u64; n];
    let (mut counted, mut no_deadline) = (0u64, 0u64);
    for event in fins {
        let v = &event.value;
        let slot = v["slot"].as_u64().unwrap_or_default();
        by_slot
            .entry(slot)
            .or_default()
            .entry(event.node)
            .or_default()
            .push(v["pids"].as_u64().unwrap_or_default());
        per_node[event.node] += 1;
        if slot < WARMUP_SLOTS || slot >= slots {
            continue;
        }
        let Some(deadline) = ns(&v["deadline_ns"]) else {
            no_deadline += 1;
            continue;
        };
        counted += 1;
        if let Some(at) = ns(&v["at_ns"]) {
            latency.push((at as f64 - deadline as f64) / 1e6);
        }
        *paths
            .entry(v["path"].as_str().unwrap_or("?").to_string())
            .or_default() += 1;
        lanes += v["lanes"].as_u64().unwrap_or_default();
        bot += v["bot"].as_u64().unwrap_or_default();
    }
    let mut disagreements = Vec::new();
    let mut duplicates = 0u64;
    let mut all_nodes = 0u64;
    for (slot, nodes) in &by_slot {
        let mut distinct: Vec<u64> = nodes.values().flatten().copied().collect();
        distinct.sort_unstable();
        distinct.dedup();
        if distinct.len() > 1 {
            disagreements.push(*slot);
        }
        duplicates += nodes.values().map(|v| v.len() as u64 - 1).sum::<u64>();
        all_nodes += u64::from(*slot < slots && nodes.len() == n);
    }
    let rate = |path: &str| {
        let count = paths.get(path).copied().unwrap_or_default();
        if counted == 0 {
            Value::Null
        } else {
            json!(count as f64 / counted as f64)
        }
    };
    let fast = paths.get("Fast").copied().unwrap_or_default();
    json!({
        "finalized_per_node": per_node,
        "agreement": {
            "slots_seen": by_slot.len(),
            "slots_finalized_by_all": all_nodes,
            "disagreeing_slots": disagreements,
            "duplicate_finalizations": duplicates,
        },
        "finality_latency_ms": percentiles(latency),
        "measured_fins": counted,
        "fins_without_deadline": no_deadline,
        "paths": paths,
        "fallback_rate": if counted == 0 { Value::Null } else { json!(1.0 - fast as f64 / counted as f64) },
        "coda_rate": rate("Coda"),
        "gadget_rate": rate("Gadget"),
        "bot_lane_rate": if lanes == 0 { Value::Null } else { json!(bot as f64 / lanes as f64) },
    })
}

impl InProc {
    fn start(
        opts: &RunOpts,
        dir: &std::path::Path,
        mode: Mode,
        timeline: &Arc<Timeline>,
        events: &Arc<Mutex<Vec<NodeEvent>>>,
    ) -> Result<Self, String> {
        let log = File::create(dir.join("nodes.log")).map_err(|e| e.to_string())?;
        let _ = tracing_subscriber::fmt()
            .with_writer(Mutex::new(log))
            .with_ansi(false)
            .with_max_level(tracing_subscriber::filter::LevelFilter::INFO)
            .try_init();
        let capacity = 512 * opts.n.saturating_sub(1) + 1024;
        let (tx, rx) = mpsc::channel::<Event>();
        let (timeline, events) = (timeline.clone(), events.clone());
        let reader = std::thread::spawn(move || {
            for (node, incarnation, value) in rx {
                record(&timeline, &events, node, incarnation, value);
            }
        });
        Ok(Self {
            hub: Hub::new(opts.n, capacity),
            host: Host::new(opts.n, mode).map_err(|e| e.to_string())?,
            events: Some(tx),
            reader: Some(reader),
        })
    }

    fn finish(mut self) -> Value {
        self.host.shutdown();
        self.events = None;
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        self.hub.stats()
    }
}

fn record(
    timeline: &Timeline,
    events: &Mutex<Vec<NodeEvent>>,
    node: usize,
    incarnation: u32,
    mut value: Value,
) -> Value {
    if let Value::Object(map) = &mut value {
        map.insert("inc".into(), json!(incarnation));
    }
    let value = timeline.record(&format!("node-{node}"), value);
    let t_ms = value["t_ms"].as_f64().unwrap_or_default();
    events.lock().expect("events lock").push(NodeEvent {
        node,
        incarnation,
        t_ms,
        value: value.clone(),
    });
    value
}

impl Drop for Run {
    fn drop(&mut self) {
        if let Some(mut inproc) = self.inproc.take() {
            inproc.host.shutdown();
        }
        for node in &mut self.nodes {
            if let Some(mut child) = node.child.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        self.canary_stop.store(true, Ordering::SeqCst);
        if let Some(mux) = self.mux.take() {
            mux.stop();
        }
        for node in &self.nodes {
            let _ = fs::remove_dir_all(&node.spec.ledger_dir);
        }
        if !self.opts.keep {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{NodeEvent, tally_fins};

    fn fin(node: usize, slot: u64, deadline: Option<u64>) -> NodeEvent {
        let mut value =
            json!({"ev": "fin", "slot": slot, "pids": 7, "path": "Fast", "at_ns": "2000000"});
        if let Some(deadline) = deadline {
            value["deadline_ns"] = json!(deadline.to_string());
        }
        NodeEvent {
            node,
            incarnation: 0,
            t_ms: 0.0,
            value,
        }
    }

    #[test]
    fn fins_without_a_deadline_count_for_agreement_but_not_rates() {
        let fins = [
            fin(0, 10, Some(3_000_000)),
            fin(1, 10, Some(3_000_000)),
            fin(0, 11, Some(3_000_000)),
            fin(1, 11, None),
            fin(0, 12, None),
            fin(1, 12, None),
        ];
        let tally = tally_fins(&fins, 2, 12);
        assert_eq!(tally["measured_fins"], 3);
        assert_eq!(tally["fins_without_deadline"], 1);
        assert_eq!(tally["paths"]["Fast"], 3);
        assert_eq!(tally["fallback_rate"], 0.0);
        assert_eq!(tally["agreement"]["slots_finalized_by_all"], 2);
        assert_eq!(tally["agreement"]["slots_seen"], 3);
        assert_eq!(tally["finality_latency_ms"]["n"], 3);
    }
}
