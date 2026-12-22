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
    cell::{Cell, RefCell},
    collections::BTreeMap,
    fmt,
    panic::{self, PanicHookInfo},
    pin::Pin,
    sync::{
        Arc, LazyLock, Mutex, Once, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{self, Poll},
    thread,
    time::Duration,
};

use monad_pq_api::{CommitPath, Slot, chain_sync::BlockEntry};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};
use tracing_subscriber::{
    EnvFilter, Layer,
    filter::{FilterExt as _, Targets, dynamic_filter_fn},
    layer::Context,
    prelude::*,
    registry::{LookupSpan, SpanRef},
};

use crate::{lock, offset::Offset, run_record::NodeFailure};

const RUN_SPAN: &str = "pq_run";
const REASSEMBLY: &str = "monad_pq_net::transport::reassembly";
const NODE_SPAN: &str = "node";
#[cfg(test)]
const MAX_LINES: usize = 1 << 16;

static INSTALLED: OnceLock<bool> = OnceLock::new();
static RUNS: LazyLock<Mutex<BTreeMap<u64, Arc<RunShared>>>> = LazyLock::new(Mutex::default);
static NEXT_RUN: AtomicU64 = AtomicU64::new(0);
static PANICS: Mutex<Vec<Panicked>> = Mutex::new(Vec::new());
static PANIC_HOOK: Once = Once::new();
static ABORT_ON_PANIC: AtomicBool = AtomicBool::new(false);

thread_local! {
    static ENTERED: RefCell<Vec<Scope>> = const { RefCell::new(Vec::new()) };
    static IN_HARNESS: Cell<bool> = const { Cell::new(false) };
    static THREAD_RUN: Cell<Option<u64>> = const { Cell::new(None) };
}

struct HarnessScope(bool);

impl HarnessScope {
    fn enter() -> Self {
        Self(IN_HARNESS.replace(true))
    }
}

impl Drop for HarnessScope {
    fn drop(&mut self) {
        IN_HARNESS.set(self.0);
    }
}

pub(crate) fn harness_code<T>(f: impl FnOnce() -> T) -> T {
    let _scope = HarnessScope::enter();
    f()
}

pub(crate) struct HarnessCode<F>(Pin<Box<F>>);

impl<F: Future> Future for HarnessCode<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut task::Context<'_>) -> Poll<F::Output> {
        let _scope = HarnessScope::enter();
        self.0.as_mut().poll(cx)
    }
}

pub(crate) fn harness_future<F: Future>(future: F) -> HarnessCode<F> {
    HarnessCode(Box::pin(future))
}

pub(crate) fn in_harness_code() -> bool {
    IN_HARNESS.try_with(Cell::get).unwrap_or(false)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Observed {
    Finalized { slot: Slot, path: CommitPath },
    Anchored { slot: Slot },
    TornTail { file: String, dropped: u64 },
    ContradictingFragment { msg_id: u64 },
    DifferingFragment { msg_id: u64 },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ObservedBlock {
    pub entry: BlockEntry,
    pub path: CommitPath,
    pub at: Offset,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panicked {
    pub run: Option<u64>,
    pub node: u64,
    pub thread: String,
    pub message: String,
    pub harness: bool,
}

impl Panicked {
    pub(crate) fn failure(self, up: bool) -> NodeFailure {
        NodeFailure::panicked(self.thread, self.message, self.harness, up)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Half {
    Entry,
    Path,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Unpaired {
    pub slot: Slot,
    pub half: Half,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PairingError {
    pub pending: Unpaired,
    pub arrived: Unpaired,
}

enum Pending {
    Entry(BlockEntry, Offset),
    Path(Slot, CommitPath),
}

impl Pending {
    fn unpaired(&self) -> Unpaired {
        match self {
            Self::Entry(entry, _) => Unpaired {
                slot: entry.slot,
                half: Half::Entry,
            },
            Self::Path(slot, _) => Unpaired {
                slot: *slot,
                half: Half::Path,
            },
        }
    }
}

#[derive(Default)]
struct NodeLog {
    #[cfg(test)]
    lines: std::collections::VecDeque<String>,
    observed: Vec<Observed>,
    pending: Option<Pending>,
    pairing_errors: Vec<PairingError>,
    blocks: Vec<ObservedBlock>,
    fragment_drops: u64,
}

impl NodeLog {
    #[cfg(test)]
    fn write(&mut self, line: String) {
        if self.lines.len() == MAX_LINES {
            self.lines.pop_front();
        }
        self.lines.push_back(line);
    }

    fn pair(&mut self, arrived: Pending) {
        match (self.pending.take(), arrived) {
            (Some(Pending::Entry(entry, at)), Pending::Path(slot, path))
            | (Some(Pending::Path(slot, path)), Pending::Entry(entry, at))
                if entry.slot == slot =>
            {
                self.blocks.push(ObservedBlock { entry, path, at });
            }
            (None, arrived) => self.pending = Some(arrived),
            (Some(pending), arrived) => {
                self.pairing_errors.push(PairingError {
                    pending: pending.unpaired(),
                    arrived: arrived.unpaired(),
                });
                self.pending = Some(arrived);
            }
        }
    }

    fn observe(&mut self, observed: Observed) {
        match observed {
            Observed::Finalized { slot, path } => self.pair(Pending::Path(slot, path)),
            Observed::ContradictingFragment { .. } | Observed::DifferingFragment { .. } => {
                self.fragment_drops += 1;
            }
            Observed::Anchored { .. } | Observed::TornTail { .. } => {}
        }
        self.observed.push(observed);
    }
}

struct RunShared {
    nodes: BTreeMap<u64, Arc<Mutex<NodeLog>>>,
}

pub struct RunLog {
    id: u64,
    shared: Arc<RunShared>,
}

impl RunLog {
    pub fn register(nodes: u64) -> Self {
        let logs = (0..nodes).map(|node| (node, Arc::default())).collect();
        let id = NEXT_RUN.fetch_add(1, Ordering::Relaxed);
        let shared = Arc::new(RunShared { nodes: logs });
        lock(&RUNS).insert(id, shared.clone());
        Self { id, shared }
    }

    pub fn span(&self) -> tracing::Span {
        tracing::info_span!(RUN_SPAN, run = self.id)
    }

    fn with_node<T: Default>(&self, node: u64, f: impl FnOnce(&mut NodeLog) -> T) -> T {
        self.shared
            .nodes
            .get(&node)
            .map(|log| f(&mut lock(log)))
            .unwrap_or_default()
    }

    pub fn block_entry(&self, node: u64, entry: BlockEntry, at: Offset) {
        let log = self.shared.nodes.get(&node).expect("a registered node");
        lock(log).pair(Pending::Entry(entry, at));
    }

    pub fn take_blocks(&self, node: u64) -> Vec<ObservedBlock> {
        self.with_node(node, |log| std::mem::take(&mut log.blocks))
    }

    pub fn unpaired(&self, node: u64) -> Option<Unpaired> {
        self.with_node(node, |log| log.pending.as_ref().map(Pending::unpaired))
    }

    pub fn pairing_errors(&self, node: u64) -> Vec<PairingError> {
        self.with_node(node, |log| log.pairing_errors.clone())
    }

    pub fn take_observed(&self, node: u64) -> Vec<Observed> {
        self.with_node(node, |log| std::mem::take(&mut log.observed))
    }

    pub fn fragment_drops(&self, node: u64) -> u64 {
        self.with_node(node, |log| log.fragment_drops)
    }

    #[cfg(test)]
    pub(crate) fn lines(&self, node: u64) -> Vec<String> {
        self.with_node(node, |log| log.lines.iter().cloned().collect())
    }

    pub fn take_panics(&self) -> Vec<Panicked> {
        take_panics_of(Some(self.id))
    }

    pub(crate) fn claim_thread(&self) {
        THREAD_RUN.with(|run| run.set(Some(self.id)));
    }
}

impl Drop for RunLog {
    fn drop(&mut self) {
        lock(&RUNS).remove(&self.id);
        take_panics_of(Some(self.id));
    }
}

#[must_use]
pub fn install() -> bool {
    *INSTALLED.get_or_init(|| {
        let console = std::env::var_os("RUST_LOG").map(|_| {
            let outside = dynamic_filter_fn(outside_nodes);
            tracing_subscriber::fmt::layer()
                .with_test_writer()
                .with_filter(EnvFilter::from_default_env().and(outside))
        });
        let subscriber = tracing_subscriber::registry()
            .with(NodeLayer.with_filter(node_events()))
            .with(console);
        tracing::subscriber::set_global_default(subscriber).is_ok()
    })
}

fn outside_nodes<S>(_: &Metadata<'_>, ctx: &Context<'_, S>) -> bool
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    ctx.lookup_current().is_none_or(|span| {
        !span
            .scope()
            .any(|span| matches!(span.extensions().get::<Tag>(), Some(Tag::Node(..))))
    })
}

fn node_events() -> Targets {
    Targets::new()
        .with_default(Level::INFO)
        .with_target(REASSEMBLY, Level::DEBUG)
}

#[cfg(test)]
pub(crate) fn observed_on<T>(run: &RunLog, f: impl FnOnce() -> T) -> T {
    let subscriber = tracing_subscriber::registry().with(NodeLayer.with_filter(node_events()));
    tracing::subscriber::with_default(subscriber, || run.span().in_scope(f))
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Scope {
    run: u64,
    node: Option<u64>,
}

enum Tag {
    Run(Scope, Arc<RunShared>),
    Node(Scope, Arc<Mutex<NodeLog>>),
}

impl Tag {
    fn scope(&self) -> Scope {
        match self {
            Self::Run(scope, _) | Self::Node(scope, _) => *scope,
        }
    }
}

struct IdField {
    name: &'static str,
    value: Option<u64>,
}

impl Visit for IdField {
    fn record_u64(&mut self, field: &Field, value: u64) {
        if field.name() == self.name {
            self.value = Some(value);
        }
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        if field.name() == self.name {
            self.value = u64::try_from(value).ok();
        }
    }

    fn record_debug(&mut self, _: &Field, _: &dyn fmt::Debug) {}
}

fn id_field(attrs: &span::Attributes<'_>, name: &'static str) -> Option<u64> {
    let mut field = IdField { name, value: None };
    attrs.record(&mut field);
    field.value
}

pub(crate) struct NodeLayer;

impl NodeLayer {
    fn tag<S>(attrs: &span::Attributes<'_>, span: &SpanRef<'_, S>) -> Option<Tag>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        match attrs.metadata().name() {
            RUN_SPAN => {
                let run = id_field(attrs, "run")?;
                let shared = lock(&RUNS).get(&run)?.clone();
                Some(Tag::Run(Scope { run, node: None }, shared))
            }
            NODE_SPAN => {
                let node = id_field(attrs, "id")?;
                let (run, shared) = span.scope().skip(1).find_map(|parent| {
                    match parent.extensions().get::<Tag>() {
                        Some(Tag::Run(scope, shared)) => Some((scope.run, shared.clone())),
                        _ => None,
                    }
                })?;
                let log = shared.nodes.get(&node)?.clone();
                let node = Some(node);
                Some(Tag::Node(Scope { run, node }, log))
            }
            _ => None,
        }
    }

    fn scope_of<S>(id: &span::Id, ctx: &Context<'_, S>) -> Option<Scope>
    where
        S: Subscriber + for<'a> LookupSpan<'a>,
    {
        Some(ctx.span(id)?.extensions().get::<Tag>()?.scope())
    }
}

impl<S> Layer<S> for NodeLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, id: &span::Id, ctx: Context<'_, S>) {
        if let Some(span) = ctx.span(id)
            && let Some(tag) = Self::tag(attrs, &span)
        {
            span.extensions_mut().insert(tag);
        }
    }

    fn on_enter(&self, id: &span::Id, ctx: Context<'_, S>) {
        if let Some(scope) = Self::scope_of(id, &ctx) {
            ENTERED.with(|entered| entered.borrow_mut().push(scope));
        }
    }

    fn on_exit(&self, id: &span::Id, ctx: Context<'_, S>) {
        if let Some(scope) = Self::scope_of(id, &ctx) {
            ENTERED.with(|entered| {
                let mut entered = entered.borrow_mut();
                if let Some(at) = entered.iter().rposition(|top| *top == scope) {
                    entered.remove(at);
                }
            });
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(scope) = ctx.event_scope(event) else {
            return;
        };
        let log = scope
            .into_iter()
            .find_map(|span| match span.extensions().get::<Tag>() {
                Some(Tag::Node(_, log)) => Some(log.clone()),
                _ => None,
            });
        let Some(log) = log else {
            return;
        };
        let mut fields = Fields::default();
        event.record(&mut fields);
        let observed = fields.observed();
        let mut log = lock(&log);
        #[cfg(test)]
        log.write(fields.line(event));
        if let Some(observed) = observed {
            log.observe(observed);
        }
    }
}

enum Value {
    U64(u64),
    I64(i64),
    Text(String),
}

#[cfg(test)]
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::U64(value) => write!(f, "{value}"),
            Self::I64(value) => write!(f, "{value}"),
            Self::Text(value) => f.write_str(value),
        }
    }
}

#[derive(Default)]
struct Fields {
    message: String,
    values: Vec<(&'static str, Value)>,
}

impl Visit for Fields {
    fn record_u64(&mut self, field: &Field, value: u64) {
        self.values.push((field.name(), Value::U64(value)));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.values.push((field.name(), Value::I64(value)));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.values
            .push((field.name(), Value::Text(value.to_string())));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "message" => self.message = value.to_owned(),
            name => self.values.push((name, Value::Text(value.to_owned()))),
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        match field.name() {
            "message" => self.message = format!("{value:?}"),
            name => self.values.push((name, Value::Text(format!("{value:?}")))),
        }
    }
}

impl Fields {
    #[cfg(test)]
    fn line(&self, event: &Event<'_>) -> String {
        use std::fmt::Write as _;

        let metadata = event.metadata();
        let mut line = format!(
            "{} {}: {}",
            metadata.level(),
            metadata.target(),
            self.message
        );
        for (name, value) in &self.values {
            let _ = write!(line, " {name}={value}");
        }
        line
    }

    fn get(&self, name: &str) -> Option<&Value> {
        self.values
            .iter()
            .find_map(|(field, value)| (*field == name).then_some(value))
    }

    fn number(&self, name: &str) -> Option<u64> {
        match self.get(name)? {
            Value::U64(value) => Some(*value),
            Value::I64(value) => u64::try_from(*value).ok(),
            _ => None,
        }
    }

    fn text(&self, name: &str) -> Option<String> {
        match self.get(name)? {
            Value::Text(value) => Some(value.clone()),
            _ => None,
        }
    }

    fn observed(&self) -> Option<Observed> {
        let slot = || self.number("slot").map(Slot);
        match self.message.as_str() {
            "finalized" => Some(Observed::Finalized {
                slot: slot()?,
                path: commit_path(&self.text("path")?)?,
            }),
            "state sync: applying a quorum-voted state and anchoring Chain Sync" => {
                Some(Observed::Anchored { slot: slot()? })
            }
            "persist log torn tail dropped" => Some(Observed::TornTail {
                file: self.text("path")?,
                dropped: self.number("dropped")?,
            }),
            "contradicting fragment, message dropped" => Some(Observed::ContradictingFragment {
                msg_id: self.number("msg_id")?,
            }),
            "differing fragment, message dropped" => Some(Observed::DifferingFragment {
                msg_id: self.number("msg_id")?,
            }),
            _ => None,
        }
    }
}

const PATHS: [CommitPath; 4] = [
    CommitPath::Fast,
    CommitPath::Coda,
    CommitPath::HaltingGadget,
    CommitPath::ChainSync,
];

pub(crate) fn path_name(path: CommitPath) -> &'static str {
    match path {
        CommitPath::Fast => "Fast",
        CommitPath::Coda => "Coda",
        CommitPath::HaltingGadget => "HaltingGadget",
        CommitPath::ChainSync => "ChainSync",
    }
}

pub(crate) fn commit_path(text: &str) -> Option<CommitPath> {
    PATHS.into_iter().find(|path| path_name(*path) == text)
}

pub fn install_panic_hook() {
    PANIC_HOOK.call_once(|| {
        let previous = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            record_panic(info);
            previous(info);
            if ABORT_ON_PANIC.load(Ordering::SeqCst) {
                std::process::abort();
            }
        }));
    });
}

pub fn abort_on_panic() {
    ABORT_ON_PANIC.store(true, Ordering::SeqCst);
}

#[cfg(test)]
fn take_unscoped_panics() -> Vec<Panicked> {
    take_panics_of(None)
}

fn take_panics_of(run: Option<u64>) -> Vec<Panicked> {
    let mut panics = lock(&PANICS);
    let (taken, kept) = panics
        .drain(..)
        .partition(|panicked: &Panicked| panicked.run == run);
    *panics = kept;
    taken
}

fn entered_scope() -> Option<Scope> {
    ENTERED
        .try_with(|entered| {
            let entered = entered.try_borrow().ok()?;
            let node = entered.iter().rev().find(|scope| scope.node.is_some());
            node.or(entered.last()).copied()
        })
        .ok()
        .flatten()
}

fn record_panic(info: &PanicHookInfo<'_>) {
    let thread = thread::current();
    let name = thread.name().unwrap_or("<unnamed>").to_owned();
    let scope = entered_scope();
    let Some(node) = scope
        .and_then(|scope| scope.node)
        .or_else(|| node_of_thread(&name))
    else {
        return;
    };
    let message = info.payload_as_str().unwrap_or("Box<dyn Any>").to_owned();
    lock(&PANICS).push(Panicked {
        run: scope
            .map(|scope| scope.run)
            .or_else(|| THREAD_RUN.try_with(Cell::get).ok().flatten()),
        node,
        thread: name,
        message,
        harness: in_harness_code(),
    });
}

fn node_of_thread(name: &str) -> Option<u64> {
    name.strip_prefix("node-")?.parse().ok()
}

#[cfg(target_os = "linux")]
pub(crate) fn thread_cpu() -> Option<Duration> {
    let schedstat = std::fs::read_to_string("/proc/thread-self/schedstat").ok()?;
    let nanos = schedstat.split_whitespace().next()?.parse().ok()?;
    Some(Duration::from_nanos(nanos))
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn thread_cpu() -> Option<Duration> {
    None
}

#[cfg(target_os = "linux")]
pub(crate) fn process_cpu(pid: u32) -> Option<Duration> {
    let mut cpu = Duration::ZERO;
    for task in std::fs::read_dir(format!("/proc/{pid}/task"))
        .ok()?
        .flatten()
    {
        let Ok(schedstat) = std::fs::read_to_string(task.path().join("schedstat")) else {
            continue;
        };
        let nanos = schedstat.split_whitespace().next().map(str::parse);
        cpu += Duration::from_nanos(nanos.and_then(Result::ok).unwrap_or_default());
    }
    Some(cpu)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn process_cpu(_pid: u32) -> Option<Duration> {
    None
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{Entry, Lanes, NodeId, PersistCommand, Timestamp, chain_sync::ChainHash};
    use monad_pq_node::{
        ledger_sink::{LedgerRecord, log_record},
        persist::{FileStore, Store},
    };

    use super::*;
    use crate::{
        files::{self, RunDir, Tear},
        scenario::PersistLog,
    };

    fn entry(slot: u64) -> BlockEntry {
        BlockEntry {
            slot: Slot(slot),
            entries: Lanes::new(4, |_| Entry::Excluded),
            proposals: Lanes::new(4, |_| None),
            chain_hash: ChainHash([0; 32]),
        }
    }

    fn record(slot: u64, path: CommitPath) -> LedgerRecord {
        LedgerRecord {
            entry: entry(slot),
            deadline: Timestamp::from_millis(slot),
            finalized_at: Timestamp::from_millis(slot),
            path,
            fast_block_at: None,
            proposers: vec![Some(NodeId::dummy(0))],
        }
    }

    fn registered(nodes: u64) -> RunLog {
        RunLog::register(nodes)
    }

    #[test]
    fn node_events_are_routed_and_parsed_per_node() {
        let run = registered(5);
        observed_on(&run, || {
            tracing::info!("outside every node");
            tracing::info_span!("node", id = 3).in_scope(|| {
                tracing::warn!(
                    slot = 7,
                    executed = 6,
                    agreed = 9,
                    "state sync: applying a quorum-voted state and anchoring Chain Sync"
                );
                tracing::warn!(
                    path = %"/run/node-3/cadence.log",
                    at = 64_usize,
                    dropped = 48_usize,
                    what = "checksum",
                    "persist log torn tail dropped"
                );
                tracing::debug!(
                    target: REASSEMBLY,
                    msg_id = 11_u64,
                    "contradicting fragment, message dropped"
                );
                tracing::debug!(
                    target: REASSEMBLY,
                    msg_id = 12_u64,
                    index = 0_u64,
                    "differing fragment, message dropped"
                );
                tracing::debug!(slot = 1, "finalized");
                log_record(&record(5, CommitPath::ChainSync));
            });
            tracing::info_span!("node", id = 4).in_scope(|| tracing::info!(n = 1, "on four"));
        });
        assert_eq!(
            run.take_observed(3),
            [
                Observed::Anchored { slot: Slot(7) },
                Observed::TornTail {
                    file: "/run/node-3/cadence.log".to_owned(),
                    dropped: 48,
                },
                Observed::ContradictingFragment { msg_id: 11 },
                Observed::DifferingFragment { msg_id: 12 },
                Observed::Finalized {
                    slot: Slot(5),
                    path: CommitPath::ChainSync,
                },
            ]
        );
        assert!(run.take_observed(3).is_empty());
        assert_eq!(run.fragment_drops(3), 2);
        assert_eq!(run.lines(3).len(), 5);
        assert_eq!(
            run.lines(3)[2],
            "DEBUG monad_pq_net::transport::reassembly: contradicting fragment, message dropped \
             msg_id=11"
        );
        assert_eq!(
            run.lines(3)[4],
            "INFO monad_pq_node::ledger_sink: finalized slot=5 block=---- at=5000000 \
             path=ChainSync"
        );
        assert_eq!(
            run.lines(4),
            ["INFO monad_pq_harness::observe::tests: on four n=1"]
        );
        assert!(run.take_observed(4).is_empty());
    }

    #[test]
    fn every_commit_path_parses_from_the_finalized_line() {
        let run = registered(1);
        observed_on(&run, || {
            let _node = tracing::info_span!("node", id = 0_u64).entered();
            for (slot, path) in (0..).zip(PATHS) {
                log_record(&record(slot, path));
            }
        });
        let parsed: Vec<_> = (0..)
            .zip(PATHS)
            .map(|(slot, path)| Observed::Finalized {
                slot: Slot(slot),
                path,
            })
            .collect();
        assert_eq!(run.take_observed(0), parsed);
    }

    #[test]
    fn a_tapped_entry_pairs_with_its_finalized_line_in_either_order() {
        let run = registered(2);
        let finalized = |slot: u64, path: CommitPath| {
            observed_on(&run, || {
                let _node = tracing::info_span!("node", id = 1_u64).entered();
                log_record(&record(slot, path));
            });
        };
        run.block_entry(1, entry(5), Offset::from_millis(5));
        finalized(5, CommitPath::Fast);
        finalized(6, CommitPath::ChainSync);
        run.block_entry(1, entry(6), Offset::from_millis(6));
        run.block_entry(1, entry(7), Offset::from_millis(7));
        assert_eq!(
            run.take_blocks(1),
            [
                ObservedBlock {
                    entry: entry(5),
                    path: CommitPath::Fast,
                    at: Offset::from_millis(5),
                },
                ObservedBlock {
                    entry: entry(6),
                    path: CommitPath::ChainSync,
                    at: Offset::from_millis(6),
                },
            ]
        );
        assert_eq!(
            run.unpaired(1),
            Some(Unpaired {
                slot: Slot(7),
                half: Half::Entry,
            })
        );
        assert!(run.pairing_errors(1).is_empty());
        assert!(run.take_blocks(0).is_empty());
    }

    #[test]
    fn a_half_that_cannot_pair_is_a_recorded_error() {
        let run = registered(1);
        let finalized = |slot: u64| {
            observed_on(&run, || {
                let _node = tracing::info_span!("node", id = 0_u64).entered();
                log_record(&record(slot, CommitPath::Fast));
            });
        };
        let unpaired = |slot: u64, half: Half| Unpaired {
            slot: Slot(slot),
            half,
        };
        run.block_entry(0, entry(5), Offset::from_millis(5));
        run.block_entry(0, entry(6), Offset::from_millis(6));
        finalized(7);
        finalized(8);
        assert!(run.take_blocks(0).is_empty());
        assert_eq!(
            run.pairing_errors(0),
            [
                PairingError {
                    pending: unpaired(5, Half::Entry),
                    arrived: unpaired(6, Half::Entry),
                },
                PairingError {
                    pending: unpaired(6, Half::Entry),
                    arrived: unpaired(7, Half::Path),
                },
                PairingError {
                    pending: unpaired(7, Half::Path),
                    arrived: unpaired(8, Half::Path),
                },
            ]
        );
        assert_eq!(run.unpaired(0), Some(unpaired(8, Half::Path)));
    }

    #[test]
    fn unknown_nodes_and_unregistered_runs_pass_through() {
        let run = registered(3);
        let subscriber = tracing_subscriber::registry().with(NodeLayer);
        tracing::subscriber::with_default(subscriber, || {
            tracing::info_span!("node", id = 2).in_scope(|| tracing::info!("unrouted"));
            tracing::info_span!(RUN_SPAN, run = u64::MAX).in_scope(|| {
                tracing::info_span!("node", id = 2).in_scope(|| tracing::info!("unrouted"));
            });
        });
        observed_on(&run, || {
            tracing::info_span!("node", id = 9).in_scope(|| tracing::info!("unknown"));
        });
        assert!(run.lines(2).is_empty());
        assert!(run.lines(9).is_empty());
        assert_eq!(run.unpaired(9), None);
        assert!(!run.shared.nodes.contains_key(&9));
    }

    #[test]
    fn in_memory_lines_keep_the_latest_tail() {
        let run = registered(1);
        observed_on(&run, || {
            let _node = tracing::info_span!("node", id = 0_u64).entered();
            for line in 0..MAX_LINES + 2 {
                tracing::info!(line, "line");
            }
        });
        let lines = run.lines(0);
        assert_eq!(lines.len(), MAX_LINES);
        assert!(lines[0].ends_with(" line=2"), "{}", lines[0]);
    }

    #[test]
    fn a_reopened_torn_persist_log_is_observed_on_its_node() {
        let store_dir = RunDir::new();
        let dir = store_dir.node(2);
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join(PersistLog::Cadence.file_name());
        let mut store = FileStore::<u64, u64>::open(&path).expect("open");
        store.apply(vec![PersistCommand::Persist(1, 1)]);
        store.sync();
        drop(store);
        assert_eq!(files::tear(&dir, PersistLog::Cadence), Some(Tear::Appended));
        let run = registered(3);
        let dropped = observed_on(&run, || {
            let _node = tracing::info_span!("node", id = 2_u64).entered();
            FileStore::<u64, u64>::open(&path)
                .expect("reopen")
                .torn_tail()
        });
        assert_eq!(
            run.take_observed(2),
            [Observed::TornTail {
                file: path.display().to_string(),
                dropped,
            }]
        );
    }

    #[test]
    fn a_panic_in_a_node_span_is_attributed_to_its_run_and_node() {
        install_panic_hook();
        let run = registered(4);
        let joined = thread::scope(|scope| {
            thread::Builder::new()
                .name("worker".to_owned())
                .spawn_scoped(scope, || {
                    observed_on(&run, || {
                        let _node = tracing::info_span!("node", id = 3_u64).entered();
                        panic!("in node three");
                    })
                })
                .expect("spawned")
                .join()
        });
        assert!(joined.is_err());
        assert_eq!(
            run.take_panics(),
            [Panicked {
                run: Some(run.id),
                node: 3,
                thread: "worker".to_owned(),
                message: "in node three".to_owned(),
                harness: false,
            }]
        );
        assert!(run.take_panics().is_empty());
    }

    #[test]
    fn a_panic_in_harness_code_is_marked_and_the_mark_ends_with_it() {
        install_panic_hook();
        let run = registered(2);
        let caught = panic::catch_unwind(panic::AssertUnwindSafe(|| {
            observed_on(&run, || {
                let _node = tracing::info_span!("node", id = 1_u64).entered();
                harness_code(|| panic!("in the harness"))
            })
        }));
        assert!(caught.is_err());
        assert!(!in_harness_code());
        let panics = run.take_panics();
        assert_eq!(panics.len(), 1, "{panics:?}");
        assert!(panics[0].harness, "{panics:?}");
    }

    #[test]
    fn a_panic_outside_runs_is_attributed_by_a_node_thread_name_only() {
        install_panic_hook();
        let panic_on = |name: &str, message: &'static str| {
            let joined = thread::Builder::new()
                .name(name.to_owned())
                .spawn(move || panic!("{message}"))
                .expect("spawned")
                .join();
            assert!(joined.is_err());
        };
        panic_on("node-2", "on node two");
        panic_on("worker", "on no node");
        let ours: Vec<Panicked> = take_unscoped_panics()
            .into_iter()
            .filter(|panicked| panicked.message.starts_with("on "))
            .collect();
        assert_eq!(
            ours,
            [Panicked {
                run: None,
                node: 2,
                thread: "node-2".to_owned(),
                message: "on node two".to_owned(),
                harness: false,
            }]
        );
    }

    #[test]
    fn an_unscoped_panic_on_a_claimed_thread_is_attributed_to_its_run() {
        install_panic_hook();
        let run = registered(4);
        let joined = thread::scope(|scope| {
            thread::Builder::new()
                .name("node-2".to_owned())
                .spawn_scoped(scope, || {
                    run.claim_thread();
                    panic!("on a claimed node two");
                })
                .expect("spawned")
                .join()
        });
        assert!(joined.is_err());
        assert_eq!(
            run.take_panics(),
            [Panicked {
                run: Some(run.id),
                node: 2,
                thread: "node-2".to_owned(),
                message: "on a claimed node two".to_owned(),
                harness: false,
            }]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn thread_cpu_counts_only_the_calling_thread() {
        let (stop, stopped) = std::sync::mpsc::channel::<()>();
        let busy = thread::Builder::new()
            .name("busy".to_owned())
            .spawn(move || while stopped.try_recv().is_err() {})
            .expect("spawned");
        let before = thread_cpu().expect("a schedstat");
        thread::sleep(Duration::from_millis(200));
        let idle = thread_cpu().expect("a schedstat") - before;
        stop.send(()).expect("the busy thread is running");
        busy.join().expect("joined");
        assert!(idle < Duration::from_millis(100), "{idle:?}");
    }
}
