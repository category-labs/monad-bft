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
    collections::{BTreeMap, VecDeque},
    fmt::{self, Write as _},
    fs::File,
    io::{self, LineWriter, Write as _},
    path::Path,
    sync::{
        Arc, LazyLock, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

use monad_pq_api::{CommitPath, Slot, chain_sync::BlockEntry};
use tracing::{
    Event, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};
use tracing_subscriber::{
    EnvFilter, Layer,
    filter::{FilterExt as _, dynamic_filter_fn},
    layer::Context,
    prelude::*,
    registry::{LookupSpan, SpanRef},
};

use crate::offset::Offset;

const RUN_SPAN: &str = "pq_run";
const NODE_SPAN: &str = "node";
const MAX_LINES: usize = 1 << 16;

static INSTALLED: OnceLock<bool> = OnceLock::new();
static RUNS: LazyLock<Mutex<BTreeMap<u64, Arc<RunShared>>>> = LazyLock::new(Mutex::default);
static NEXT_RUN: AtomicU64 = AtomicU64::new(0);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Observed {
    Finalized { slot: Slot, path: CommitPath },
    Anchored { slot: Slot },
    TornTail { file: String, dropped: u64 },
    ContradictingFragment { msg_id: u64 },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ObservedBlock {
    pub entry: BlockEntry,
    pub path: CommitPath,
    pub at: Offset,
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
    file: Option<LineWriter<File>>,
    log_error: Option<String>,
    lines: VecDeque<String>,
    observed: Vec<Observed>,
    pending: Option<Pending>,
    pairing_errors: Vec<PairingError>,
    blocks: Vec<ObservedBlock>,
}

impl NodeLog {
    fn write(&mut self, line: String) {
        if let Some(file) = &mut self.file {
            if let Err(error) = writeln!(file, "{line}") {
                self.log_error = Some(error.to_string());
                self.file = None;
            }
            return;
        }
        if self.log_error.is_none() {
            if self.lines.len() == MAX_LINES {
                self.lines.pop_front();
            }
            self.lines.push_back(line);
        }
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
        if let Observed::Finalized { slot, path } = observed {
            self.pair(Pending::Path(slot, path));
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
    pub fn register(nodes: u64, dir: Option<&Path>) -> io::Result<Self> {
        let mut logs = BTreeMap::new();
        for node in 0..nodes {
            let file = match dir {
                Some(dir) => Some(LineWriter::new(File::create(
                    dir.join(format!("node-{node}.log")),
                )?)),
                None => None,
            };
            let log = NodeLog {
                file,
                ..NodeLog::default()
            };
            logs.insert(node, Arc::new(Mutex::new(log)));
        }
        let id = NEXT_RUN.fetch_add(1, Ordering::Relaxed);
        let shared = Arc::new(RunShared { nodes: logs });
        lock(&RUNS).insert(id, shared.clone());
        Ok(Self { id, shared })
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

    pub fn lines(&self, node: u64) -> Vec<String> {
        self.with_node(node, |log| log.lines.iter().cloned().collect())
    }

    pub fn log_error(&self, node: u64) -> Option<String> {
        self.with_node(node, |log| log.log_error.clone())
    }
}

impl Drop for RunLog {
    fn drop(&mut self) {
        lock(&RUNS).remove(&self.id);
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
        let subscriber = tracing_subscriber::registry().with(NodeLayer).with(console);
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
            .any(|span| matches!(span.extensions().get::<Tag>(), Some(Tag::Node(_))))
    })
}

#[cfg(test)]
pub(crate) fn observed_on<T>(run: &RunLog, f: impl FnOnce() -> T) -> T {
    let subscriber = tracing_subscriber::registry().with(NodeLayer);
    tracing::subscriber::with_default(subscriber, || run.span().in_scope(f))
}

enum Tag {
    Run(Arc<RunShared>),
    Node(Arc<Mutex<NodeLog>>),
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
                Some(Tag::Run(lock(&RUNS).get(&run)?.clone()))
            }
            NODE_SPAN => {
                let node = id_field(attrs, "id")?;
                let run = span.scope().skip(1).find_map(|parent| {
                    match parent.extensions().get::<Tag>() {
                        Some(Tag::Run(run)) => Some(run.clone()),
                        _ => None,
                    }
                })?;
                Some(Tag::Node(run.nodes.get(&node)?.clone()))
            }
            _ => None,
        }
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

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(scope) = ctx.event_scope(event) else {
            return;
        };
        let log = scope
            .into_iter()
            .find_map(|span| match span.extensions().get::<Tag>() {
                Some(Tag::Node(log)) => Some(log.clone()),
                _ => None,
            });
        let Some(log) = log else {
            return;
        };
        let mut fields = Fields::default();
        event.record(&mut fields);
        let line = fields.line(event);
        let observed = fields.observed();
        let mut log = lock(&log);
        log.write(line);
        if let Some(observed) = observed {
            log.observe(observed);
        }
    }
}

enum Value {
    U64(u64),
    I64(i64),
    Bool(bool),
    Text(String),
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::U64(value) => write!(f, "{value}"),
            Self::I64(value) => write!(f, "{value}"),
            Self::Bool(value) => write!(f, "{value}"),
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
        self.values.push((field.name(), Value::Bool(value)));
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
    fn line(&self, event: &Event<'_>) -> String {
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

fn path_name(path: CommitPath) -> &'static str {
    match path {
        CommitPath::Fast => "Fast",
        CommitPath::Coda => "Coda",
        CommitPath::HaltingGadget => "HaltingGadget",
        CommitPath::ChainSync => "ChainSync",
    }
}

fn commit_path(text: &str) -> Option<CommitPath> {
    PATHS.into_iter().find(|path| path_name(*path) == text)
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
        RunLog::register(nodes, None).expect("in memory")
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
                tracing::debug!(msg_id = 11_u64, "contradicting fragment, message dropped");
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
                Observed::Finalized {
                    slot: Slot(5),
                    path: CommitPath::ChainSync,
                },
            ]
        );
        assert!(run.take_observed(3).is_empty());
        assert_eq!(run.lines(3).len(), 4);
        assert_eq!(
            run.lines(3)[2],
            "DEBUG monad_pq_harness::observe::tests: contradicting fragment, message dropped \
             msg_id=11"
        );
        assert_eq!(
            run.lines(3)[3],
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
    fn a_run_dir_gets_one_log_file_per_node() {
        let dir = tempfile::tempdir().expect("dir");
        let run = RunLog::register(2, Some(dir.path())).expect("created");
        observed_on(&run, || {
            tracing::info_span!("node", id = 0).in_scope(|| tracing::info!(slot = 1, "zero"));
        });
        let read = |node: u64| {
            std::fs::read_to_string(dir.path().join(format!("node-{node}.log"))).expect("a log")
        };
        assert_eq!(
            read(0),
            "INFO monad_pq_harness::observe::tests: zero slot=1\n"
        );
        assert_eq!(read(1), "");
        assert!(run.lines(0).is_empty());
        assert_eq!(run.log_error(0), None);
        let missing = dir.path().join("missing");
        assert!(RunLog::register(1, Some(&missing)).is_err());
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
}
