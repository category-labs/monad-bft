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
    collections::BTreeMap,
    env, fmt,
    fs::{self, DirBuilder, File},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    process,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use rustix::{
    fs::{FlockOperation, Mode, OFlags, flock, open, statfs},
    process::geteuid,
    time::{ClockId, clock_gettime},
};
use serde::{Deserialize, Serialize};

use crate::{
    scenario::Outcome,
    select::{Backend, Selection},
    sim::parallel_check_threads,
};

pub(crate) const ADMISSION_DIR_ENV: &str = "PQ_HARNESS_ADMISSION_DIR";
pub(crate) const SOLO_ENV: &str = "PQ_HARNESS_SOLO";
pub(crate) const STAGGER_ENV: &str = "PQ_HARNESS_STAGGER_MS";
macro_rules! provisional {
    () => {
        "provisional: one host, 2026-12-21 and 2026-12-29; second host pending"
    };
}
pub(crate) use provisional;

pub(crate) const PROVISIONAL: &str = provisional!();
pub(crate) const TIMING_LANE_RUNS: usize = 2;
const STAGGER_BASE: Duration = Duration::from_millis(2);
const STAGGER_PER_NODE: Duration = Duration::from_micros(500);
const STAGGER_MAX: Duration = Duration::from_millis(250);
const POLL: Duration = Duration::from_millis(25);
const WAITING_REPORT: Duration = Duration::from_secs(30);
const RELEASE_TRIES: u32 = 3;
const SCHEMA: u32 = 1;
pub(crate) const LOCK_FILE: &str = "leases.lock";
pub(crate) const TABLE_FILE: &str = "leases.json";
const TABLE_TMP_FILE: &str = "leases.json.tmp";
const WARNINGS_FILE: &str = "warnings.jsonl";

const IN_PROCESS_CENTICORES: [(u64, u64); 10] = [
    (4, 4),
    (8, 10),
    (16, 27),
    (24, 45),
    (32, 67),
    (40, 92),
    (48, 126),
    (64, 221),
    (80, 378),
    (96, 587),
];
const UDP_CENTICORES: [(u64, u64); 6] = [(4, 8), (8, 19), (16, 49), (24, 88), (32, 139), (40, 202)];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Lane {
    Bulk { cost: u64 },
    Timing,
    Solo,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum LaneKind {
    Bulk,
    Timing,
    Solo,
}

impl Lane {
    pub(crate) fn kind(self) -> LaneKind {
        match self {
            Self::Bulk { .. } => LaneKind::Bulk,
            Self::Timing => LaneKind::Timing,
            Self::Solo => LaneKind::Solo,
        }
    }
}

impl fmt::Display for LaneKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Bulk => "bulk",
            Self::Timing => "timing",
            Self::Solo => "solo",
        })
    }
}

impl fmt::Display for Lane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bulk { cost } => write!(f, "bulk lane (cost {cost})"),
            lane => write!(f, "{} lane", lane.kind()),
        }
    }
}

pub(crate) fn lane(selection: &Selection) -> Lane {
    if selection.env.solo() {
        return Lane::Solo;
    }
    let needs = &selection.needs;
    let gated = needs.outcome == Outcome::Assert
        || needs.delaying()
        || needs.schedule.iter().any(|step| !step.changes().is_empty())
        || !needs.txs.is_empty();
    match (selection.backend, gated) {
        (Backend::Sim, _) | (_, false) => Lane::Bulk {
            cost: cost(selection),
        },
        _ => Lane::Timing,
    }
}

pub(crate) fn cost(selection: &Selection) -> u64 {
    let nodes = selection.needs.nodes;
    let table: &[(u64, u64)] = match selection.backend {
        Backend::Sim => {
            return match selection.needs.sim_parallel_check {
                true => (parallel_check_threads() as u64).max(1),
                false => 1,
            };
        }
        Backend::InProcess => &IN_PROCESS_CENTICORES,
        Backend::Udp => &UDP_CENTICORES,
    };
    let row = table.iter().find(|(n, _)| *n >= nodes);
    row.map_or(1, |(_, centicores)| centicores.div_ceil(100).max(1))
}

fn stagger(nodes: u64) -> Duration {
    let per_node = STAGGER_PER_NODE.saturating_mul(u32::try_from(nodes).unwrap_or(u32::MAX));
    (STAGGER_BASE + per_node).min(STAGGER_MAX)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct AdmissionDir {
    pub path: PathBuf,
    pub given: bool,
}

impl AdmissionDir {
    pub(crate) fn ambient() -> Self {
        match env::var_os(ADMISSION_DIR_ENV) {
            Some(path) => Self::given(PathBuf::from(path)),
            None => Self::owned(env::temp_dir().join(format!("pq-harness-{}", geteuid().as_raw()))),
        }
    }

    pub(crate) fn owned(path: PathBuf) -> Self {
        Self { path, given: false }
    }

    pub(crate) fn given(path: PathBuf) -> Self {
        Self { path, given: true }
    }

    fn secure(&self) -> io::Result<()> {
        let refused = |why: &str| {
            Err(io::Error::other(format!(
                "{} {why}: the lease table needs a real directory",
                self.path.display()
            )))
        };
        match DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&self.path)
        {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
        let meta = fs::symlink_metadata(&self.path)?;
        if !meta.file_type().is_dir() {
            return refused("is not a directory (a symlink?)");
        }
        if self.given {
            return Ok(());
        }
        if meta.uid() != geteuid().as_raw() {
            return refused("belongs to another user");
        }
        if meta.mode() & 0o022 != 0 {
            return refused("is group or world writable");
        }
        Ok(())
    }

    fn open(&self, name: &str, flags: OFlags) -> io::Result<File> {
        let flags = flags | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let file = File::from(open(
            self.path.join(name),
            flags,
            Mode::from_raw_mode(0o600),
        )?);
        if !file.metadata()?.file_type().is_file() {
            return Err(io::Error::other(format!(
                "{} is not a regular file",
                self.path.join(name).display()
            )));
        }
        Ok(file)
    }
}

impl fmt::Display for AdmissionDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.given {
            true => write!(f, "{} (from {ADMISSION_DIR_ENV})", self.path.display()),
            false => write!(f, "{}", self.path.display()),
        }
    }
}

pub(crate) fn filesystem(path: &Path) -> String {
    let Ok(stat) = statfs(path) else {
        return "unknown".to_owned();
    };
    let magic = u64::try_from(stat.f_type).unwrap_or_default();
    match magic {
        0x0102_1994 => "tmpfs".to_owned(),
        0xEF53 => "ext4".to_owned(),
        0x9123_683E => "btrfs".to_owned(),
        0x5846_5342 => "xfs".to_owned(),
        0x2FC1_2FC1 => "zfs".to_owned(),
        0x794C_7630 => "overlayfs".to_owned(),
        0x6969 => "nfs".to_owned(),
        magic => format!("{magic:#x}"),
    }
}

fn monotonic() -> Duration {
    let now = clock_gettime(ClockId::Monotonic);
    Duration::new(now.tv_sec as u64, now.tv_nsec as u32)
}

fn read_starttime(pid: u32) -> io::Result<Option<u64>> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields = stat.rfind(')').map(|at| &stat[at + 1..]);
    Ok(fields.and_then(|fields| fields.split_whitespace().nth(19)?.parse().ok()))
}

pub(crate) fn starttime(pid: u32) -> Option<u64> {
    read_starttime(pid).ok().flatten()
}

pub(crate) fn gone(pid: u32, starttime: u64) -> bool {
    match read_starttime(pid) {
        Ok(read) => read.is_some_and(|read| read != starttime),
        Err(error) => error.kind() == io::ErrorKind::NotFound,
    }
}

pub(crate) fn own_starttime() -> u64 {
    static STARTTIME: OnceLock<u64> = OnceLock::new();
    *STARTTIME.get_or_init(|| starttime(process::id()).expect("/proc/self/stat has a start time"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Entry {
    pub pid: u32,
    pub starttime: u64,
    pub id: u64,
    pub test: String,
    pub lane: LaneKind,
    pub cost: u64,
    pub since_ns: u64,
    pub granted: bool,
}

impl Entry {
    fn key(&self) -> (u32, u64, u64) {
        (self.pid, self.starttime, self.id)
    }

    fn queued(&self) -> (u64, u32, u64) {
        (self.since_ns, self.pid, self.id)
    }

    fn alive(&self) -> bool {
        !gone(self.pid, self.starttime)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Table {
    version: u32,
    next_start_ns: u64,
    pub entries: Vec<Entry>,
}

#[derive(Deserialize)]
struct Versioned {
    version: u32,
}

impl Table {
    fn new() -> Self {
        Self {
            version: SCHEMA,
            next_start_ns: 0,
            entries: Vec::new(),
        }
    }

    fn parse(text: &str, path: &Path) -> io::Result<Self> {
        if text.trim().is_empty() {
            return Ok(Self::new());
        }
        let parsed = serde_json::from_str::<Versioned>(text).and_then(|Versioned { version }| {
            match version == SCHEMA {
                true => serde_json::from_str(text).map(Some),
                false => Ok(None),
            }
        });
        match parsed {
            Ok(Some(table)) => Ok(table),
            Ok(None) => Err(io::Error::other(format!(
                "{}: another lease table schema, this harness writes {SCHEMA}: another harness \
                 version shares the dir; set {ADMISSION_DIR_ENV} apart, or remove the file once \
                 it is idle",
                path.display()
            ))),
            Err(error) => {
                eprintln!("{}: unreadable lease table, reset: {error}", path.display());
                Ok(Self::new())
            }
        }
    }

    fn prune(&mut self) {
        let mut alive = BTreeMap::new();
        self.entries.retain(|entry| {
            *alive
                .entry((entry.pid, entry.starttime))
                .or_insert_with(|| entry.alive())
        });
    }

    fn grantable(&self, me: &Entry, budget: u64) -> bool {
        let others = || self.entries.iter().filter(|entry| entry.key() != me.key());
        let held = |lane| others().filter(move |entry| entry.granted && entry.lane == lane);
        let waiting_before = |lane| {
            others()
                .any(|entry| !entry.granted && entry.lane == lane && entry.queued() < me.queued())
        };
        let waiting = |lane| others().any(|entry| !entry.granted && entry.lane == lane);
        match me.lane {
            LaneKind::Solo => {
                others().all(|entry| !entry.granted)
                    && !waiting_before(LaneKind::Solo)
                    && !waiting_before(LaneKind::Timing)
            }
            LaneKind::Timing => {
                held(LaneKind::Bulk).next().is_none()
                    && held(LaneKind::Solo).next().is_none()
                    && held(LaneKind::Timing).count() < TIMING_LANE_RUNS
                    && !waiting_before(LaneKind::Solo)
                    && !waiting_before(LaneKind::Timing)
            }
            LaneKind::Bulk => {
                let used: u64 = held(LaneKind::Bulk).map(|entry| entry.cost).sum();
                held(LaneKind::Timing).next().is_none()
                    && held(LaneKind::Solo).next().is_none()
                    && !waiting(LaneKind::Timing)
                    && !waiting(LaneKind::Solo)
                    && !waiting_before(LaneKind::Bulk)
                    && used + me.cost <= budget
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Admission {
    dir: AdmissionDir,
    budget: u64,
    stagger: Option<Duration>,
}

pub(crate) struct Lease {
    admission: Admission,
    key: (u32, u64, u64),
    pub waited: Duration,
    pub beside: Vec<String>,
}

impl Admission {
    pub(crate) fn new(dir: AdmissionDir, budget: u64) -> Self {
        Self {
            dir,
            budget: budget.max(1),
            stagger: None,
        }
    }

    pub(crate) fn staggered(self, stagger: Option<Duration>) -> Self {
        Self { stagger, ..self }
    }

    pub(crate) fn stagger(&self, nodes: u64) -> Duration {
        self.stagger.unwrap_or_else(|| stagger(nodes))
    }

    pub(crate) fn host(dir: AdmissionDir) -> Self {
        let budget = thread::available_parallelism().map_or(1, |cores| cores.get() as u64);
        Self::new(dir, budget)
    }

    pub(crate) fn admit(&self, test: &str, lane: Lane) -> Lease {
        static IDS: AtomicU64 = AtomicU64::new(0);
        let cost = match lane {
            Lane::Bulk { cost } => cost.clamp(1, self.budget),
            Lane::Timing | Lane::Solo => 0,
        };
        let me = Entry {
            pid: process::id(),
            starttime: own_starttime(),
            id: IDS.fetch_add(1, Ordering::Relaxed),
            test: test.to_owned(),
            lane: lane.kind(),
            cost,
            since_ns: monotonic().as_nanos() as u64,
            granted: false,
        };
        let mut lease = Lease {
            admission: self.clone(),
            key: me.key(),
            waited: Duration::ZERO,
            beside: Vec::new(),
        };
        let asked = Instant::now();
        let mut reported = asked;
        loop {
            let granted = self.locked(|table| {
                if !table.entries.iter().any(|entry| entry.key() == me.key()) {
                    table.entries.push(me.clone());
                }
                let key = me.key();
                let others = |granted| {
                    let others = table
                        .entries
                        .iter()
                        .filter(move |entry| entry.granted == granted && entry.key() != key);
                    others.map(|entry| entry.test.clone()).collect::<Vec<_>>()
                };
                if !table.grantable(&me, self.budget) {
                    return Err([others(true), others(false)].concat());
                }
                let beside = others(true);
                if let Some(entry) = table
                    .entries
                    .iter_mut()
                    .find(|entry| entry.key() == me.key())
                {
                    entry.granted = true;
                }
                Ok(beside)
            });
            match granted {
                Ok(beside) => {
                    lease.waited = asked.elapsed();
                    lease.beside = beside;
                    return lease;
                }
                Err(waiting_on) if reported.elapsed() >= WAITING_REPORT => {
                    reported = Instant::now();
                    println!(
                        "{test}: {lane}, waiting {:?} on {}",
                        asked.elapsed(),
                        waiting_on.join(", ")
                    );
                }
                Err(_) => {}
            }
            thread::sleep(POLL);
        }
    }

    pub(crate) fn start_gate(&self, nodes: u64) -> Duration {
        let stagger = self.stagger(nodes);
        let asked = Instant::now();
        loop {
            let wait = self.locked(|table| {
                let now = monotonic();
                let next = Duration::from_nanos(table.next_start_ns);
                // further ahead than any stagger: written before a reboot reset the monotonic clock
                match next.checked_sub(now) {
                    Some(wait) if !wait.is_zero() && wait <= STAGGER_MAX.max(stagger) => Some(wait),
                    _ => {
                        table.next_start_ns = (now + stagger).as_nanos() as u64;
                        None
                    }
                }
            });
            match wait {
                None => return asked.elapsed(),
                Some(wait) => thread::sleep(wait),
            }
        }
    }

    pub(crate) fn warn(&self, line: &str) -> io::Result<()> {
        self.dir.secure()?;
        let mut file = self
            .dir
            .open(WARNINGS_FILE, OFlags::WRONLY | OFlags::APPEND)?;
        file.write_all(format!("{line}\n").as_bytes())
    }

    pub(crate) fn warnings(&self) -> PathBuf {
        self.dir.path.join(WARNINGS_FILE)
    }

    #[cfg(test)]
    pub(crate) fn table(&self) -> Table {
        self.locked(|table| table.clone())
    }

    fn locked<T>(&self, change: impl FnOnce(&mut Table) -> T) -> T {
        self.try_locked(change)
            .unwrap_or_else(|error| panic!("the lease table in {}: {error}", self.dir))
    }

    fn try_locked<T>(&self, change: impl FnOnce(&mut Table) -> T) -> io::Result<T> {
        self.dir.secure()?;
        let lock = self.dir.open(LOCK_FILE, OFlags::WRONLY)?;
        flock(&lock, FlockOperation::LockExclusive)?;
        let path = self.dir.path.join(TABLE_FILE);
        let mut text = String::new();
        self.dir
            .open(TABLE_FILE, OFlags::RDONLY)?
            .read_to_string(&mut text)?;
        let mut table = Table::parse(&text, &path)?;
        table.prune();
        let out = change(&mut table);
        let written = serde_json::to_string(&table).map_err(io::Error::other)?;
        if written != text {
            let mut tmp = self
                .dir
                .open(TABLE_TMP_FILE, OFlags::WRONLY | OFlags::TRUNC)?;
            tmp.write_all(written.as_bytes())?;
            fs::rename(self.dir.path.join(TABLE_TMP_FILE), &path)?;
        }
        Ok(out)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let key = self.key;
        let release = || {
            self.admission
                .try_locked(|table| table.entries.retain(|entry| entry.key() != key))
        };
        let mut released = release();
        for _ in 1..RELEASE_TRIES {
            if released.is_ok() {
                return;
            }
            thread::sleep(POLL);
            released = release();
        }
        if let Err(error) = released {
            eprintln!(
                "the lease table in {}: release failed: {error}",
                self.admission.dir
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;

    use monad_pq_api::{Slot, da::Scheme};

    use super::*;
    use crate::{
        offset::Offset,
        scenario::{Loses, Question, Scenario, Source},
        select::{Env, select},
    };

    fn admission(dir: &tempfile::TempDir, budget: u64) -> Admission {
        Admission::new(AdmissionDir::owned(dir.path().join("leases")), budget)
    }

    fn entry_of<'a>(table: &'a Table, test: &str) -> Option<&'a Entry> {
        table.entries.iter().find(|entry| entry.test == test)
    }

    struct Waiter {
        granted: mpsc::Receiver<Lease>,
    }

    fn waiter(admission: &Admission, test: &'static str, lane: Lane) -> Waiter {
        let (send, granted) = mpsc::channel();
        let queuer = admission.clone();
        thread::spawn(move || {
            let _ = send.send(queuer.admit(test, lane));
        });
        let queued = Instant::now();
        loop {
            if let Some(entry) = entry_of(&admission.table(), test) {
                assert!(!entry.granted, "{test} was admitted at once");
                break;
            }
            assert!(
                queued.elapsed() < Duration::from_secs(10),
                "{test} never queued"
            );
            thread::sleep(POLL);
        }
        Waiter { granted }
    }

    impl Waiter {
        fn still_waiting(&self) -> bool {
            thread::sleep(POLL * 5);
            self.granted.try_recv().is_err()
        }

        fn admitted(self) -> Lease {
            self.granted
                .recv_timeout(Duration::from_secs(10))
                .expect("admitted once the lane freed")
        }
    }

    #[test]
    fn two_timing_runs_are_admitted_and_a_third_waits() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 8);
        let first = admission.admit("first", Lane::Timing);
        let _second = admission.admit("second", Lane::Timing);
        let third = waiter(&admission, "third", Lane::Timing);
        assert!(third.still_waiting());
        drop(first);
        let third = third.admitted();
        assert_eq!(third.beside, ["second"]);
    }

    #[test]
    fn bulk_waits_while_a_timing_run_holds_its_lane() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 8);
        let timing = admission.admit("timing", Lane::Timing);
        let bulk = waiter(&admission, "bulk", Lane::Bulk { cost: 1 });
        assert!(bulk.still_waiting());
        drop(timing);
        bulk.admitted();
    }

    #[test]
    fn a_waiting_timing_run_blocks_new_bulk() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 8);
        let held = admission.admit("held", Lane::Bulk { cost: 1 });
        let timing = waiter(&admission, "timing", Lane::Timing);
        let bulk = waiter(&admission, "bulk", Lane::Bulk { cost: 1 });
        assert!(bulk.still_waiting());
        drop(held);
        let timing = timing.admitted();
        assert!(bulk.still_waiting());
        drop(timing);
        bulk.admitted();
    }

    #[test]
    fn solo_excludes_every_other_lane() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 8);
        let bulk = admission.admit("bulk", Lane::Bulk { cost: 1 });
        let solo = waiter(&admission, "solo", Lane::Solo);
        assert!(solo.still_waiting());
        drop(bulk);
        let solo = solo.admitted();
        let timing = waiter(&admission, "timing", Lane::Timing);
        let bulk = waiter(&admission, "bulk again", Lane::Bulk { cost: 1 });
        let other = waiter(&admission, "another solo", Lane::Solo);
        assert!(timing.still_waiting() && bulk.still_waiting() && other.still_waiting());
        drop(solo);
        let timing = timing.admitted();
        assert!(bulk.still_waiting() && other.still_waiting());
        drop(timing);
        let other = other.admitted();
        assert!(bulk.still_waiting());
        drop(other);
        bulk.admitted();
    }

    #[test]
    fn a_run_costing_more_than_the_budget_is_admitted_alone() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 4);
        let big = admission.admit("big", Lane::Bulk { cost: 10 });
        assert_eq!(entry_of(&admission.table(), "big").expect("held").cost, 4);
        let small = waiter(&admission, "small", Lane::Bulk { cost: 1 });
        assert!(small.still_waiting());
        drop(big);
        let small = small.admitted();
        let big = waiter(&admission, "big again", Lane::Bulk { cost: 10 });
        assert!(big.still_waiting());
        drop(small);
        big.admitted();
    }

    #[test]
    fn bulk_runs_share_the_budget() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 4);
        let _three = admission.admit("three", Lane::Bulk { cost: 3 });
        let one = admission.admit("one", Lane::Bulk { cost: 1 });
        let another = waiter(&admission, "another", Lane::Bulk { cost: 1 });
        assert!(another.still_waiting());
        drop(one);
        another.admitted();
    }

    fn plant(admission: &Admission, entry: Entry) {
        admission.locked(|table| table.entries.push(entry));
    }

    fn planted(pid: u32, starttime: u64) -> Entry {
        Entry {
            pid,
            starttime,
            id: u64::MAX,
            test: "planted".to_owned(),
            lane: LaneKind::Solo,
            cost: 0,
            since_ns: 0,
            granted: true,
        }
    }

    #[test]
    fn a_dead_holder_is_pruned() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 4);
        let mut exited = process::Command::new("true").spawn().expect("spawned");
        let pid = exited.id();
        exited.wait().expect("exited");
        plant(&admission, planted(pid, 1));
        let _lease = admission.admit("after", Lane::Timing);
        assert!(entry_of(&admission.table(), "planted").is_none());
    }

    #[test]
    fn a_recycled_pid_is_pruned() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 4);
        let pid = process::id();
        plant(&admission, planted(pid, own_starttime() + 1));
        assert!(entry_of(&admission.table(), "planted").is_none());
        plant(&admission, planted(pid, own_starttime()));
        assert!(entry_of(&admission.table(), "planted").is_some());
    }

    #[test]
    fn a_process_is_gone_only_once_its_proc_entry_is_missing_or_its_pid_was_recycled() {
        let pid = process::id();
        assert!(!gone(pid, own_starttime()));
        assert!(gone(pid, own_starttime() + 1));
        assert!(gone(u32::MAX, 1));
    }

    #[test]
    fn a_lease_is_released_when_its_holder_panics() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 4);
        let held = admission.clone();
        let panicked = thread::spawn(move || {
            let _lease = held.admit("panics", Lane::Solo);
            panic!("the run panicked");
        })
        .join();
        assert!(panicked.is_err());
        assert!(admission.table().entries.is_empty());
    }

    #[test]
    fn a_symlinked_table_lock_or_dir_is_refused() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let dir = tempfile::tempdir().expect("dir");
        let target = dir.path().join("target");
        fs::write(&target, "kept").expect("written");
        let leases = dir.path().join("leases");
        let admission = Admission::new(AdmissionDir::owned(leases.clone()), 4);
        admission.try_locked(|_| ()).expect("a fresh dir");
        for name in [TABLE_FILE, LOCK_FILE] {
            let planted = leases.join(name);
            fs::remove_file(&planted).expect("removed");
            symlink(&target, &planted).expect("planted");
            assert!(admission.try_locked(|_| ()).is_err(), "{name}");
            fs::remove_file(&planted).expect("removed");
        }
        assert_eq!(fs::read_to_string(&target).expect("read"), "kept");
        let linked = dir.path().join("linked");
        symlink(&leases, &linked).expect("planted");
        let through_link = Admission::new(AdmissionDir::given(linked), 4);
        assert!(through_link.try_locked(|_| ()).is_err());
        fs::set_permissions(&leases, fs::Permissions::from_mode(0o777)).expect("chmod");
        assert!(admission.try_locked(|_| ()).is_err());
        let given = Admission::new(AdmissionDir::given(leases), 4);
        given.try_locked(|_| ()).expect("a provisioned shared dir");
    }

    #[test]
    fn the_start_gate_spaces_two_starts_by_the_stagger() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 4);
        let begun = Instant::now();
        admission.start_gate(16);
        let second = admission.start_gate(4);
        assert!(!second.is_zero());
        assert!(begun.elapsed() >= stagger(16), "{:?}", begun.elapsed());
        assert!(stagger(16) > stagger(4) && stagger(1000) == STAGGER_MAX);
        let other = tempfile::tempdir().expect("dir");
        let leases = AdmissionDir::owned(other.path().join("leases"));
        let unspaced = Admission::new(leases, 4).staggered(Some(Duration::ZERO));
        unspaced.start_gate(16);
        assert!(unspaced.start_gate(16) < POLL);
        let spaced = unspaced.staggered(Some(Duration::from_millis(400)));
        spaced.start_gate(16);
        assert!(spaced.start_gate(16) > STAGGER_MAX);
    }

    #[test]
    fn a_different_schema_is_refused() {
        let dir = tempfile::tempdir().expect("dir");
        let admission = admission(&dir, 4);
        admission.table();
        fs::write(
            dir.path().join("leases").join(TABLE_FILE),
            r#"{"version":99}"#,
        )
        .expect("written");
        assert!(admission.try_locked(|_| ()).is_err());
        let refused = std::panic::catch_unwind(|| admission.table());
        assert!(refused.is_err());
        fs::write(dir.path().join("leases").join(TABLE_FILE), "{garbage").expect("written");
        assert!(admission.table().entries.is_empty());
    }

    fn selection(scenario: Scenario) -> Selection {
        select(scenario.needs().expect("needs"), Env::default()).expect("selected")
    }

    fn runtime(nodes: u64) -> Scenario {
        Scenario::new(Question::Runtime, nodes)
            .slots(30)
            .scheme(Scheme::D33LeanSig)
    }

    #[test]
    fn lanes_follow_the_backend_and_the_wall_clock_gates() {
        let sim = || {
            Scenario::new(Question::Protocol, 4)
                .slots(10)
                .scheme(Scheme::D33LeanSig)
        };
        let threads = parallel_check_threads() as u64;
        assert_eq!(lane(&selection(sim())), Lane::Bulk { cost: threads });
        assert_eq!(
            lane(&selection(sim().sim_sequential())),
            Lane::Bulk { cost: 1 }
        );
        assert_eq!(lane(&selection(runtime(4))), Lane::Timing);
        let characterize = || runtime(4).outcome(Outcome::Characterize);
        assert_eq!(lane(&selection(characterize())), Lane::Bulk { cost: 1 });
        let delaying = characterize().delay(
            Slot(2)..Slot(4),
            [0],
            [1],
            ["vote"],
            Duration::from_millis(5),
        );
        assert_eq!(lane(&selection(delaying)), Lane::Timing);
        let crash = characterize().crash(Slot(4), 3, Loses::Memory);
        assert_eq!(lane(&selection(crash)), Lane::Timing);
        let txs = characterize().source(Source::Mempool).txs(
            [0],
            Offset::deadline(1)..Offset::deadline(3),
            2,
        );
        assert_eq!(lane(&selection(txs)), Lane::Timing);
    }

    #[test]
    fn runtime_bulk_cost_comes_from_the_measured_cores() {
        let characterize = |nodes, backend| {
            let scenario = runtime(nodes).outcome(Outcome::Characterize).pin(backend);
            lane(&selection(scenario))
        };
        assert_eq!(characterize(4, Backend::InProcess), Lane::Bulk { cost: 1 });
        assert_eq!(characterize(70, Backend::InProcess), Lane::Bulk { cost: 4 });
        assert_eq!(characterize(96, Backend::InProcess), Lane::Bulk { cost: 6 });
        assert_eq!(characterize(40, Backend::Udp), Lane::Bulk { cost: 3 });
    }
}
