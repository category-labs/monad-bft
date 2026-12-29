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
    env,
    ffi::OsStr,
    fs::{self, Metadata, OpenOptions},
    io::{self, Write as _},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process,
    sync::{Once, OnceLock},
    time::{Duration, SystemTime},
};

use rapidhash::v3::rapidhash_v3;
use rustix::process::geteuid;
use tempfile::TempDir;

use crate::{admission, scenario::PersistLog};

pub(crate) const LOGS: [PersistLog; 3] = [
    PersistLog::Cadence,
    PersistLog::ChainSync,
    PersistLog::Ledger,
];

pub(crate) fn log_named(file: &str) -> Option<PersistLog> {
    let name = Path::new(file).file_name();
    LOGS.into_iter()
        .find(|log| name == Some(OsStr::new(log.file_name())))
}

const RECORD_HEADER: usize = 16;
const NONCE: usize = 16;
const TORN_PAYLOAD: u32 = 64;
const RUN_DIR_PREFIX: &str = "pq-harness-";
const OWNER: &str = "owner";
const KEPT: &str = "kept";
const KEPT_FOR: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const OWNERLESS_GRACE: Duration = Duration::from_secs(24 * 60 * 60);

pub(crate) struct RunDir(TempDir);

impl RunDir {
    pub(crate) fn new() -> Self {
        let dir = tempfile::Builder::new()
            .prefix(RUN_DIR_PREFIX)
            .tempdir()
            .unwrap_or_else(|error| panic!("the run's store dir: {error}"));
        let owner = owner_line(process::id(), admission::own_starttime());
        fs::write(dir.path().join(OWNER), owner)
            .unwrap_or_else(|error| panic!("the run dir's owner record: {error}"));
        Self(dir)
    }

    pub(crate) fn path(&self) -> &Path {
        self.0.path()
    }

    pub(crate) fn keep(&mut self) {
        self.0.disable_cleanup(true);
        if let Err(error) = fs::write(self.path().join(KEPT), "") {
            eprintln!(
                "{} is kept but unmarked, so the sweeper treats it by its owner: {error}",
                self.path().display()
            );
        }
    }

    pub(crate) fn node(&self, node: u64) -> PathBuf {
        node_dir(self.path(), node)
    }
}

pub(crate) fn node_dir(root: &Path, node: u64) -> PathBuf {
    root.join(format!("node-{node}"))
}

#[derive(Debug, Default)]
pub(crate) struct Swept {
    pub removed: Vec<PathBuf>,
    pub bytes: u64,
    pub errors: Vec<String>,
}

pub(crate) fn sweep_once(spare: &Path) {
    static SWEPT: Once = Once::new();
    SWEPT.call_once(|| {
        let parent = env::temp_dir();
        let swept = sweep(&parent, spare, SystemTime::now());
        for error in &swept.errors {
            eprintln!("the run-dir sweeper could not remove {error}");
        }
        if !swept.removed.is_empty() {
            println!(
                "swept {} stale {RUN_DIR_PREFIX}* run dirs ({} bytes) from {}",
                swept.removed.len(),
                swept.bytes,
                parent.display()
            );
        }
    });
}

pub(crate) fn sweep(parent: &Path, spare: &Path, now: SystemTime) -> Swept {
    let mut swept = Swept::default();
    let entries = match fs::read_dir(parent) {
        Ok(entries) => entries,
        Err(error) => {
            swept.errors.push(format!("{}: {error}", parent.display()));
            return swept;
        }
    };
    let euid = geteuid().as_raw();
    for entry in entries.flatten() {
        let path = entry.path();
        let named = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with(RUN_DIR_PREFIX));
        if !named || path == spare {
            continue;
        }
        let admission = [admission::LOCK_FILE, admission::TABLE_FILE]
            .iter()
            .any(|file| fs::symlink_metadata(path.join(file)).is_ok());
        if admission {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !meta.file_type().is_dir() || meta.uid() != euid || !stale(&path, &meta, now) {
            continue;
        }
        let bytes = size(&path);
        match fs::remove_dir_all(&path) {
            Ok(()) => {
                swept.removed.push(path);
                swept.bytes += bytes;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => swept.errors.push(format!("{}: {error}", path.display())),
        }
    }
    swept
}

fn stale(dir: &Path, meta: &Metadata, now: SystemTime) -> bool {
    let age = |modified: io::Result<SystemTime>| {
        modified
            .ok()
            .and_then(|at| now.duration_since(at).ok())
            .unwrap_or_default()
    };
    if let Ok(kept) = fs::symlink_metadata(dir.join(KEPT)) {
        return age(kept.modified()) > KEPT_FOR;
    }
    let owner = fs::read_to_string(dir.join(OWNER))
        .ok()
        .and_then(|text| owner(&text));
    match owner {
        Some(owner) if owner.pid_ns.is_some() && owner.pid_ns != own_pid_ns() => {
            age(meta.modified()) > OWNERLESS_GRACE
        }
        Some(owner) => admission::gone(owner.pid, owner.starttime),
        None => age(meta.modified()) > OWNERLESS_GRACE,
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Owner {
    pid: u32,
    starttime: u64,
    pid_ns: Option<u64>,
}

fn own_pid_ns() -> Option<u64> {
    static PID_NS: OnceLock<Option<u64>> = OnceLock::new();
    *PID_NS.get_or_init(|| fs::metadata("/proc/self/ns/pid").ok().map(|ns| ns.ino()))
}

fn owner_line(pid: u32, starttime: u64) -> String {
    match own_pid_ns() {
        Some(pid_ns) => format!("{pid} {starttime} {pid_ns}\n"),
        None => format!("{pid} {starttime}\n"),
    }
}

fn owner(text: &str) -> Option<Owner> {
    let fields: Vec<u64> = text
        .split_whitespace()
        .map(str::parse)
        .collect::<Result<_, _>>()
        .ok()?;
    let (pid, starttime, pid_ns) = match fields[..] {
        [pid, starttime] => (pid, starttime, None),
        [pid, starttime, pid_ns] => (pid, starttime, Some(pid_ns)),
        _ => return None,
    };
    Some(Owner {
        pid: u32::try_from(pid).ok()?,
        starttime,
        pid_ns,
    })
}

fn size(path: &Path) -> u64 {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_dir() => fs::read_dir(path)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| size(&entry.path()))
            .sum(),
        Ok(meta) => meta.len(),
        Err(_) => 0,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Tear {
    Unsynced { records: u64 },
    Appended,
}

pub(crate) fn remove(dir: &Path, logs: &[PersistLog]) {
    for log in logs {
        let path = dir.join(log.file_name());
        match fs::remove_file(&path) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                panic!(
                    "the persist log {} cannot be removed: {error}",
                    path.display()
                )
            }
            _ => {}
        }
    }
}

pub(crate) fn tear(dir: &Path, log: PersistLog) -> Option<Tear> {
    let path = dir.join(log.file_name());
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return None,
        Err(error) => panic!("the persist log {} cannot be read: {error}", path.display()),
    };
    let frames = frames(&bytes);
    let (start, len) = *frames.first()?;
    let nonce = &bytes[start + RECORD_HEADER..][..len.min(NONCE)];
    let is_marker = |(start, len): &(usize, usize)| {
        let payload = &bytes[start + RECORD_HEADER..][..*len];
        *len == NONCE + 8
            && &payload[..NONCE] == nonce
            && payload[NONCE..] == (*start as u64).to_le_bytes()
    };
    let last_marker = frames.iter().rposition(is_marker)?;
    let unsynced = &frames[last_marker + 1..];
    let torn = match unsynced.first() {
        Some((start, len)) => {
            let cut = start + (RECORD_HEADER + len) / 2;
            OpenOptions::new()
                .write(true)
                .open(&path)
                .and_then(|file| file.set_len(cut as u64))
                .map(|()| Tear::Unsynced {
                    records: unsynced.len() as u64,
                })
        }
        None => {
            let len = TORN_PAYLOAD.to_le_bytes();
            let mut tail = len.to_vec();
            tail.extend_from_slice(&(rapidhash_v3(&len) as u32).to_le_bytes());
            tail.resize(tail.len() + 8 + TORN_PAYLOAD as usize / 2, 0);
            OpenOptions::new()
                .append(true)
                .open(&path)
                .and_then(|mut file| file.write_all(&tail))
                .map(|()| Tear::Appended)
        }
    };
    Some(torn.unwrap_or_else(|error| {
        panic!("the persist log {} cannot be torn: {error}", path.display())
    }))
}

fn frames(bytes: &[u8]) -> Vec<(usize, usize)> {
    let mut frames = Vec::new();
    let mut at = 0;
    while let Some(header) = bytes.get(at..at + RECORD_HEADER) {
        let len = u32::from_le_bytes(header[..4].try_into().expect("4 bytes")) as usize;
        if bytes.len() < at + RECORD_HEADER + len {
            break;
        }
        frames.push((at, len));
        at += RECORD_HEADER + len;
    }
    frames
}

#[cfg(test)]
mod tests {
    use monad_pq_api::PersistCommand;
    use monad_pq_node::persist::{FileStore, Store};

    use super::*;

    fn persist(store: &mut FileStore<u64, u64>, keys: std::ops::Range<u64>) {
        store.apply(keys.map(|key| PersistCommand::Persist(key, key)).collect());
    }

    #[test]
    fn a_tear_cuts_into_unsynced_records_or_appends_a_partial_one() {
        let run = RunDir::new();
        let dir = run.node(0);
        fs::create_dir_all(&dir).expect("dir");
        let path = dir.join(PersistLog::Cadence.file_name());
        let mut store = FileStore::<u64, u64>::open(&path).expect("open");
        persist(&mut store, 0..3);
        store.sync();
        persist(&mut store, 3..5);
        drop(store);
        assert_eq!(
            tear(&dir, PersistLog::Cadence),
            Some(Tear::Unsynced { records: 2 })
        );
        let mut store = FileStore::<u64, u64>::open(&path).expect("reopen");
        assert!(store.torn_tail() > 0);
        assert_eq!(store.entries(), [(0, 0), (1, 1), (2, 2)]);
        persist(&mut store, 3..4);
        store.sync();
        drop(store);
        assert_eq!(tear(&dir, PersistLog::Cadence), Some(Tear::Appended));
        let store = FileStore::<u64, u64>::open(&path).expect("reopen");
        assert_eq!(store.torn_tail(), 48);
        assert_eq!(store.entries().len(), 4);
        assert_eq!(tear(&dir, PersistLog::Ledger), None);
    }

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    fn dead_pid() -> u32 {
        let mut child = process::Command::new("true").spawn().expect("true runs");
        child.wait().expect("true exits");
        child.id()
    }

    fn plant(parent: &Path, name: &str, owner: Option<(u32, u64)>, kept: bool) -> PathBuf {
        let dir = parent.join(name);
        fs::create_dir(&dir).expect("dir");
        fs::write(dir.join("payload"), [0u8; 100]).expect("payload");
        if let Some((pid, starttime)) = owner {
            fs::write(dir.join(OWNER), owner_line(pid, starttime)).expect("owner");
        }
        if kept {
            fs::write(dir.join(KEPT), "").expect("kept");
        }
        dir
    }

    fn me() -> (u32, u64) {
        (process::id(), admission::own_starttime())
    }

    #[test]
    fn a_run_dir_records_its_owner_and_its_keep() {
        let mut run = RunDir::new();
        let path = run.path().to_owned();
        let text = fs::read_to_string(path.join(OWNER)).expect("owner");
        let (pid, starttime) = me();
        assert_eq!(
            owner(&text),
            Some(Owner {
                pid,
                starttime,
                pid_ns: own_pid_ns(),
            })
        );
        assert!(!stale(
            &path,
            &fs::metadata(&path).expect("meta"),
            SystemTime::now()
        ));
        run.keep();
        drop(run);
        assert!(path.join(KEPT).is_file());
        fs::remove_dir_all(&path).expect("cleanup");
    }

    #[test]
    fn the_sweeper_removes_dead_and_recycled_owners_and_keeps_live_ones() {
        let parent = tempfile::tempdir().expect("parent");
        let (pid, starttime) = me();
        let dead = plant(
            parent.path(),
            "pq-harness-dead",
            Some((dead_pid(), 1)),
            false,
        );
        let recycled = plant(
            parent.path(),
            "pq-harness-recycled",
            Some((pid, starttime + 1)),
            false,
        );
        let live = plant(parent.path(), "pq-harness-live", Some(me()), false);
        let other = plant(parent.path(), "other-dead", Some((dead_pid(), 1)), false);
        let swept = sweep(parent.path(), Path::new("/nonexistent"), SystemTime::now());
        assert!(swept.errors.is_empty(), "{:?}", swept.errors);
        let mut removed = swept.removed.clone();
        removed.sort();
        assert_eq!(removed, [dead.clone(), recycled.clone()]);
        assert!(swept.bytes >= 200);
        assert!(!dead.exists() && !recycled.exists());
        assert!(live.exists() && other.exists());
    }

    #[test]
    fn a_kept_dir_outlives_its_dead_owner_for_seven_days() {
        let parent = tempfile::tempdir().expect("parent");
        let kept = plant(
            parent.path(),
            "pq-harness-kept",
            Some((dead_pid(), 1)),
            true,
        );
        let spare = Path::new("/nonexistent");
        let swept = sweep(parent.path(), spare, SystemTime::now() + 6 * DAY);
        assert!(swept.removed.is_empty() && kept.exists());
        let swept = sweep(parent.path(), spare, SystemTime::now() + 8 * DAY);
        assert_eq!(swept.removed, std::slice::from_ref(&kept));
        assert!(!kept.exists());
    }

    #[test]
    fn an_ownerless_dir_is_removed_only_after_the_grace() {
        let parent = tempfile::tempdir().expect("parent");
        let ownerless = plant(parent.path(), "pq-harness-ownerless", None, false);
        let spare = plant(parent.path(), "pq-harness-admission", None, false);
        let swept = sweep(
            parent.path(),
            &spare,
            SystemTime::now() + OWNERLESS_GRACE / 2,
        );
        assert!(swept.removed.is_empty() && ownerless.exists());
        let swept = sweep(
            parent.path(),
            &spare,
            SystemTime::now() + 2 * OWNERLESS_GRACE,
        );
        assert_eq!(swept.removed, std::slice::from_ref(&ownerless));
        assert!(!ownerless.exists() && spare.exists());
    }

    #[test]
    fn a_symlinked_run_dir_is_neither_followed_nor_removed() {
        let parent = tempfile::tempdir().expect("parent");
        let elsewhere = tempfile::tempdir().expect("elsewhere");
        let target = plant(
            elsewhere.path(),
            "pq-harness-target",
            Some((dead_pid(), 1)),
            false,
        );
        let link = parent.path().join("pq-harness-link");
        std::os::unix::fs::symlink(&target, &link).expect("symlink");
        let swept = sweep(
            parent.path(),
            Path::new("/nonexistent"),
            SystemTime::now() + 8 * DAY,
        );
        assert!(swept.removed.is_empty() && swept.errors.is_empty());
        assert!(fs::symlink_metadata(&link).is_ok());
        assert!(target.join(OWNER).is_file() && target.join("payload").is_file());
    }

    #[test]
    fn an_admission_dir_is_never_swept() {
        let parent = tempfile::tempdir().expect("parent");
        let leases = plant(parent.path(), "pq-harness-leases", None, false);
        fs::write(leases.join(admission::LOCK_FILE), "").expect("lock");
        let table = plant(parent.path(), "pq-harness-table", None, false);
        fs::write(table.join(admission::TABLE_FILE), "").expect("table");
        let swept = sweep(
            parent.path(),
            Path::new("/nonexistent"),
            SystemTime::now() + 2 * OWNERLESS_GRACE + 8 * DAY,
        );
        assert!(swept.removed.is_empty() && swept.errors.is_empty());
        assert!(leases.exists() && table.exists());
    }

    #[test]
    fn an_owner_in_another_pid_namespace_ages_out_like_an_ownerless_dir() {
        let own = own_pid_ns().expect("/proc/self/ns/pid");
        let parent = tempfile::tempdir().expect("parent");
        let dead = dead_pid();
        let foreign = plant(parent.path(), "pq-harness-foreign", None, false);
        fs::write(foreign.join(OWNER), format!("{dead} 1 {}\n", own + 1)).expect("owner");
        let legacy = plant(parent.path(), "pq-harness-legacy", None, false);
        fs::write(legacy.join(OWNER), format!("{dead} 1\n")).expect("owner");
        let swept = sweep(parent.path(), Path::new("/nonexistent"), SystemTime::now());
        assert_eq!(swept.removed, std::slice::from_ref(&legacy));
        assert!(foreign.exists() && !legacy.exists());
        let swept = sweep(
            parent.path(),
            Path::new("/nonexistent"),
            SystemTime::now() + 2 * OWNERLESS_GRACE,
        );
        assert_eq!(swept.removed, std::slice::from_ref(&foreign));
    }
}
