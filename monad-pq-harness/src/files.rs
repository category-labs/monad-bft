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
    ffi::OsStr,
    fs::{self, OpenOptions},
    io::{self, Write as _},
    path::{Path, PathBuf},
};

use rapidhash::v3::rapidhash_v3;
use tempfile::TempDir;

use crate::scenario::PersistLog;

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

pub(crate) struct RunDir(TempDir);

impl RunDir {
    pub(crate) fn new() -> Self {
        let dir = tempfile::Builder::new()
            .prefix("pq-harness-")
            .tempdir()
            .unwrap_or_else(|error| panic!("the run's store dir: {error}"));
        Self(dir)
    }

    pub(crate) fn path(&self) -> &Path {
        self.0.path()
    }

    pub(crate) fn keep(&mut self) {
        self.0.disable_cleanup(true);
    }

    pub(crate) fn node(&self, node: u64) -> PathBuf {
        node_dir(self.path(), node)
    }
}

pub(crate) fn node_dir(root: &Path, node: u64) -> PathBuf {
    root.join(format!("node-{node}"))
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
}
