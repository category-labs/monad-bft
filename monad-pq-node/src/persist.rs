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

//! Where a component's persist commands go: memory (sim, tests) or an
//! append-only file per component (the binary). The node applies a call's
//! commands right after the call and syncs every store before it releases
//! any output (`Node::poll`): one fsync per store per node step.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write as _},
    marker::PhantomData,
    path::{Path, PathBuf},
};

use alloy_rlp::{Decodable, Encodable, Header};
use monad_pq_api::{PersistCommand, persist::PersistStore};
use rapidhash::v3::rapidhash_v3;

pub trait Store<K, V>: Send {
    // a validator that cannot persist must stop, so a failure panics rather
    // than let the outputs out
    fn apply(&mut self, commands: Vec<PersistCommand<K, V>>);

    // durable once it returns: everything applied so far
    fn sync(&mut self) {}

    // every stored entry, in key order
    fn entries(&self) -> Vec<(K, V)>;
}

impl<K, V> Store<K, V> for PersistStore<K, V>
where
    K: Ord + Clone + Send,
    V: Clone + Send,
{
    fn apply(&mut self, commands: Vec<PersistCommand<K, V>>) {
        for command in commands {
            PersistStore::apply(self, command);
        }
    }

    fn entries(&self) -> Vec<(K, V)> {
        PersistStore::entries(self)
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect()
    }
}

impl<K, V> Store<K, V> for Box<dyn Store<K, V>> {
    fn apply(&mut self, commands: Vec<PersistCommand<K, V>>) {
        (**self).apply(commands);
    }

    fn sync(&mut self) {
        (**self).sync();
    }

    fn entries(&self) -> Vec<(K, V)> {
        (**self).entries()
    }
}

// rewrite the log once it is this many times its compacted size (and at
// least COMPACT_MIN_BYTES), so it stays proportional to the live entries
const COMPACT_FACTOR: u64 = 4;
const COMPACT_MIN_BYTES: u64 = 1 << 20;

// deviation(F-persist-log)
// An append-only log of checksummed RLP commands. Opening it replays the
// log and rewrites it compacted; only a torn tail (damage after the last
// sync marker: never synced, so never released) is dropped, any other
// damage fails open.
pub struct FileStore<K, V> {
    path: PathBuf,
    file: File,
    store: PersistStore<K, V>,
    // bytes in the file, and after the last compaction
    len: u64,
    compacted_len: u64,
    compact_min: u64,
    // this log's marker nonce, new at every compaction
    nonce: Nonce,
    dirty: bool,
    #[cfg(feature = "harness_seams")]
    torn_tail: u64,
    _codec: PhantomData<fn() -> (K, V)>,
}

impl<K, V> FileStore<K, V>
where
    K: Ord + Clone + Send + Encodable + Decodable,
    V: Clone + Send + Encodable + Decodable,
{
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let bytes = match fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        let corrupt = |at: usize, what: &str| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "persist log {} is corrupt at byte {at}: {what}",
                    path.display()
                ),
            )
        };
        let mut store = PersistStore::default();
        let mut at = 0;
        #[cfg(feature = "harness_seams")]
        let mut torn_tail = 0;
        // a compacted log, synced and renamed in whole, opens with its marker
        let mut nonce = [0; NONCE];
        if !bytes.is_empty() {
            let (payload, len) = read_record(&bytes).map_err(|what| corrupt(0, what))?;
            nonce = payload
                .get(..NONCE)
                .and_then(|head| head.try_into().ok())
                .filter(|nonce| is_sync_marker(payload, nonce, 0))
                .ok_or_else(|| corrupt(0, "no opening sync marker"))?;
            at = len;
        }
        while at < bytes.len() {
            match read_record(&bytes[at..]) {
                Ok((payload, len)) if is_sync_marker(payload, &nonce, at) => at += len,
                Ok((payload, len)) => {
                    // a checksummed record that does not decode is no torn write
                    let command = decode_command::<K, V>(payload)
                        .map_err(|error| corrupt(at, &error.to_string()))?;
                    store.apply(command);
                    at += len;
                }
                Err(what) if has_sync_marker(&bytes, at + 1, &nonce) => {
                    return Err(corrupt(at, what));
                }
                Err(what) => {
                    let dropped = bytes.len() - at;
                    tracing::warn!(path = %path.display(), at, dropped, what, "persist log torn tail dropped");
                    #[cfg(feature = "harness_seams")]
                    {
                        torn_tail = dropped as u64;
                    }
                    break;
                }
            }
        }

        let mut file_store = Self {
            // replaced by compact()
            file: OpenOptions::new().create(true).append(true).open(&path)?,
            path,
            store,
            len: 0,
            compacted_len: 0,
            compact_min: COMPACT_MIN_BYTES,
            nonce,
            dirty: false,
            #[cfg(feature = "harness_seams")]
            torn_tail,
            _codec: PhantomData,
        };
        file_store.compact()?;
        Ok(file_store)
    }

    #[cfg(feature = "harness_seams")]
    pub fn torn_tail(&self) -> u64 {
        self.torn_tail
    }

    // the live entries alone, swapped in atomically, then appended to
    fn compact(&mut self) -> io::Result<()> {
        let compacted = self.path.with_extension("compact");
        let nonce = new_nonce()?;
        let mut out = sync_marker(&nonce, 0);
        for (key, value) in self.store.entries() {
            write_record(
                &PersistCommand::Persist(key.clone(), value.clone()),
                &mut out,
            );
        }
        let end = out.len() as u64;
        out.extend_from_slice(&sync_marker(&nonce, end));
        {
            let mut file = File::create(&compacted)?;
            file.write_all(&out)?;
            file.sync_all()?;
        }
        fs::rename(&compacted, &self.path)?;
        if let Some(dir) = self.path.parent() {
            File::open(dir)?.sync_all()?;
        }
        self.file = OpenOptions::new().append(true).open(&self.path)?;
        self.nonce = nonce;
        self.len = out.len() as u64;
        self.compacted_len = self.len;
        Ok(())
    }
}

impl<K, V> Store<K, V> for FileStore<K, V>
where
    K: Ord + Clone + Send + Encodable + Decodable,
    V: Clone + Send + Encodable + Decodable,
{
    fn apply(&mut self, commands: Vec<PersistCommand<K, V>>) {
        if commands.is_empty() {
            return;
        }
        let mut out = Vec::new();
        for command in &commands {
            write_record(command, &mut out);
        }
        if let Err(error) = self.file.write_all(&out) {
            panic!("persist log {} failed: {error}", self.path.display());
        }
        self.len += out.len() as u64;
        self.dirty = true;
        Store::apply(&mut self.store, commands);
    }

    fn sync(&mut self) {
        if !self.dirty {
            return;
        }
        let marker = sync_marker(&self.nonce, self.len);
        let synced = self
            .file
            .sync_data()
            .and_then(|()| self.file.write_all(&marker));
        if let Err(error) = synced {
            panic!("persist log {} failed: {error}", self.path.display());
        }
        // the marker itself becomes durable with the next sync
        self.len += marker.len() as u64;
        self.dirty = false;
        if self.len > self.compact_min.max(COMPACT_FACTOR * self.compacted_len)
            && let Err(error) = self.compact()
        {
            panic!(
                "persist log {} compaction failed: {error}",
                self.path.display()
            );
        }
    }

    fn entries(&self) -> Vec<(K, V)> {
        Store::entries(&self.store)
    }
}

// a record: [len u32][rapidhash(len) u32][rapidhash(payload) u64][payload],
// little endian. A sync marker's payload is the log's nonce and the
// marker's own offset; one opens every compacted log and one follows every
// sync. Damage before a marker hit synced data (corrupt), damage after the
// last one is a power-loss tail (torn). The random nonce keeps payload bytes
// (txs land verbatim in Chain Sync's log) from forging a marker.
const RECORD_HEADER: usize = 16;
const NONCE: usize = 16;

type Nonce = [u8; NONCE];

fn new_nonce() -> io::Result<Nonce> {
    let mut nonce = [0; NONCE];
    getrandom::getrandom(&mut nonce).map_err(io::Error::other)?;
    Ok(nonce)
}

fn sync_marker(nonce: &Nonce, offset: u64) -> Vec<u8> {
    let mut payload = nonce.to_vec();
    payload.extend_from_slice(&offset.to_le_bytes());
    let mut out = Vec::with_capacity(RECORD_HEADER + payload.len());
    frame(&payload, &mut out);
    out
}

// is this record, read at `offset`, a sync marker of the log
fn is_sync_marker(payload: &[u8], nonce: &Nonce, offset: usize) -> bool {
    payload.len() == NONCE + 8
        && payload[..NONCE] == nonce[..]
        && payload[NONCE..] == (offset as u64).to_le_bytes()
}

// a valid marker anywhere at or after `from`
fn has_sync_marker(bytes: &[u8], from: usize, nonce: &Nonce) -> bool {
    (from..bytes.len().saturating_sub(NONCE - 1))
        .filter(|at| bytes[*at..].starts_with(nonce))
        .filter_map(|at| at.checked_sub(RECORD_HEADER))
        .filter(|start| *start >= from)
        .any(|start| bytes[start..].starts_with(&sync_marker(nonce, start as u64)))
}

fn len_check(len: [u8; 4]) -> [u8; 4] {
    (rapidhash_v3(&len) as u32).to_le_bytes()
}

fn frame(payload: &[u8], out: &mut Vec<u8>) {
    let len = u32::try_from(payload.len())
        .expect("a persist record under 4 GiB")
        .to_le_bytes();
    out.extend_from_slice(&len);
    out.extend_from_slice(&len_check(len));
    out.extend_from_slice(&rapidhash_v3(payload).to_le_bytes());
    out.extend_from_slice(payload);
}

fn write_record<K: Encodable, V: Encodable>(command: &PersistCommand<K, V>, out: &mut Vec<u8>) {
    let mut payload = Vec::new();
    encode_command(command, &mut payload);
    frame(&payload, out);
}

// the payload and length of the record at the start of `buf`, or what is
// wrong with it
fn read_record(buf: &[u8]) -> Result<(&[u8], usize), &'static str> {
    let header = buf.get(..RECORD_HEADER).ok_or("partial record header")?;
    let len: [u8; 4] = header[0..4].try_into().expect("4 bytes");
    if header[4..8] != len_check(len) {
        return Err("record header checksum");
    }
    let payload_len = u32::from_le_bytes(len) as usize;
    let payload = buf[RECORD_HEADER..]
        .get(..payload_len)
        .ok_or("record past the end of the log")?;
    if header[8..16] != rapidhash_v3(payload).to_le_bytes() {
        return Err("record payload checksum");
    }
    Ok((payload, RECORD_HEADER + payload_len))
}

const PERSIST: u8 = 0;
const FORGET: u8 = 1;

// [0, key, value] or [1, below]
fn encode_command<K: Encodable, V: Encodable>(command: &PersistCommand<K, V>, out: &mut Vec<u8>) {
    let mut payload = Vec::new();
    match command {
        PersistCommand::Persist(key, value) => {
            PERSIST.encode(&mut payload);
            key.encode(&mut payload);
            value.encode(&mut payload);
        }
        PersistCommand::Forget { below } => {
            FORGET.encode(&mut payload);
            below.encode(&mut payload);
        }
    }
    let header = Header {
        list: true,
        payload_length: payload.len(),
    };
    header.encode(out);
    out.extend_from_slice(&payload);
}

fn decode_command<K: Decodable, V: Decodable>(
    mut buf: &[u8],
) -> alloy_rlp::Result<PersistCommand<K, V>> {
    let header = Header::decode(&mut buf)?;
    if !header.list {
        return Err(alloy_rlp::Error::UnexpectedString);
    }
    if buf.len() != header.payload_length {
        return Err(alloy_rlp::Error::UnexpectedLength);
    }
    let command = match u8::decode(&mut buf)? {
        PERSIST => PersistCommand::Persist(K::decode(&mut buf)?, V::decode(&mut buf)?),
        FORGET => PersistCommand::Forget {
            below: K::decode(&mut buf)?,
        },
        _ => return Err(alloy_rlp::Error::Custom("unknown persist command")),
    };
    if !buf.is_empty() {
        return Err(alloy_rlp::Error::UnexpectedLength);
    }
    Ok(command)
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use monad_pq_api::{Entry, Lanes, Metablock, Slot};
    use monad_pq_cadence::persist::{ConductorPersist, PersistKey, PersistValue, SlotPersist};

    use super::*;

    type CadenceLog = FileStore<PersistKey, PersistValue>;

    fn record(halted: bool) -> PersistValue {
        let metablock: Metablock = Lanes::from_vec(vec![Entry::Excluded; 2]).unwrap();
        PersistValue::Slot(SlotPersist {
            vote: Some(metablock),
            halted,
            ..SlotPersist::default()
        })
    }

    fn persist(slot: u64, halted: bool) -> PersistCommand<PersistKey, PersistValue> {
        PersistCommand::Persist(PersistKey::Slot(Slot(slot)), record(halted))
    }

    fn encoded(command: &PersistCommand<PersistKey, PersistValue>) -> Vec<u8> {
        let mut out = Vec::new();
        write_record(command, &mut out);
        out
    }

    fn append(path: &Path, bytes: &[u8]) {
        let mut file = OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(bytes).unwrap();
    }

    // on Cadence's own key and value types
    #[test]
    fn a_reopened_log_replays_persists_and_forgets() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cadence.log");
        {
            let mut log = CadenceLog::open(&path).unwrap();
            log.apply(vec![persist(1, false), persist(2, false)]);
            let cap = PersistValue::Conductor(ConductorPersist {
                agreed_cap: Slot(2),
            });
            log.apply(vec![
                persist(2, true),
                PersistCommand::Persist(PersistKey::Conductor, cap),
                PersistCommand::Forget {
                    below: PersistKey::Slot(Slot(2)),
                },
            ]);
            log.sync();
        }
        let log = CadenceLog::open(&path).unwrap();
        let keys: Vec<PersistKey> = log.entries().into_iter().map(|(key, _)| key).collect();
        assert_eq!(keys, [PersistKey::Slot(Slot(2)), PersistKey::Conductor]);
        assert_eq!(log.entries()[0].1, record(true));
    }

    #[test]
    fn a_torn_tail_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cadence.log");
        let torn = encoded(&persist(5, true));
        let mut garbled = torn.clone();
        *garbled.last_mut().unwrap() ^= 0x40;
        let hole_then_data = [vec![0; 40], torn.clone()].concat();
        // a partial payload, a partial header, an extent the fs never wrote,
        // a complete header over an unsynced payload, a zero hole before data
        let tails = [
            &torn[..torn.len() - 3],
            &torn[..7],
            &[0; 40][..],
            &garbled[..],
            &hole_then_data[..],
        ];
        for tail in tails {
            {
                let mut log = CadenceLog::open(&path).unwrap();
                log.apply(vec![persist(1, false)]);
                log.sync();
            }
            append(&path, tail);
            let mut log = CadenceLog::open(&path).unwrap();
            assert_eq!(log.entries().len(), 1);
            // the compacted log takes appends again
            log.apply(vec![persist(6, true)]);
            log.sync();
            drop(log);
            assert_eq!(CadenceLog::open(&path).unwrap().entries().len(), 2);
            fs::remove_file(&path).unwrap();
        }
    }

    #[test]
    fn a_damaged_record_fails_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cadence.log");
        {
            let mut log = CadenceLog::open(&path).unwrap();
            log.apply(vec![persist(1, false)]);
            log.sync();
            log.apply(vec![persist(2, false)]);
            log.sync();
        }
        // [marker, marker, first, marker, second, marker] (an empty compacted
        // log opens and closes with one): synced data, then damaged
        let synced = fs::read(&path).unwrap();
        let marker_len = sync_marker(&[0; NONCE], 0).len();
        let (first, second) = (encoded(&persist(1, false)), encoded(&persist(2, false)));
        let first_at = 2 * marker_len;
        let second_at = first_at + first.len() + marker_len;
        assert_eq!(synced.len(), second_at + second.len() + marker_len);
        // a flipped payload byte, a flipped length, a flipped payload byte of
        // the last data record (a marker follows it), a damaged opening
        // marker, a zeroed synced record
        let damages = [
            first_at + RECORD_HEADER + 2,
            first_at + 1,
            second_at + second.len() - 5,
            RECORD_HEADER + 3,
        ];
        let mut cases: Vec<Vec<u8>> = damages
            .into_iter()
            .map(|at| {
                let mut bytes = synced.clone();
                bytes[at] ^= 0x40;
                bytes
            })
            .collect();
        let mut zeroed = synced;
        zeroed[second_at..second_at + second.len()].fill(0);
        cases.push(zeroed);
        for bytes in cases {
            fs::write(&path, &bytes).unwrap();
            let error = CadenceLog::open(&path).err().expect("fails open");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            // the damaged log is left as it was
            assert_eq!(fs::read(&path).unwrap(), bytes);
        }
    }

    // review round 5: payload bytes (a tx in Chain Sync's log) that look
    // like a marker must not turn a torn tail into a boot-blocking error
    #[test]
    fn a_forged_marker_in_a_payload_does_not_block_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chain_sync.log");
        let mut old_constant = Vec::new();
        frame(&[], &mut old_constant);
        for forgery in 0..3 {
            let before;
            {
                let mut log: FileStore<u64, Bytes> = FileStore::open(&path).unwrap();
                log.apply(vec![PersistCommand::Persist(
                    1,
                    Bytes::from_static(b"synced"),
                )]);
                log.sync();
                before = fs::metadata(&path).unwrap().len() as usize;
                let forged = match forgery {
                    0 => old_constant.clone(),
                    1 => sync_marker(&[0; NONCE], before as u64 + 27),
                    // the log's own nonce, at an offset other than its own
                    _ => sync_marker(&log.nonce, 1),
                };
                let value = [&b"tx payload "[..], &forged, b" tail"].concat();
                log.apply(vec![PersistCommand::Persist(2, Bytes::from(value))]);
            }
            // a power-loss tail: one payload byte of the unsynced record lost
            let mut bytes = fs::read(&path).unwrap();
            bytes[before + RECORD_HEADER + 2] ^= 0xff;
            fs::write(&path, &bytes).unwrap();
            let log: FileStore<u64, Bytes> = FileStore::open(&path).expect("a torn tail");
            assert_eq!(log.entries(), [(1, Bytes::from_static(b"synced"))]);
        }
    }

    #[test]
    fn a_growing_log_is_compacted_and_keeps_its_live_entries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cadence.log");
        let mut log = CadenceLog::open(&path).unwrap();
        log.compact_min = 4096;
        let (mut peak, mut shrinks, mut last) = (0, 0, 0);
        // a sliding window of 4 live slots
        for slot in 1..=1_000 {
            log.apply(vec![
                persist(slot, slot % 2 == 0),
                PersistCommand::Forget {
                    below: PersistKey::Slot(Slot(slot.saturating_sub(3))),
                },
            ]);
            log.sync();
            let len = fs::metadata(&path).unwrap().len();
            assert_eq!(len, log.len);
            shrinks += usize::from(len < last);
            (peak, last) = (peak.max(len), len);
        }
        assert!(shrinks > 10, "compacted {shrinks} times");
        assert!(peak <= 4096 + 256, "peak {peak}");
        let slot = 1_000;
        let live = log.entries();
        drop(log);
        let reopened = CadenceLog::open(&path).unwrap();
        assert_eq!(reopened.entries(), live);
        assert_eq!(live.len(), 4);
        assert_eq!(live[3].0, PersistKey::Slot(Slot(slot)));
    }
}
