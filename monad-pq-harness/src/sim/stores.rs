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

use std::{fs, path::Path};

use alloy_rlp::{Decodable, Encodable};
use monad_pq_node::{
    NodeStores,
    persist::{FileStore, Store},
};

use crate::scenario::PersistLog;

pub(crate) fn open(dir: &Path, torn_tails: &mut Vec<(PersistLog, u64)>) -> NodeStores {
    fs::create_dir_all(dir)
        .unwrap_or_else(|error| panic!("the store dir {}: {error}", dir.display()));
    NodeStores {
        cadence: open_log(dir, PersistLog::Cadence, torn_tails),
        chain_sync: open_log(dir, PersistLog::ChainSync, torn_tails),
        ledger: open_log(dir, PersistLog::Ledger, torn_tails),
    }
}

fn open_log<K, V>(
    dir: &Path,
    log: PersistLog,
    torn_tails: &mut Vec<(PersistLog, u64)>,
) -> Box<dyn Store<K, V>>
where
    K: Ord + Clone + Send + Encodable + Decodable + 'static,
    V: Clone + Send + Encodable + Decodable + 'static,
{
    let path = dir.join(log.file_name());
    let store = FileStore::<K, V>::open(&path).unwrap_or_else(|error| {
        panic!("the persist log {} fails to open: {error}", path.display())
    });
    if store.torn_tail() > 0 {
        torn_tails.push((log, store.torn_tail()));
    }
    Box::new(store)
}
