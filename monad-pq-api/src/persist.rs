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

use std::collections::BTreeMap;

// What a component asks its persistent store to do. `Persist` overwrites the
// value under the key; `Forget` drops every key strictly below `below`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum PersistCommand<K, V> {
    Persist(K, V),
    Forget { below: K },
}

// The store behind one component: an ordered map, in memory for the sim and
// behind a file for the binary. Applying a command is the "fsync" point.
#[derive(Clone, Debug)]
pub struct PersistStore<K, V> {
    entries: BTreeMap<K, V>,
}

impl<K: Ord + Clone, V: Clone> Default for PersistStore<K, V> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone, V: Clone> PersistStore<K, V> {
    pub fn apply(&mut self, command: PersistCommand<K, V>) {
        match command {
            PersistCommand::Persist(key, value) => {
                self.entries.insert(key, value);
            }
            PersistCommand::Forget { below } => {
                self.entries = self.entries.split_off(&below);
            }
        }
    }

    // the stored entries in key order, for `Component::recover`
    pub fn entries(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries.iter()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
