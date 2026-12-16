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

// Fuzz runner config:
//
// CORPUS_FILTER=*.leanudp.bin
// TIMEOUT_QUICK=5m
//
// Environments:
//
// AFL_HANG_TMOUT=100
// AFL_EXIT_ON_TIME=300000
// AFL_INPUT_LEN_MAX=8192

// Drives the leanudp reassembly decoder: the fuzz input is split into a sequence of
// (identity, fragment-bytes) records fed to one Decoder, exercising the multi-fragment
// reassembly state machine and pool eviction across a small identity space (to force
// msg_id/identity collisions and pool pressure). A panic is a finding.

use bytes::Bytes;
use monad_leanudp::{Config, FragmentPolicy, IdentityScore};

#[derive(Clone)]
struct Score;
impl IdentityScore for Score {
    type Identity = u32;
    fn score(&self, id: &u32) -> FragmentPolicy {
        if *id < 4 {
            FragmentPolicy::Prioritized
        } else {
            FragmentPolicy::Regular
        }
    }
}

fn take<'a>(data: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if data.len() < n {
        return None;
    }
    let (head, tail) = data.split_at(n);
    *data = tail;
    Some(head)
}

fn main() {
    afl::fuzz!(|data: &[u8]| {
        let config = Config::default();
        let (_enc, mut dec) = config.build::<u32, Score>(Score);
        dec.set_dedicated_identities([0u32, 1, 2, 3]);

        let mut rest = data;
        for _ in 0..128 {
            let Some(id_bytes) = take(&mut rest, 2) else {
                break;
            };
            let identity = (u16::from_le_bytes([id_bytes[0], id_bytes[1]]) % 2048) as u32;
            let Some(len_byte) = take(&mut rest, 1) else {
                break;
            };
            let len = (len_byte[0] as usize).min(200);
            let Some(frag) = take(&mut rest, len) else {
                break;
            };
            let _ = dec.decode(identity, Bytes::copy_from_slice(frag));
        }
    });
}
