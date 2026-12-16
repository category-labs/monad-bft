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
// CORPUS_FILTER=*.wireauth.bin
// TIMEOUT_QUICK=5m
//
// Environments:
//
// AFL_HANG_TMOUT=100
// AFL_EXIT_ON_TIME=300000
// AFL_INPUT_LEN_MAX=4096

// Drives the wireauth inbound path end to end: the fuzz input is split into a
// sequence of (source-address, packet-bytes) records fed to one API instance, so
// malformed-byte parsing *and* the multi-packet session state machine are exercised,
// not just the parser. A panic (unwrap/index/overflow) is a finding; a returned Err
// (bad MAC, unknown session, rate limited) is normal.

use std::{
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use monad_wireauth::{messages::Packet, Config, TestContext, API, DEFAULT_METRICS};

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
        let ctx = TestContext::new();
        let mut seed = secp256k1::rand::rng();
        let key = monad_secp::KeyPair::generate(&mut seed);
        let mut api = API::new(DEFAULT_METRICS, Config::default(), key, ctx.clone());

        let mut rest = data;
        // Each record: 2 bytes address bucket, 1 byte length, then that many packet bytes.
        for _ in 0..64 {
            let Some(addr_bytes) = take(&mut rest, 2) else {
                break;
            };
            let ip_bucket = u16::from_le_bytes([addr_bytes[0], addr_bytes[1]]);
            let addr = SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(
                    10,
                    0,
                    (ip_bucket >> 8) as u8,
                    ip_bucket as u8,
                )),
                1 + (ip_bucket & 0x3ff),
            );
            let Some(len_byte) = take(&mut rest, 1) else {
                break;
            };
            let len = (len_byte[0] as usize).min(300);
            let Some(pkt) = take(&mut rest, len) else {
                break;
            };
            let mut buf = pkt.to_vec();
            if let Ok(Packet::Control(control)) = Packet::try_from(buf.as_mut_slice()) {
                let _ = api.dispatch_control(control, addr);
            }
            // Occasionally advance time + run GC/drain so timer paths get covered.
            if len & 1 == 1 {
                ctx.advance_time(Duration::from_millis(50));
                api.tick();
                while api.next_packet().is_some() {}
            }
        }
    });
}
