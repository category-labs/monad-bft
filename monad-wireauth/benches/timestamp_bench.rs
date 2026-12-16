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
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::{Duration, Instant},
};

use bytes::Bytes;
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion};
use monad_wireauth::{messages::Packet, Config, Error, TestContext, API, DEFAULT_METRICS};
use secp256k1::rand::rng;

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const PENDING: [usize; 5] = [0, 1_000, 5_000, 10_000, 20_000];

fn victim_config() -> Config {
    Config {
        handshake_cookie_unverified_rate_limit: u64::MAX,
        handshake_cookie_verified_rate_limit: u64::MAX,
        max_pending_accepted_sessions: usize::MAX,
        ..Config::default()
    }
}

fn attacker_config() -> Config {
    Config {
        connect_rate_limit: u64::MAX,
        cookie_cache_capacity: 16,
        ..Config::default()
    }
}

fn source_addr(i: usize) -> SocketAddr {
    let i = i as u32 + 1;
    SocketAddr::new(IpAddr::V4(Ipv4Addr::from(0x0a00_0000 | i)), 40_000)
}

struct Flood {
    victim: API<TestContext>,
    attacker: API<TestContext>,
    attacker_ctx: TestContext,
    victim_public: monad_secp::PubKey,
    victim_addr: SocketAddr,
    sent: usize,
}

impl Flood {
    fn new() -> Self {
        let mut rng = rng();
        let victim_keypair = monad_secp::KeyPair::generate(&mut rng);
        let attacker_keypair = monad_secp::KeyPair::generate(&mut rng);
        let victim_public = victim_keypair.pubkey();
        let attacker_ctx = TestContext::new();
        attacker_ctx.advance_time(Duration::from_secs(1_000_000));
        Self {
            victim: API::new(
                DEFAULT_METRICS,
                victim_config(),
                victim_keypair,
                TestContext::new(),
            ),
            attacker: API::new(
                DEFAULT_METRICS,
                attacker_config(),
                attacker_keypair,
                attacker_ctx.clone(),
            ),
            attacker_ctx,
            victim_public,
            victim_addr: "127.0.0.1:51821".parse().unwrap(),
            sent: 0,
        }
    }

    fn next_init(&mut self) -> Bytes {
        self.attacker_ctx.advance_time(Duration::from_millis(1));
        self.attacker
            .connect(self.victim_public, self.victim_addr, 0)
            .expect("attacker connect");
        let (_, packet) = self.attacker.next_packet().expect("init packet");
        self.attacker.disconnect(&self.victim_public);
        packet
    }

    fn dispatch(&mut self, packet: &Bytes, from: SocketAddr) -> Result<(), Error> {
        let mut buf = packet.to_vec();
        let Ok(Packet::Control(control)) = Packet::try_from(&mut buf[..]) else {
            panic!("expected control packet");
        };
        let result = self.victim.dispatch_control(control, from);
        while self.victim.next_packet().is_some() {}
        result
    }

    fn fill(&mut self, pending: usize) -> Bytes {
        let mut last = self.next_init();
        self.dispatch(&last, source_addr(self.sent))
            .expect("accept");
        self.sent += 1;
        while self.sent < pending.max(1) {
            last = self.next_init();
            self.dispatch(&last, source_addr(self.sent))
                .expect("accept");
            self.sent += 1;
        }
        last
    }
}

fn bench_replayed_init(c: &mut Criterion) {
    let mut group = c.benchmark_group("replayed_init_single_key");
    group.sample_size(30);
    group.measurement_time(Duration::from_secs(3));
    for pending in PENDING {
        let mut flood = Flood::new();
        let started = Instant::now();
        let replay = flood.fill(pending);
        eprintln!(
            "filled {} pending responders for one key in {:?}",
            pending.max(1),
            started.elapsed()
        );
        let from = source_addr(usize::MAX >> 40);
        group.bench_with_input(BenchmarkId::from_parameter(pending), &pending, |b, _| {
            b.iter(|| {
                let result = flood.dispatch(&replay, from);
                assert!(matches!(result, Err(Error::TimestampReplay)));
            })
        });
    }
    group.finish();
}

criterion_group!(benches, bench_replayed_init);
criterion_main!(benches);
