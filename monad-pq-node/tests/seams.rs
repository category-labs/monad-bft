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
    net::SocketAddr,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use monad_mcp_ledger::LedgerReader;
use monad_pq_api::Timestamp;
use monad_pq_net::{
    transport::{Link, NodeLink},
    wire::WireMessage,
};
use monad_pq_node::{
    NodeStores,
    config::Config,
    harness::{Clock, HarnessOptions, HarnessTransport, Harnessed, run_node_with},
    router::{Effect, NodeRouter, Observation, Routed, Router, Sink},
};

struct CountCommits {
    inner: NodeRouter,
    commits: Arc<AtomicU64>,
}

struct CommitSink<'a, S> {
    inner: &'a mut S,
    commits: &'a AtomicU64,
}

impl<S: Sink<Routed<WireMessage>>> Sink<Routed<WireMessage>> for CommitSink<'_, S> {
    fn send(&mut self, item: Routed<WireMessage>) {
        if let Routed::Observer(Observation::Commit(..)) = item {
            self.commits.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.send(item);
    }
}

impl Router<WireMessage> for CountCommits {
    fn route(
        &mut self,
        now: Timestamp,
        effect: Effect<WireMessage>,
        sink: &mut impl Sink<Routed<WireMessage>>,
    ) {
        let mut sink = CommitSink {
            inner: sink,
            commits: &self.commits,
        };
        self.inner.route(now, effect, &mut sink);
    }
}

fn config_toml(dir: &Path) -> String {
    let genesis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis()
        + 300;
    format!(
        r#"
node_id = 0
proposal_key_pair = 0
cadence_key_pair = 0
genesis_deadline = {genesis}

[[validators]]
node_id = 0
stake = 1
chorus_pubkey = 0
address = "127.0.0.1:1"

[network]
port = 0

[ledger]
dir = "{ledger}"

[pq]
persist_dir = "{persist}"
"#,
        ledger = dir.join("ledger").display(),
        persist = dir.join("persist").display(),
    )
}

fn ledger_slots(dir: &Path) -> Vec<u64> {
    LedgerReader::new(dir.join("ledger")).scan().unwrap()
}

async fn until_ledger_holds(dir: &Path, slots: usize) {
    while ledger_slots(dir).len() < slots {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn run_until_ledger_holds(
    dir: &Path,
    config: Config,
    slots: usize,
    options: HarnessOptions<
        impl FnOnce(NodeRouter) -> CountCommits,
        impl FnOnce(NodeStores) -> NodeStores,
    >,
) -> Option<SocketAddr> {
    let Harnessed {
        writer_crash,
        bound,
        node,
    } = run_node_with(config, options).await.unwrap();
    let mut node = Box::pin(node);
    tokio::select! {
        () = &mut node => panic!("the transport is gone"),
        () = until_ledger_holds(dir, slots) => {}
        () = tokio::time::sleep(Duration::from_secs(30)) => panic!("no blocks in 30 s"),
    }
    writer_crash.crash();
    drop(node);
    writer_crash.join().unwrap();
    bound
}

#[tokio::test]
async fn a_harnessed_node_finalizes_crashes_and_restarts_over_its_dirs() {
    let dir = tempfile::tempdir().unwrap();
    let config = config_toml(dir.path());
    let commits = Arc::new(AtomicU64::new(0));
    let wrapped_stores = Arc::new(AtomicBool::new(false));
    let transport: Arc<Mutex<Option<NodeLink>>> = Arc::default();

    let options = HarnessOptions {
        wrap_router: {
            let commits = commits.clone();
            move |inner| CountCommits { inner, commits }
        },
        transport: HarnessTransport::Link(Box::new({
            let transport = transport.clone();
            move |_| {
                let (handle, link) = Link::pair();
                *transport.lock().unwrap() = Some(link);
                handle
            }
        })),
        wrap_stores: {
            let wrapped_stores = wrapped_stores.clone();
            move |stores| {
                wrapped_stores.store(true, Ordering::Relaxed);
                stores
            }
        },
        clock: Clock::start(),
    };
    let bound =
        run_until_ledger_holds(dir.path(), Config::from_toml(&config).unwrap(), 3, options).await;
    assert_eq!(bound, None);
    assert!(transport.lock().unwrap().is_some());
    assert!(wrapped_stores.load(Ordering::Relaxed));
    assert!(commits.load(Ordering::Relaxed) > 0);
    let before = ledger_slots(dir.path());

    let options = HarnessOptions {
        wrap_router: {
            let commits = commits.clone();
            move |inner| CountCommits { inner, commits }
        },
        transport: HarnessTransport::Udp("127.0.0.1:0".parse().unwrap()),
        wrap_stores: |stores| stores,
        clock: Clock::start(),
    };
    let bound = run_until_ledger_holds(
        dir.path(),
        Config::from_toml(&config).unwrap(),
        before.len() + 3,
        options,
    )
    .await
    .expect("a udp transport binds an address");
    assert!(bound.ip().is_loopback() && bound.port() != 0, "{bound}");
    let after = ledger_slots(dir.path());
    assert_eq!(after[before.len()], before.last().unwrap() + 1);
}
