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

//! Four validators as processes on loopback: the sessions, the fragments
//! and the tx sockets with real datagrams. A transaction sent to the tx
//! socket of each validator shows up in the ledger of every validator.

use std::{
    collections::BTreeSet,
    fs,
    net::{SocketAddr, UdpSocket},
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use monad_mcp_ledger::{LedgerReader, Tx, decode_batch};
use monad_mcp_node::{common::NodeId, network::WireAppMessage, transport::udp::encode_frame};
use tempfile::TempDir;

const NODES: u64 = 4;
const GENESIS_DELAY_MS: u64 = 3_000;
const LEDGER_TIMEOUT: Duration = Duration::from_secs(40);

struct Ports {
    udp: Vec<u16>,
    tx: Vec<u16>,
}

fn free_udp_port() -> u16 {
    let socket = UdpSocket::bind("127.0.0.1:0").expect("binds");
    socket.local_addr().expect("bound").port()
}

fn unix_millis() -> u64 {
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
    since_epoch.expect("after the epoch").as_millis() as u64
}

fn config_text(id: u64, ports: &Ports, genesis: u64, dir: &Path) -> String {
    let mut text = format!(
        "node_id = {id}\nproposal_key_pair = {id}\ncadence_key_pair = {id}\n\
         genesis_deadline = {genesis}\n"
    );
    for v in 0..NODES as usize {
        text += &format!(
            "\n[[validators]]\nnode_id = {v}\nstake = 1\nchorus_pubkey = {v}\n\
             address = \"127.0.0.1:{}\"\ntx_address = \"127.0.0.1:{}\"\n",
            ports.udp[v], ports.tx[v]
        );
    }
    text += &format!(
        "\n[network]\nport = {port}\n\n[cadence]\ndelta = 100\nslot_interval = 200\n\n\
         [proposal]\nnum_lanes = {NODES}\npropose_before_deadline = 300\n\
         withhold_before_deadline = 0\nsource = \"mempool\"\n\n\
         [ledger]\ndir = \"{ledger}\"\n\n[pq]\npersist_dir = \"{persist}\"\n",
        port = ports.udp[id as usize],
        ledger = dir.join("ledger").display(),
        persist = dir.join("persist").display(),
    );
    text
}

struct NodeProcess {
    child: Child,
    dir: TempDir,
}

impl NodeProcess {
    fn spawn(id: u64, ports: &Ports, genesis: u64) -> Self {
        let dir = tempfile::tempdir().expect("a temp dir");
        let config_path = dir.path().join("node.toml");
        fs::write(&config_path, config_text(id, ports, genesis, dir.path())).expect("writes");
        let log = fs::File::create(dir.path().join("node.log")).expect("creates");
        let child = Command::new(env!("CARGO_BIN_EXE_monad-pq-node"))
            .arg(&config_path)
            .env("RUST_LOG", "info")
            .stderr(log.try_clone().expect("clones"))
            .stdout(log)
            .spawn()
            .expect("the node starts");
        Self { child, dir }
    }

    fn ledger(&self) -> LedgerReader {
        LedgerReader::new(self.dir.path().join("ledger"))
    }

    fn log(&self) -> String {
        fs::read_to_string(self.dir.path().join("node.log")).unwrap_or_default()
    }

    // udp gives no answer, so readiness is the node's own log lines
    fn wait_bound(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let log = self.log();
            if log.contains("udp bound") && log.contains("tx socket bound") {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("a status") {
                panic!("node exited with {status}:\n{log}");
            }
            assert!(Instant::now() < deadline, "never bound:\n{log}");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for NodeProcess {
    fn drop(&mut self) {
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

fn tx(nonce: u64) -> Tx {
    Tx {
        sender: [9; 20],
        nonce,
        payload: Bytes::from_static(b"loopback"),
        sent_at_ns: 0,
        rpc_received_at_ns: 0,
        mempool_admitted_at_ns: 0,
    }
}

// the nonces of the transactions in the lanes on disk
fn ledger_nonces(ledger: &LedgerReader) -> BTreeSet<u64> {
    let mut nonces = BTreeSet::new();
    for slot in ledger.scan().unwrap_or_default() {
        let Ok(meta) = ledger.read_meta(slot) else {
            continue;
        };
        for lane in meta.lanes.iter().filter(|lane| lane.is_positive()) {
            let Ok(Some(payload)) = ledger.read_lane_for(&meta, lane.lane) else {
                continue;
            };
            let Ok(txs) = decode_batch(&payload) else {
                continue;
            };
            nonces.extend(txs.iter().map(|tx| tx.nonce));
        }
    }
    nonces
}

#[test]
fn a_tx_sent_to_each_tx_socket_reaches_every_ledger() {
    let ports = Ports {
        udp: (0..NODES).map(|_| free_udp_port()).collect(),
        tx: (0..NODES).map(|_| free_udp_port()).collect(),
    };
    let genesis = unix_millis() + GENESIS_DELAY_MS;
    let mut nodes: Vec<NodeProcess> = (0..NODES)
        .map(|id| NodeProcess::spawn(id, &ports, genesis))
        .collect();
    for node in &mut nodes {
        node.wait_bound();
    }

    // any sender id: the tx socket does not read it
    let client = UdpSocket::bind("127.0.0.1:0").expect("binds");
    let expected: BTreeSet<u64> = (0..NODES).collect();
    for nonce in &expected {
        let frame = encode_frame(NodeId::dummy(77), &WireAppMessage::Tx(tx(*nonce).to_rlp()));
        let to = SocketAddr::from(([127, 0, 0, 1], ports.tx[*nonce as usize]));
        client.send_to(&frame, to).expect("sends");
    }

    let deadline = Instant::now() + LEDGER_TIMEOUT;
    for (id, node) in nodes.iter().enumerate() {
        let ledger = node.ledger();
        loop {
            let found = ledger_nonces(&ledger);
            if expected.is_subset(&found) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "node {id} lacks {:?} after {LEDGER_TIMEOUT:?}:\n{}",
                expected.difference(&found).collect::<Vec<_>>(),
                node.log()
            );
            std::thread::sleep(Duration::from_millis(100));
        }
    }
}
