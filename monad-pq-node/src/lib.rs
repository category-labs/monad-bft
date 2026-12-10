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

//! The Quantum Cadence validator: the eleven components of the "PQ Node
//! Components & API" page wired through one router (`router`), stepped in
//! place (`Node`, deterministic, for the sim) or over the real clock and
//! UDP (`run`, the binary).

mod async_node;
mod clock;
pub mod config;
pub mod ledger_sink;
mod node;
pub mod persist;
pub mod router;

use std::{error::Error, fs, net::SocketAddr};

use monad_mcp_ledger::LedgerReader;
use monad_mcp_node::ledger::LedgerSink;
use monad_pq_net::transport::{Link, udp::UdpTransport};
use tracing::Instrument as _;

pub use self::{
    async_node::AsyncNode,
    node::{Node, NodeOutput, NodeStores},
};
use self::{clock::Clock, config::Config, persist::FileStore};

pub type RunError = Box<dyn Error + Send + Sync>;

pub async fn run_node(config: Config) -> Result<(), RunError> {
    let span = tracing::info_span!("node", id = u64::from(config.node.node_id));
    run(config).instrument(span).await
}

// Cadence, Chain Sync and Ledger each persist to a log file under persist_dir
fn stores(config: &Config) -> Result<NodeStores, RunError> {
    let Some(dir) = &config.pq.persist_dir else {
        return Ok(NodeStores::in_memory());
    };
    fs::create_dir_all(dir)?;
    Ok(NodeStores {
        cadence: Box::new(FileStore::open(dir.join("cadence.log"))?),
        chain_sync: Box::new(FileStore::open(dir.join("chain_sync.log"))?),
        ledger: Box::new(FileStore::open(dir.join("ledger.log"))?),
    })
}

async fn run(config: Config) -> Result<(), RunError> {
    config.validate()?;
    let node = Node::new(&config, stores(&config)?)?;
    let epoch_handle = node.epoch_handle().clone();
    let ledger = LedgerSink::spawn(&config.node.ledger.dir)?;
    let ledger_tip = LedgerReader::new(&config.node.ledger.dir)
        .scan()?
        .into_iter()
        .max();

    let address = SocketAddr::from(([0, 0, 0, 0], config.node.network.port));
    let udp =
        UdpTransport::bind(config.node.node_id, address, config.peers(), epoch_handle).await?;
    let (handle, link) = Link::pair();
    let _udp = udp.spawn(link);

    AsyncNode::new(node, Clock::start(), handle)
        .with_ledger(ledger, ledger_tip)
        .run()
        .await;
    Ok(())
}
