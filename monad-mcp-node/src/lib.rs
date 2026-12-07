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

#![cfg(feature = "enable_stub")]

mod async_node;
mod clock;
pub mod component;
pub mod config;
mod finalization;
pub mod ledger;
mod logging;
pub mod network;
mod node;
mod router;
pub mod transport;

use std::error::Error;

pub use monad_mcp_cadence::stub as cadence;
pub use monad_mcp_common::stub as common;
pub use monad_mcp_da::stub as da;
pub use monad_mcp_epoch::stub as epoch;
pub use monad_mcp_proposing::stub as proposing;
use tokio::task::JoinSet;
use tracing::Instrument as _;

use self::{
    async_node::AsyncNode,
    clock::Clock,
    config::NodeConfig,
    ledger::{LedgerSink, Recorder},
    transport::{TransportHandle, udp::UdpTransport},
};
pub use self::{
    component::Component,
    config::NodeProposerSchedule,
    epoch::{EpochHandle, EpochManager, election},
    finalization::FinalizedSlot,
    logging::init_logging,
    node::{Node, NodeOutput},
    router::{Effect, NodeRouter, Routed, Router, Sink},
};

pub type RunError = Box<dyn Error + Send + Sync>;

// a node over the UDP stub, until its loop ends. Every log line
// carries the node's id. Dropping the future stops the node and its
// transport.
pub async fn run_node(config: NodeConfig) -> Result<(), RunError> {
    let span = tracing::info_span!("node", id = u64::from(config.node_id));
    run(config).instrument(span).await
}

async fn run(config: NodeConfig) -> Result<(), RunError> {
    let clock = Clock::start();
    let node = Node::starting_at(&config, clock.now())?;
    let epoch_handle = node.epoch_handle().clone();
    let sink = LedgerSink::spawn(&config.ledger.dir)?;

    let mut node = AsyncNode::spawn(node, clock);
    let (handle, transport) = TransportHandle::pair();
    node.set_transport(handle);
    let mut recorder = Recorder::new(epoch_handle.clone(), sink);
    node.on_finalization(move |finalized| recorder.record(finalized));

    let mut tasks = JoinSet::new();
    let (port, peers) = (config.network.port, config.peers());
    let udp = UdpTransport::bind(config.node_id, port, peers, epoch_handle).await?;
    tasks.spawn(udp.run(transport).in_current_span());

    node.run().await;
    Ok(())
}
