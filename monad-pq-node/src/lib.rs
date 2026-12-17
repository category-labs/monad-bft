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

//! The Quantum Cadence validator: Quantum Chorus slots in the unchanged
//! cadence runtime, the pq DA, and monad-mcp-node's network (with its
//! repeater), proposing (with its mempool) and ledger sink. The udp
//! transport is monad-mcp-node's plus a source-address check.

mod async_node;
pub mod cap_guard;
mod clock;
pub mod component;
pub mod config;
pub mod evidence;
pub mod finalization;
pub mod forward;
#[cfg(feature = "harness_seams")]
pub mod harness;
pub mod ledger;
mod node;
pub mod router;
pub mod transport;
pub mod wire;

use std::{
    fs::{self, File},
    future::Future,
    io::{self, Write as _},
    path::Path,
    pin::Pin,
};

pub use monad_mcp_cadence::stub as cadence;
pub use monad_mcp_common::stub as common;
use monad_mcp_common::{Timestamp, TimestampDelta};
use monad_mcp_node::{EpochHandle, RunError, ledger::LedgerSink, transport::TransportHandle};
pub use monad_pq_da::stub as da;
use tokio::task::JoinSet;
use tracing::Instrument as _;

use self::{
    async_node::PqAsyncNode,
    clock::Clock,
    config::PqNodeConfig,
    evidence::EvidenceSink,
    ledger::PqRecorder,
    router::{PqNodeRouter, PqRouter},
    transport::{NodeLink, UdpTransport},
};
pub use self::{
    finalization::PqFinalizedSlot,
    node::{PqNetwork, PqNode, PqNodeOutput},
};

// in the ledger dir; deploy/netctl.sh removes it with the ledger on a new genesis
const BOOT_MARKER: &str = "pq-booted";

// a pq node over the udp transport, until its loop ends. Every log line
// carries the node's id. Dropping the future stops the node and its
// transport.
pub async fn run_node(config: PqNodeConfig) -> Result<(), RunError> {
    let span = tracing::info_span!("node", id = u64::from(config.base.node_id));
    run(config, |router| router, None).instrument(span).await
}

pub(crate) type StartTransport =
    Box<dyn FnOnce(NodeLink, EpochHandle) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

async fn run<R: PqRouter>(
    config: PqNodeConfig,
    wrap_router: impl FnOnce(PqNodeRouter) -> R,
    start_transport: Option<StartTransport>,
) -> Result<(), RunError> {
    let mut node = PqNode::new(&config)?;
    let epoch_handle = node.epoch_handle().clone();
    let sink = LedgerSink::spawn(&config.base.ledger.dir)?;
    let retention_slots = config.quantum.evidence_retention_slots;
    let evidence = config
        .evidence_dir()
        .map(|dir| EvidenceSink::spawn(dir, config.base.node_id, retention_slots))
        .transpose()?;

    let clock = Clock::start();
    let restarted = mark_booted(&config.base.ledger.dir, config.base.genesis_deadline)?;
    // without persistent memory, abstain from slots we may have acted in pre-crash;
    // safety over liveness: more than f guarded nodes on one open slot can halt it
    if restarted {
        // assumes natural deadlines equal agreed ones (deadline_agreement.rs TODO),
        // a shared propose_before_deadline, honest peer CapAdvance, no clock step back > 2δ
        let until = clock.now() + boot_guard_span(&config)?;
        tracing::info!(until = until.as_nanos(), "restart: boot guard until");
        node.set_boot_guard(until);
    } else {
        tracing::info!("first boot: no guard");
    }

    let mut node = PqAsyncNode::spawn(node.map_router(wrap_router), clock);
    let (handle, transport) = TransportHandle::pair();
    node.set_transport(handle);
    let mut recorder = PqRecorder::new(epoch_handle.clone(), sink, config.quantum.ledger_proof);
    node.on_finalization(move |finalized| recorder.record(finalized));
    if let Some(mut evidence) = evidence {
        node.on_evidence(move |slot, found| evidence.record(slot, found));
    }

    let mut tasks = JoinSet::new();
    let base = &config.base;
    match start_transport {
        Some(start) => {
            tasks.spawn(start(transport, epoch_handle).in_current_span());
        }
        None => {
            let udp =
                UdpTransport::bind(base.node_id, base.network.port, base.peers(), epoch_handle)
                    .await?;
            tasks.spawn(udp.run(transport).in_current_span());
        }
    }

    node.run().await;
    Ok(())
}

fn boot_guard_span(config: &PqNodeConfig) -> Result<TimestampDelta, RunError> {
    Ok(config.cap_lookahead()?)
}

// whether this node booted before on this ledger dir and genesis, marking it
// booted durably either way; the marker is how a restart is told from a first boot
fn mark_booted(ledger_dir: &Path, genesis: Timestamp) -> io::Result<bool> {
    fs::create_dir_all(ledger_dir)?;
    let marker = ledger_dir.join(BOOT_MARKER);
    let genesis = genesis.as_nanos().to_string();
    let restarted = match fs::read_to_string(&marker) {
        Ok(booted) => booted == genesis,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(error),
    };
    if restarted {
        // never truncate a valid marker: a crash mid-rewrite would unguard the next boot
        File::open(&marker)?.sync_all()?;
    } else {
        let staged = ledger_dir.join(format!("{BOOT_MARKER}.tmp"));
        let mut file = File::create(&staged)?;
        file.write_all(genesis.as_bytes())?;
        file.sync_all()?;
        fs::rename(&staged, &marker)?;
    }
    File::open(ledger_dir)?.sync_all()?;
    Ok(restarted)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn a_restart_is_a_boot_on_the_same_genesis() {
        let dir = TempDir::new().unwrap();
        let ledger = dir.path().join("ledger");
        let (genesis, other) = (Timestamp::from_millis(1_000), Timestamp::from_millis(2_000));
        assert!(!mark_booted(&ledger, genesis).unwrap());
        assert!(mark_booted(&ledger, genesis).unwrap());
        assert!(!mark_booted(&ledger, other).unwrap());
        assert!(mark_booted(&ledger, other).unwrap());
    }
}
