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

use std::net::SocketAddr;

pub use monad_mcp_node::ledger::WriterCrash;
use monad_pq_api::EpochHandle;
use monad_pq_net::{transport::TransportHandle, wire::WireMessage};
use tracing::Instrument as _;

pub use crate::clock::Clock;
use crate::{
    NodeStores, RunError, bind_udp, boot_node,
    config::Config,
    router::{NodeRouter, Router},
};

pub enum HarnessTransport {
    Udp(SocketAddr),
    Link(Box<dyn FnOnce(EpochHandle) -> TransportHandle + Send>),
}

pub struct Harnessed<F> {
    pub writer_crash: WriterCrash,
    pub bound: Option<SocketAddr>,
    pub node: F,
}

pub struct HarnessOptions<R, S> {
    pub wrap_router: R,
    pub transport: HarnessTransport,
    pub wrap_stores: S,
    pub clock: Clock,
}

// To crash: `crash()` the writer, drop the node future, then `join()` it.
pub async fn run_node_with<Q, R, S>(
    config: Config,
    options: HarnessOptions<R, S>,
) -> Result<Harnessed<impl Future<Output = ()>>, RunError>
where
    Q: Router<WireMessage>,
    R: FnOnce(NodeRouter) -> Q,
    S: FnOnce(NodeStores) -> NodeStores,
{
    let span = tracing::info_span!("node", id = u64::from(config.node.node_id));
    let HarnessOptions {
        wrap_router,
        transport,
        wrap_stores,
        clock,
    } = options;
    let mut bound = None;
    let mut booted = boot_node(
        &config,
        wrap_router,
        wrap_stores,
        |epoch_handle| connect(&config, transport, epoch_handle, &mut bound),
        move || clock,
    )
    .instrument(span.clone())
    .await?;
    let writer_crash = booted
        .ledger
        .take_writer_crash()
        .expect("a new sink holds its writer");
    Ok(Harnessed {
        writer_crash,
        bound,
        node: booted.run().instrument(span),
    })
}

async fn connect(
    config: &Config,
    transport: HarnessTransport,
    epoch_handle: EpochHandle,
    bound: &mut Option<SocketAddr>,
) -> Result<TransportHandle, RunError> {
    match transport {
        HarnessTransport::Udp(address) => {
            let (transport, address) = bind_udp(config, address, epoch_handle).await?;
            *bound = Some(address);
            Ok(transport)
        }
        HarnessTransport::Link(link) => Ok(link(epoch_handle)),
    }
}
