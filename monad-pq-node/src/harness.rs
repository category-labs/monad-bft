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

//! Seams for test harnesses: the node's boot path with its router wrapped,
//! over the udp transport or a caller's.

use monad_mcp_node::RunError;
use tracing::Instrument as _;

use crate::{
    config::PqNodeConfig,
    router::{PqNodeRouter, PqRouter},
};

pub type NodeLink = crate::transport::NodeLink;

// drives the node's transport link in place of the udp transport
pub type StartTransport = crate::StartTransport;

pub async fn run_node_with<R: PqRouter>(
    config: PqNodeConfig,
    wrap_router: impl FnOnce(PqNodeRouter) -> R,
) -> Result<(), RunError> {
    let span = tracing::info_span!("node", id = u64::from(config.base.node_id));
    crate::run(config, wrap_router, None).instrument(span).await
}

pub async fn run_node_over<R: PqRouter>(
    config: PqNodeConfig,
    wrap_router: impl FnOnce(PqNodeRouter) -> R,
    transport: StartTransport,
) -> Result<(), RunError> {
    let span = tracing::info_span!("node", id = u64::from(config.base.node_id));
    crate::run(config, wrap_router, Some(transport))
        .instrument(span)
        .await
}
