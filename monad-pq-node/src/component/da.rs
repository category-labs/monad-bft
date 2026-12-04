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

use bytes::Bytes;
use monad_mcp_common::{Proposal, Slot, Timestamp};
use monad_pq_chorus::da::PqDACommand;

use super::Component;
use crate::{
    cadence::{Inbound, SlotLifecycle},
    common::NodeId,
    da::{ChunkPull, DAOutput, DARuntime, ProposalEnvelope, ProposalScheme},
};

// the pq DA runtime as a component; a newtype since both the trait and
// the runtime live in other crates
pub struct PqDA(pub DARuntime);

pub enum PqDAInput {
    Envelope(Inbound<ProposalEnvelope>),
    ChunkRequest(Inbound<ChunkPull>),
    Lifecycle(SlotLifecycle),
    Command(Slot, PqDACommand),
    // our proposal, encoded under the scheme at the time DA handles it
    Propose {
        scheme: ProposalScheme,
        proposal: Proposal<Bytes>,
        send_order: Option<Vec<NodeId>>,
    },
}

impl Component for PqDA {
    type Input = PqDAInput;
    type Output = DAOutput;

    fn handle(&mut self, now: Timestamp, input: PqDAInput) {
        let da = &mut self.0;
        match input {
            PqDAInput::Envelope(Inbound { sender, message }) => {
                if let Err(reason) = da.ingest(&sender, message) {
                    tracing::debug!(?reason, "rejected proposal envelope");
                }
            }
            PqDAInput::ChunkRequest(Inbound { sender, message }) => {
                da.handle_chunk_request(message, &sender, now);
            }
            PqDAInput::Lifecycle(event) => da.handle_slot_lifecycle(event),
            PqDAInput::Command(slot, command) => da.handle_command(command, slot, now),
            PqDAInput::Propose {
                scheme,
                proposal,
                send_order,
            } => da.propose(scheme, proposal, send_order.as_deref(), now),
        }
    }

    fn poll(&mut self) -> Option<DAOutput> {
        self.0.poll()
    }

    fn next_due(&self) -> Option<Timestamp> {
        Some(self.0.next_tick())
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.0.handle_tick(now);
    }
}
