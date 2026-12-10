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

//! The sync `Node` over the real clock, in one task: a transport event or
//! the node's next due time steps it, and its outputs go to the transport
//! and the ledger dir. The node syncs its stores before it releases an
//! output (`Node::poll`), so no output leaves before its persists.

use std::future::pending;

use monad_mcp_node::ledger::LedgerSink;
use monad_pq_api::{Component, Timestamp, transport::TransportInput};
use monad_pq_net::{transport::TransportHandle, wire::WireMessage};
use tokio::time::{Instant, sleep_until};

use super::{
    clock::Clock,
    ledger_sink::new_block,
    node::{Node, NodeOutput},
    router::Router,
};

pub struct AsyncNode<R> {
    node: Node<R, WireMessage>,
    clock: Clock,
    transport: TransportHandle,
    ledger: Option<LedgerSink>,
    // the highest slot in the ledger dir or sent to it
    ledger_tip: Option<u64>,
}

impl<R: Router<WireMessage>> AsyncNode<R> {
    pub fn new(node: Node<R, WireMessage>, clock: Clock, transport: TransportHandle) -> Self {
        Self {
            node,
            clock,
            transport,
            ledger: None,
            ledger_tip: None,
        }
    }

    // `tip`: the highest slot already in the dir. A restarted Chain Sync
    // re-emits its retained blocks; those at or below the tip are skipped
    // so they cannot fill the sink's queue and drop new ones.
    pub fn with_ledger(mut self, ledger: LedgerSink, tip: Option<u64>) -> Self {
        self.ledger = Some(ledger);
        self.ledger_tip = tip;
        self
    }

    // until the transport is gone
    pub async fn run(mut self) {
        self.node.recovered(self.clock.now());
        self.flush();
        loop {
            let due = self.node.next_due();
            tokio::select! {
                output = self.transport.recv() => {
                    let Some(output) = output else {
                        return;
                    };
                    let now = self.clock.now();
                    self.node.handle_transport(now, output);
                }
                () = wait_for(self.clock, due) => {
                    let now = self.clock.now();
                    self.node.handle_due(now);
                }
            }
            self.flush();
        }
    }

    fn flush(&mut self) {
        while let Some(output) = self.node.poll() {
            let input = match output {
                NodeOutput::Transport(outbound) => TransportInput::ToWire(outbound),
                NodeOutput::Peers(peers) => TransportInput::Peers(peers),
                NodeOutput::Epoch(epoch_handle) => TransportInput::Epoch(epoch_handle),
                NodeOutput::Block(record) => {
                    let slot = record.entry.slot.0;
                    if let Some(ledger) = &mut self.ledger
                        && self.ledger_tip.is_none_or(|tip| slot > tip)
                    {
                        // queued, not yet on disk: a writer error after this
                        // leaves a gap a re-emission will not fill
                        let dropped = ledger.dropped();
                        ledger.write(new_block(&record));
                        if ledger.dropped() == dropped {
                            self.ledger_tip = Some(slot);
                        }
                    }
                    continue;
                }
                NodeOutput::Observed(_) => continue,
            };
            if !self.transport.send(input) {
                tracing::warn!("transport gone");
            }
        }
    }
}

async fn wait_for(clock: Clock, due: Option<Timestamp>) {
    match due {
        Some(due) => sleep_until(Instant::from_std(clock.instant_of(due))).await,
        None => pending().await,
    }
}
