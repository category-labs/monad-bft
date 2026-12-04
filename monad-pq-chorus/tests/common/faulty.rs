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

//! A Byzantine `SlotConsensus`: a correct `QuantumChorus` whose outputs a
//! rewrite turns into arbitrary sends.

use std::{collections::VecDeque, convert::Infallible, sync::Arc};

use monad_mcp_cadence::stub::{
    SlotConsensus, SlotOutput,
    types::{EpochHandle, SlotOutOfBound},
};
use monad_mcp_common::{Slot, stub::NodeId};
use monad_pq_chorus::{
    PqHalt, PqLocalOut, PqSlotConfig, PqSlotContext, PqSlotMessage, PqTimer, QuantumChorus,
    da::ChorusDAEvent,
};

pub type Rewrite = Arc<
    dyn Fn(NodeId, Slot, SlotOutput<QuantumChorus>) -> Vec<SlotOutput<QuantumChorus>> + Send + Sync,
>;

#[derive(Clone)]
pub struct FaultyConfig {
    pub inner: PqSlotConfig,
    pub rewrite: Rewrite,
}

pub struct FaultyContext {
    inner: PqSlotContext,
    rewrite: Rewrite,
}

pub struct Faulty {
    inner: QuantumChorus,
    me: NodeId,
    slot: Slot,
    rewrite: Rewrite,
    out: VecDeque<SlotOutput<Faulty>>,
}

fn convert(output: SlotOutput<QuantumChorus>) -> SlotOutput<Faulty> {
    match output {
        SlotOutput::ScheduleTimer(delta, timer) => SlotOutput::ScheduleTimer(delta, timer),
        SlotOutput::Send(outbound) => SlotOutput::Send(outbound),
        SlotOutput::Local(out) => SlotOutput::Local(out),
        SlotOutput::CommitOptimistic(never) => match never {},
        SlotOutput::Finalize(halt) => SlotOutput::Finalize(halt),
        SlotOutput::Fault { reason } => SlotOutput::Fault { reason },
    }
}

impl SlotConsensus for Faulty {
    type Config = FaultyConfig;
    type Context = FaultyContext;
    type Message = PqSlotMessage;
    type Timer = PqTimer;
    type OptimisticCommitData = Infallible;
    type FinalizationData = PqHalt;
    type LocalIn = ChorusDAEvent;
    type LocalOut = PqLocalOut;

    fn context_at(
        config: &FaultyConfig,
        slot: Slot,
        epoch_handle: &EpochHandle,
    ) -> Result<FaultyContext, SlotOutOfBound> {
        Ok(FaultyContext {
            inner: QuantumChorus::context_at(&config.inner, slot, epoch_handle)?,
            rewrite: config.rewrite.clone(),
        })
    }

    fn new(context: FaultyContext) -> Self {
        let FaultyContext { inner, rewrite } = context;
        let (me, slot) = (inner.context.node_id, inner.slot);
        Self {
            inner: QuantumChorus::new(inner),
            me,
            slot,
            rewrite,
            out: VecDeque::new(),
        }
    }

    fn handle_deadline(&mut self) {
        self.inner.handle_deadline();
    }

    fn handle_message(&mut self, sender: NodeId, message: PqSlotMessage) {
        self.inner.handle_message(sender, message);
    }

    fn handle_timer(&mut self, timer: PqTimer) {
        self.inner.handle_timer(timer);
    }

    fn handle_input(&mut self, event: ChorusDAEvent) {
        self.inner.handle_input(event);
    }

    fn poll(&mut self) -> Option<SlotOutput<Self>> {
        while let Some(output) = self.inner.poll() {
            let rewritten = (self.rewrite)(self.me, self.slot, output);
            self.out.extend(rewritten.into_iter().map(convert));
        }
        self.out.pop_front()
    }
}
