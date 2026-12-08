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

//! A monad-sim process around one node's boxed runtime (correct or
//! Byzantine), after `monad-mcp-cadence-sim`'s crate-private `SimNode`.

use std::{convert::Infallible, sync::Arc};

use monad_mcp_cadence::stub::{Inbound, Outbound, Recipients, Runtime};
use monad_mcp_cadence_sim::SimMessage;
use monad_mcp_common::{
    Timestamp, ValidatorIndex,
    spec::ValidatorData as _,
    stub::{NodeId, ValidatorData},
};
use monad_sim::{CancelToken, ClockDiff, Ctx, Handle, StepLabel, Time};
use monad_sim_swarm::{Net, SimClient};

use super::Wire;

pub type NodeRuntime =
    Box<dyn Runtime<Message = Wire, LocalIn = Infallible, LocalOut = Infallible> + Send>;

type SimNet = Net<NodeId, SimMessage<Wire>>;

fn time_of(at: Timestamp) -> Time {
    Time(i128::try_from(at.as_nanos()).expect("timestamp exceeds simulation time range"))
}

fn to_timestamp(time: Time) -> Timestamp {
    Timestamp::from_nanos(u128::try_from(time.0).expect("simulation time before genesis"))
}

pub struct SimNode {
    runtime: NodeRuntime,
    // resolves the recipients the runtime names by validator index
    validators: Arc<ValidatorData>,
    /// The one live timer step, at the runtime's last polled `next_due`.
    due_alarm: Option<(Time, CancelToken)>,
    me: Option<Handle<Self>>,
    net: Option<Handle<SimNet>>,
    /// The node's clock reads sim time + clock_offset (negative: behind).
    /// The runtime, and the DA script inside it, see only the local clock;
    /// alarms are converted back to sim time.
    clock_offset: ClockDiff,
}

impl SimNode {
    pub fn new(runtime: NodeRuntime, validators: Arc<ValidatorData>) -> Self {
        Self {
            runtime,
            validators,
            due_alarm: None,
            me: None,
            net: None,
            clock_offset: ClockDiff(0),
        }
    }

    /// The node's clock runs `offset` ahead of sim time (behind if
    /// negative), as in the node scenario harnesses.
    pub fn with_clock_offset(mut self, offset: ClockDiff) -> Self {
        self.clock_offset = offset;
        self
    }

    // the node's clock: every time the runtime sees comes from local_now,
    // and its due times go back through sim_time_of; before the epoch it
    // reads the epoch
    fn local_now(&self, ctx: &Ctx) -> Timestamp {
        to_timestamp((ctx.now() + self.clock_offset).max(Time(0)))
    }

    // the sim time at which the node's clock reads `at`
    fn sim_time_of(&self, at: Timestamp) -> Time {
        time_of(at) - self.clock_offset
    }

    pub fn init(&mut self, ctx: &mut Ctx) {
        self.process(ctx);
    }

    fn handle_due(&mut self, ctx: &mut Ctx) {
        self.due_alarm = None;
        let now = self.local_now(ctx);
        self.runtime.handle_due(now);
        self.process(ctx);
    }

    // interpret all pending runtime events into monad-sim steps
    fn process(&mut self, ctx: &mut Ctx) {
        while let Some(event) = self.runtime.poll_msg() {
            self.interpret(event, ctx);
        }
        if let Some(never) = self.runtime.poll_output() {
            match never {}
        }
        self.arm_due_alarm(ctx);
    }

    // one step at next_due; a due already passed fires now. Every runtime
    // input can move the due time, so re-arm after every process.
    fn arm_due_alarm(&mut self, ctx: &mut Ctx) {
        let me = self.me.expect("node not wired");
        let at = self
            .runtime
            .next_due()
            .map(|due| self.sim_time_of(due).max(ctx.now()));
        if self.due_alarm.as_ref().map(|(at, _)| *at) == at {
            return;
        }
        if let Some((_, token)) = self.due_alarm.take() {
            token.cancel();
        }
        if let Some(at) = at {
            let token = ctx.schedule(me, at, StepLabel::source("due"), |node, ctx| {
                node.handle_due(ctx)
            });
            self.due_alarm = Some((at, token));
        }
    }

    fn node_id(&self, index: ValidatorIndex) -> NodeId {
        *self.validators.node_id(index)
    }

    fn interpret(&mut self, event: Outbound<Wire>, ctx: &mut Ctx) {
        let now = ctx.now();
        let net = self.net.expect("node not wired");
        let message = SimMessage::Cadence(event.message);
        let nodes: Vec<NodeId> = match event.to {
            Recipients::Validators(_, validators) => {
                validators.iter().map(|to| self.node_id(to)).collect()
            }
            Recipients::Node(to) => vec![to],
            Recipients::Nodes(nodes) => nodes,
        };
        ctx.schedule(net, now, StepLabel::source("send"), move |net, ctx| {
            for to in nodes {
                net.send(ctx, to, message.clone());
            }
        });
    }
}

impl SimClient for SimNode {
    type Addr = NodeId;
    type Message = SimMessage<Wire>;

    fn wire(&mut self, me: Handle<Self>, net: Handle<SimNet>) {
        self.me = Some(me);
        self.net = Some(net);
    }

    fn receive(&mut self, from: NodeId, message: SimMessage<Wire>, ctx: &mut Ctx) {
        match message {
            SimMessage::Cadence(message) => {
                let now = self.local_now(ctx);
                let inbound = Inbound {
                    sender: from,
                    message,
                };
                self.runtime.receive(now, inbound);
                self.process(ctx);
            }
            // no mock DA here: the script reports availability
            SimMessage::Da(_) => {}
        }
    }
}
