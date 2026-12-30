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

//! State Sync, the executed state. Its state vote is the ledger's last
//! executed state. From the recent votes of the validators it derives the
//! agreed state and ExecAgreed, and it stores neither. While the ledger's
//! executed cap is below Chain Sync's block floor, it downloads the agreed
//! state from a voter of it, once that state covers the floor, and gives it
//! to the ledger.

#[cfg(test)]
mod tests;

use std::collections::VecDeque;

use monad_pq_api::{
    Component, EpochHandle, Inbound, NodeId, Outbound, Qos, Recipients, Slot, SlotLifecycle,
    Timestamp,
    ledger::{ExecState, ExecStateData},
    state_sync::{StateSyncConfig, StateSyncInput, StateSyncMessage, StateSyncOutput, StateVote},
};
use rand_chacha::ChaCha8Rng;

use crate::{asking::Asking, quorum::Electorate, recent_votes::RecentVotes, refresher::Refresher};

// an agreed state that covers the floor, until the ledger executed it
enum Download {
    // asked of its voters, one at a time
    Asking(ExecState, Asking),
    // given to the ledger, which has not reported it yet
    Applied(ExecState),
}

impl Download {
    fn state(&self) -> ExecState {
        match self {
            Self::Asking(state, _) | Self::Applied(state) => *state,
        }
    }
}

/// placeholder: a state is the ExecState itself (see ExecStateData), so a
/// node can serve each state among its own recent votes.
pub struct StateSync {
    config: StateSyncConfig,
    me: NodeId,
    epoch: Option<EpochHandle>,
    // the ledger's last Executed
    executed: Option<ExecState>,
    // Chain Sync holds no block entry below it
    floor: Slot,
    votes: RecentVotes<ExecState>,
    cert: Option<ExecState>,
    // the cap of the last ExecAgreed emitted
    exec_announced: Slot,
    refresher: Refresher<ExecState>,
    download: Option<Download>,
    // a stream of the node's generator, so a simulation replays
    rng: ChaCha8Rng,
    outbox: VecDeque<StateSyncOutput>,
}

impl StateSync {
    pub fn new(config: StateSyncConfig, me: NodeId, rng: ChaCha8Rng) -> Self {
        Self {
            votes: RecentVotes::new(config.recent_votes),
            refresher: Refresher::new(config.vote_refresh),
            rng,
            config,
            me,
            epoch: None,
            executed: None,
            floor: Slot::FIRST,
            cert: None,
            exec_announced: Slot::FIRST,
            download: None,
            outbox: VecDeque::new(),
        }
    }

    // 0 before any slot executed
    fn executed_cap(&self) -> Slot {
        self.executed.map_or(Slot::FIRST, |state| state.cap())
    }

    // a condition on both inputs, so their order does not matter
    fn needs_state(&self) -> bool {
        self.executed_cap() < self.floor
    }

    // deviation(F-ss-epoch): every vote weighs with the stake at the executed cap
    fn electorate(&self) -> Option<Electorate> {
        Electorate::at(self.epoch.as_ref()?, self.executed_cap(), &self.me)
    }

    fn agreed(&self, electorate: &Electorate) -> Option<ExecState> {
        let voted = self.votes.agreed(electorate);
        voted.max(self.cert)
    }

    fn on_epoch(&mut self, epoch: EpochHandle) {
        self.epoch = Some(epoch);
        let Some(electorate) = self.electorate() else {
            return;
        };
        self.announce_exec_agreed(&electorate);
    }

    fn receive(&mut self, sender: NodeId, message: StateSyncMessage) {
        match message {
            StateSyncMessage::Vote(StateVote(state)) => self.on_vote(sender, state),
            StateSyncMessage::StateReq { state } => self.serve(sender, state),
            StateSyncMessage::StateResp { state, data } => self.on_state(sender, state, data),
        }
    }

    fn on_vote(&mut self, sender: NodeId, state: ExecState) {
        let Some(electorate) = self.electorate() else {
            return;
        };
        if electorate.index_of(&sender).is_none() {
            return;
        }
        if self.votes.record(sender, state) {
            self.announce_exec_agreed(&electorate);
        }
        self.fail_unheld_request();
    }

    // A voter that dropped the state from its recent votes
    // does not answer.
    fn fail_unheld_request(&mut self) {
        let Some(Download::Asking(state, asking)) = &mut self.download else {
            return;
        };
        asking.fail_unless_holder(|voter| self.votes.voted(voter, state));
    }

    fn serve(&mut self, sender: NodeId, state: ExecState) {
        if !self.votes.voted(&self.me, &state) {
            return;
        }
        let data = ExecStateData { state };
        self.send_to(sender, StateSyncMessage::StateResp { state, data });
    }

    // Any sender may answer for the state of the download, if its data is
    // that state. A wrong answer fails the sender only if it was asked.
    fn on_state(&mut self, sender: NodeId, state: ExecState, data: ExecStateData) {
        let Some(Download::Asking(wanted, asking)) = &mut self.download else {
            return;
        };
        if state != *wanted {
            return;
        }
        if !proves(&data, &state) {
            tracing::debug!(?sender, ?state, "a state response that fails its check");
            if asking.is_open_to(&sender) {
                asking.fail(sender);
            }
            return;
        }
        tracing::info!(
            slot = state.slot.get(),
            executed = self.executed_cap().get(),
            floor = self.floor.get(),
            "state sync: applying the agreed state"
        );
        self.download = Some(Download::Applied(state));
        self.outbox.push_back(StateSyncOutput::ApplyState(data));
    }

    fn progress(&mut self, now: Timestamp) {
        let Some(electorate) = self.electorate() else {
            return;
        };
        self.vote_if_moved(now, &electorate);
        self.refresh_vote(now, &electorate);
        self.end_executed_download();
        self.start_download(&electorate);
        self.ask_for_state(now);
    }

    // The ledger has the state of the download, from it or by execution.
    // Open: a download that the floor condition no longer needs runs on.
    fn end_executed_download(&mut self) {
        let Some(download) = &self.download else {
            return;
        };
        if self.executed_cap() >= download.state().cap() {
            self.download = None;
        }
    }

    // wait until the agreed state covers every slot below the floor
    fn start_download(&mut self, electorate: &Electorate) {
        if self.download.is_some() || !self.needs_state() {
            return;
        }
        let Some(agreed) = self.agreed(electorate) else {
            return;
        };
        if agreed.cap() < self.floor {
            return;
        }
        tracing::debug!(
            executed = self.executed_cap().get(),
            floor = self.floor.get(),
            slot = agreed.slot.get(),
            "state sync: the executed cap is below the block floor, downloading the agreed state"
        );
        self.download = Some(Download::Asking(agreed, Asking::default()));
    }

    // a random voter of the state that has not failed this download
    fn ask_for_state(&mut self, now: Timestamp) {
        let Some(Download::Asking(state, asking)) = &mut self.download else {
            return;
        };
        if asking.is_open() {
            return;
        }
        let state = *state;
        let mut voters = self.votes.voters(&state);
        voters.retain(|voter| *voter != self.me);
        let Some(voter) = asking.choose(&voters, &mut self.rng) else {
            self.download = None;
            return;
        };
        asking.ask(voter, now);
        self.send_to(voter, StateSyncMessage::StateReq { state });
    }

    fn announce_exec_agreed(&mut self, electorate: &Electorate) {
        let Some(reached) = self.votes.reached_by_two_thirds(electorate) else {
            return;
        };
        let cap = reached.cap();
        if cap <= self.exec_announced {
            return;
        }
        self.exec_announced = cap;
        let event = SlotLifecycle::ExecAgreed { cap };
        self.outbox.push_back(StateSyncOutput::Lifecycle(event));
    }

    fn vote_if_moved(&mut self, now: Timestamp, electorate: &Electorate) {
        let Some(state) = self.executed else {
            return;
        };
        if self.refresher.position() == Some(&state) {
            return;
        }
        self.send_vote(state, electorate);
        self.refresher.sent(now, state);
        if self.votes.record(self.me, state) {
            self.announce_exec_agreed(electorate);
        }
    }

    fn refresh_vote(&mut self, now: Timestamp, electorate: &Electorate) {
        let Some(state) = self.refresher.refresh(now) else {
            return;
        };
        self.send_vote(state, electorate);
    }

    fn send_vote(&mut self, state: ExecState, electorate: &Electorate) {
        let to = Recipients::Validators(self.executed_cap(), electorate.others());
        self.outbox.push_back(StateSyncOutput::Send(Outbound {
            to,
            message: StateSyncMessage::Vote(StateVote(state)),
            qos: Qos::default(),
        }));
    }

    fn send_to(&mut self, node: NodeId, message: StateSyncMessage) {
        self.outbox.push_back(StateSyncOutput::Send(Outbound {
            to: Recipients::Node(node),
            message,
            qos: Qos::default(),
        }));
    }
}

// placeholder: the data is the state itself, so it proves only that state
fn proves(data: &ExecStateData, state: &ExecState) -> bool {
    data.state == *state
}

impl Component for StateSync {
    type Input = StateSyncInput;
    type Output = StateSyncOutput;
    // persistence is deferred
    type PersistK = ();
    type PersistV = ();

    fn handle(&mut self, now: Timestamp, input: StateSyncInput) {
        match input {
            StateSyncInput::Epoch(epoch) => self.on_epoch(epoch),
            StateSyncInput::Executed(state) => self.executed = self.executed.max(Some(state)),
            StateSyncInput::BlockFloor(floor) => self.floor = floor,
            StateSyncInput::Cert(cert) => self.cert = self.cert.max(Some(cert.state)),
            StateSyncInput::Received(Inbound { sender, message }) => self.receive(sender, message),
        }
        self.progress(now);
    }

    fn poll(&mut self) -> Option<StateSyncOutput> {
        self.outbox.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        let request = match &self.download {
            Some(Download::Asking(_, asking)) => asking.due(self.config.request_timeout),
            _ => None,
        };
        let refresh = self.refresher.next_due();
        [request, refresh].into_iter().flatten().min()
    }

    fn handle_due(&mut self, now: Timestamp) {
        if let Some(Download::Asking(_, asking)) = &mut self.download {
            asking.expire(now, self.config.request_timeout);
        }
        self.progress(now);
    }
}
