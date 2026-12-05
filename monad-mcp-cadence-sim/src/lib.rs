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

mod byzantine;
mod da;
pub mod eval;
mod mvba;
mod node;
pub mod partial_sync;
mod proposing;
mod repeat;
mod swarm;

pub use byzantine::{
    Behaviour, Equivocate, Outbox, PositiveForEverything, Rewrite, Silent, Target, mock_pid,
    signed_batch_vote,
};
pub use da::{
    DaAnnouncement, MockDa, MockDaOutput, header_auth, mock_header, mock_payload, mock_root,
};
pub use mvba::{Decision, Message, MonadMvba, MvbaSwarm, MvbaSwarmBuilder, at_millis};
pub use node::{SimMessage, SimNode};
pub use proposing::MockSource;
pub use repeat::{RepeatConfig, RepeatStatus};
pub use swarm::{CadenceSwarm, CadenceSwarmBuilder, FinalizationLog, LogEvent, OutputObserver};
