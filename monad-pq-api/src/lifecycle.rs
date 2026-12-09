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

use crate::{Slot, Timestamp};

// What Cadence does to a slot, as the other components see it (page text).
// All four originate in Cadence: Opened from its conductor, Completed when
// the slot halts (paper §6, completion at halting), CapAgreed when a
// ChainCert reaches Cadence, ExecAgreed when a StateCert does.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum SlotLifecycle {
    Opened { slot: Slot, deadline: Timestamp },
    // the slot halted locally (a stake quorum of matching Finalized): it runs no more
    // handlers, but its broadcasts stay alive until CapAgreed
    Completed { slot: Slot },
    // consensus stops for every slot strictly below cap; from a chain cert
    CapAgreed { cap: Slot },
    // agreement on execution of every slot strictly below cap (safe to prune
    // data); from a state cert
    ExecAgreed { cap: Slot },
}

impl SlotLifecycle {
    // The event for a reused mcp component, which knows a single cap
    // (`CapAdvance`). deviation(F-lifecycle-map): DA prunes at ExecAgreed so
    // lagging peers can still pull chunks after CapAgreed; the repeater,
    // Proposing and Epoch stop at CapAgreed.
    pub fn to_mcp_for_da(self) -> Option<monad_mcp_common::SlotLifecycle> {
        use monad_mcp_common::SlotLifecycle as Mcp;
        match self {
            Self::Opened { slot, deadline } => Some(Mcp::Opened { slot, deadline }),
            Self::Completed { slot } => Some(Mcp::Completed { slot }),
            Self::CapAgreed { .. } => None,
            Self::ExecAgreed { cap } => Some(Mcp::CapAdvance { cap }),
        }
    }

    pub fn to_mcp(self) -> Option<monad_mcp_common::SlotLifecycle> {
        use monad_mcp_common::SlotLifecycle as Mcp;
        match self {
            Self::Opened { slot, deadline } => Some(Mcp::Opened { slot, deadline }),
            Self::Completed { slot } => Some(Mcp::Completed { slot }),
            Self::CapAgreed { cap } => Some(Mcp::CapAdvance { cap }),
            Self::ExecAgreed { .. } => None,
        }
    }
}
