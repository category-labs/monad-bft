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

use std::time::Duration;

use monad_mcp_node::config::{
    DEFAULT_DELTA, DEFAULT_PROPOSE_BEFORE_DEADLINE, DEFAULT_SLOT_INTERVAL,
};

pub const DELTA: Duration = Duration::from_nanos(DEFAULT_DELTA.as_nanos());
pub const SLOT_INTERVAL: Duration = Duration::from_nanos(DEFAULT_SLOT_INTERVAL.as_nanos());
pub const PROPOSE_LEAD: Duration = Duration::from_nanos(DEFAULT_PROPOSE_BEFORE_DEADLINE.as_nanos());
pub const GENESIS: Duration = Duration::from_millis(200);
