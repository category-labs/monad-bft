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

use std::fmt;

pub(crate) fn list<T: fmt::Display>(items: impl IntoIterator<Item = T>) -> String {
    let items: Vec<String> = items.into_iter().map(|item| item.to_string()).collect();
    items.join(", ")
}

pub(crate) fn nodes<T: fmt::Display>(ids: impl IntoIterator<Item = T>) -> String {
    let ids: Vec<String> = ids.into_iter().map(|id| id.to_string()).collect();
    match ids.len() {
        1 => format!("node {}", ids[0]),
        _ => format!("nodes {}", ids.join(", ")),
    }
}

pub(crate) fn declared_byzantine(
    are: &str,
    carry: &str,
    behaviors: bool,
    double_votes: bool,
) -> String {
    match (behaviors, double_votes) {
        (true, true) => format!("{are} declared .byzantine or {carry} a .behavior or .double_vote"),
        (true, false) => format!("{are} declared .byzantine or {carry} a .behavior"),
        (false, true) => format!("{are} declared .byzantine or {carry} a .double_vote"),
        (false, false) => format!("{are} declared .byzantine"),
    }
}
