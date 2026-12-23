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

use std::{cmp::Reverse, collections::BTreeSet, fmt, ops::Range, time::Duration};

use monad_mcp_common::{Lane, Slot};
use monad_mcp_ledger::Tx;
use monad_mcp_node::{NodeProposerSchedule, election::Election};
use monad_pq_api::NodeId;
use monad_pq_node::config::Config;
use rapidhash::v3::rapidhash_v3;
use serde::Serialize;

use crate::{offset::Offset, text::list};

const LOOKAHEAD: Duration = Duration::from_secs(5);

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Target {
    Nodes(BTreeSet<u64>),
    Random,
    RpcLike,
}

impl Target {
    pub fn nodes(nodes: impl IntoIterator<Item = u64>) -> Self {
        Self::Nodes(nodes.into_iter().collect())
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Nodes(nodes) => write!(f, "Target::nodes([{}])", list(nodes)),
            Self::Random => f.write_str("Target::Random"),
            Self::RpcLike => f.write_str("Target::RpcLike"),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Resend {
    pub after: Duration,
    pub times: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Txs {
    pub(crate) target: Target,
    #[serde(rename = "from_ns")]
    pub(crate) from: Offset,
    #[serde(rename = "until_ns")]
    pub(crate) until: Offset,
    pub(crate) count: u64,
    pub(crate) size: Option<usize>,
    pub(crate) senders: u64,
    pub(crate) resend: Option<Resend>,
}

impl Txs {
    pub fn new(target: Target, window: Range<Offset>, count: u64) -> Self {
        Self {
            target,
            from: window.start,
            until: window.end,
            count,
            size: None,
            senders: 1,
            resend: None,
        }
    }

    pub fn at_rate(target: Target, window: Range<Offset>, per_second: u64) -> Self {
        let span = window.end.as_nanos() - window.start.as_nanos();
        let count = i128::from(per_second) * span.max(0) / 1_000_000_000;
        Self::new(target, window, u64::try_from(count).unwrap_or(u64::MAX))
    }

    pub fn size(mut self, bytes: usize) -> Self {
        self.size = Some(bytes);
        self
    }

    pub fn senders(mut self, senders: u64) -> Self {
        self.senders = senders;
        self
    }

    pub fn resend(mut self, after: Duration, times: u32) -> Self {
        self.resend = Some(Resend { after, times });
        self
    }

    pub(crate) fn tx(&self, op: usize, index: u64) -> Tx {
        let mut sender = [0x7a; 20];
        sender[..8].copy_from_slice(&(op as u64).to_be_bytes());
        sender[8..16].copy_from_slice(&(index % self.senders.max(1)).to_be_bytes());
        let mut payload = format!("pq-harness txs {op} {index}").into_bytes();
        if let Some(size) = self.size {
            payload.resize(payload.len().max(size), b'.');
        }
        Tx {
            sender,
            nonce: index / self.senders.max(1),
            payload: payload.into(),
            sent_at_ns: 0,
            rpc_received_at_ns: 0,
            mempool_admitted_at_ns: 0,
        }
    }

    pub(crate) fn last_send(&self) -> Offset {
        let resent = self.resend.map_or(Duration::ZERO, |resend| {
            resend.after.saturating_mul(resend.times)
        });
        self.until + resent
    }

    fn sends(&self, op: usize, routes: &Routes) -> Vec<TxSend> {
        let span = self.until.as_nanos() - self.from.as_nanos();
        let targets: Vec<u64> = match &self.target {
            Target::Nodes(nodes) => nodes.iter().copied().collect(),
            Target::Random | Target::RpcLike => Vec::new(),
        };
        let mut sends = Vec::new();
        let times = self.resend.map_or(0, |resend| resend.times);
        let after = self.resend.map_or(Duration::ZERO, |resend| resend.after);
        for tx in 0..self.count {
            let first = self.from.as_nanos() + span * i128::from(tx) / i128::from(self.count);
            for attempt in 0..=times {
                let at = Offset::from_nanos(first) + after.saturating_mul(attempt);
                let to = match &self.target {
                    Target::Nodes(_) => {
                        let turn = tx + u64::from(attempt);
                        targets[usize::try_from(turn).expect("an index") % targets.len()]
                    }
                    Target::Random => routes.random(op, tx, attempt),
                    Target::RpcLike => routes.rpc_like(at),
                };
                sends.push(TxSend {
                    at,
                    to,
                    tx,
                    attempt,
                });
            }
        }
        sends
    }

    fn is_plain(&self) -> bool {
        matches!(self.target, Target::Nodes(_))
            && self.size.is_none()
            && self.senders == 1
            && self.resend.is_none()
    }
}

impl fmt::Display for Txs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let (true, Target::Nodes(nodes)) = (self.is_plain(), &self.target) {
            return write!(
                f,
                ".txs([{}], {:?}..{:?}, {})",
                list(nodes),
                self.from,
                self.until,
                self.count
            );
        }
        write!(
            f,
            ".workload(Txs::new({}, {:?}..{:?}, {})",
            self.target, self.from, self.until, self.count
        )?;
        if let Some(size) = self.size {
            write!(f, ".size({size})")?;
        }
        if self.senders != 1 {
            write!(f, ".senders({})", self.senders)?;
        }
        if let Some(resend) = self.resend {
            write!(f, ".resend({:?}, {})", resend.after, resend.times)?;
        }
        f.write_str(")")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TxSend {
    pub at: Offset,
    pub to: u64,
    pub tx: u64,
    pub attempt: u32,
}

pub(crate) struct Routes {
    nodes: u64,
    seed: u64,
    rpc: Option<Rpc>,
}

impl Routes {
    pub(crate) fn new(nodes: u64, seed: u64, rpc_config: Option<Config>) -> Self {
        Self {
            nodes,
            seed,
            rpc: rpc_config.map(|config| Rpc::new(&config)),
        }
    }

    fn random(&self, op: usize, tx: u64, attempt: u32) -> u64 {
        let words = [self.seed, op as u64, tx, u64::from(attempt)];
        let bytes: Vec<u8> = words.iter().flat_map(|word| word.to_le_bytes()).collect();
        rapidhash_v3(&bytes) % self.nodes
    }

    fn rpc_like(&self, at: Offset) -> u64 {
        let rpc = self.rpc.as_ref().expect("routes for Target::RpcLike");
        rpc.route(at)
            .unwrap_or_else(|| panic!("no proposer within the rpc's lookahead at {at:?}"))
    }

    pub(crate) fn plan(&self, txs: &[Txs]) -> Vec<Vec<TxSend>> {
        (0..)
            .zip(txs)
            .map(|(op, txs)| txs.sends(op, self))
            .collect()
    }
}

struct Rpc {
    schedule: NodeProposerSchedule,
    genesis: i128,
    interval: i128,
    lead: Duration,
    horizon: u64,
}

impl Rpc {
    fn new(config: &Config) -> Self {
        let node = &config.node;
        let schedule = node
            .proposer_schedule()
            .expect("the generated schedule is valid");
        let horizon = (schedule.config().concurrent_proposers as u64)
            .saturating_mul(schedule.config().slots_per_rotation());
        let lead = node.proposal.propose_before_deadline.as_duration()
            + node.cadence.delta.as_duration()
            + node.cadence.slot_interval.as_duration();
        Self {
            schedule,
            genesis: i128::try_from(node.genesis_deadline.as_nanos()).expect("in range"),
            interval: i128::from(node.cadence.slot_interval.as_nanos()).max(1),
            lead,
            horizon,
        }
    }

    fn slot_at(&self, at: Offset) -> u64 {
        let since = (at.as_nanos() - self.genesis).max(0);
        u64::try_from((since + self.interval - 1) / self.interval).expect("a slot")
    }

    fn route(&self, at: Offset) -> Option<u64> {
        let (target, last) = (
            self.slot_at(at + self.lead),
            self.slot_at(at + self.lead + LOOKAHEAD),
        );
        (target..=last)
            .find_map(|slot| choose_leader(&self.schedule, Slot(slot), self.horizon))
            .map(|(_, leader)| u64::from(leader))
    }
}

fn choose_leader(
    schedule: &(impl Election + ?Sized),
    target: Slot,
    horizon: u64,
) -> Option<(Lane, NodeId)> {
    let set = schedule.proposers_at(target).ok()?;
    let mut tenures: Vec<(Lane, NodeId, u64)> = set
        .iter()
        .filter_map(|(lane, proposer)| Some((lane, proposer?, 1)))
        .collect();
    for k in 1..horizon {
        let Some(set) = target
            .0
            .checked_add(k)
            .and_then(|slot| schedule.proposers_at(Slot(slot)).ok())
        else {
            break;
        };
        let mut held = false;
        for (lane, node, tenure) in &mut tenures {
            if *tenure == k && set.proposer(*lane) == Some(*node) {
                *tenure += 1;
                held = true;
            }
        }
        if !held {
            break;
        }
    }
    tenures
        .iter()
        .min_by_key(|(_, _, tenure)| Reverse(*tenure))
        .map(|&(lane, node, _)| (lane, node))
}

#[cfg(test)]
mod tests {
    use monad_mcp_common::Timestamp;
    use monad_mcp_rpc::schedule::Planner;

    use super::*;
    use crate::{
        configgen::{ConfigGen, Timing},
        scenario::TimingPreset,
    };

    fn routes(nodes: u64) -> Routes {
        Routes::new(nodes, 7, Some(ConfigGen::sim(nodes, 7).node(0)))
    }

    #[test]
    fn the_rpc_like_target_is_the_rpc_planner_s_route() {
        let wan = TimingPreset::Wan { delta_ms: 400 }.timing();
        for (nodes, timing) in [(4, Timing::sim()), (7, Timing::sim()), (4, wan)] {
            let config = ConfigGen::sim(nodes, 7).timing(timing).node(0);
            let planner = Planner::new(&config.node, None).expect("a planner");
            let routes = Routes::new(nodes, 7, Some(config));
            for step in 0..400 {
                let at = Offset::deadline(0) + Duration::from_millis(37 * step);
                let now = Timestamp::from_nanos(u128::try_from(at.as_nanos()).expect("after 0"));
                let route = planner.route(now, None, None).expect("a route");
                assert_eq!(
                    routes.rpc_like(at),
                    u64::from(route.leader),
                    "n {nodes} at {at:?}"
                );
            }
        }
    }

    #[test]
    fn a_resend_goes_to_the_next_named_target() {
        let txs = Txs::new(
            Target::nodes([1, 3]),
            Offset::deadline(10)..Offset::deadline(12),
            2,
        )
        .resend(Duration::from_millis(50), 1);
        let to: Vec<(u64, u64, u32)> = txs
            .sends(0, &routes(4))
            .iter()
            .map(|send| (send.tx, send.to, send.attempt))
            .collect();
        assert_eq!(to, [(0, 1, 0), (0, 3, 1), (1, 3, 0), (1, 1, 1)]);
    }

    #[test]
    fn random_targets_are_seeded_and_cover_the_nodes() {
        let txs = Txs::new(
            Target::Random,
            Offset::deadline(10)..Offset::deadline(20),
            64,
        );
        let first = txs.sends(0, &routes(4));
        assert_eq!(first, txs.sends(0, &routes(4)));
        let hit: BTreeSet<u64> = first.iter().map(|send| send.to).collect();
        assert_eq!(hit, BTreeSet::from([0, 1, 2, 3]));
    }

    #[test]
    fn senders_split_the_nonces_and_size_pads_the_payload() {
        let txs = Txs::new(
            Target::nodes([0]),
            Offset::deadline(10)..Offset::deadline(20),
            4,
        )
        .senders(2)
        .size(200);
        let (a, b, c) = (txs.tx(0, 0), txs.tx(0, 1), txs.tx(0, 2));
        assert_ne!(a.sender, b.sender);
        assert_eq!((a.sender, a.nonce, c.nonce), (c.sender, 0, 1));
        assert_eq!(a.payload.len(), 200);
        assert_eq!(
            txs.to_string(),
            ".workload(Txs::new(Target::nodes([0]), 1.2s..2.2s, 4).size(200).senders(2))"
        );
    }
}
