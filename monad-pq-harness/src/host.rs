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

use std::{
    convert::identity,
    path::Path,
    time::{Duration, Instant},
};

use monad_pq_net::wire::WireMessage;
use monad_pq_node::{
    NodeStores,
    config::Config,
    harness::{Clock, HarnessOptions, HarnessTransport},
    router::NodeRouter,
};

use crate::{
    behavior::{Behavior, Lowered},
    files,
    observe::{Observed, RunLog},
    offset::{Offset, WallClock},
    recorder::Recorder,
    run_record::NodeFailure,
    scenario::{Needs, Persist, PersistLog, Scenario},
    tap::{Observer, Tap},
};

pub(crate) struct Genesis {
    pub proposing: Duration,
    pub proposals_open: Offset,
    pub clock: WallClock,
    pub end: Instant,
}

pub(crate) fn genesis(needs: &Needs, lead: Option<Duration>, margin: Duration) -> Genesis {
    let proposing = needs.timing.timing().propose_before_deadline.as_duration();
    let clock = WallClock::genesis_after(Clock::start(), lead.unwrap_or(proposing + margin));
    let end = clock
        .instant_of(needs.run_end())
        .expect("the run ends after its genesis lead");
    Genesis {
        proposing,
        proposals_open: Offset::deadline(0) - proposing,
        clock,
        end,
    }
}

pub(crate) fn late_for_genesis(
    what: &str,
    at: Offset,
    proposals_open: Offset,
) -> Option<NodeFailure> {
    (at > proposals_open).then(|| {
        NodeFailure::Host(format!(
            "{what} at {at:?}, after slot 0's proposals opened at {proposals_open:?}: the genesis \
             lead is too short"
        ))
    })
}

pub(crate) fn options(
    config: Config,
    behavior: Option<Behavior>,
    observer: Observer,
    transport: HarnessTransport,
) -> HarnessOptions<impl FnOnce(NodeRouter) -> Tap<Lowered>, impl FnOnce(NodeStores) -> NodeStores>
{
    let (epoch, clock) = (observer.epoch.clone(), observer.clock.node_clock());
    HarnessOptions {
        wrap_router: move |inner| {
            Tap::new(
                Lowered::new(inner, behavior.as_ref(), &config, &epoch),
                observer,
            )
        },
        transport,
        wrap_stores: identity,
        clock,
    }
}

pub(crate) fn restart(dir: &Path, persist: Persist, next: u32, recorder: &mut Recorder) {
    match persist {
        Persist::Kept => {}
        Persist::Lost => {
            files::remove(dir, &files::LOGS);
            recorder.persist_lost(next);
        }
        Persist::LedgerLost => files::remove(dir, &[PersistLog::Ledger]),
        Persist::Torn { logs } => {
            for log in logs {
                if let Some(tear) = files::tear(dir, log) {
                    recorder.tore(next, log, tear);
                }
            }
        }
    }
    recorder.restarted();
}

pub(crate) fn torn_tails(run: &RunLog, node: u64) -> impl Iterator<Item = (String, u64)> {
    run.take_observed(node)
        .into_iter()
        .filter_map(|observed| match observed {
            Observed::TornTail { file, dropped } => Some((file, dropped)),
            _ => None,
        })
}

pub(crate) fn pairing_failures(run: &RunLog, node: u64) -> Vec<String> {
    let unpaired = run.unpaired(node).map(|unpaired| {
        format!(
            "slot {} {:?} never paired with its other half",
            unpaired.slot.0, unpaired.half
        )
    });
    let mispaired = run
        .pairing_errors(node)
        .into_iter()
        .map(|error| format!("block halves mispaired: {error:?}"));
    unpaired.into_iter().chain(mispaired).collect()
}

#[derive(Clone, Copy)]
pub(crate) enum SendOp {
    Inject(usize, usize),
    Txs(usize),
}

impl SendOp {
    pub(crate) fn what(self) -> &'static str {
        match self {
            Self::Inject(..) => "an injection",
            Self::Txs(_) => "a tx",
        }
    }
}

pub(crate) struct Planned {
    pub at: Offset,
    pub op: SendOp,
    pub to: u64,
    pub claimed: u64,
    pub message: WireMessage,
}

pub(crate) fn planned(scenario: &Scenario, needs: &Needs) -> Vec<Planned> {
    let mut planned = Vec::new();
    for (op, injections) in scenario.injections().iter().enumerate() {
        planned.extend((0..).zip(injections).map(|(index, injection)| Planned {
            at: injection.at,
            op: SendOp::Inject(op, index),
            to: injection.to,
            claimed: injection.claimed,
            message: injection.message.clone(),
        }));
    }
    for (op, txs) in needs.txs.iter().enumerate() {
        planned.extend(txs.sends(op).map(|(at, to, tx)| Planned {
            at,
            op: SendOp::Txs(op),
            to,
            claimed: to,
            message: WireMessage::Tx(tx.to_rlp()),
        }));
    }
    planned.sort_by_key(|planned| planned.at);
    planned
}

pub(crate) fn first_block_delay(recorder: &Recorder, booted: Offset) -> Option<Offset> {
    let first_block_at = recorder
        .blocks()
        .keys()
        .filter_map(|slot| recorder.block_time(*slot))
        .filter(|at| *at >= booted)
        .min();
    first_block_at.map(|at| Offset::from_nanos(at.as_nanos() - booted.as_nanos()))
}
