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
    collections::{BTreeMap, BTreeSet},
    fmt,
};

use monad_mcp_ledger::Hash;
use serde::Serialize;

use super::{Resolved, Safety, SafetyReport, Scope, Violation, filled};
use crate::{
    needs::outages, run_record::RunRecords, scenario::Needs, select::Backend, text::nodes,
    workload::TxSend,
};

// past one lane vacancy (5 slots) on top of the forward and commit latency
pub(super) const TX_COMMIT_K: u64 = 16;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub(crate) struct TargetCount {
    pub sent: u64,
    pub forwarded: u64,
    pub stranded: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct TxReport {
    pub op: String,
    pub sent: u64,
    pub sends: u64,
    pub delivered: u64,
    pub counted: BTreeSet<u64>,
    pub everywhere: u64,
    pub anywhere: u64,
    pub judged: u64,
    pub in_time: u64,
    pub scoped_in_time: u64,
    pub slowest: Option<u64>,
    pub scoped: BTreeMap<String, u64>,
    pub judged_through: BTreeMap<String, u64>,
    pub too_late: u64,
    pub duplicates: u64,
    pub duplicated: u64,
    pub targets: Option<BTreeMap<u64, TargetCount>>,
}

impl fmt::Display for TxReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "  op {}: delivered {} of {} txs ({} sends) to a live target; {} of {} judged \
             committed within {TX_COMMIT_K} slots of a delivered send{}; {} of {} committed at every \
             node up at the run's end ({}; a tx at or below a node's latest State Sync anchor \
             counts as held there), {} at least once anywhere; {} duplicate commits over {} txs",
            self.op,
            self.delivered,
            self.sent,
            self.sends,
            self.in_time,
            self.judged,
            self.slowest.map_or(String::new(), |slowest| format!(
                " (the slowest first commit {slowest} slots after its send)"
            )),
            self.everywhere,
            self.sent,
            nodes(&self.counted),
            self.anywhere,
            self.duplicates,
            self.duplicated
        )?;
        for (by, count) in &self.scoped {
            writeln!(f, "    {count} txs scoped out by {by}, not judged")?;
        }
        if self.scoped_in_time > 0 {
            writeln!(
                f,
                "    {} txs sent only to scoped-out targets committed in time anyway",
                self.scoped_in_time
            )?;
        }
        for (by, count) in &self.judged_through {
            writeln!(
                f,
                "    {count} txs judged though scoped by {by} (.judge_scoped_txs)"
            )?;
        }
        if self.too_late > 0 {
            writeln!(
                f,
                "    {} txs sent too late to judge {TX_COMMIT_K} slots before the run's last slot",
                self.too_late
            )?;
        }
        match &self.targets {
            None => writeln!(
                f,
                "    stranded per target: unsupported on UDP (a child reports no forwards)"
            ),
            Some(targets) => {
                let per_target: Vec<String> = targets
                    .iter()
                    .map(|(node, count)| {
                        format!(
                            "node {node}: {} sent, {} forwarded, {} of them never committed",
                            count.sent, count.forwarded, count.stranded
                        )
                    })
                    .collect();
                writeln!(f, "    stranded per target: {}", per_target.join("; "))
            }
        }
    }
}

pub(super) struct TxOracles {
    pub reports: Vec<TxReport>,
    pub committed: SafetyReport,
    pub duplicates: SafetyReport,
}

struct Missed {
    first_send: u64,
    late: u64,
    slowest: u64,
    never: u64,
    forwarded_to: BTreeSet<u64>,
}

fn copies_by_slot(records: &RunRecords) -> BTreeMap<Hash, BTreeMap<u64, u64>> {
    let mut union: BTreeMap<Hash, BTreeMap<u64, u64>> = BTreeMap::new();
    for record in &records.nodes {
        let mut own: BTreeMap<(Hash, u64), u64> = BTreeMap::new();
        for (slot, hash) in &record.txs {
            *own.entry((*hash, slot.0)).or_default() += 1;
        }
        for ((hash, slot), count) in own {
            let most = union.entry(hash).or_default().entry(slot).or_default();
            *most = (*most).max(count);
        }
    }
    union
}

fn disrupting<'a>(
    needs: &'a Needs,
    resolved: &[Resolved],
    node: u64,
    (from, to): (u64, u64),
) -> Option<&'a Scope> {
    let scopes = needs.scopes.iter().zip(resolved);
    scopes
        .filter(|(scope, resolved)| {
            scope.covers(node) && scope.from <= to && resolved.end_for(node) > from
        })
        .map(|(scope, _)| scope)
        .next()
}

fn counted_and_held(records: &RunRecords, needs: &Needs) -> (BTreeSet<u64>, Vec<BTreeSet<Hash>>) {
    let down: BTreeSet<u64> = outages(&needs.schedule)
        .into_iter()
        .filter(|outage| outage.restart.is_none())
        .map(|outage| outage.node)
        .collect();
    let counted = (0..needs.nodes)
        .filter(|node| !down.contains(node))
        .collect();
    let committed = records
        .nodes
        .iter()
        .map(|record| record.txs.iter().map(|(_, hash)| *hash).collect())
        .collect();
    (counted, committed)
}

pub(super) fn judge_txs(
    records: &RunRecords,
    needs: &Needs,
    resolved: &[Resolved],
    backend: Backend,
) -> TxOracles {
    let plan = needs.tx_plan();
    let delivered = filled(&records.txs_delivered, needs.txs.len(), "txs_delivered");
    let union = copies_by_slot(records);
    let (counted, held) = counted_and_held(records, needs);
    let mut reports = Vec::new();
    let mut violations = Vec::new();
    let mut unjudged = Vec::new();
    let (mut judged, mut committed_txs, mut duplicates) = (0, 0, 0);
    let mut first_duplicate: Option<u64> = None;
    let mut duplicated_to = BTreeSet::new();
    for (((op, txs), sends), delivered) in needs.txs.iter().enumerate().zip(plan).zip(delivered) {
        assert_eq!(
            delivered.len(),
            sends.len(),
            "the host recorded {} tx sends for {}'s {}",
            delivered.len(),
            txs,
            sends.len()
        );
        let mut by_tx: BTreeMap<u64, Vec<&TxSend>> = BTreeMap::new();
        for (send, _) in sends
            .iter()
            .zip(delivered)
            .filter(|(_, delivered)| **delivered)
        {
            by_tx.entry(send.tx).or_default().push(send);
        }
        let mut report = TxReport {
            op: txs.to_string(),
            sent: txs.count,
            sends: sends.len() as u64,
            delivered: by_tx.len() as u64,
            counted: counted.clone(),
            everywhere: 0,
            anywhere: 0,
            judged: 0,
            in_time: 0,
            scoped_in_time: 0,
            slowest: None,
            scoped: BTreeMap::new(),
            judged_through: BTreeMap::new(),
            too_late: 0,
            duplicates: 0,
            duplicated: 0,
            targets: (backend != Backend::Udp).then(BTreeMap::new),
        };
        let mut missed: BTreeMap<u64, Missed> = BTreeMap::new();
        for index in 0..txs.count {
            let hash = txs.tx(op, index).hash();
            let slots = union.get(&hash);
            let first_commit = slots.and_then(|slots| slots.keys().next().copied());
            let copies: u64 = slots.map_or(0, |slots| slots.values().sum());
            if let Some(first) = first_commit {
                report.anywhere += 1;
                committed_txs += 1;
                let anchored = |node: &u64| {
                    let anchors = &records.node(*node).anchors;
                    anchors.last().is_some_and(|(_, anchor)| first <= anchor.0)
                };
                let everywhere = counted
                    .iter()
                    .all(|node| held[*node as usize].contains(&hash) || anchored(node));
                report.everywhere += u64::from(everywhere);
            }
            let sends = by_tx.get(&index).map_or(&[][..], Vec::as_slice);
            if copies > 1 {
                report.duplicates += copies - 1;
                report.duplicated += 1;
                duplicated_to.extend(sends.iter().map(|send| send.to));
                let second = slots.and_then(|slots| {
                    let mut running = 0;
                    slots.iter().find_map(|(slot, count)| {
                        running += count;
                        (running > 1).then_some(*slot)
                    })
                });
                if let Some(second) = second {
                    first_duplicate =
                        Some(first_duplicate.map_or(second, |first| first.min(second)));
                }
            }
            if let Some(targets) = &mut report.targets {
                for send in sends {
                    let count = targets.entry(send.to).or_default();
                    count.sent += 1;
                    if records.node(send.to).forwards.contains_key(&hash) {
                        count.forwarded += 1;
                        count.stranded += u64::from(copies == 0);
                    }
                }
            }
            let windows: Vec<(u64, u64, Option<&Scope>)> = sends
                .iter()
                .map(|send| {
                    let slot = send.at.slot();
                    let window = (slot, slot + TX_COMMIT_K);
                    (slot, send.to, disrupting(needs, resolved, send.to, window))
                })
                .collect();
            let earliest = |clean: bool| {
                let windows = windows
                    .iter()
                    .filter(|(.., scope)| !clean || scope.is_none());
                windows.min_by_key(|(slot, to, _)| (*slot, *to))
            };
            let Some((slot, to, scope)) = earliest(true).or_else(|| earliest(false)) else {
                continue;
            };
            let (slot, to) = (*slot, *to);
            let deadline = slot + TX_COMMIT_K;
            let in_time = first_commit.is_some_and(|first| first <= deadline);
            if let Some(scope) = scope {
                let by = scope.by.clone();
                if needs.judge_scoped_txs {
                    *report.judged_through.entry(by).or_default() += 1;
                } else if !in_time || deadline > needs.slots {
                    *report.scoped.entry(by).or_default() += 1;
                    continue;
                } else {
                    report.scoped_in_time += 1;
                }
            }
            if deadline > needs.slots {
                report.too_late += 1;
                continue;
            }
            report.judged += 1;
            if let Some(first) = first_commit {
                let after = first.saturating_sub(slot);
                report.slowest = Some(report.slowest.map_or(after, |slowest| slowest.max(after)));
            }
            if in_time {
                report.in_time += 1;
                continue;
            }
            let missed = missed.entry(to).or_insert(Missed {
                first_send: slot,
                late: 0,
                slowest: 0,
                never: 0,
                forwarded_to: BTreeSet::new(),
            });
            missed.first_send = missed.first_send.min(slot);
            if let Some(recipients) = records.node(to).forwards.get(&hash) {
                missed.forwarded_to.extend(recipients);
            }
            match first_commit {
                Some(first) => {
                    missed.late += 1;
                    missed.slowest = missed.slowest.max(first.saturating_sub(slot));
                }
                None => missed.never += 1,
            }
        }
        for (to, missed) in missed {
            let forwarded = match missed.forwarded_to.is_empty() {
                true => String::new(),
                false => format!(
                    "; node {to} forwarded some to {}",
                    nodes(&missed.forwarded_to)
                ),
            };
            violations.push(Violation {
                slot: missed.first_send,
                origins: vec![vec![to]],
                what: format!(
                    "{} txs of {} sent to node {to} not committed within {TX_COMMIT_K} slots ({} \
                     later, the slowest {} slots after its send; {} never{forwarded})",
                    missed.late + missed.never,
                    report.op,
                    missed.late,
                    missed.slowest,
                    missed.never
                ),
            });
        }
        let undelivered = txs.count - report.delivered;
        if undelivered > 0 {
            unjudged.push(format!(
                "{undelivered} txs of {}: no send reached a live target",
                report.op
            ));
        }
        for (by, count) in &report.scoped {
            unjudged.push(format!(
                "{count} txs of {}: every send went to a node scoped out by {by}; \
                 .judge_scoped_txs() judges them",
                report.op
            ));
        }
        if report.too_late > 0 {
            unjudged.push(format!(
                "{} txs of {}: sent within {TX_COMMIT_K} slots of the run's last slot {}",
                report.too_late, report.op, needs.slots
            ));
        }
        judged += report.judged;
        duplicates += report.duplicates;
        reports.push(report);
    }
    violations.sort_by_key(|violation| violation.slot);
    let mut duplicate_violations = Vec::new();
    if let Some(max) = needs.max_duplicate_commits
        && duplicates > max
    {
        duplicate_violations.push(Violation {
            slot: first_duplicate.unwrap_or_default(),
            origins: vec![duplicated_to.into_iter().collect()],
            what: format!("{duplicates} duplicate commits, above .max_duplicate_commits({max})"),
        });
    }
    TxOracles {
        reports,
        committed: SafetyReport {
            oracle: Safety::TxCommitted,
            compared: judged,
            empty: 0,
            violations,
            exempt: Vec::new(),
            unjudged,
        },
        duplicates: SafetyReport {
            oracle: Safety::TxDuplicates,
            compared: committed_txs,
            empty: 0,
            violations: duplicate_violations,
            exempt: Vec::new(),
            unjudged: Vec::new(),
        },
    }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{Slot, da::Scheme};

    use super::*;
    use crate::{
        offset::Offset,
        run_record::RunRecord,
        scenario::{Question, Scenario, Source},
    };

    fn records(ledgers: Vec<Vec<(u64, Hash)>>) -> RunRecords {
        let nodes = ledgers
            .into_iter()
            .map(|txs| RunRecord {
                txs: txs
                    .into_iter()
                    .map(|(slot, hash)| (Slot(slot), hash))
                    .collect(),
                ..RunRecord::default()
            })
            .collect();
        RunRecords {
            nodes,
            wire_counts: Vec::new(),
            injected: Vec::new(),
            fragments: Vec::new(),
            txs_delivered: Vec::new(),
            double_votes: Vec::new(),
            unmeasured: Vec::new(),
            canary: Vec::new(),
            host_probe: None,
        }
    }

    #[test]
    fn copies_are_the_most_any_ledger_shows_per_slot_across_holes() {
        let (a, b) = ([1; 32], [2; 32]);
        let union = copies_by_slot(&records(vec![
            vec![(5, a), (5, a), (7, a), (6, b)],
            vec![(5, a), (9, b)],
        ]));
        assert_eq!(union[&a], BTreeMap::from([(5, 2), (7, 1)]));
        assert_eq!(union[&b], BTreeMap::from([(6, 1), (9, 1)]));
    }

    #[test]
    fn a_send_is_disrupted_when_its_window_meets_a_scope_of_its_target() {
        let needs = Scenario::new(Question::Protocol, 4)
            .seed(1)
            .slots(100)
            .scheme(Scheme::D33Secp)
            .source(Source::Mempool)
            .isolate(Slot(40)..Slot(75), 0)
            .txs([0], Offset::deadline(44)..Offset::deadline(52), 4)
            .needs()
            .expect("needs");
        let resolved: Vec<Resolved> = needs
            .scopes
            .iter()
            .map(|scope| Resolved {
                end: scope.end(needs.slots),
                anchors: BTreeMap::new(),
            })
            .collect();
        let by = |node, window| disrupting(&needs, &resolved, node, window).map(|s| s.from);
        assert_eq!(by(0, (30, 37)), None);
        assert_eq!(by(0, (30, 38)), Some(38));
        assert_eq!(by(0, (84, 90)), Some(38));
        assert_eq!(by(0, (85, 90)), None);
        assert_eq!(by(1, (40, 56)), None);
    }
}
