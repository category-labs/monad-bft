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

use monad_pq_api::{Metablock, Slot, chain_sync::BlockEntry};
use monad_pq_net::transport::REASSEMBLY_TIMEOUT;
use serde::Serialize;

use crate::{
    configgen::scheme_name,
    files::Tear,
    fragment_attack::{AttackTicks, Poisoned},
    known::{self, Failure},
    needs::{CatchUp, outages},
    offset::Offset,
    recorder::{VoteKey, era_of},
    rules::{FrameMatch, TIMER_RESOLUTION, release_gate},
    run_record::{
        FragmentCount, HubCounts, NodeFailure, OwnVote, PathMix, RunRecord, RunRecords,
        all_excluded,
    },
    scenario::{FragmentAttack, InjectFragment, Needs, Op, Outcome, Persist, Stores, WireAction},
    select::{Backend, Selection},
    telemetry::Telemetry,
    text::{declared_byzantine, list, nodes},
};

pub(crate) const RECOVERY_ALLOWANCE: u64 = 10;
pub(crate) const CATCH_UP_K: u64 = 10;
pub(crate) const IN_FLIGHT: u64 = 2;
const LISTED: usize = 8;

mod txs;

use txs::{TxReport, judge_txs};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Safety {
    Agreement,
    NoEquivocation,
    LostPersistRevote,
    TxCommitted,
    TxDuplicates,
}

impl fmt::Display for Safety {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Agreement => "agreement",
            Self::NoEquivocation => "no-equivocation",
            Self::LostPersistRevote => "lost-persist-revote",
            Self::TxCommitted => "tx-committed",
            Self::TxDuplicates => "tx-duplicates",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Until {
    Slot(u64),
    End,
    Anchored { bound: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Incarnations {
    pub from: u32,
    pub to: Option<u32>,
}

impl Incarnations {
    pub(crate) const ALL: Self = Self { from: 0, to: None };

    fn contains(&self, incarnation: u32) -> bool {
        incarnation >= self.from && self.to.is_none_or(|to| incarnation < to)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Anchoring {
    pub incarnations: Incarnations,
    pub bound: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Joined {
    pub at: u64,
    pub catch_up: CatchUp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Scope {
    pub nodes: Option<u64>,
    pub from: u64,
    pub until: Until,
    pub anchored_in: Option<Anchoring>,
    pub joined: Option<Joined>,
    pub by: String,
    pub why: String,
}

impl Scope {
    pub(crate) fn node(node: u64, from: u64, until: Until, by: String, why: String) -> Self {
        Self {
            nodes: Some(node),
            from,
            until,
            anchored_in: None,
            joined: None,
            by,
            why,
        }
    }

    pub(crate) fn every_node(from: u64, until: Until, by: String, why: String) -> Self {
        Self {
            nodes: None,
            from,
            until,
            anchored_in: None,
            joined: None,
            by,
            why,
        }
    }

    pub(crate) fn anchored_in(mut self, incarnations: Incarnations, bound: u64) -> Self {
        self.anchored_in = Some(Anchoring {
            incarnations,
            bound,
        });
        self
    }

    pub(crate) fn joined(mut self, at: Slot, catch_up: CatchUp) -> Self {
        self.joined = Some(Joined { at: at.0, catch_up });
        self
    }

    fn covers(&self, node: u64) -> bool {
        self.nodes.is_none_or(|covered| covered == node)
    }

    fn anchor(&self, record: &RunRecord, slots: u64) -> Option<Anchor> {
        let anchoring = self.anchored_in?;
        let slot = record
            .anchors
            .iter()
            .filter(|(incarnation, slot)| {
                anchoring.incarnations.contains(*incarnation) && slot.0 >= self.from
            })
            .map(|(_, slot)| slot.0)
            .next_back()?;
        let end = (slot < anchoring.bound).then(|| {
            let end = match self.until {
                Until::Slot(end) => end.max(slot + 1),
                Until::End => slots,
                Until::Anchored { .. } => slot + 1,
            };
            end.min(slots)
        });
        Some(Anchor { slot, end })
    }

    fn end(&self, slots: u64) -> u64 {
        let end = match self.until {
            Until::Slot(end) | Until::Anchored { bound: end } => end,
            Until::End => slots,
        };
        end.min(slots)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Anchor {
    pub slot: u64,
    pub end: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Resolved {
    pub end: u64,
    pub anchors: BTreeMap<u64, Anchor>,
}

impl Resolved {
    pub(crate) fn end_for(&self, node: u64) -> u64 {
        self.anchors
            .get(&node)
            .and_then(|anchor| anchor.end)
            .unwrap_or(self.end)
    }
}

impl fmt::Display for Scope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.nodes {
            None => f.write_str("every node")?,
            Some(node) => write!(f, "node {node}")?,
        }
        match self.until {
            Until::Slot(end) => write!(f, ", slots {}..{end}", self.from)?,
            Until::End => write!(f, ", slots {}..", self.from)?,
            Until::Anchored { bound } => write!(
                f,
                ", slots {}.. until it anchors (at most to {bound})",
                self.from
            )?,
        }
        write!(f, ", by {}: {}", self.by, self.why)
    }
}

fn spans(slots: impl IntoIterator<Item = u64>) -> Vec<(u64, u64)> {
    let mut spans: Vec<(u64, u64)> = Vec::new();
    for slot in slots {
        match spans.last_mut() {
            Some((_, end)) if *end == slot => *end = slot + 1,
            _ => spans.push((slot, slot + 1)),
        }
    }
    spans
}

fn span_len((from, to): &(u64, u64)) -> u64 {
    to - from
}

fn runs(slots: impl IntoIterator<Item = u64>) -> String {
    let runs = spans(slots);
    let count: u64 = runs.iter().map(span_len).sum();
    let shown = list(runs.iter().take(LISTED).map(|(first, end)| {
        if end - first == 1 {
            first.to_string()
        } else {
            format!("{first}..={}", end - 1)
        }
    }));
    if runs.len() > LISTED {
        format!("{shown}, .. ({count} slots in all)")
    } else {
        shown
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Violation {
    pub slot: u64,
    pub origins: Vec<Vec<u64>>,
    pub what: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let groups: Vec<String> = self
            .origins
            .iter()
            .map(|group| format!("{{{}}}", list(group)))
            .collect();
        write!(
            f,
            "slot {}: {} ({})",
            self.slot,
            self.what,
            groups.join(" vs ")
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct SafetyReport {
    pub oracle: Safety,
    pub compared: u64,
    pub empty: u64,
    pub violations: Vec<Violation>,
    pub exempt: Vec<Violation>,
    pub unjudged: Vec<String>,
}

impl SafetyReport {
    fn fired(&self) -> bool {
        !self.violations.is_empty()
    }

    fn unit(&self) -> &'static str {
        match self.oracle {
            Safety::Agreement => "slots finalized by two or more correct nodes",
            Safety::NoEquivocation | Safety::LostPersistRevote => {
                "vote keys of correct nodes (vote, path-vote, finalized, Coda prepare, vote1 and \
                 vote2; proposals are not covered)"
            }
            Safety::TxCommitted => {
                "txs judged committed at least once in time after a delivered send, over every \
                 node's ledger"
            }
            Safety::TxDuplicates => {
                "committed txs, a copy per block entry over every node's ledger"
            }
        }
    }

    fn by(&self) -> &'static str {
        match self.oracle {
            Safety::Agreement | Safety::NoEquivocation | Safety::LostPersistRevote => {
                "by origin (the sending node)"
            }
            Safety::TxCommitted | Safety::TxDuplicates => "by target",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Activation {
    pub step: String,
    pub activated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub torn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart: Option<Result<RestartReport, String>>,
    #[serde(skip)]
    pub stale_join: bool,
}

pub(crate) type Key = (u64, &'static str, u64);

fn key_of((slot, kind, view): VoteKey) -> Key {
    (slot.0, kind, view)
}

fn keys(keys: &[Key]) -> String {
    let shown = list(
        keys.iter()
            .take(LISTED)
            .map(|(slot, kind, view)| match view {
                0 => format!("slot {slot} {kind}"),
                view => format!("slot {slot} {kind} view {view}"),
            }),
    );
    if keys.len() > LISTED {
        format!("{shown}, .. ({} in all)", keys.len())
    } else {
        shown
    }
}

fn at_slots(keys: &[Key]) -> String {
    let slots: BTreeSet<u64> = keys.iter().map(|(slot, ..)| *slot).collect();
    format!("{} vote keys at slots {}", keys.len(), runs(slots))
}

fn a_vote(vote: &OwnVote) -> bool {
    vote.key.1 != "finalized"
}

fn unique(votes: impl IntoIterator<Item = VoteKey>) -> Vec<Key> {
    let keys: BTreeSet<Key> = votes.into_iter().map(key_of).collect();
    keys.into_iter().collect()
}

pub(crate) struct Decided {
    nodes: BTreeMap<u64, BTreeMap<u64, Offset>>,
}

impl Decided {
    fn of(records: &RunRecords, needs: &Needs) -> Self {
        let nodes = correct(needs).map(|node| {
            let decided = records.node(node).decided.iter();
            (node, decided.map(|(slot, at, _)| (slot.0, *at)).collect())
        });
        Self {
            nodes: nodes.collect(),
        }
    }

    fn peers(&self, node: u64) -> impl Iterator<Item = &BTreeMap<u64, Offset>> {
        let peers = self.nodes.iter().filter(move |(peer, _)| **peer != node);
        peers.map(|(_, decided)| decided)
    }

    fn final_up_to(&self, before: Offset) -> Option<u64> {
        let decided = self.nodes.values().flatten();
        let before = decided.filter(|(_, at)| **at < before);
        before.map(|(slot, _)| *slot).max()
    }

    fn peers_decided_before(&self, slot: u64, node: u64, before: Offset) -> usize {
        let at = self.peers(node).filter_map(|decided| decided.get(&slot));
        at.filter(|at| **at < before).count()
    }

    fn open_at_a_peer(&self, slot: u64, node: u64, at: Offset) -> bool {
        self.peers(node)
            .filter_map(|decided| decided.get(&slot))
            .any(|decided_at| *decided_at >= at)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Sent {
    pub keys: usize,
    pub slots: (u64, u64),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Eligibility {
    Sent { replayed: usize, fresh: usize },
    Conflicting { keys: usize },
    OpenAtBoot { slot: u64, final_up_to: Option<u64> },
    Never,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "check", rename_all = "kebab-case")]
pub(crate) enum RestartCheck {
    Hazard {
        eligibility: Eligibility,
        conflicting: Vec<Key>,
        while_open: Vec<Key>,
    },
    Lost {
        revotes: usize,
        while_open: Vec<Key>,
        already_final: Vec<Key>,
        held: bool,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct RestartReport {
    pub node: u64,
    pub incarnation: u32,
    pub booted: Offset,
    pub sent: BTreeMap<u32, Sent>,
    pub last_voted: Option<u64>,
    pub at_or_below: Vec<Key>,
    pub check: RestartCheck,
    #[serde(skip)]
    pub open_required: bool,
}

impl RestartReport {
    pub(crate) fn vacuous(&self) -> bool {
        matches!(
            self.check,
            RestartCheck::Hazard {
                eligibility: Eligibility::Never,
                ..
            }
        )
    }

    fn while_open(&self) -> &[Key] {
        match &self.check {
            RestartCheck::Hazard { while_open, .. } | RestartCheck::Lost { while_open, .. } => {
                while_open
            }
        }
    }

    fn never_eligible(&self) -> String {
        let node = self.node;
        match self.last_voted {
            Some(last) => {
                format!("node {node} was never eligible to vote again at or below slot {last}")
            }
            None => format!("node {node} sent no vote before the restart"),
        }
    }

    fn of(
        record: &RunRecord,
        node: u64,
        incarnation: u32,
        lost: bool,
        held: bool,
        open_required: bool,
        decided: &Decided,
    ) -> Result<Self, String> {
        let booted = *record.boots.get(&incarnation).ok_or_else(|| {
            format!("incarnation {incarnation} of node {node} has no recorded boot")
        })?;
        let lost_at = &record.lost_persist_at;
        let era = era_of(lost_at, incarnation - 1);
        let earlier: Vec<&OwnVote> = record
            .own_votes
            .iter()
            .filter(|vote| {
                vote.incarnation < incarnation && era_of(lost_at, vote.incarnation) == era
            })
            .collect();
        let mut sent = BTreeMap::new();
        for up_to in 0..=incarnation {
            let of_it = record
                .own_votes
                .iter()
                .filter(|vote| vote.incarnation == up_to);
            let keys = unique(of_it.map(|vote| vote.key));
            if let (Some(first), Some(last)) = (keys.first(), keys.last()) {
                let slots = (first.0, last.0);
                let keys = keys.len();
                sent.insert(up_to, Sent { keys, slots });
            }
        }
        let last_voted = earlier
            .iter()
            .filter(|vote| a_vote(vote))
            .map(|vote| vote.key.0.0)
            .max();
        let mut voted: BTreeMap<VoteKey, BTreeSet<usize>> = BTreeMap::new();
        for vote in &earlier {
            voted.entry(vote.key).or_default().insert(vote.value);
        }
        let new: Vec<&OwnVote> = record
            .own_votes
            .iter()
            .filter(|vote| vote.incarnation == incarnation)
            .collect();
        let below: Vec<&&OwnVote> = new
            .iter()
            .filter(|vote| a_vote(vote))
            .filter(|vote| last_voted.is_some_and(|last| vote.key.0.0 <= last))
            .collect();
        let at_or_below = unique(below.iter().map(|vote| vote.key));
        let differs = |vote: &&&OwnVote| {
            voted
                .get(&vote.key)
                .is_some_and(|values| values.iter().any(|value| *value != vote.value))
        };
        let revotes: Vec<&&OwnVote> = new.iter().filter(differs).collect();
        let check = if lost {
            let while_open = revotes
                .iter()
                .filter(|vote| decided.open_at_a_peer(vote.key.0.0, node, vote.at));
            let already_final = revotes
                .iter()
                .filter(|vote| decided.peers_decided_before(vote.key.0.0, node, vote.at) > 0);
            RestartCheck::Lost {
                revotes: unique(revotes.iter().map(|vote| vote.key)).len(),
                while_open: unique(while_open.map(|vote| vote.key)),
                already_final: unique(already_final.map(|vote| vote.key)),
                held,
            }
        } else {
            let replays = below.iter().filter(|vote| {
                voted
                    .get(&vote.key)
                    .is_some_and(|values| values.contains(&vote.value))
            });
            let replayed = unique(replays.map(|vote| vote.key)).len();
            let fresh = below.iter().filter(|vote| !voted.contains_key(&vote.key));
            let fresh = unique(fresh.map(|vote| vote.key)).len();
            let final_up_to = decided.final_up_to(booted);
            let open = earlier
                .iter()
                .filter(|vote| a_vote(vote))
                .map(|vote| vote.key.0.0)
                .filter(|slot| final_up_to.is_none_or(|up_to| *slot > up_to))
                .max();
            let conflicting = unique(revotes.iter().map(|vote| vote.key));
            let while_open = new
                .iter()
                .filter(|vote| a_vote(vote) && voted.contains_key(&vote.key))
                .filter(|vote| decided.open_at_a_peer(vote.key.0.0, node, vote.at));
            let while_open = unique(while_open.map(|vote| vote.key));
            let eligibility = match open {
                _ if !conflicting.is_empty() => Eligibility::Conflicting {
                    keys: conflicting.len(),
                },
                _ if replayed + fresh > 0 => Eligibility::Sent { replayed, fresh },
                Some(slot) => Eligibility::OpenAtBoot { slot, final_up_to },
                None => Eligibility::Never,
            };
            RestartCheck::Hazard {
                eligibility,
                conflicting,
                while_open,
            }
        };
        Ok(Self {
            node,
            incarnation,
            booted,
            sent,
            last_voted,
            at_or_below,
            check,
            open_required,
        })
    }
}

impl fmt::Display for RestartReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (node, incarnation) = (self.node, self.incarnation);
        let sent = self.sent.iter().map(|(up, sent)| {
            let (first, last) = sent.slots;
            format!(
                "incarnation {up} sent {} vote keys at slots {first}..={last}",
                sent.keys
            )
        });
        write!(
            f,
            "    own votes of node {node}: {}; incarnation {incarnation} booted at {:?}",
            list(sent),
            self.booted
        )?;
        let open = format!("milestone re-voted while open (node {node})");
        let final_ = format!("milestone re-voted a slot already final (node {node})");
        let Some(last) = self.last_voted else {
            writeln!(f, "; it sent no vote before the restart")?;
            let none = format!("vacuous: node {node} sent no vote before the restart");
            return match self.check {
                RestartCheck::Hazard { .. } => {
                    writeln!(f, "    restart-safety hazard: {none}")
                }
                RestartCheck::Lost { .. } => {
                    writeln!(f, "    {open}: {none}")?;
                    writeln!(f, "    {final_}: {none}")
                }
            };
        };
        let below = match self.at_or_below.len() {
            0 => "none".to_owned(),
            _ => at_slots(&self.at_or_below),
        };
        writeln!(
            f,
            "; its last vote before the restart was at slot {last}, and incarnation \
             {incarnation} sent votes at or below it: {below}"
        )?;
        match &self.check {
            RestartCheck::Hazard {
                eligibility,
                conflicting,
                while_open,
            } => {
                if self.open_required {
                    let state = match while_open.len() {
                        0 => "NOT reached, it replayed no vote key while the slot was open at a \
                              peer"
                            .to_owned(),
                        _ => format!("reached, {}", at_slots(while_open)),
                    };
                    writeln!(f, "    {open}: {state}")?;
                }
                let state = match eligibility {
                    Eligibility::Conflicting { .. } => format!(
                        "VIOLATED, eligible by a conflicting vote: it sent a different vote under \
                         {}",
                        keys(conflicting)
                    ),
                    Eligibility::Never => format!("vacuous: {}", self.never_eligible()),
                    Eligibility::Sent { replayed, fresh } => {
                        let replay = format!(
                            "by replay ({replayed} vote keys its persist held, re-sent unchanged)"
                        );
                        let fresh_vote =
                            format!("by a fresh vote ({fresh} vote keys it had not sent before)");
                        match (*replayed, *fresh) {
                            (_, 0) => format!("held; eligible {replay}"),
                            (0, _) => format!("held; eligible {fresh_vote}"),
                            _ => format!("held; eligible {replay} and {fresh_vote}"),
                        }
                    }
                    Eligibility::OpenAtBoot { slot, final_up_to } => {
                        let up_to = match final_up_to {
                            Some(up_to) => {
                                format!("above slot {up_to}, the highest final at any correct node")
                            }
                            None => "above every slot final at a correct node".to_owned(),
                        };
                        format!(
                            "held; eligible: slot {slot}, which node {node} voted on before the \
                             restart, was {up_to} when incarnation {incarnation} booted"
                        )
                    }
                };
                writeln!(f, "    restart-safety hazard (node {node}): {state}")
            }
            RestartCheck::Lost {
                revotes,
                while_open,
                already_final,
                held,
            } => {
                let state = match (while_open.len(), held) {
                    (0, true) => format!("NOT reached, of {revotes} re-voted keys"),
                    (0, false) => format!(
                        "NOT reached, of {revotes} re-voted keys; forcing it needs \
                         .hold_until(..) and .expect_open_revote({node})"
                    ),
                    _ => format!(
                        "reached, {} (of {revotes} re-voted keys)",
                        at_slots(while_open)
                    ),
                };
                writeln!(f, "    {open}: {state}")?;
                let state = match already_final.len() {
                    0 => format!("NOT reached, of {revotes} re-voted keys"),
                    _ => format!(
                        "reached, {} (of {revotes} re-voted keys)",
                        at_slots(already_final)
                    ),
                };
                writeln!(f, "    {final_}: {state}")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct WireRule {
    pub rule: String,
    pub action: WireAction,
    pub count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub released: Option<Released>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub overtakes: Option<u64>,
    #[serde(skip)]
    pub frames: Option<FrameMatch>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Released {
    pub by_trigger: u64,
    pub by_after: u64,
    pub by_cap: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Injected {
    pub op: String,
    pub messages: u64,
    pub delivered: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct FragmentReport {
    pub op: String,
    pub kind: FragmentAttack,
    pub claimed: u64,
    pub ticks: AttackTicks,
    pub poisoned: Poisoned,
    pub activated_at: BTreeMap<u64, u64>,
    pub arrived: u64,
    pub reassembled: u64,
    pub tail_end: Option<u64>,
    pub claimed_incarnation: u32,
    pub victims: Vec<VictimSlots>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct VictimSlots {
    pub node: u64,
    pub slots: (u64, u64),
    pub finalized: u64,
}

impl FragmentReport {
    pub(crate) fn activated(&self) -> bool {
        self.poisoned.activated > 0
    }

    fn unaffected(&self) -> Vec<u64> {
        let victims = self.activated_at.iter();
        victims
            .filter(|(_, activated)| **activated == 0)
            .map(|(victim, _)| *victim)
            .collect()
    }

    fn of(inject: &InjectFragment, count: &FragmentCount, slots: u64) -> Self {
        let ticks = count.ticks;
        let window_end = inject.slots().1 + RECOVERY_ALLOWANCE;
        let tail_end = ticks.target.map(|_| match ticks.spent_at {
            Some(at) => {
                let expired = at + REASSEMBLY_TIMEOUT.as_duration();
                (expired.slot() + 1 + RECOVERY_ALLOWANCE).max(window_end)
            }
            None => slots.max(window_end),
        });
        Self {
            op: inject.to_string(),
            kind: inject.kind,
            claimed: inject.claimed,
            ticks,
            poisoned: count.poisoned,
            activated_at: count.activated_at.clone(),
            arrived: count.arrived,
            reassembled: count.reassembled,
            tail_end,
            claimed_incarnation: count.claimed_incarnation,
            victims: Vec::new(),
        }
    }

    fn tail_past_end(&self, slots: u64) -> Option<String> {
        let end = self.tail_end?;
        let (op, claimed) = (&self.op, self.claimed);
        let restarted = self
            .ticks
            .target
            .filter(|(incarnation, _)| *incarnation < self.claimed_incarnation);
        match self.ticks.spent_at {
            None if restarted.is_some() => Some(format!(
                "{op}: node {claimed} restarted after its last poisoned id was observed, as \
                 incarnation {}, so it never spent that id, which stays lethal at the victims: \
                 their scope runs to the end of the run and the floor cannot judge them after \
                 the window",
                self.claimed_incarnation
            )),
            None => Some(format!(
                "{op}: node {claimed} never spent its last poisoned id, which stays lethal at the \
                 victims, so their scope runs to the end of the run and the floor cannot judge \
                 them after the window"
            )),
            Some(at) if end >= slots => Some(format!(
                "{op}: node {claimed} spent its last poisoned id at {at:?}, and the reassembly \
                 timeout and the recovery allowance after it run the victims' scope to slot \
                 {end}, past the run's end at slot {slots}"
            )),
            Some(_) => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Anchored {
    pub node: u64,
    pub joined_at: u64,
    pub by: CatchUp,
    pub bound: u64,
    pub anchor: Option<Anchor>,
}

impl Anchored {
    fn held(&self) -> bool {
        match self.by {
            CatchUp::ChainSync => self.anchor.is_none(),
            CatchUp::Either | CatchUp::StateSync => {
                self.anchor.is_some_and(|anchor| anchor.end.is_some())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct FloorNode {
    pub judged: Vec<(u64, u64)>,
    pub missing: Vec<u64>,
}

impl FloorNode {
    pub(crate) fn checked(&self) -> u64 {
        self.judged.iter().map(span_len).sum()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FloorStatus {
    Held,
    Failed,
    Skipped,
    Reported,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Floor {
    pub status: FloorStatus,
    pub nodes: BTreeMap<u64, FloorNode>,
    pub scopes: Vec<Resolved>,
}

impl Floor {
    pub(crate) fn checked(&self) -> u64 {
        self.nodes.values().map(FloorNode::checked).sum()
    }

    fn missing(&self) -> impl Iterator<Item = (&u64, &FloorNode)> {
        self.nodes
            .iter()
            .filter(|(_, node)| !node.missing.is_empty())
    }

    fn judged(&self) -> Vec<(&[(u64, u64)], Vec<u64>)> {
        let mut judged: Vec<(&[(u64, u64)], Vec<u64>)> = Vec::new();
        for (node, floor) in &self.nodes {
            match judged.iter_mut().find(|(spans, _)| *spans == floor.judged) {
                Some((_, nodes)) => nodes.push(*node),
                None => judged.push((&floor.judged, vec![*node])),
            }
        }
        judged
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct ScopeMix {
    pub by: String,
    pub slots: (u64, u64),
    pub nodes: BTreeMap<u64, PathMix>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "verdict", rename_all = "kebab-case")]
pub(crate) enum Final {
    Pass,
    SafetyPassLivenessNotJudged {
        scoped_out_by: Vec<String>,
    },
    Fail {
        causes: Vec<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        known: Option<&'static str>,
    },
    ExpectedViolationObserved {
        oracles: Vec<Safety>,
    },
    Characterized,
    Vacuous {
        reasons: Vec<String>,
    },
    Inconclusive {
        reasons: Vec<String>,
    },
}

impl Final {
    pub(crate) fn passed(&self) -> bool {
        matches!(
            self,
            Self::Pass
                | Self::SafetyPassLivenessNotJudged { .. }
                | Self::ExpectedViolationObserved { .. }
                | Self::Characterized
        )
    }

    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::SafetyPassLivenessNotJudged { .. } => "safety-pass-liveness-not-judged",
            Self::Fail { .. } => "fail",
            Self::ExpectedViolationObserved { .. } => "expected-violation-observed",
            Self::Characterized => "characterized",
            Self::Vacuous { .. } => "vacuous",
            Self::Inconclusive { .. } => "inconclusive",
        }
    }

    pub(crate) fn reasons(&self) -> Vec<String> {
        match self {
            Self::Fail {
                causes: reasons, ..
            }
            | Self::Vacuous { reasons }
            | Self::Inconclusive { reasons } => reasons.clone(),
            _ => Vec::new(),
        }
    }
}

impl fmt::Display for Final {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pass => f.write_str("pass"),
            Self::SafetyPassLivenessNotJudged { scoped_out_by } => write!(
                f,
                "safety pass; liveness NOT judged (every (node, slot) scoped out by {})",
                list(scoped_out_by)
            ),
            Self::Fail { causes, known } => {
                f.write_str("fail")?;
                if let Some(issue) = known.and_then(known::issue) {
                    write!(
                        f,
                        " (known {} — {}; pinned by {})",
                        issue.id, issue.summary, issue.pinned_test
                    )?;
                }
                write!(f, ": {}", causes.join("; "))
            }
            Self::ExpectedViolationObserved { oracles } => {
                write!(f, "expected-violation-observed: {}", list(oracles))
            }
            Self::Characterized => f.write_str("characterized"),
            Self::Vacuous { reasons } => write!(f, "vacuous: {}", reasons.join("; ")),
            Self::Inconclusive { reasons } => {
                write!(f, "inconclusive: {}", reasons.join("; "))
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct Verdict {
    pub selection: Selection,
    pub safety: Vec<SafetyReport>,
    pub ops: Vec<Activation>,
    pub wire_rules: Vec<WireRule>,
    pub injected: Vec<Injected>,
    pub fragments: Vec<FragmentReport>,
    pub txs: Vec<TxReport>,
    pub anchored: Vec<Anchored>,
    pub floor: Floor,
    pub path_mix: BTreeMap<u64, PathMix>,
    pub scope_mix: Vec<ScopeMix>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub byzantine_failures: Vec<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub hub: BTreeMap<u64, HubCounts>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub unmeasured: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub telemetry: Option<Telemetry>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downgraded_known: Option<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub check_panics: Vec<String>,
    pub result: Final,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Axes {
    pub floor: FloorStatus,
    pub expected_observed: Option<bool>,
    pub check_panics: Vec<String>,
}

impl Verdict {
    pub(crate) fn axes(&self) -> Axes {
        let needs = &self.selection.needs;
        let expecting = matches!(needs.outcome, Outcome::ExpectViolation(_));
        Axes {
            floor: self.floor.status,
            expected_observed: expecting.then(|| {
                expected(needs.outcome)
                    .into_iter()
                    .any(|expectation| observed(&self.safety, expectation))
            }),
            check_panics: self.check_panics.clone(),
        }
    }

    pub(crate) fn safety_violated(&self) -> bool {
        !violated(&self.selection.needs, &self.safety).is_empty()
    }

    pub(crate) fn failed_beyond_the_floor(&self) -> bool {
        matches!(self.result, Final::Fail { .. }) && !self.floor_only()
    }

    pub(crate) fn floor_only(&self) -> bool {
        matches!(&self.result, Final::Fail { causes, .. }
            if floor_only(causes, &self.floor, &self.selection.needs, &self.safety))
    }

    pub(crate) fn distorted(&self) -> bool {
        self.telemetry
            .as_ref()
            .is_some_and(|telemetry| telemetry.distorted.is_some())
    }

    pub(crate) fn distorted_floor(&self) -> bool {
        matches!(self.result, Final::Inconclusive { .. }) && self.floor_failed() && self.distorted()
    }

    pub(crate) fn floor_failed(&self) -> bool {
        self.floor.status == FloorStatus::Failed
    }

    pub(crate) fn known(&self) -> Option<&'static str> {
        match self.result {
            Final::Fail { known, .. } => known,
            _ => self.downgraded_known,
        }
    }

    fn report(&self, oracle: Safety) -> Option<&SafetyReport> {
        report(&self.safety, oracle)
    }

    fn lost_persist_revotes(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let exempt = self
            .report(Safety::NoEquivocation)
            .map_or(&[][..], |report| &report.exempt[..]);
        let expected = expected(self.selection.needs.outcome).contains(&Safety::LostPersistRevote);
        let state = match (expected, exempt.is_empty()) {
            (false, true) => return Ok(()),
            (false, false) => "characterized, exempt from no-equivocation",
            (true, false) => "observed, as expected",
            (true, true) => "NOT observed, and expected",
        };
        writeln!(
            f,
            "  {}: {state}, {} vote keys",
            Safety::LostPersistRevote,
            exempt.len()
        )?;
        let mut revoted: BTreeMap<&[u64], BTreeSet<u64>> = BTreeMap::new();
        for violation in exempt {
            for origin in &violation.origins {
                revoted.entry(origin).or_default().insert(violation.slot);
            }
        }
        for (origins, slots) in revoted {
            writeln!(
                f,
                "    {} re-voted across a restart over lost persist, at slot {}",
                nodes(origins),
                runs(slots)
            )?;
        }
        Ok(())
    }
}

pub(crate) struct Judged<'a>(&'a Verdict);

impl Verdict {
    pub(crate) fn judged(&self) -> Judged<'_> {
        Judged(self)
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", self.selection, self.judged())
    }
}

impl fmt::Display for Judged<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let verdict = self.0;
        let needs = &verdict.selection.needs;
        writeln!(f, "  outcome: {}", needs.outcome)?;
        if !needs.byzantine.is_empty() {
            writeln!(
                f,
                "  byzantine (left out of the safety oracles): {}",
                list(&needs.byzantine)
            )?;
        }
        for failure in &verdict.byzantine_failures {
            writeln!(f, "    {failure}")?;
        }
        let expected = expected(needs.outcome);
        for report in &verdict.safety {
            let state = match (report.fired(), report.exempt.len()) {
                (true, _) if expected.contains(&report.oracle) => {
                    "VIOLATED, as expected".to_owned()
                }
                (true, _) if !judges(needs, report.oracle) => {
                    "missed, reported, not judged in this outcome mode".to_owned()
                }
                (true, _) => "VIOLATED".to_owned(),
                (false, 0) => "held".to_owned(),
                (false, exempt) => format!("held, {exempt} exempt re-votes"),
            };
            let empty = match report.empty {
                0 => String::new(),
                empty if empty == report.compared => {
                    ", all empty (every lane excluded): agreement over empty blocks".to_owned()
                }
                empty => format!(", {empty} of them empty (every lane excluded)"),
            };
            let state = match report.oracle {
                Safety::TxDuplicates if needs.max_duplicate_commits.is_none() => {
                    "characterized, no .max_duplicate_commits".to_owned()
                }
                _ => state,
            };
            writeln!(
                f,
                "  safety {}: {state}; over {} {}{empty}, {}",
                report.oracle,
                report.compared,
                report.unit(),
                report.by()
            )?;
            for violation in &report.violations {
                writeln!(f, "    {violation}")?;
            }
            for why in &report.unjudged {
                writeln!(f, "    unjudged: {why}")?;
            }
        }
        verdict.lost_persist_revotes(f)?;
        writeln!(
            f,
            "  safety finalization: at most one per slot per node, held in step (a second, \
             different one is a node failure)"
        )?;
        for op in &verdict.ops {
            let state = if op.activated {
                "activated"
            } else {
                "NOT activated"
            };
            match &op.torn {
                Some(torn) => writeln!(f, "  op {}: {state}; {torn}", op.step)?,
                None => writeln!(f, "  op {}: {state}", op.step)?,
            }
            match &op.restart {
                Some(Ok(restart)) => write!(f, "{restart}")?,
                Some(Err(why)) => writeln!(f, "    restart report: NONE, {why}")?,
                None => {}
            }
        }
        let counted = match verdict.selection.backend {
            Backend::Sim if verdict.selection.needs.sim_transport.is_none() => "messages",
            Backend::Sim | Backend::InProcess | Backend::Udp => "datagrams",
        };
        for rule in &verdict.wire_rules {
            let past = rule.action.past();
            let state = match (rule.count, rule.released) {
                (0, _) => format!("{past} NOTHING"),
                (count, None) => match rule.overtakes {
                    Some(overtakes) => format!(
                        "{past} {count} {counted}: {overtakes} planned to overtake an earlier one \
                         on their link by at least {:?} (max({TIMER_RESOLUTION:?}, Δ/20))",
                        release_gate(verdict.selection.needs.delta())
                    ),
                    None => format!("{past} {count} {counted}"),
                },
                (count, Some(released)) => format!(
                    "{past} {count} {counted}: {} across its trigger, {} matched after it fired, \
                     {} released at its cap",
                    released.by_trigger, released.by_after, released.by_cap
                ),
            };
            writeln!(f, "  wire rule {}: {state}", rule.rule)?;
        }
        for injected in &verdict.injected {
            let delivered = match injected.delivered {
                0 => "NOTHING".to_owned(),
                count => count.to_string(),
            };
            let accepted = match injected.accepted {
                Some(0) if injected.delivered > 0 => {
                    "; the transport dropped all of them".to_owned()
                }
                Some(accepted) => format!("; the transport handed {accepted} to the node"),
                None => String::new(),
            };
            writeln!(
                f,
                "  op {}: delivered {delivered} of {} messages to a live recipient{accepted}",
                injected.op, injected.messages
            )?;
        }
        for report in &verdict.fragments {
            let (op, claimed, poisoned) = (&report.op, report.claimed, &report.poisoned);
            let per_victim = list(
                report
                    .activated_at
                    .iter()
                    .map(|(victim, activated)| format!("node {victim}: {activated}")),
            );
            writeln!(
                f,
                "  op {op}: {} refresh ticks, {} with an observed id of node {claimed}; poisoned \
                 {} ids at the victims with {} forged datagrams; activated {} ({}; \
                 {per_victim}), {} other kills, {} reassembled honestly anyway, {} completed by a \
                 forged fragment; after the final expiry {} messages of node {claimed} \
                 incomplete, {} with every honest fragment received",
                report.ticks.ticks,
                report.ticks.observed,
                poisoned.ids,
                poisoned.datagrams,
                poisoned.activated,
                activation(report.kind),
                poisoned.other_kills,
                poisoned.honest_completions,
                poisoned.forged_completions,
                poisoned.incomplete,
                poisoned.fully_received
            )?;
            let tail = match (report.tail_end, report.ticks.spent_at) {
                (None, _) => "no id was poisoned".to_owned(),
                (Some(end), Some(at)) => format!(
                    "node {claimed} spent its last poisoned id at {at:?}, so the victims' scope \
                     runs to slot {end}"
                ),
                (Some(_), None) => format!(
                    "node {claimed} never spent its last poisoned id, so the victims' scope runs \
                     to the end"
                ),
            };
            let victims = report.victims.iter().map(|victim| {
                let (from, to) = victim.slots;
                format!(
                    "node {} finalized {} of slots {from}..{to}",
                    victim.node, victim.finalized
                )
            });
            writeln!(f, "    poison tail: {tail}; victims: {}", list(victims))?;
        }
        for report in &verdict.txs {
            write!(f, "{report}")?;
        }
        for milestone in &verdict.anchored {
            let (node, joined_at) = (milestone.node, milestone.joined_at);
            let bound = milestone.bound;
            match (milestone.by, milestone.anchor) {
                (CatchUp::Either | CatchUp::StateSync, Some(Anchor { slot, end: Some(_) })) => {
                    writeln!(
                        f,
                        "  milestone anchored(node {node}): reached, latest anchor at slot {slot}"
                    )?
                }
                (CatchUp::Either | CatchUp::StateSync, Some(Anchor { slot, end: None })) => {
                    writeln!(
                        f,
                        "  milestone anchored(node {node}): NOT reached by its bound {bound} (joined \
                     at slot {joined_at}, anchored at slot {slot})"
                    )?
                }
                (CatchUp::Either | CatchUp::StateSync, None) => writeln!(
                    f,
                    "  milestone anchored(node {node}): NOT reached (joined at slot {joined_at}, \
                     bound {bound})"
                )?,
                (CatchUp::ChainSync, None) => writeln!(
                    f,
                    "  milestone chain-synced(node {node}): held, no State Sync anchor since its \
                     join at slot {joined_at}"
                )?,
                (CatchUp::ChainSync, Some(Anchor { slot, .. })) => writeln!(
                    f,
                    "  milestone chain-synced(node {node}): NOT held, it State Synced at slot \
                     {slot} (joined at slot {joined_at})"
                )?,
            }
        }
        let floor = &verdict.floor;
        let status = match floor.status {
            FloorStatus::Held => "held",
            FloorStatus::Failed => "FAILED",
            FloorStatus::Skipped => "NOT judged: every (node, slot) of the run is scoped out",
            FloorStatus::Reported => "reported, not judged in this outcome mode",
        };
        writeln!(
            f,
            "  liveness floor (every judged (node, slot) has a block by the run's end, on any \
             path): {status}; {} (node, slot) checked of slots 0..{}",
            floor.checked(),
            needs.slots
        )?;
        for (judged, ids) in floor.judged() {
            if judged.is_empty() {
                writeln!(f, "    {}: no slot judged", nodes(ids))?;
            } else {
                let judged = judged.iter().map(|(from, to)| format!("{from}..{to}"));
                writeln!(f, "    {}: judged at slots {}", nodes(ids), list(judged))?;
            }
        }
        for (scope, resolved) in needs.scopes.iter().zip(&floor.scopes) {
            write!(f, "    scoped out: {scope}")?;
            for (node, anchor) in &resolved.anchors {
                let whose = match scope.nodes {
                    Some(_) => String::new(),
                    None => format!("node {node} "),
                };
                match (scope.until, anchor.end, scope.anchored_in) {
                    (Until::Anchored { .. }, Some(end), _) => write!(
                        f,
                        "; anchored at slot {}, so slots {}..{end}",
                        anchor.slot, scope.from
                    )?,
                    (_, Some(end), _) if end > resolved.end => write!(
                        f,
                        "; {whose}extended to slot {end} by its State Sync anchor at slot {}, \
                         below which it emits nothing",
                        anchor.slot
                    )?,
                    (_, None, Some(anchoring)) => write!(
                        f,
                        "; {whose}anchored at slot {}, past the bound of slot {}, so the anchor \
                         does not extend the scope",
                        anchor.slot, anchoring.bound
                    )?,
                    _ => {}
                }
            }
            writeln!(f)?;
        }
        for (node, missing) in floor.missing() {
            writeln!(
                f,
                "    node {node} finalized no block at slot {}",
                runs(missing.missing.iter().copied())
            )?;
        }
        for (node, mix) in &verdict.path_mix {
            writeln!(f, "  path mix node {node}: {mix}")?;
        }
        for (node, counts) in &verdict.hub {
            writeln!(f, "  hub node {node}: {counts}")?;
        }
        for scoped in &verdict.scope_mix {
            let (from, to) = scoped.slots;
            writeln!(
                f,
                "  path mix decided between the deadlines of slots {from} and {to} (scoped out by \
                 {}):",
                scoped.by
            )?;
            for (node, mix) in &scoped.nodes {
                writeln!(f, "    node {node}: {mix}")?;
            }
        }
        for why in &verdict.unmeasured {
            writeln!(f, "  unmeasured: {why}")?;
        }
        if let Some(telemetry) = &verdict.telemetry {
            writeln!(f, "{telemetry}")?;
        }
        write!(f, "  oracle verdict: {}", verdict.result)?;
        let unexercised = verdict
            .ops
            .iter()
            .filter(|op| !op.stale_join)
            .filter(|op| matches!(&op.restart, Some(Ok(restart)) if restart.vacuous()));
        let unexercised: Vec<&str> = unexercised.map(|op| op.step.as_str()).collect();
        if needs.outcome == Outcome::Assert && verdict.result.passed() && !unexercised.is_empty() {
            write!(
                f,
                "; the restart-safety hazard is vacuous, NOT passed, at {}",
                list(unexercised)
            )?;
        }
        Ok(())
    }
}

fn report(safety: &[SafetyReport], oracle: Safety) -> Option<&SafetyReport> {
    safety.iter().find(|report| report.oracle == oracle)
}

fn correct(needs: &Needs) -> impl Iterator<Item = u64> + '_ {
    (0..needs.nodes).filter(|node| !needs.byzantine.contains(node))
}

fn disagreement<T: PartialEq>(slot: Slot, values: Vec<(u64, T)>, what: &str) -> Option<Violation> {
    let mut groups: Vec<(T, Vec<u64>)> = Vec::new();
    for (node, value) in values {
        match groups.iter_mut().find(|(agreed, _)| *agreed == value) {
            Some((_, nodes)) => nodes.push(node),
            None => groups.push((value, vec![node])),
        }
    }
    if groups.len() < 2 {
        return None;
    }
    let mut origins: Vec<Vec<u64>> = groups.into_iter().map(|(_, nodes)| nodes).collect();
    origins.sort_by_key(|group| std::cmp::Reverse(group.len()));
    Some(Violation {
        slot: slot.0,
        origins,
        what: what.to_owned(),
    })
}

fn agreement(records: &RunRecords, needs: &Needs) -> SafetyReport {
    let mut blocks: BTreeMap<Slot, Vec<(u64, BlockEntry)>> = BTreeMap::new();
    let mut commits: BTreeMap<Slot, Vec<(u64, Metablock)>> = BTreeMap::new();
    for node in correct(needs) {
        let record = records.node(node);
        for (slot, entry) in &record.blocks {
            blocks.entry(*slot).or_default().push((node, entry.clone()));
        }
        for (slot, metablock) in &record.commits {
            commits
                .entry(*slot)
                .or_default()
                .push((node, metablock.clone()));
        }
    }
    let mut shared: BTreeSet<Slot> = BTreeSet::new();
    shared.extend(
        blocks
            .iter()
            .filter(|(_, v)| v.len() > 1)
            .map(|(slot, _)| *slot),
    );
    shared.extend(
        commits
            .iter()
            .filter(|(_, v)| v.len() > 1)
            .map(|(slot, _)| *slot),
    );
    let compared = shared.len() as u64;
    let empty = shared
        .iter()
        .filter(|slot| {
            let blocks = blocks
                .get(slot)
                .is_none_or(|values| values.iter().all(|(_, entry)| all_excluded(&entry.entries)));
            let commits = commits
                .get(slot)
                .is_none_or(|values| values.iter().all(|(_, metablock)| all_excluded(metablock)));
            blocks && commits
        })
        .count() as u64;
    let mut violations: Vec<Violation> = blocks
        .into_iter()
        .filter_map(|(slot, values)| disagreement(slot, values, "different block entries"))
        .collect();
    violations.extend(
        commits
            .into_iter()
            .filter_map(|(slot, values)| disagreement(slot, values, "different Cadence commits")),
    );
    violations.sort_by_key(|violation| violation.slot);
    SafetyReport {
        oracle: Safety::Agreement,
        compared,
        empty,
        violations,
        exempt: Vec::new(),
        unjudged: Vec::new(),
    }
}

fn equivocation(records: &RunRecords, needs: &Needs) -> SafetyReport {
    let mut compared = 0;
    let mut violations = Vec::new();
    let mut exempt = Vec::new();
    let mut unjudged = Vec::new();
    for node in correct(needs) {
        let record = records.node(node);
        compared += record.own_vote_keys();
        if let Some(why) = &record.unseen_votes {
            unjudged.push(format!("node {node}: {why}"));
        }
        for equivocated in &record.equivocations {
            let (sent, kind) = (equivocated.sent, equivocated.kind);
            let what = match equivocated.view {
                0 => format!("{sent} different {kind} messages"),
                view => format!("{sent} different {kind} messages in view {view}"),
            };
            let violation = Violation {
                slot: equivocated.slot.0,
                origins: vec![vec![node]],
                what,
            };
            if equivocated.within_persist {
                violations.push(violation);
            } else {
                exempt.push(violation);
            }
        }
    }
    SafetyReport {
        oracle: Safety::NoEquivocation,
        compared,
        empty: 0,
        violations,
        exempt,
        unjudged,
    }
}

fn activations(records: &RunRecords, needs: &Needs) -> Vec<Activation> {
    let decided = Decided::of(records, needs);
    let held = needs
        .wire_rules
        .iter()
        .zip(&records.wire_counts)
        .any(|(rule, count)| rule.action == WireAction::Hold && count.by_trigger > 0);
    let mut ups: BTreeMap<u64, u32> = BTreeMap::new();
    let mut downs: BTreeMap<u64, u32> = BTreeMap::new();
    let mut incarnations: BTreeMap<u64, u32> = BTreeMap::new();
    let mut activations = Vec::new();
    for step in &needs.schedule {
        let node = step.op.node();
        let record = records.node(node);
        let (crashes, restarts) = (record.crashes, record.restarts);
        let bump = |counts: &mut BTreeMap<u64, u32>| {
            let count = counts.entry(node).or_default();
            *count += 1;
            *count
        };
        let stale = matches!(
            step.op,
            Op::Join {
                stores: Stores::Stale { .. },
                ..
            }
        );
        let previous = incarnations.get(&node).copied().unwrap_or(0);
        let next_up = booted_after(record, previous, Offset::deadline(step.at.0));
        let torn = torn_tails_of(&step.op, record, next_up);
        let activated = match &step.op {
            Op::Crash { .. } => crashes >= bump(&mut downs),
            Op::Restart { .. } | Op::Join { .. } => {
                incarnations.insert(node, next_up);
                let crashed = !stale || crashes >= bump(&mut downs);
                crashed
                    && restarts >= bump(&mut ups)
                    && torn.as_ref().is_none_or(|(dropped, _)| *dropped)
            }
        };
        let lost = match &step.op {
            Op::Restart { persist, .. } => Some(matches!(persist, Persist::Lost)),
            Op::Join { .. } if stale => Some(false),
            Op::Crash { .. } | Op::Join { .. } => None,
        };
        let restart = lost
            .filter(|_| activated && !needs.byzantine.contains(&node))
            .map(|lost| {
                let required = needs.open_revotes.contains(&node);
                RestartReport::of(record, node, next_up, lost, held, required, &decided)
            });
        activations.push(Activation {
            step: step.to_string(),
            activated,
            torn: torn.map(|(_, described)| described),
            restart,
            stale_join: stale,
        });
    }
    activations
}

// unscheduled restarts (a sim crash_on_send hatch) also take incarnations
fn booted_after(record: &RunRecord, previous: u32, from: Offset) -> u32 {
    record
        .boots
        .range(previous + 1..)
        .find(|(_, booted)| **booted >= from)
        .map_or(previous + 1, |(incarnation, _)| *incarnation)
}

fn torn_tails_of(op: &Op, record: &RunRecord, incarnation: u32) -> Option<(bool, String)> {
    let Op::Restart {
        persist: Persist::Torn { logs },
        ..
    } = op
    else {
        return None;
    };
    let mut all_dropped = true;
    let described = logs
        .iter()
        .map(|log| {
            let tear = record
                .tears
                .iter()
                .find(|torn| torn.incarnation == incarnation && torn.log == *log)
                .map(|torn| torn.tear);
            let dropped: u64 = record
                .torn_tails
                .iter()
                .filter(|tail| tail.incarnation == incarnation && tail.log == *log)
                .map(|tail| tail.dropped)
                .sum();
            all_dropped &= dropped > 0;
            let tear = match tear {
                Some(Tear::Unsynced { records }) => {
                    format!("{records} unsynced records cut mid-record (unsynced writes lost)")
                }
                Some(Tear::Appended) => {
                    "no unsynced records, a partial record appended (garbage tail only)".to_owned()
                }
                None => "nothing torn".to_owned(),
            };
            let boot = match dropped {
                0 => "kept no torn tail at boot".to_owned(),
                dropped => format!("dropped a {dropped}-byte torn tail at boot"),
            };
            format!("{}: {tear}, {boot}", log.file_name())
        })
        .collect::<Vec<_>>()
        .join("; ");
    Some((all_dropped, described))
}

fn anchored(needs: &Needs, resolved: &[Resolved]) -> Vec<Anchored> {
    needs
        .scopes
        .iter()
        .zip(resolved)
        .filter_map(|(scope, resolved)| {
            let joined = scope.joined?;
            let node = scope.nodes?;
            Some(Anchored {
                node,
                joined_at: joined.at,
                by: joined.catch_up,
                bound: scope.anchored_in?.bound,
                anchor: resolved.anchors.get(&node).copied(),
            })
        })
        .collect()
}

fn resolve(records: &RunRecords, needs: &Needs) -> Vec<Resolved> {
    needs
        .scopes
        .iter()
        .map(|scope| Resolved {
            end: scope.end(needs.slots),
            anchors: (0..needs.nodes)
                .filter(|node| scope.covers(*node))
                .filter_map(|node| Some((node, scope.anchor(records.node(node), needs.slots)?)))
                .collect(),
        })
        .collect()
}

fn floor(records: &RunRecords, needs: &Needs, scopes: Vec<Resolved>) -> Floor {
    let mut nodes = BTreeMap::new();
    for node in 0..needs.nodes {
        let exempt: Vec<(u64, u64)> = needs
            .scopes
            .iter()
            .zip(&scopes)
            .filter(|(scope, _)| scope.covers(node))
            .map(|(scope, resolved)| (scope.from, resolved.end_for(node)))
            .collect();
        let judged = (0..needs.slots).filter(|slot| {
            !exempt
                .iter()
                .any(|(start, end)| (*start..*end).contains(slot))
        });
        let judged: Vec<u64> = judged.collect();
        let blocks = &records.node(node).blocks;
        let missing = judged
            .iter()
            .copied()
            .filter(|slot| !blocks.contains_key(&Slot(*slot)))
            .collect();
        nodes.insert(
            node,
            FloorNode {
                judged: spans(judged),
                missing,
            },
        );
    }
    let mut floor = Floor {
        status: FloorStatus::Reported,
        nodes,
        scopes,
    };
    if needs.outcome == Outcome::Assert {
        floor.status = if floor.checked() == 0 {
            FloorStatus::Skipped
        } else if floor.missing().next().is_some() {
            FloorStatus::Failed
        } else {
            FloorStatus::Held
        };
    }
    floor
}

struct FragmentView<'a> {
    reports: &'a [FragmentReport],
    host_failed: BTreeSet<u64>,
}

impl<'a> FragmentView<'a> {
    fn new(reports: &'a [FragmentReport], records: &RunRecords) -> Self {
        let host_failed = (0..)
            .zip(&records.nodes)
            .filter(|(_, record)| {
                record.failures.iter().any(|failure| {
                    matches!(failure, NodeFailure::Host(_) | NodeFailure::Panicked { .. })
                })
            })
            .map(|(node, _)| node)
            .collect();
        Self {
            reports,
            host_failed,
        }
    }
}

fn vacuity(
    needs: &Needs,
    safety: &[SafetyReport],
    ops: &[Activation],
    wire_rules: &[WireRule],
    injected: &[Injected],
    fragments: &FragmentView<'_>,
    anchored: &[Anchored],
) -> Vec<String> {
    let mut reasons = Vec::new();
    let compared_nothing = |report: &&SafetyReport| {
        report.compared == 0 && !matches!(report.oracle, Safety::TxCommitted | Safety::TxDuplicates)
    };
    for report in safety.iter().filter(compared_nothing) {
        reasons.push(format!(
            "{} compared nothing: no {}",
            report.oracle,
            report.unit()
        ));
    }
    for op in ops.iter().filter(|op| !op.activated) {
        reasons.push(format!("{} never took effect", op.step));
    }
    for rule in wire_rules.iter().filter(|rule| rule.count == 0) {
        let why = match rule.frames {
            Some(FrameMatch::LastFragment { every: 1 }) => {
                ": no fragmented message it matches was sent".to_owned()
            }
            Some(FrameMatch::LastFragment { every }) => format!(
                ": it matches the last fragment of one in {every} fragmented messages (by \
                 msg_id), and none it matches was sent; expiry past the reassembly timeout is \
                 checked only on the sim"
            ),
            Some(FrameMatch::LongerThan(limit)) => {
                format!(": no frame over {limit} bytes it matches was sent")
            }
            None => String::new(),
        };
        reasons.push(format!("{} {} nothing{why}", rule.rule, rule.action.past()));
    }
    for rule in wire_rules.iter().filter(|rule| rule.count > 0) {
        if let Some(released) = rule.released.filter(|released| released.by_trigger == 0) {
            reasons.push(format!(
                "{} released nothing by its trigger: {} held, {} matched after it fired, {} \
                 released at its cap",
                rule.rule, rule.count, released.by_after, released.by_cap
            ));
        }
    }
    for injected in injected.iter().filter(|injected| injected.delivered == 0) {
        reasons.push(format!(
            "{} delivered nothing: every recipient was down",
            injected.op
        ));
    }
    let host_failed = &fragments.host_failed;
    for report in fragments.reports.iter().filter(|report| report.activated()) {
        let mut unaffected = report.unaffected();
        unaffected.retain(|victim| !host_failed.contains(victim));
        if !unaffected.is_empty() {
            reasons.push(format!(
                "{} activated nothing at {}: those victims were unaffected",
                report.op,
                nodes(unaffected)
            ));
        }
    }
    let unjudged = |report: &&FragmentReport| {
        host_failed.contains(&report.claimed)
            || report
                .activated_at
                .keys()
                .any(|victim| host_failed.contains(victim))
    };
    for report in fragments
        .reports
        .iter()
        .filter(|report| !report.activated())
        .filter(|report| !unjudged(report))
    {
        let (op, claimed) = (&report.op, report.claimed);
        let ticks = report.ticks;
        let scheme = scheme_name(needs.scheme);
        reasons.push(match (ticks.observed, report.kind) {
            (0, _) if ticks.ticks > 0 && ticks.down == ticks.ticks => format!(
                "{op} poisoned nothing: node {claimed} was down at every refresh tick in the \
                 window, so no id was observed"
            ),
            (0, _) if !scheme.ends_with("leansig") => format!(
                "{op} poisoned nothing: node {claimed} sent no fragmented message in the window, \
                 so no id was observed; under scheme {scheme} its messages fit one frame, and the \
                 op's precondition, a fragmenting scheme, does not hold"
            ),
            (0, _) => format!(
                "{op} poisoned nothing: node {claimed} sent no fragmented message in the window \
                 (muted, silent or down at some ticks), so no id was observed"
            ),
            (_, kind) => format!(
                "{op} activated nothing: no message of node {claimed} died as {} ({} other \
                 kills)",
                activation(kind),
                report.poisoned.other_kills
            ),
        });
    }
    for milestone in anchored.iter().filter(|milestone| !milestone.held()) {
        let (node, joined_at, bound) = (milestone.node, milestone.joined_at, milestone.bound);
        reasons.push(match (milestone.by, milestone.anchor) {
            (CatchUp::ChainSync, Some(anchor)) => format!(
                "node {node} joined at slot {joined_at}: expected a Chain Sync catch-up, but it \
                 State Synced at slot {}",
                anchor.slot
            ),
            (CatchUp::Either | CatchUp::StateSync, Some(anchor)) => format!(
                "node {node} joined at slot {joined_at} and anchored only at slot {}, past its \
                 bound {bound}: the anchored milestone was not reached",
                anchor.slot
            ),
            _ => format!(
                "node {node} joined at slot {joined_at} and never anchored: the anchored \
                 milestone was not reached"
            ),
        });
    }
    reasons
}

fn restart_hazards(needs: &Needs, ops: &[Activation]) -> Vec<String> {
    let mut reasons = Vec::new();
    let restarts: Vec<&Activation> = ops.iter().filter(|op| !op.stale_join).collect();
    for op in &restarts {
        match &op.restart {
            Some(Err(why)) => reasons.push(format!("{}: {why}", op.step)),
            Some(Ok(report))
                if report.vacuous() && needs.restart_hazards.contains(&report.node) =>
            {
                reasons.push(format!(
                    "{}: {}, so the restart-safety hazard .expect_restart_hazard({}) declares is \
                     vacuous",
                    op.step,
                    report.never_eligible(),
                    report.node
                ))
            }
            _ => {}
        }
    }
    for node in &needs.restart_hazards {
        let judged = restarts.iter().any(|op| {
            matches!(
                &op.restart,
                Some(Ok(report)) if report.node == *node
                    && matches!(report.check, RestartCheck::Hazard { .. })
            )
        });
        if !judged {
            reasons.push(format!(
                ".expect_restart_hazard({node}): no restart of node {node} that keeps its persist \
                 took effect"
            ));
        }
    }
    reasons
}

fn open_revotes(needs: &Needs, ops: &[Activation]) -> Vec<String> {
    let mut reasons = Vec::new();
    for node in &needs.open_revotes {
        let reports: Vec<(&str, &RestartReport)> = ops
            .iter()
            .filter(|op| !op.stale_join)
            .filter_map(|op| match &op.restart {
                Some(Ok(report)) if report.node == *node => Some((op.step.as_str(), report)),
                _ => None,
            })
            .collect();
        if reports.is_empty() {
            reasons.push(format!(
                ".expect_open_revote({node}): no restart of node {node} took effect"
            ));
        }
        for (step, report) in reports {
            if report.while_open().is_empty() {
                reasons.push(format!(
                    "{step}: node {node} re-voted no slot still open at a peer, so the milestone \
                     .expect_open_revote({node}) declares is vacuous"
                ));
            }
        }
    }
    reasons
}

pub(crate) const FLOOR_CAUSE: &str = "liveness floor: ";
pub(crate) const UNOBSERVED_CAUSE: &str = "the expected violation of ";
pub(crate) const DISTORTED_REASON: &str = "distorted: ";

fn floor_only(causes: &[String], floor: &Floor, needs: &Needs, safety: &[SafetyReport]) -> bool {
    causes.len() == 1 && floor.status == FloorStatus::Failed && violated(needs, safety).is_empty()
}

fn violated(needs: &Needs, safety: &[SafetyReport]) -> Vec<Safety> {
    let expected = expected(needs.outcome);
    safety
        .iter()
        .filter(|report| {
            report.fired() && !expected.contains(&report.oracle) && judges(needs, report.oracle)
        })
        .map(|report| report.oracle)
        .collect()
}

fn judges(needs: &Needs, oracle: Safety) -> bool {
    match oracle {
        Safety::TxCommitted => matches!(
            needs.outcome,
            Outcome::Assert | Outcome::ExpectViolation(Some(Safety::TxCommitted))
        ),
        _ => true,
    }
}

fn expected(outcome: Outcome) -> BTreeSet<Safety> {
    match outcome {
        Outcome::ExpectViolation(Some(expectation)) => BTreeSet::from([expectation]),
        Outcome::ExpectViolation(None) => {
            BTreeSet::from([Safety::Agreement, Safety::NoEquivocation])
        }
        Outcome::Assert | Outcome::Characterize => BTreeSet::new(),
    }
}

fn observed(safety: &[SafetyReport], expectation: Safety) -> bool {
    match expectation {
        Safety::LostPersistRevote => {
            report(safety, Safety::NoEquivocation).is_some_and(|report| !report.exempt.is_empty())
        }
        oracle => report(safety, oracle).is_some_and(SafetyReport::fired),
    }
}

fn hints(needs: &Needs, safety: &[SafetyReport], expected: &BTreeSet<Safety>) -> Vec<String> {
    let mut hints = Vec::new();
    let lost: BTreeSet<u64> = outages(&needs.schedule)
        .into_iter()
        .filter(|outage| matches!(outage.restart, Some((_, Persist::Lost))))
        .map(|outage| outage.node)
        .collect();
    if !needs.byzantine.is_empty() {
        let (is, carries, their) = match needs.byzantine.len() {
            1 => ("is", "carries", "its"),
            _ => ("are", "carry", "their"),
        };
        hints.push(format!(
            "{} {}, and {their} votes and blocks are left out of the safety oracles",
            nodes(&needs.byzantine),
            declared_byzantine(is, carries, !needs.behaviors.is_empty(), false)
        ));
    }
    if expected.contains(&Safety::LostPersistRevote) && lost.is_empty() {
        hints.push(
            "no .restart(.., Persist::Lost) follows a crash, so no node can re-vote over lost \
             persist"
                .to_owned(),
        );
    }
    let revotes = report(safety, Safety::NoEquivocation).map_or(0, |report| report.exempt.len());
    if !expected.contains(&Safety::LostPersistRevote) && revotes > 0 {
        hints.push(format!(
            "{revotes} re-votes across a restart over lost persist were seen; they are not \
             no-equivocation violations: expect Safety::LostPersistRevote by name"
        ));
    }
    let unjudged = report(safety, Safety::TxCommitted).map_or(0, |report| report.unjudged.len());
    if expected.contains(&Safety::TxCommitted) && unjudged > 0 {
        hints.push(
            "some txs were not judged (listed under tx-committed): txs sent only to a target \
             scoped out by a disruption are judged under .judge_scoped_txs()"
                .to_owned(),
        );
    }
    hints
}

fn activation(kind: FragmentAttack) -> &'static str {
    match kind {
        FragmentAttack::Conflicting => {
            "conflicting-fragment kills: the honest count and kind equalled the forged ones"
        }
        FragmentAttack::CountMismatch => {
            "count-mismatch kills: the honest count differed from the forged one, the kind did \
             not"
        }
        FragmentAttack::SpamPartials => "honest messages under an unpoisoned id evicted",
    }
}

fn forged_completions(fragments: &[FragmentReport]) -> Vec<String> {
    fragments
        .iter()
        .filter(|report| report.poisoned.forged_completions > 0)
        .map(|report| {
            format!(
                "{}: {} messages completed with a forged fragment at the victims: the forgery \
                 reached a node whole, as an .inject under claimed sender {} does, which counts \
                 that sender toward f",
                report.op, report.poisoned.forged_completions, report.claimed
            )
        })
        .collect()
}

fn result(
    needs: &Needs,
    safety: &[SafetyReport],
    floor: &Floor,
    unconditional: Vec<String>,
    vacuous: Vec<String>,
    inconclusive: Vec<String>,
    unseen: Vec<String>,
) -> Final {
    let expected = expected(needs.outcome);
    let violated = violated(needs, safety);
    let mut other = !unconditional.is_empty();
    let mut causes: Vec<String> = unconditional;
    causes.extend(
        safety
            .iter()
            .filter(|report| violated.contains(&report.oracle))
            .map(|report| {
                let cited: Vec<String> = report.violations.iter().map(|v| v.to_string()).collect();
                format!("{} violated: {}", report.oracle, cited.join(", "))
            }),
    );
    if floor.status == FloorStatus::Failed {
        let nodes: Vec<String> = floor
            .missing()
            .map(|(node, missing)| {
                format!(
                    "node {node} at slot {}",
                    runs(missing.missing.iter().copied())
                )
            })
            .collect();
        causes.push(format!("{FLOOR_CAUSE}no block {}", nodes.join(", and ")));
    }
    let observed: Vec<Safety> = expected
        .iter()
        .copied()
        .filter(|expectation| observed(safety, *expectation))
        .collect();
    if let Outcome::ExpectViolation(expectation) = needs.outcome
        && observed.is_empty()
        && vacuous.is_empty()
        && inconclusive.is_empty()
    {
        let what = match expectation {
            Some(expectation) => expectation.to_string(),
            None => "any safety oracle (agreement, no-equivocation)".to_owned(),
        };
        let mut hints = hints(needs, safety, &expected);
        hints.extend(unseen);
        let hints = if hints.is_empty() {
            String::new()
        } else {
            format!(" ({})", hints.join("; "))
        };
        causes.push(format!("{UNOBSERVED_CAUSE}{what} was not observed{hints}"));
        other = true;
    }
    if !causes.is_empty() {
        let known = known::classify(&Failure {
            needs,
            violated: &violated,
            disagreements: safety
                .iter()
                .find(|report| report.oracle == Safety::Agreement)
                .map_or(&[], |report| &report.violations),
            floor: floor.status == FloorStatus::Failed,
            missing: floor.missing().map(|(node, _)| *node).collect(),
            other,
        });
        return Final::Fail { causes, known };
    }
    if !vacuous.is_empty() {
        return Final::Vacuous { reasons: vacuous };
    }
    if !inconclusive.is_empty() && observed.is_empty() {
        return Final::Inconclusive {
            reasons: inconclusive,
        };
    }
    match needs.outcome {
        Outcome::Assert if floor.status == FloorStatus::Skipped => {
            let mut scoped_out_by: Vec<String> = Vec::new();
            for scope in &needs.scopes {
                if !scoped_out_by.contains(&scope.by) {
                    scoped_out_by.push(scope.by.clone());
                }
            }
            Final::SafetyPassLivenessNotJudged { scoped_out_by }
        }
        Outcome::Assert => Final::Pass,
        Outcome::ExpectViolation(_) => Final::ExpectedViolationObserved { oracles: observed },
        Outcome::Characterize => Final::Characterized,
    }
}

fn filled<'a, T>(counts: &'a [T], ops: usize, field: &str) -> &'a [T] {
    let recorded = counts.len();
    assert_eq!(
        recorded, ops,
        "the host recorded {recorded} {field} for {ops} ops"
    );
    counts
}

pub(crate) fn judge(records: &RunRecords, selection: &Selection) -> Verdict {
    let needs = &selection.needs;
    let mut safety = vec![agreement(records, needs), equivocation(records, needs)];
    let ops = activations(records, needs);
    let wire_rules: Vec<WireRule> = needs
        .wire_rules
        .iter()
        .zip(filled(
            &records.wire_counts,
            needs.wire_rules.len(),
            "wire_counts",
        ))
        .map(|(scope, count)| WireRule {
            rule: scope.to_string(),
            action: scope.action,
            count: count.acted,
            released: (scope.action == WireAction::Hold).then_some(Released {
                by_trigger: count.by_trigger,
                by_after: count.by_after,
                by_cap: count.by_cap,
            }),
            overtakes: scope.jitter.map(|_| count.overtakes),
            frames: scope.frames,
        })
        .collect();
    let injected: Vec<Injected> = needs
        .injects
        .iter()
        .zip(filled(&records.injected, needs.injects.len(), "injected"))
        .map(|(inject, count)| Injected {
            op: inject.to_string(),
            messages: inject.messages(),
            delivered: count.delivered,
            accepted: count.accepted,
        })
        .collect();
    let mut resolved = resolve(records, needs);
    let mut fragments: Vec<FragmentReport> = needs
        .fragment_injects
        .iter()
        .zip(filled(
            &records.fragments,
            needs.fragment_injects.len(),
            "fragments",
        ))
        .map(|(inject, count)| FragmentReport::of(inject, count, needs.slots))
        .collect();
    for report in &mut fragments {
        let scoped = needs.scopes.iter().zip(&mut resolved);
        for (scope, resolved) in scoped.filter(|(scope, _)| scope.by == report.op) {
            if let Some(end) = report.tail_end.map(|end| end.min(needs.slots)) {
                resolved.end = resolved.end.max(end);
                for anchor in resolved.anchors.values_mut() {
                    anchor.end = anchor.end.map(|anchored| anchored.max(end));
                }
            }
            for node in (0..needs.nodes).filter(|node| scope.covers(*node)) {
                let slots = (scope.from, resolved.end_for(node));
                let blocks = &records.node(node).blocks;
                let finalized = (slots.0..slots.1)
                    .filter(|slot| blocks.contains_key(&Slot(*slot)))
                    .count() as u64;
                report.victims.push(VictimSlots {
                    node,
                    slots,
                    finalized,
                });
            }
        }
    }
    let txs = match needs.txs.is_empty() {
        true => Vec::new(),
        false => {
            let judged = judge_txs(records, needs, &resolved, selection.backend);
            safety.extend([judged.committed, judged.duplicates]);
            judged.reports
        }
    };
    let anchored = anchored(needs, &resolved);
    let scope_mix = scope_mix(records, needs, &resolved);
    let floor = floor(records, needs, resolved);
    let mut vacuous = vacuity(
        needs,
        &safety,
        &ops,
        &wire_rules,
        &injected,
        &FragmentView::new(&fragments, records),
        &anchored,
    );
    vacuous.extend(restart_hazards(needs, &ops));
    vacuous.extend(open_revotes(needs, &ops));
    let copies: u64 = records.nodes.iter().map(|node| node.copies).sum();
    let duplicating = wire_rules
        .iter()
        .filter(|rule| rule.action == WireAction::Duplicate && rule.count > 0);
    for rule in duplicating.filter(|_| copies == 0) {
        vacuous.push(format!(
            "{} duplicated {} times but no copy reached a node",
            rule.rule, rule.count
        ));
    }
    let delivered: u64 = txs.iter().map(|txs| txs.delivered).sum();
    if judges(needs, Safety::TxCommitted) && delivered > 0 && txs.iter().all(|txs| txs.judged == 0)
    {
        vacuous.push(format!(
            "{} judged no tx: every delivered tx was scoped out or sent too late to judge",
            Safety::TxCommitted
        ));
    }
    for txs in txs.iter().filter(|txs| txs.delivered == 0) {
        vacuous.push(format!(
            "{} delivered nothing: every target was down",
            txs.op
        ));
    }
    let double_votes = filled(
        &records.double_votes,
        needs.double_votes.len(),
        "double_votes",
    );
    let mut unseen = Vec::new();
    let mut unflushed = Vec::new();
    for (op, emitted) in needs.double_votes.iter().zip(double_votes) {
        let Some(emitted) = emitted else {
            unflushed.push(format!(
                "{op}: node {} was killed before it flushed its double-vote count",
                op.node
            ));
            continue;
        };
        if *emitted == 0 {
            vacuous.push(format!(
                "{op} never fired: node {} sent no vote at or after slot {}",
                op.node, op.from.0
            ));
        } else if !observed(&safety, Safety::NoEquivocation) {
            unseen.push(format!(
                "node {} emitted {emitted} double votes the oracle did not see",
                op.node
            ));
        }
    }
    let mut unconditional = node_failures(records, correct(needs));
    unconditional.extend(host_failures(records, needs.byzantine.iter().copied()));
    unconditional.extend(forged_completions(&fragments));
    let inconclusive = match needs.outcome {
        Outcome::Assert => fragments
            .iter()
            .filter_map(|report| report.tail_past_end(needs.slots))
            .collect(),
        Outcome::ExpectViolation(_) => unflushed.clone(),
        Outcome::Characterize => Vec::new(),
    };
    let result = result(
        needs,
        &safety,
        &floor,
        unconditional,
        vacuous,
        inconclusive,
        unseen,
    );
    let mut unmeasured = records.unmeasured.clone();
    unmeasured.extend(unflushed);
    if let Some(report) = report(&safety, Safety::NoEquivocation) {
        let unjudged = report.unjudged.iter();
        unmeasured.extend(unjudged.map(|why| format!("no-equivocation unjudged for {why}")));
    }
    let result = match result {
        Final::Pass | Final::SafetyPassLivenessNotJudged { .. } | Final::Characterized
            if !unmeasured.is_empty() =>
        {
            Final::Inconclusive {
                reasons: unmeasured.clone(),
            }
        }
        result => result,
    };
    let telemetry = Telemetry::of(records, needs, selection.backend);
    let distorted = (telemetry.as_ref())
        .and_then(|telemetry| telemetry.distorted.as_ref())
        .map(|distorted| format!("{DISTORTED_REASON}{distorted}"));
    let mut downgraded_known = None;
    let result = match (result, distorted) {
        (Final::Fail { causes, known }, Some(distorted))
            if floor_only(&causes, &floor, needs, &safety) =>
        {
            downgraded_known = known;
            Final::Inconclusive {
                reasons: [distorted].into_iter().chain(causes).collect(),
            }
        }
        (Final::Inconclusive { reasons }, Some(distorted)) => Final::Inconclusive {
            reasons: [distorted].into_iter().chain(reasons).collect(),
        },
        (result, _) => result,
    };
    let path_mix = (0..needs.nodes)
        .map(|node| (node, records.node(node).path_mix()))
        .collect();
    Verdict {
        selection: selection.clone(),
        safety,
        ops,
        wire_rules,
        injected,
        fragments,
        txs,
        anchored,
        floor,
        path_mix,
        scope_mix,
        byzantine_failures: node_failures(records, needs.byzantine.iter().copied()),
        hub: (0..needs.nodes)
            .filter_map(|node| Some((node, records.node(node).hub?)))
            .collect(),
        unmeasured,
        telemetry,
        downgraded_known,
        check_panics: Vec::new(),
        result,
    }
}

fn host_failures(records: &RunRecords, nodes: impl Iterator<Item = u64>) -> Vec<String> {
    nodes
        .flat_map(|node| {
            let failures = records.node(node).failures.iter();
            let host = failures.filter(|failure| matches!(failure, NodeFailure::Host(_)));
            host.map(move |failure| format!("node {node} failed: {failure}"))
        })
        .collect()
}

fn node_failures(records: &RunRecords, nodes: impl Iterator<Item = u64>) -> Vec<String> {
    nodes
        .flat_map(|node| {
            let failures = records.node(node).failures.iter();
            failures.map(move |failure| format!("node {node} failed: {failure}"))
        })
        .collect()
}

fn scope_mix(records: &RunRecords, needs: &Needs, resolved: &[Resolved]) -> Vec<ScopeMix> {
    let mut mixes = Vec::new();
    for (scope, resolved) in needs.scopes.iter().zip(resolved) {
        let covered: Vec<u64> = (0..needs.nodes)
            .filter(|node| scope.covers(*node))
            .collect();
        let Some(end) = covered.iter().map(|node| resolved.end_for(*node)).max() else {
            continue;
        };
        if scope.from >= end || (scope.from == 0 && end >= needs.slots) {
            continue;
        }
        let window = Offset::deadline(scope.from)..Offset::deadline(end);
        let nodes = covered
            .into_iter()
            .map(|node| (node, records.node(node).path_mix_between(window.clone())))
            .collect();
        mixes.push(ScopeMix {
            by: scope.by.clone(),
            slots: (scope.from, end),
            nodes,
        });
    }
    mixes
}

#[cfg(test)]
mod tests {
    use std::{
        ops::Range,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use monad_mcp_node::config::SourceKind;
    use monad_pq_api::{
        CommitPath, Entry, Lanes, NodeId, Timestamp, WirePriority, chain_sync::ChainHash,
        da::Scheme,
    };
    use monad_pq_cadence::CadenceWireMsg;
    use monad_pq_net::wire::WireMessage;
    use monad_pq_node::{
        config::Config,
        router::{Effect, NodeRouter, Observation, Routed, Router, Sink},
    };

    use super::*;
    use crate::{
        behavior::{DoubleVote, other},
        configgen::SyncProfile,
        observe::{Observed, Panicked, RunLog, observed_on},
        rules::{Hold, Match, Trigger},
        run_record::Equivocated,
        runner::{SimRun, sequential_run, verdict_of},
        scenario::{
            Injection, LinkFault, Loses, Persist, PersistLog, Question, Scenario, Source, Storage,
            TimingPreset,
        },
        select::{Env, Refusal, select},
        sim::{
            DropRule, Mute, NodeSpec, SimMessage, SimNode, at_deadline, cadence_message,
            cadence_of, clock_diff, crash_at, drop_any, relayed_chunks, reliable, restart_at,
            run_digest, silent_proposers, time_at, wire_kind,
        },
    };

    const AT: Slot = Slot(10);

    fn plain() -> Scenario {
        Scenario::new(Question::Protocol, 4)
            .seed(7)
            .slots(40)
            .scheme(Scheme::D33Secp)
            .sim_sequential()
    }

    struct Rewrite {
        inner: NodeRouter,
    }

    struct Rewriting<'a, S>(&'a mut S);

    impl<W, S: Sink<Routed<W>>> Sink<Routed<W>> for Rewriting<'_, S> {
        fn send(&mut self, routed: Routed<W>) {
            let routed = match routed {
                Routed::Observer(Observation::BlockEntry(mut entry)) if entry.slot == AT => {
                    entry.chain_hash.0[0] ^= 1;
                    Routed::Observer(Observation::BlockEntry(entry))
                }
                Routed::Observer(Observation::Commit(slot, metablock, path)) if slot == AT => {
                    Routed::Observer(Observation::Commit(slot, metablock.map(other), path))
                }
                routed => routed,
            };
            self.0.send(routed);
        }
    }

    impl<W> Router<W> for Rewrite {
        fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
            self.inner.route(now, effect, &mut Rewriting(sink));
        }
    }

    struct Recommit {
        inner: NodeRouter,
    }

    struct Recommitting<'a, S>(&'a mut S);

    impl<W, S: Sink<Routed<W>>> Sink<Routed<W>> for Recommitting<'_, S> {
        fn send(&mut self, routed: Routed<W>) {
            if let Routed::Observer(Observation::Commit(slot, metablock, path)) = &routed
                && *slot == AT
            {
                let again = Observation::Commit(*slot, metablock.clone().map(other), *path);
                self.0.send(routed);
                self.0.send(Routed::Observer(again));
                return;
            }
            self.0.send(routed);
        }
    }

    impl<W> Router<W> for Recommit {
        fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
            self.inner.route(now, effect, &mut Recommitting(sink));
        }
    }

    fn double_voter(scenario: Scenario, node: u64) -> Scenario {
        scenario.sim_node(node, |spec| {
            spec.wrap_router(|inner, config, _| DoubleVote::new(inner, config, AT, Arc::default()))
        })
    }

    fn safety(verdict: &Verdict, oracle: Safety) -> &SafetyReport {
        verdict
            .safety
            .iter()
            .find(|report| report.oracle == oracle)
            .expect("every safety oracle reports")
    }

    fn causes(verdict: &Verdict) -> Vec<String> {
        match &verdict.result {
            Final::Fail { causes, .. } => causes.clone(),
            result => panic!("not a failure: {result}\n{verdict}"),
        }
    }

    fn vacuous(verdict: &Verdict) -> Vec<String> {
        match &verdict.result {
            Final::Vacuous { reasons } => reasons.clone(),
            result => panic!("not vacuous: {result}\n{verdict}"),
        }
    }

    #[test]
    fn a_clean_run_holds_every_oracle_and_says_so() {
        let verdict = verdict_of(&mut plain());
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        for report in &verdict.safety {
            assert!(report.compared > 0, "{verdict}");
            assert!(report.violations.is_empty() && report.exempt.is_empty());
        }
        assert_eq!(verdict.floor.status, FloorStatus::Held);
        assert_eq!(verdict.floor.checked(), 4 * 40);
        for mix in verdict.path_mix.values() {
            assert!(mix.fast >= 40, "{verdict}");
            assert_eq!(mix.chain_sync, 0, "{verdict}");
        }
        let text = verdict.to_string();
        assert!(text.starts_with("sim: the cheapest backend"), "{text}");
        assert!(text.ends_with("\n  oracle verdict: pass"), "{text}");
        let judged = verdict.judged().to_string();
        assert!(judged.starts_with("  outcome: assert\n"), "{judged}");
        assert!(text.ends_with(&judged), "{text}");
        assert!(
            text.contains(
                "  liveness floor (every judged (node, slot) has a block by the run's end, on \
                 any path): held; 160 (node, slot) checked of slots 0..40\n    nodes 0, 1, 2, 3: \
                 judged at slots 0..40\n"
            ),
            "{text}"
        );
        assert!(
            text.contains("path mix node 0: Fast ")
                && text.contains(" Coda 0 HaltingGadget 0 ChainSync 0 (coda_rate"),
            "{text}"
        );
        assert!(!text.contains("empty"), "{text}");
        assert!(verdict.scope_mix.is_empty(), "{verdict}");
        assert!(!text.contains("path mix decided between"), "{text}");
        assert_eq!(safety(&verdict, Safety::Agreement).empty, 0);
        let value = serde_json::to_value(&verdict).expect("serializes");
        assert_eq!(value["result"]["verdict"], "pass");
        assert_eq!(value["selection"]["backend"], "sim");
        assert_eq!(value["safety"][1]["oracle"], "no-equivocation");
    }

    #[test]
    fn a_correct_node_that_double_votes_fires_no_equivocation_naming_it() {
        let verdict = verdict_of(&mut double_voter(plain(), 1));
        let report = safety(&verdict, Safety::NoEquivocation);
        assert_eq!(report.violations.len(), 1, "{verdict}");
        assert_eq!(report.violations[0].slot, AT.0);
        assert_eq!(report.violations[0].origins, [[1]]);
        assert_eq!(report.violations[0].what, "2 different vote messages");
        assert!(causes(&verdict)[0].starts_with("no-equivocation violated: slot 10"));
        let verdict = verdict_of(&mut double_voter(plain(), 1).outcome(Outcome::Characterize));
        assert_eq!(causes(&verdict).len(), 1, "always on, in every mode");
        let text = verdict.to_string();
        assert!(
            text.contains("  outcome: characterize (safety still asserted)\n"),
            "{text}"
        );
    }

    #[test]
    fn a_declared_byzantine_node_is_left_out_of_safety() {
        let verdict = verdict_of(&mut double_voter(plain().byzantine(1), 1));
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.to_string().contains("byzantine (left out"));
    }

    #[test]
    fn expect_violation_passes_only_on_the_named_oracle() {
        let named = Outcome::ExpectViolation(Some(Safety::NoEquivocation));
        let verdict = verdict_of(&mut plain().double_vote(1, AT).outcome(named));
        assert_eq!(
            verdict.result,
            Final::ExpectedViolationObserved {
                oracles: vec![Safety::NoEquivocation]
            }
        );
        let any = Outcome::ExpectViolation(None);
        let verdict = verdict_of(&mut plain().double_vote(1, AT).outcome(any));
        assert!(verdict.result.passed(), "{verdict}");
        let other = Outcome::ExpectViolation(Some(Safety::Agreement));
        let verdict = verdict_of(&mut plain().double_vote(1, AT).outcome(other));
        assert_eq!(
            causes(&verdict),
            [
                "no-equivocation violated: slot 10: 2 different vote messages ({1})",
                "the expected violation of agreement was not observed"
            ]
        );
        let verdict = verdict_of(&mut plain().outcome(any));
        assert_eq!(
            causes(&verdict),
            [
                "the expected violation of any safety oracle (agreement, no-equivocation) was \
                 not observed"
            ]
        );
        let value = serde_json::to_value(any).expect("serializes");
        assert_eq!(value, serde_json::json!({ "expect-violation": "any" }));
    }

    #[test]
    fn a_typed_double_vote_is_judged_and_counts_what_it_emitted() {
        let named = Outcome::ExpectViolation(Some(Safety::NoEquivocation));
        let mut scenario = plain().double_vote(1, AT).outcome(named);
        let (run, _) = sequential_run(&mut scenario);
        assert_eq!(run.records.double_votes, [Some(1)]);
        let verdict = verdict_of(&mut plain().double_vote(1, AT).outcome(named));
        let report = safety(&verdict, Safety::NoEquivocation);
        assert_eq!(report.violations.len(), 1, "{verdict}");
        assert_eq!(report.violations[0].slot, AT.0);
        assert_eq!(report.violations[0].origins, [[1]]);
        assert!(
            verdict
                .to_string()
                .contains(".double_vote(1, Slot(10)): native; node 1 sends"),
            "{verdict}"
        );
    }

    #[test]
    fn a_double_vote_that_never_fires_is_vacuous() {
        let named = Outcome::ExpectViolation(Some(Safety::NoEquivocation));
        let down = plain()
            .crash(Slot(5), 1, Loses::Memory)
            .double_vote(1, AT)
            .outcome(named);
        let verdict = verdict_of(&mut down.sim_sequential());
        assert_eq!(
            vacuous(&verdict),
            [".double_vote(1, Slot(10)) never fired: node 1 sent no vote at or after slot 10"]
        );
    }

    #[test]
    fn an_unflushed_double_vote_count_is_unmeasured_not_vacuous() {
        let named = Outcome::ExpectViolation(Some(Safety::NoEquivocation));
        let mut scenario = plain()
            .crash(Slot(5), 1, Loses::Memory)
            .double_vote(1, AT)
            .outcome(named);
        let (mut run, selection) = sequential_run(&mut scenario);
        run.records.double_votes = vec![None];
        let verdict = judge(&run.records, &selection);
        assert_eq!(
            verdict.result,
            Final::Inconclusive {
                reasons: vec![
                    ".double_vote(1, Slot(10)): node 1 was killed before it flushed its \
                     double-vote count"
                        .to_owned()
                ]
            },
            "{verdict}"
        );
    }

    #[test]
    fn a_node_that_records_another_block_fires_agreement_naming_it() {
        let mut scenario =
            plain().sim_node(2, |spec| spec.wrap_router(|inner, _, _| Rewrite { inner }));
        let verdict = verdict_of(&mut scenario);
        let report = safety(&verdict, Safety::Agreement);
        let whats: Vec<&str> = report.violations.iter().map(|v| v.what.as_str()).collect();
        assert_eq!(
            whats,
            ["different block entries", "different Cadence commits"],
            "{verdict}"
        );
        for violation in &report.violations {
            assert_eq!(violation.slot, AT.0);
            assert_eq!(violation.origins, [vec![0, 1, 3], vec![2]]);
        }
        assert_eq!(causes(&verdict).len(), 1, "{verdict}");
    }

    #[test]
    fn a_node_that_commits_a_slot_twice_differently_fails_in_every_mode() {
        let recommit = |scenario: Scenario| {
            scenario.sim_node(2, |spec| spec.wrap_router(|inner, _, _| Recommit { inner }))
        };
        let expected = [format!(
            "node 2 failed: slot {} committed twice differently",
            AT.0
        )];
        let verdict = verdict_of(&mut recommit(plain()));
        assert_eq!(causes(&verdict), expected, "{verdict}");
        let verdict = verdict_of(&mut recommit(plain().outcome(Outcome::Characterize)));
        assert_eq!(causes(&verdict), expected, "{verdict}");
        let verdict = verdict_of(&mut recommit(
            plain().outcome(Outcome::ExpectViolation(None)),
        ));
        assert_eq!(causes(&verdict)[0], expected[0], "{verdict}");
        let verdict = verdict_of(&mut recommit(plain().byzantine(2)));
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let text = verdict.to_string();
        assert!(
            text.contains(&format!(
                "  byzantine (left out of the safety oracles): 2\n    {}\n",
                expected[0]
            )),
            "{text}"
        );
    }

    #[test]
    fn a_node_that_panicked_fails_the_verdict() {
        let (mut run, selection) = sequential_run(&mut plain());
        let panicked = Panicked {
            run: None,
            node: 1,
            thread: "node-1".to_owned(),
            message: "boom".to_owned(),
            harness: false,
        };
        run.records.nodes[1].failures.push(panicked.failure(true));
        let verdict = judge(&run.records, &selection);
        assert_eq!(
            causes(&verdict),
            ["node 1 failed: panicked on thread node-1: boom"],
            "{verdict}"
        );
    }

    #[test]
    fn duplicates_whose_copies_reached_no_node_are_vacuous() {
        let link = LinkFault {
            duplicate: 1.0,
            ..LinkFault::default()
        };
        let mut duplicated = plain().link(Slot(10)..Slot(20), [1], [0, 2], link);
        let (mut run, selection) = sequential_run(&mut duplicated);
        assert_eq!(judge(&run.records, &selection).result, Final::Pass);
        for node in &mut run.records.nodes {
            node.copies = 0;
        }
        let reasons = vacuous(&judge(&run.records, &selection));
        assert_eq!(reasons.len(), 1, "{reasons:?}");
        assert!(
            reasons[0].ends_with("but no copy reached a node"),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_host_failure_fails_the_verdict_even_on_a_byzantine_node() {
        let (mut run, selection) = sequential_run(&mut plain().byzantine(2));
        let host = NodeFailure::Host("lost datagrams".to_owned());
        run.records.nodes[2].failures.push(host);
        run.records.nodes[2].failures.push(NodeFailure::EndedEarly);
        let counts = HubCounts {
            queue_full: 3,
            ..HubCounts::default()
        };
        run.records.nodes[2].hub = Some(counts);
        let verdict = judge(&run.records, &selection);
        assert_eq!(
            causes(&verdict),
            ["node 2 failed: host: lost datagrams"],
            "{verdict}"
        );
        let text = verdict.to_string();
        assert!(
            text.contains(
                "  hub node 2: queue_full 3, to a down node 0 before the run's end and 0 after, 0 \
                 while the schedule had it down, unaddressed 0, after the quiesce 0\n"
            ),
            "{text}"
        );
    }

    fn lost() -> Scenario {
        plain()
            .slots(45)
            .crash(Slot(20), 2, Loses::Memory)
            .restart(Slot(24), 2, Persist::Lost)
    }

    #[test]
    fn a_node_s_sent_votes_decode_with_their_persist_eras() {
        let (run, _) = sequential_run(&mut lost());
        run.swarm.with_node(&NodeId::dummy(2), |sim| {
            assert_eq!(sim.persist_era(), 1);
            let votes = sim.sent_votes();
            for era in [0, 1] {
                assert!(
                    votes.iter().any(|vote| vote.eras.contains(&era)),
                    "era {era}"
                );
            }
            for vote in &votes {
                let (slot, kind, _) = vote.key;
                if kind == "vote" {
                    assert!(
                        matches!(vote.message, CadenceWireMsg::Vote { slot: at, .. } if at == slot)
                    );
                }
            }
            let revoted = votes.iter().filter(|vote| vote.eras.len() == 1);
            assert!(revoted.count() > votes.len() / 2);
        });
        run.swarm.with_node(&NodeId::dummy(0), |sim| {
            assert_eq!(sim.persist_era(), 0);
            assert!(
                sim.sent_votes()
                    .iter()
                    .all(|vote| vote.eras == BTreeSet::from([0]))
            );
        });
    }

    #[test]
    fn a_restart_over_lost_persist_re_votes_characterized_and_is_the_positive_control() {
        let verdict = verdict_of(&mut lost());
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let report = safety(&verdict, Safety::NoEquivocation);
        assert!(report.violations.is_empty());
        assert!(!report.exempt.is_empty(), "{verdict}");
        assert!(report.exempt.iter().all(|v| v.origins == [[2]]));
        let text = verdict.to_string();
        let held = format!(
            "no-equivocation: held, {} exempt re-votes;",
            report.exempt.len()
        );
        assert!(text.contains(&held), "{text}");
        assert!(
            text.contains("lost-persist-revote: characterized, exempt from no-equivocation"),
            "{text}"
        );
        assert!(
            text.contains("node 2 re-voted across a restart over lost persist, at slot "),
            "{text}"
        );
        assert!(
            text.contains("    milestone re-voted while open (node 2): "),
            "{text}"
        );
        assert!(
            text.contains("    milestone re-voted a slot already final (node 2): reached,"),
            "{text}"
        );
        let revote = Outcome::ExpectViolation(Some(Safety::LostPersistRevote));
        let verdict = verdict_of(&mut lost().outcome(revote));
        assert_eq!(
            verdict.result,
            Final::ExpectedViolationObserved {
                oracles: vec![Safety::LostPersistRevote]
            },
            "{verdict}"
        );
        assert!(
            verdict
                .to_string()
                .contains("lost-persist-revote: observed, as expected")
        );
        let named = Outcome::ExpectViolation(Some(Safety::NoEquivocation));
        let verdict = verdict_of(&mut lost().outcome(named));
        let cause = &causes(&verdict)[0];
        assert!(
            cause.starts_with("the expected violation of no-equivocation was not observed (")
                && cause.ends_with("expect Safety::LostPersistRevote by name)"),
            "{cause}"
        );
        let kept = |slots| {
            plain()
                .slots(slots)
                .crash(Slot(20), 2, Loses::Memory)
                .restart(Slot(24), 2, Persist::Kept)
        };
        let verdict = verdict_of(&mut kept(45));
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let text = verdict.to_string();
        assert!(
            text.contains("vacuous: node 2 was never eligible to vote again at or below slot")
                && text.ends_with(
                    "oracle verdict: pass; the restart-safety hazard is vacuous, NOT passed, at \
                     .restart(Slot(24), 2, Persist::Kept)"
                ),
            "{text}"
        );
        assert!(!text.contains("milestone re-voted"), "{text}");
        let verdict = verdict_of(&mut kept(45).expect_restart_hazard(2));
        let reasons = vacuous(&verdict);
        assert!(
            matches!(&reasons[..], [reason] if reason.starts_with(
                ".restart(Slot(24), 2, Persist::Kept): node 2 was never eligible to vote again at \
                 or below slot "
            ) && reason.ends_with(
                ", so the restart-safety hazard .expect_restart_hazard(2) declares is vacuous"
            )),
            "{reasons:?}"
        );
        let verdict = verdict_of(&mut kept(40).outcome(revote));
        assert_eq!(
            causes(&verdict),
            [
                "the expected violation of lost-persist-revote was not observed (no \
                 .restart(.., Persist::Lost) follows a crash, so no node can re-vote over lost \
                 persist)"
            ]
        );
        let verdict = verdict_of(&mut lost().byzantine(2).outcome(revote));
        let cause = &causes(&verdict)[0];
        assert!(cause.contains("node 2 is declared .byzantine"), "{cause}");
    }

    fn voted(record: &mut RunRecord, slot: u64, value: usize, incarnation: u32, at: i64) {
        voted_as(record, (slot, "vote"), value, incarnation, at);
    }

    fn voted_as(
        record: &mut RunRecord,
        (slot, kind): (u64, &'static str),
        value: usize,
        incarnation: u32,
        at: i64,
    ) {
        record.own_votes.push(OwnVote {
            key: (Slot(slot), kind, 0),
            value,
            incarnation,
            at: Offset::from_millis(at),
        });
    }

    fn decided(at: &[(u64, u64, i64)]) -> Decided {
        let mut nodes: BTreeMap<u64, BTreeMap<u64, Offset>> =
            (0..4).map(|node| (node, BTreeMap::new())).collect();
        for (slot, node, at) in at {
            let at = Offset::from_millis(*at);
            nodes.entry(*node).or_default().insert(*slot, at);
        }
        Decided { nodes }
    }

    fn restarted(record: &RunRecord, lost: bool, at: &[(u64, u64, i64)]) -> RestartReport {
        restarted_held(record, lost, false, at)
    }

    fn restarted_held(
        record: &RunRecord,
        lost: bool,
        held: bool,
        at: &[(u64, u64, i64)],
    ) -> RestartReport {
        RestartReport::of(record, 2, 1, lost, held, false, &decided(at))
            .expect("incarnation 1 booted")
    }

    fn kept_record() -> RunRecord {
        let mut record = RunRecord::default();
        record.boots.insert(1, Offset::from_millis(100));
        voted(&mut record, 5, 0, 0, 10);
        voted(&mut record, 6, 0, 0, 20);
        voted_as(&mut record, (7, "finalized"), 0, 0, 30);
        voted(&mut record, 8, 0, 1, 120);
        voted_as(&mut record, (6, "finalized"), 0, 1, 105);
        record
    }

    fn eligibility(report: &RestartReport) -> (&Eligibility, &[Key]) {
        match &report.check {
            RestartCheck::Hazard {
                eligibility,
                conflicting,
                ..
            } => (eligibility, conflicting),
            check => panic!("{check:?}"),
        }
    }

    #[test]
    fn a_kept_restart_is_eligible_by_a_replayed_or_fresh_vote_or_a_slot_open_at_boot() {
        let mut record = kept_record();
        let never = restarted(&record, false, &[(5, 0, 50), (6, 0, 90)]);
        assert_eq!(eligibility(&never), (&Eligibility::Never, &[][..]));
        assert_eq!(never.last_voted, Some(6));
        assert!(never.at_or_below.is_empty());
        assert!(never.vacuous());
        assert!(
            never.to_string().contains(
                "): vacuous: node 2 was never eligible to vote again at or below slot 6\n"
            ),
            "{never}"
        );
        let below_a_final_slot = restarted(&record, false, &[(6, 0, 90)]);
        assert_eq!(eligibility(&below_a_final_slot).0, &Eligibility::Never);

        let open = restarted(&record, false, &[(5, 0, 50), (6, 0, 100)]);
        assert_eq!(
            eligibility(&open).0,
            &Eligibility::OpenAtBoot {
                slot: 6,
                final_up_to: Some(5)
            }
        );
        assert!(!open.vacuous());
        assert!(
            open.to_string().contains(
                "held; eligible: slot 6, which node 2 voted on before the restart, was above \
                 slot 5, the highest final at any correct node when incarnation 1 booted"
            ),
            "{open}"
        );
        let unfinalized = restarted(&record, false, &[]);
        assert_eq!(
            eligibility(&unfinalized).0,
            &Eligibility::OpenAtBoot {
                slot: 6,
                final_up_to: None
            }
        );

        voted(&mut record, 6, 0, 1, 110);
        let replayed = restarted(&record, false, &[(5, 0, 50), (6, 0, 90)]);
        assert_eq!(
            eligibility(&replayed),
            (
                &Eligibility::Sent {
                    replayed: 1,
                    fresh: 0
                },
                &[][..]
            )
        );
        assert_eq!(replayed.at_or_below, [(6, "vote", 0)]);
        assert!(
            replayed.to_string().contains(
                "): held; eligible by replay (1 vote keys its persist held, re-sent unchanged)\n"
            ),
            "{replayed}"
        );
        voted(&mut record, 4, 0, 1, 111);
        let fresh = restarted(&record, false, &[(5, 0, 50), (6, 0, 90)]);
        assert_eq!(
            eligibility(&fresh).0,
            &Eligibility::Sent {
                replayed: 1,
                fresh: 1
            }
        );
        assert!(
            fresh
                .to_string()
                .contains("and by a fresh vote (1 vote keys it had not sent before)\n"),
            "{fresh}"
        );

        voted(&mut record, 5, 1, 1, 115);
        let violated = restarted(&record, false, &[(5, 0, 50), (6, 0, 90)]);
        assert_eq!(eligibility(&violated).1, [(5, "vote", 0)]);
        assert!(violated.to_string().contains(
            "VIOLATED, eligible by a conflicting vote: it sent a different vote under slot 5 vote"
        ));
        let counts: Vec<(u32, usize)> = violated
            .sent
            .iter()
            .map(|(incarnation, sent)| (*incarnation, sent.keys))
            .collect();
        assert_eq!(counts, [(0, 3), (1, 5)]);
    }

    #[test]
    fn a_declared_node_whose_only_re_vote_conflicts_is_eligible_and_its_violation_observed() {
        let mut record = kept_record();
        voted(&mut record, 5, 1, 1, 115);
        let conflicting = restarted(&record, false, &[(5, 0, 50), (6, 0, 90)]);
        assert_eq!(
            eligibility(&conflicting),
            (&Eligibility::Conflicting { keys: 1 }, &[(5, "vote", 0)][..])
        );
        assert!(!conflicting.vacuous());

        let scenario = plain()
            .slots(45)
            .crash(Slot(20), 2, Loses::Memory)
            .restart(Slot(24), 2, Persist::Kept)
            .expect_restart_hazard(2)
            .outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation)));
        let selection = select(scenario.needs().expect("needs"), Env::default()).expect("selected");
        let block = BlockEntry {
            slot: Slot(1),
            entries: Lanes::new(4, |_| Entry::Excluded),
            proposals: Lanes::new(4, |_| None),
            chain_hash: ChainHash([0; 32]),
        };
        let mut nodes: Vec<RunRecord> = (0..4).map(|_| RunRecord::default()).collect();
        for node in &mut nodes {
            node.blocks.insert(Slot(1), block.clone());
        }
        record.crashes = 1;
        record.restarts = 1;
        record.equivocations.push(Equivocated {
            slot: Slot(5),
            kind: "vote",
            view: 0,
            sent: 2,
            within_persist: true,
        });
        nodes[2] = record;
        nodes[1].unseen_votes = Some("votes unseen".to_owned());
        let records = RunRecords {
            nodes,
            wire_counts: Vec::new(),
            injected: Vec::new(),
            fragments: Vec::new(),
            txs_delivered: Vec::new(),
            double_votes: Vec::new(),
            unmeasured: vec!["a drop count unread".to_owned()],
            canary: Vec::new(),
            host_probe: None,
        };
        let verdict = judge(&records, &selection);
        assert_eq!(
            verdict.result,
            Final::ExpectedViolationObserved {
                oracles: vec![Safety::NoEquivocation]
            },
            "{verdict}"
        );
        let text = verdict.to_string();
        assert!(
            text.contains(
                "  unmeasured: a drop count unread\n  unmeasured: no-equivocation unjudged for \
                 node 1: votes unseen\n  oracle verdict: expected-violation-observed"
            ),
            "{text}"
        );
    }

    #[test]
    fn a_jitter_rule_prints_its_planned_overtakes_and_the_bound() {
        let link = LinkFault {
            delay: Duration::from_millis(20),
            jitter: Duration::from_millis(30),
            ..LinkFault::default()
        };
        let mut scenario = plain()
            .slots(30)
            .link(Slot(5)..Slot(15), [1], [0, 2, 3], link);
        let (mut run, selection) = sequential_run(&mut scenario);
        run.records.wire_counts[0].acted = 9;
        run.records.wire_counts[0].overtakes = 4;
        let text = judge(&run.records, &selection).to_string();
        assert!(
            text.contains(
                "delayed 9 messages: 4 planned to overtake an earlier one on their link by at \
                 least 7.5ms (max(1ms, Δ/20))\n"
            ),
            "{text}"
        );
    }

    #[test]
    fn host_gaps_make_a_characterization_inconclusive_and_are_printed() {
        let mut scenario = plain().slots(20).outcome(Outcome::Characterize);
        let (mut run, selection) = sequential_run(&mut scenario);
        assert_eq!(judge(&run.records, &selection).result, Final::Characterized);
        run.records.nodes[2].unseen_votes = Some("votes unseen".to_owned());
        let verdict = judge(&run.records, &selection);
        let reasons = vec!["no-equivocation unjudged for node 2: votes unseen".to_owned()];
        assert_eq!(verdict.unmeasured, reasons);
        assert_eq!(verdict.result, Final::Inconclusive { reasons });
        let text = verdict.to_string();
        assert!(
            text.contains("    unjudged: node 2: votes unseen"),
            "{text}"
        );
        assert!(
            text.contains("  unmeasured: no-equivocation unjudged for node 2: votes unseen\n"),
            "{text}"
        );
    }

    #[test]
    fn host_gaps_make_only_a_pass_inconclusive() {
        let mut scenario = plain().slots(20);
        let (mut run, selection) = sequential_run(&mut scenario);
        assert_eq!(judge(&run.records, &selection).result, Final::Pass);
        run.records.nodes[1].unseen_votes = Some("votes unseen".to_owned());
        run.records
            .unmeasured
            .push("a drop count unread".to_owned());
        let verdict = judge(&run.records, &selection);
        assert_eq!(
            verdict.result,
            Final::Inconclusive {
                reasons: vec![
                    "a drop count unread".to_owned(),
                    "no-equivocation unjudged for node 1: votes unseen".to_owned()
                ]
            }
        );
        assert!(
            verdict
                .to_string()
                .contains("    unjudged: node 1: votes unseen"),
            "{verdict}"
        );
    }

    #[test]
    fn a_peer_that_never_reaches_the_slot_or_anchors_past_it_keeps_it_open_for_nobody() {
        let down = (4, 0, 50);
        let state_synced = (9, 1, 200);
        let peers = decided(&[down, state_synced, (5, 3, 105)]);
        assert!(!peers.open_at_a_peer(5, 2, Offset::from_millis(110)));
        assert!(peers.open_at_a_peer(5, 2, Offset::from_millis(100)));
        let never_deciding = decided(&[down, state_synced]);
        assert!(!never_deciding.open_at_a_peer(5, 2, Offset::from_millis(110)));

        let mut record = kept_record();
        record.lost_persist_at.push(1);
        voted(&mut record, 5, 1, 1, 150);
        let lost = restarted(&record, true, &[down, state_synced, (5, 3, 105)]);
        assert_eq!(
            lost.check,
            RestartCheck::Lost {
                revotes: 1,
                while_open: Vec::new(),
                already_final: vec![(5, "vote", 0)],
                held: false,
            }
        );
    }

    #[test]
    fn a_restart_without_a_boot_or_an_earlier_vote_is_vacuous() {
        let record = kept_record();
        let missing = RestartReport::of(&record, 2, 2, false, false, false, &decided(&[]));
        assert_eq!(
            missing,
            Err("incarnation 2 of node 2 has no recorded boot".to_owned())
        );
        let mut fresh = RunRecord::default();
        fresh.boots.insert(1, Offset::from_millis(100));
        voted(&mut fresh, 8, 0, 1, 120);
        let kept = restarted(&fresh, false, &[]);
        assert!(kept.vacuous());
        assert!(
            kept.to_string().contains(
                "restart-safety hazard: vacuous: node 2 sent no vote before the restart\n"
            ),
            "{kept}"
        );
        let lost = restarted(&fresh, true, &[]);
        let text = lost.to_string();
        assert!(
            text.contains(
                "milestone re-voted while open (node 2): vacuous: node 2 sent no vote before the \
                 restart\n    milestone re-voted a slot already final"
            ),
            "{text}"
        );
        assert!(
            text.ends_with("final (node 2): vacuous: node 2 sent no vote before the restart\n"),
            "{text}"
        );
    }

    #[test]
    fn a_lost_restart_re_vote_is_judged_against_the_peers_decisions_at_its_send() {
        let mut record = kept_record();
        record.lost_persist_at.push(1);
        voted(&mut record, 5, 1, 1, 110);
        voted(&mut record, 6, 0, 1, 112);
        let lost = |held, at: &[(u64, u64, i64)]| restarted_held(&record, true, held, at);
        let both = lost(false, &[(5, 0, 105), (5, 1, 105), (5, 2, 30), (5, 3, 120)]);
        assert_eq!(
            both.check,
            RestartCheck::Lost {
                revotes: 1,
                while_open: vec![(5, "vote", 0)],
                already_final: vec![(5, "vote", 0)],
                held: false,
            }
        );
        let text = both.to_string();
        assert!(
            text.contains(
                "milestone re-voted while open (node 2): reached, 1 vote keys at slots 5 (of 1 \
                 re-voted keys)\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "milestone re-voted a slot already final (node 2): reached, 1 vote keys at slots 5 \
                 (of 1 re-voted keys)\n"
            ),
            "{text}"
        );

        let final_everywhere = [(5, 0, 105), (5, 1, 105), (5, 3, 105)];
        let closed = lost(false, &final_everywhere);
        let text = closed.to_string();
        assert!(
            text.contains(
                "while open (node 2): NOT reached, of 1 re-voted keys; forcing it needs \
                 .hold_until(..) and .expect_open_revote(2)\n"
            ),
            "{text}"
        );
        let held = lost(true, &final_everywhere).to_string();
        assert!(
            held.contains("while open (node 2): NOT reached, of 1 re-voted keys\n"),
            "{held}"
        );
        assert!(!held.contains("event-triggered"), "{held}");

        let only_itself = lost(false, &[(5, 2, 30), (5, 0, 115)]);
        assert_eq!(
            only_itself.check,
            RestartCheck::Lost {
                revotes: 1,
                while_open: vec![(5, "vote", 0)],
                already_final: Vec::new(),
                held: false,
            }
        );
        let text = only_itself.to_string();
        assert!(
            text.contains("already final (node 2): NOT reached, of 1 re-voted keys\n"),
            "{text}"
        );
        assert!(!text.contains("restart-safety hazard"), "{text}");
        assert!(!text.contains("step 4"), "{text}");
    }

    #[test]
    fn a_hold_is_refused_past_the_run_s_end_or_on_a_boot_never_scheduled() {
        let refused = |scenario: Scenario| match scenario.needs() {
            Err(Refusal::Scenario(reasons)) => reasons,
            other => panic!("{other:?}"),
        };
        let hold = |scenario: Scenario, incarnation, cap| {
            let until = Trigger::Booted {
                node: 2,
                incarnation,
            };
            let after = Duration::from_millis(10);
            let hold = Hold { until, after, cap };
            scenario.hold_until(
                Slot(10)..Slot(30),
                Match::any().from([2]).to([0]).kinds(["vote"]),
                hold,
            )
        };
        let name = |incarnation, cap: Offset| {
            format!(
                ".hold_until(Slot(10)..Slot(30), [2], [0], {{\"vote\"}}, Booted {{ node: 2, \
                 incarnation: {incarnation} }}, 10ms, {cap:?})"
            )
        };
        let end = Offset::end_of(45);
        assert_eq!(
            refused(hold(lost(), 1, end)),
            [format!(
                "{}: its cap {end:?} must fall before the run's end {end:?}",
                name(1, end)
            )]
        );
        let cap = Offset::deadline(30);
        assert_eq!(
            refused(hold(lost(), 2, cap)),
            [format!(
                "{}: Booted {{ node: 2, incarnation: 2 }} never fires: no .restart(..) or \
                 .join(..) boots it",
                name(2, cap)
            )]
        );
        let early = Offset::deadline(5);
        let boot = Offset::deadline(24);
        assert_eq!(
            refused(hold(lost(), 1, early)),
            [
                format!(
                    "{}: its cap {early:?} falls before its window opens at slot 10",
                    name(1, early)
                ),
                format!(
                    "{}: Booted {{ node: 2, incarnation: 1 }} boots at {boot:?}, so its release \
                     at {:?} is not before its cap {early:?}",
                    name(1, early),
                    boot + Duration::from_millis(10)
                )
            ]
        );
        let built = hold(lost(), 1, cap).sim_node(2, |spec| spec.validator());
        assert_eq!(
            refused(built),
            [format!(
                "{}: node 2 carries a .sim_node(..), which may restart it outside the schedule, \
                 so Booted {{ node: 2, incarnation: 1 }} cannot be placed",
                name(1, cap)
            )]
        );
        let twice = hold(hold(lost(), 1, cap), 1, cap);
        assert_eq!(
            refused(twice),
            [format!(
                "{} and {}: both holds may match one message; give them disjoint windows, \
                 senders, recipients, kinds or slots",
                name(1, cap),
                name(1, cap)
            )]
        );
        let held = Hold {
            until: Trigger::Booted {
                node: 2,
                incarnation: 1,
            },
            after: Duration::from_millis(10),
            cap,
        };
        let votes = |from: u64| Match::any().from([from]).to([0]).kinds(["vote"]);
        let elsewhere = hold(lost(), 1, cap).hold_until(Slot(10)..Slot(30), votes(3), held);
        assert!(elsewhere.needs().is_ok());
        let about = |scenario: Scenario, slots: Range<u64>| {
            let slots = Slot(slots.start)..Slot(slots.end);
            scenario.hold_until(Slot(10)..Slot(30), votes(2).about(slots), held)
        };
        assert!(about(about(lost(), 12..14), 14..16).needs().is_ok());
        let overlapping = refused(about(about(lost(), 12..15), 14..16));
        assert_eq!(overlapping.len(), 1, "{overlapping:?}");
        assert!(
            overlapping[0].ends_with("kinds or slots"),
            "{overlapping:?}"
        );
        assert!(hold(lost(), 1, cap).needs().is_ok());
    }

    #[test]
    fn an_open_revote_is_refused_without_a_restart() {
        let refused = match plain().expect_open_revote(2).needs() {
            Err(Refusal::Scenario(reasons)) => reasons,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            refused,
            [".expect_open_revote(2): node 2 has no .restart(..) to judge"]
        );
    }

    #[test]
    fn an_expected_restart_hazard_is_refused_without_a_restart_that_keeps_persist() {
        let refused = |scenario: Scenario| match scenario.needs() {
            Err(Refusal::Scenario(reasons)) => reasons,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            refused(lost().expect_restart_hazard(2)),
            [
                ".expect_restart_hazard(2): node 2 has no .restart(..) that keeps its persist \
              (Kept, Torn or LedgerLost) to judge"
            ]
        );
        assert_eq!(
            refused(plain().expect_restart_hazard(4)),
            [".expect_restart_hazard(4): node ids are 0..4"]
        );
    }

    #[test]
    fn a_within_era_equivocation_fails_beside_an_expected_lost_persist_re_vote() {
        let revote = Outcome::ExpectViolation(Some(Safety::LostPersistRevote));
        let verdict = verdict_of(&mut lost().double_vote(1, AT).outcome(revote));
        assert_eq!(
            causes(&verdict),
            ["no-equivocation violated: slot 10: 2 different vote messages ({1})"],
            "{verdict}"
        );
        assert!(!safety(&verdict, Safety::NoEquivocation).exempt.is_empty());
    }

    #[test]
    fn slot_lists_compress_runs_before_truncating() {
        assert_eq!(runs([0, 1, 2, 3, 5, 7, 8]), "0..=3, 5, 7..=8");
        let gappy = (0..20).map(|slot| slot * 2);
        assert_eq!(
            runs(gappy),
            "0, 2, 4, 6, 8, 10, 12, 14, .. (20 slots in all)"
        );
    }

    #[test]
    fn the_floor_fires_outside_the_derived_scopes() {
        let mut scenario = plain().crash(Slot(10), 3, Loses::Memory);
        let (run, mut selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert_eq!(verdict.floor.nodes[&3].checked(), 10 - IN_FLIGHT);
        let text = verdict.to_string();
        assert!(
            text.contains("    nodes 0, 1, 2: judged at slots 0..40\n"),
            "{text}"
        );
        assert!(
            text.contains("    node 3: judged at slots 0..8\n"),
            "{text}"
        );
        selection.needs.scopes.clear();
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.floor.status, FloorStatus::Failed);
        let missing = &verdict.floor.nodes[&3].missing;
        let first = missing[0];
        assert!(first > 10, "slots commit ahead of their deadlines");
        assert_eq!(*missing, (first..40).collect::<Vec<u64>>());
        let cause = &causes(&verdict)[0];
        assert!(
            *cause == format!("liveness floor: no block node 3 at slot {first}..=39"),
            "{cause}"
        );
        selection.needs.outcome = Outcome::Characterize;
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.floor.status, FloorStatus::Reported);
        assert_eq!(verdict.result, Final::Characterized);
    }

    #[test]
    fn opaque_hatches_scope_conservatively_and_a_full_scope_skips_the_floor() {
        let mut scenario = plain().sim_network(|_| reliable());
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.floor.status, FloorStatus::Skipped);
        assert_eq!(
            verdict.result,
            Final::SafetyPassLivenessNotJudged {
                scoped_out_by: vec![".sim_network(..)".to_owned()]
            },
            "{verdict}"
        );
        assert!(verdict.result.passed());
        let value = serde_json::to_value(&verdict.result).expect("serializes");
        assert_eq!(
            value,
            serde_json::json!({
                "verdict": "safety-pass-liveness-not-judged",
                "scoped_out_by": [".sim_network(..)"]
            })
        );
        assert!(
            verdict.to_string().ends_with(
                "oracle verdict: safety pass; liveness NOT judged (every (node, slot) scoped out \
                 by .sim_network(..))"
            ),
            "{verdict}"
        );
        assert!(
            verdict.scope_mix.is_empty(),
            "a whole-run scope repeats the run's mix"
        );
        let mut scenario = plain().sim_at(Slot(30), |_, _| {});
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.floor.checked(), 4 * 30);
        assert_eq!(verdict.scope_mix[0].slots, (30, 40));
    }

    #[test]
    fn a_run_that_finalizes_nothing_is_vacuous() {
        let mut scenario = plain().sim_network(|_| {
            let silence: DropRule = Box::new(|_, _| true);
            drop_any(reliable(), vec![silence])
        });
        let verdict = verdict_of(&mut scenario);
        assert_eq!(
            vacuous(&verdict),
            ["agreement compared nothing: no slots finalized by two or more correct nodes"]
        );
    }

    #[test]
    fn an_op_that_never_took_effect_is_vacuous() {
        let mut scenario = plain();
        let (run, mut selection) = sequential_run(&mut scenario);
        let unrun = plain()
            .crash(Slot(5), 1, Loses::Memory)
            .needs()
            .expect("needs");
        selection.needs.schedule = unrun.schedule;
        let verdict = judge(&run.records, &selection);
        assert_eq!(
            vacuous(&verdict),
            [".crash(Slot(5), 1, Loses::Memory) never took effect"]
        );
    }

    #[test]
    fn a_scheduled_crash_of_a_node_already_down_never_takes_effect() {
        let vote = |message: &WireMessage| matches!(cadence_of(message), Some(CadenceWireMsg::Vote { slot, .. }) if slot == Slot(15));
        let mut scenario = plain()
            .outcome(Outcome::Characterize)
            .sim_node(2, move |spec| {
                spec.validator()
                    .crash_on_send(vote, Duration::from_secs(30))
            })
            .crash(Slot(18), 2, Loses::Memory)
            .restart(Slot(22), 2, Persist::Kept);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(
            vacuous(&verdict),
            [".crash(Slot(18), 2, Loses::Memory) never took effect"]
        );
    }

    fn restart_of(verdict: &Verdict, step: &str) -> RestartReport {
        let op = verdict.ops.iter().find(|op| op.step == step);
        match op.map(|op| &op.restart) {
            Some(Some(Ok(report))) => report.clone(),
            _ => panic!("{step}\n{verdict}"),
        }
    }

    #[test]
    fn a_restart_after_a_hatch_restart_judges_the_incarnation_it_booted() {
        let vote = |message: &WireMessage| matches!(cadence_of(message), Some(CadenceWireMsg::Vote { slot, .. }) if slot == Slot(8));
        let torn = Persist::Torn {
            logs: vec![PersistLog::Cadence, PersistLog::Ledger],
        };
        let mut scenario = plain()
            .slots(60)
            .storage(Storage::File)
            .sim_node(3, move |spec| {
                spec.validator()
                    .crash_on_send(vote, Duration::from_millis(300))
            })
            .crash(Slot(20), 3, Loses::Memory)
            .restart(Slot(24), 3, torn.clone());
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.ops.iter().all(|op| op.activated), "{verdict}");
        let tears = &run.records.node(3).tears;
        assert!(
            !tears.is_empty() && tears.iter().all(|tear| tear.incarnation == 2),
            "{tears:?}"
        );
        let report = restart_of(&verdict, &format!(".restart(Slot(24), 3, {torn})"));
        assert_eq!(report.incarnation, 2);
        assert_eq!(report.booted, Offset::deadline(24));
    }

    #[test]
    fn a_stale_join_reports_a_restart_over_its_kept_persist() {
        let stale = Stores::Stale {
            frozen_at: Slot(20),
        };
        let mut scenario = plain().slots(60).join(Slot(30), 3, stale);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.ops.iter().all(|op| op.activated), "{verdict}");
        let report = restart_of(&verdict, &format!(".join(Slot(30), 3, {stale})"));
        assert_eq!(report.incarnation, 1);
        assert_eq!(report.booted, Offset::deadline(30));
        assert!(
            matches!(
                report.check,
                RestartCheck::Hazard {
                    eligibility: Eligibility::Never,
                    ref conflicting,
                    ..
                } if conflicting.is_empty()
            ),
            "{verdict}"
        );
        let text = verdict.to_string();
        assert!(text.ends_with("oracle verdict: pass"), "{text}");
    }

    #[test]
    fn a_join_that_never_anchors_is_vacuous() {
        let mut scenario = plain()
            .slots(370)
            .join(Slot(320), 3, Stores::Empty)
            .sim_network(|_| {
                let unsynced: DropRule = Box::new(|link, message| {
                    link.to == NodeId::dummy(3) && message.kind == "state-resp"
                });
                drop_any(reliable(), vec![unsynced])
            });
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.anchored[0].anchor, None);
        assert_eq!(
            vacuous(&verdict),
            [
                "node 3 joined at slot 320 and never anchored: the anchored milestone was not reached"
            ]
        );
    }

    #[test]
    fn txs_count_the_nodes_up_at_the_end_from_their_anchor() {
        let mut scenario = plain()
            .slots(370)
            .source(Source::Mempool)
            .txs(0..3, Offset::deadline(10)..Offset::deadline(30), 12)
            .join(Slot(320), 3, Stores::Empty)
            .crash(Slot(350), 2, Loses::Memory);
        let verdict = verdict_of(&mut scenario);
        assert!(verdict.anchored[0].anchor.is_some());
        let [report] = &verdict.txs[..] else {
            panic!("{:?}", verdict.txs);
        };
        assert_eq!(report.counted, BTreeSet::from([0, 1, 3]));
        assert!(report.anywhere > 0);
        assert_eq!(report.everywhere, report.anywhere);
    }

    #[test]
    fn tx_commits_are_judged_only_under_assert_or_their_own_expectation() {
        let isolated = |outcome: Outcome| {
            plain()
                .slots(100)
                .source(Source::Mempool)
                .isolate(Slot(40)..Slot(75), 0)
                .txs([0], Offset::deadline(44)..Offset::deadline(52), 8)
                .judge_scoped_txs()
                .outcome(outcome)
        };
        let missed = |verdict: &Verdict| {
            report(&verdict.safety, Safety::TxCommitted).is_some_and(SafetyReport::fired)
        };
        let verdict = verdict_of(&mut isolated(Outcome::Characterize));
        assert!(missed(&verdict));
        assert_eq!(verdict.result, Final::Characterized);
        let other = Outcome::ExpectViolation(Some(Safety::NoEquivocation));
        let verdict = verdict_of(&mut isolated(other));
        assert!(missed(&verdict));
        assert!(
            matches!(&verdict.result, Final::Fail { causes, .. }
                if causes.iter().all(|cause| !cause.starts_with("tx-committed"))),
            "{:?}",
            verdict.result
        );
        let verdict = verdict_of(&mut isolated(Outcome::Assert));
        assert!(
            matches!(&verdict.result, Final::Fail { causes, .. }
                if causes.iter().any(|cause| cause.starts_with("tx-committed violated"))),
            "{:?}",
            verdict.result
        );
    }

    #[test]
    fn scoped_txs_that_commit_in_time_count_as_judged_and_say_so() {
        let mut scenario = plain().source(Source::Mempool).byzantine(1).txs(
            [1],
            Offset::deadline(10)..Offset::deadline(20),
            4,
        );
        let verdict = verdict_of(&mut scenario);
        let [report] = &verdict.txs[..] else {
            panic!("{:?}", verdict.txs);
        };
        assert_eq!(
            (report.judged, report.in_time, report.scoped_in_time),
            (4, 4, 4)
        );
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(
            verdict
                .to_string()
                .contains("    4 txs sent only to scoped-out targets committed in time anyway\n"),
            "{verdict}"
        );
    }

    #[test]
    fn txs_to_a_target_down_across_the_window_are_vacuous() {
        let mut scenario = plain()
            .source(Source::Mempool)
            .sim_at(Slot(8), |swarm, _| {
                crash_at(swarm, NodeId::dummy(3), at_deadline(9));
                restart_at(swarm, NodeId::dummy(3), at_deadline(32));
            })
            .txs([3], Offset::deadline(10)..Offset::deadline(30), 10);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(
            vacuous(&verdict),
            [".txs([3], 1.2s..3.2s, 10) delivered nothing: every target was down"]
        );
    }

    #[test]
    #[should_panic(expected = "the host recorded 0 txs_delivered for 1 ops")]
    fn a_host_that_under_fills_a_count_panics() {
        let mut scenario =
            plain()
                .source(Source::Mempool)
                .txs([0], Offset::deadline(10)..Offset::deadline(30), 4);
        let (mut run, selection) = sequential_run(&mut scenario);
        run.records.txs_delivered.clear();
        judge(&run.records, &selection);
    }

    fn everything(_: &Config) -> DropRule {
        Box::new(|_, _| true)
    }

    fn delivered(run: &SimRun, node: u64) -> u64 {
        run.swarm.with_node(&NodeId::dummy(node), |sim| {
            sim.traffic().values().map(|t| t.delivered.messages).sum()
        })
    }

    #[test]
    fn a_scoped_drop_rule_touches_only_its_nodes_counts_and_scopes_only_them() {
        let mut scenario = plain().sim_drop([3], everything);
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert_eq!(delivered(&run, 3), 0);
        assert!(delivered(&run, 0) > 0);
        let dropped = verdict.wire_rules[0].count;
        assert!(dropped > 0);
        assert_eq!(verdict.floor.nodes[&3].checked(), 0);
        for node in 0..3 {
            assert_eq!(verdict.floor.nodes[&node].checked(), 40, "{verdict}");
        }
        let text = verdict.to_string();
        assert!(
            text.contains(&format!(
                "  wire rule .sim_drop([3], ..): dropped {dropped} messages\n"
            )),
            "{text}"
        );
        assert!(text.contains("    node 3: no slot judged\n"), "{text}");
        assert!(
            text.contains("scoped out: node 3, slots 0.., by .sim_drop([3], ..)"),
            "{text}"
        );
        let mut scenario = plain()
            .sim_network(|_| reliable())
            .sim_drop([3], everything);
        let (run, _) = sequential_run(&mut scenario);
        assert_eq!(delivered(&run, 3), 0, "the rule composes with .sim_network");
    }

    #[test]
    fn withheld_relays_drop_only_other_proposers_chunks() {
        let relay = BTreeSet::from([NodeId::dummy(3)]);
        let mut scenario =
            plain().sim_drop([3], move |config| relayed_chunks(config, relay.clone()));
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.wire_rules[0].count > 0, "{verdict}");
        let excluded = |run: &SimRun| {
            run.swarm
                .with_node(&NodeId::dummy(0), SimNode::excluded_in_blocks)
        };
        let (plain_run, _) = sequential_run(&mut plain());
        let silent = BTreeSet::from([NodeId::dummy(3)]);
        let mut scenario =
            plain().sim_drop([3], move |config| silent_proposers(config, silent.clone()));
        let (silent_run, _) = sequential_run(&mut scenario);
        assert_eq!(
            excluded(&run),
            excluded(&plain_run),
            "node 3's own lanes arrive"
        );
        assert!(excluded(&silent_run) > excluded(&plain_run));
        let none = BTreeSet::new();
        let mut scenario =
            plain().sim_drop([3], move |config| relayed_chunks(config, none.clone()));
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.wire_rules[0].count, 0);
        assert!(matches!(verdict.result, Final::Vacuous { .. }), "{verdict}");
    }

    #[test]
    fn a_drop_rule_that_dropped_nothing_is_vacuous() {
        let mut scenario =
            plain().sim_drop([1, 2], |_| Box::new(|_, message| message.kind == "tx"));
        let verdict = verdict_of(&mut scenario);
        assert_eq!(vacuous(&verdict), [".sim_drop([1, 2], ..) dropped nothing"]);
        assert!(
            verdict
                .to_string()
                .contains("wire rule .sim_drop([1, 2], ..): dropped NOTHING"),
            "{verdict}"
        );
    }

    #[test]
    fn a_windowed_drop_rule_scopes_its_window_and_the_recovery_after_it() {
        let mut scenario = Scenario::new(Question::Protocol, 4)
            .seed(7)
            .slots(50)
            .scheme(Scheme::D33Secp)
            .sim_drop_during(Slot(10), Slot(20), [3], everything);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert_eq!(verdict.floor.nodes[&3].judged, [(0, 8), (30, 50)]);
        assert!(verdict.wire_rules[0].count > 0);
        assert!(
            verdict.to_string().contains(
                "scoped out: node 3, slots 8..30, by .sim_drop_during(Slot(10), Slot(20), [3], ..)"
            ),
            "{verdict}"
        );
    }

    #[test]
    fn link_latency_scopes_its_window_and_judges_before_and_after() {
        let slowed = Arc::new(Mutex::new(None));
        let probe = Arc::clone(&slowed);
        let mut scenario = Scenario::new(Question::Protocol, 4)
            .seed(7)
            .slots(80)
            .scheme(Scheme::D33Secp)
            .link_latency(Slot(20), Slot(40), Duration::from_millis(1_500))
            .sim_probe(Slot(39), move |swarm, _| {
                let last = swarm.with_node(&NodeId::dummy(0), |sim| {
                    sim.blocks().keys().next_back().copied()
                });
                *probe.lock().expect("not poisoned") = last;
            });
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let last = slowed.lock().expect("not poisoned").expect("a block");
        assert!(last < Slot(35), "the links were not slowed: {last:?}");
        for node in 0..4 {
            assert_eq!(verdict.floor.nodes[&node].judged, [(0, 20), (50, 80)]);
        }
        let text = verdict.to_string();
        for line in [
            "  .link_latency(Slot(20), Slot(40), 1.5s): native\n",
            "    nodes 0, 1, 2, 3: judged at slots 0..20, 50..80\n",
            "    scoped out: every node, slots 20..50, by .link_latency(Slot(20), Slot(40), 1.5s)",
            "  path mix decided between the deadlines of slots 20 and 50 (scoped out by \
             .link_latency(Slot(20), Slot(40), 1.5s)):\n    node 0: Fast ",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
        assert_eq!(verdict.scope_mix.len(), 1);
        let scoped = &verdict.scope_mix[0];
        assert_eq!(scoped.slots, (20, 50));
        assert_eq!(scoped.nodes.len(), 4);
        for (node, mix) in &scoped.nodes {
            let total = verdict.path_mix[node].total();
            assert!(mix.total() > 0 && mix.total() < total, "{verdict}");
        }
    }

    fn own_votes(_: &Config) -> DropRule {
        Box::new(|link, message| link.from == NodeId::dummy(1) && message.kind == "vote")
    }

    #[test]
    fn a_send_dropped_at_the_sender_is_counted_and_logged_with_no_recipient() {
        let mut scenario = plain().sim_drop([1], own_votes);
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        run.swarm.with_node(&NodeId::dummy(1), |sim| {
            assert!(sim.sent("vote") > 0);
            assert_eq!(verdict.wire_rules[0].count, sim.sent("vote"), "{verdict}");
            assert_eq!(sim.first_sent_at("vote", Slot(5)), None);
            let votes = sim.sends().iter().filter(|sent| sent.kind == "vote");
            assert!(votes.clone().all(|sent| sent.to.is_empty()));
            let dropped: usize = votes.map(|sent| sent.dropped.len()).sum();
            assert_eq!(dropped as u64, sim.sent("vote"));
            assert!(sim.first_sent_at("path-vote", Slot(5)).is_some());
        });
    }

    #[test]
    fn overlapping_drop_rules_each_count_their_own_matches() {
        let everything_from_1: fn(&Config) -> DropRule =
            |_| Box::new(|link, _| link.from == NodeId::dummy(1));
        let mut scenario = plain()
            .sim_drop([1], everything_from_1)
            .sim_drop([1], own_votes);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let (all, votes) = (verdict.wire_rules[0].count, verdict.wire_rules[1].count);
        assert!(votes > 0 && all > votes, "{verdict}");
    }

    #[test]
    fn a_scoped_send_delay_holds_only_its_nodes_sends_counts_and_scopes_only_them() {
        const HOLD: Duration = Duration::from_millis(30);
        let mut scenario = plain().sim_delay([1], |_| {
            Box::new(|_, message, _| (wire_kind(message) == "vote").then_some(HOLD))
        });
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let delayed = verdict.wire_rules[0].count;
        run.swarm.with_node(&NodeId::dummy(1), |sim| {
            assert_eq!(delayed, sim.sent("vote"));
            for sent in sim.sends() {
                let hold = if sent.kind == "vote" {
                    HOLD
                } else {
                    Duration::ZERO
                };
                assert!(sent.to.iter().all(|(_, at)| *at == sent.at + hold));
            }
        });
        run.swarm.with_node(&NodeId::dummy(0), |sim| {
            let on_time = |sent: &crate::sim::Sent| sent.to.iter().all(|(_, at)| *at == sent.at);
            assert!(sim.sends().iter().all(on_time));
        });
        assert_eq!(verdict.floor.nodes[&1].checked(), 0);
        assert_eq!(verdict.floor.checked(), 3 * 40);
        let text = verdict.to_string();
        for line in [
            format!("  wire rule .sim_delay([1], ..): delayed {delayed} messages\n"),
            "    scoped out: node 1, slots 0.., by .sim_delay([1], ..): its sends may be delayed\n"
                .to_owned(),
        ] {
            assert!(text.contains(&line), "{line}\n{text}");
        }
        let mut scenario =
            plain().sim_delay_during(Slot(10), Slot(20), [1], |_| Box::new(|_, _, _| None));
        let verdict = verdict_of(&mut scenario);
        assert_eq!(
            vacuous(&verdict),
            [".sim_delay_during(Slot(10), Slot(20), [1], ..) delayed nothing"]
        );
        assert_eq!(verdict.floor.nodes[&1].judged, [(0, 8), (30, 40)]);
    }

    #[test]
    fn a_send_delay_counts_only_the_copies_a_drop_rule_lets_through() {
        let mut scenario = plain()
            .sim_drop([1], |_| {
                Box::new(|link, message| message.kind == "vote" && link.to == NodeId::dummy(0))
            })
            .sim_delay([1], |_| {
                Box::new(|_, message, _| {
                    (wire_kind(message) == "vote").then_some(Duration::from_millis(5))
                })
            });
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        let (dropped, delayed) = (verdict.wire_rules[0].count, verdict.wire_rules[1].count);
        assert!(dropped > 0 && delayed > 0, "{verdict}");
        run.swarm.with_node(&NodeId::dummy(1), |sim| {
            assert_eq!(dropped + delayed, sim.sent("vote"));
            let logged: usize = sim
                .sends()
                .iter()
                .filter(|sent| sent.kind == "vote")
                .map(|sent| sent.to.len())
                .sum();
            assert_eq!(delayed, logged as u64);
        });
    }

    #[test]
    fn jitter_keeps_the_floor_and_composes_with_a_latency_window() {
        let jitter = Duration::from_millis(1);
        let digest = |scenario: Scenario| {
            run_digest(&sequential_run(&mut scenario.sim_sequential()).0.swarm)
        };
        assert_ne!(digest(plain()), digest(plain().jitter(jitter)));
        let mut scenario = Scenario::new(Question::Protocol, 4)
            .seed(7)
            .slots(50)
            .scheme(Scheme::D33Secp)
            .jitter(jitter)
            .link_latency(Slot(10), Slot(20), Duration::from_millis(500));
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert_eq!(verdict.selection.needs.scopes.len(), 1, "{verdict}");
        for node in 0..4 {
            assert_eq!(verdict.floor.nodes[&node].judged, [(0, 10), (30, 50)]);
        }
    }

    #[test]
    fn agreement_over_empty_blocks_says_so() {
        let all: BTreeSet<NodeId> = (0..4).map(NodeId::dummy).collect();
        let mut scenario = plain().sim_drop([0, 1, 2, 3], move |config| {
            silent_proposers(config, all.clone())
        });
        let (run, selection) = sequential_run(&mut scenario);
        run.swarm.with_node(&NodeId::dummy(0), |sim| {
            assert_eq!(sim.empty_blocks(), sim.blocks().len() as u64);
            assert!(sim.excluded_in_blocks() >= sim.empty_blocks());
            assert!(sim.excluded_in_votes() > 0);
        });
        let verdict = judge(&run.records, &selection);
        let report = safety(&verdict, Safety::Agreement);
        assert!(report.compared > 0);
        assert_eq!(report.empty, report.compared, "{verdict}");
        let text = verdict.to_string();
        assert!(
            text.contains("all empty (every lane excluded): agreement over empty blocks"),
            "{text}"
        );
        assert!(
            text.ends_with(
                "oracle verdict: safety pass; liveness NOT judged (every (node, slot) scoped out \
                 by .sim_drop([0, 1, 2, 3], ..))"
            ),
            "{text}"
        );
    }

    #[test]
    fn a_short_late_start_is_judged_after_its_catch_up_allowance() {
        let mut scenario = plain().slots(60).join(Slot(15), 3, Stores::Empty);
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert_eq!(verdict.anchored[0].by, CatchUp::ChainSync, "{verdict}");
        assert!(verdict.anchored[0].held(), "{verdict}");
        assert_eq!(verdict.floor.nodes[&3].judged, [(35, 60)]);
        run.swarm.with_node(&NodeId::dummy(3), |sim| {
            assert_eq!(sim.incarnation(), 1);
            assert!(sim.blocks_on(CommitPath::ChainSync).contains(&Slot(0)));
        });
        let text = verdict.to_string();
        assert!(
            text.contains(
                "    scoped out: node 3, slots 0..35, by .join(Slot(15), 3, Stores::Empty): a late \
                 start that catches up by Chain Sync: the recovery allowance (10 slots) and K (10 \
                 slots) after the join\n"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "  milestone chain-synced(node 3): held, no State Sync anchor since its join at \
                 slot 15\n"
            ),
            "{text}"
        );
    }

    fn small_join(seed: u64, at: u64) -> Scenario {
        plain()
            .seed(seed)
            .slots(at + 60)
            .sync_profile(SyncProfile::Small)
            .join(Slot(at), 3, Stores::Empty)
    }

    #[test]
    fn a_late_start_at_the_chain_sync_margin_does_not_anchor() {
        for seed in [7, 99] {
            let verdict = verdict_of(&mut small_join(seed, 249));
            assert_eq!(verdict.result, Final::Pass, "{verdict}");
            assert_eq!(verdict.anchored[0].by, CatchUp::ChainSync, "{verdict}");
            assert_eq!(verdict.anchored[0].anchor, None, "{verdict}");
        }
    }

    #[test]
    fn the_layer_sees_the_sim_s_anchors_and_finalized_paths() {
        let log = RunLog::register(4);
        let (run, _) = observed_on(&log, || sequential_run(&mut small_join(7, 311)));
        let observed = log.take_observed(3);
        let anchored: Vec<Slot> = observed
            .iter()
            .filter_map(|observed| match observed {
                Observed::Anchored { slot } => Some(*slot),
                _ => None,
            })
            .collect();
        let mut finalized = BTreeMap::new();
        for observed in &observed {
            if let Observed::Finalized { slot, path } = observed {
                finalized.entry(*slot).or_insert(*path);
            }
        }
        run.swarm.with_node(&NodeId::dummy(3), |sim| {
            let anchors: Vec<Slot> = sim.anchors().iter().map(|(_, slot)| *slot).collect();
            assert!(!anchors.is_empty());
            assert_eq!(anchored, anchors);
            let blocks: BTreeMap<Slot, CommitPath> = sim
                .blocks()
                .iter()
                .map(|(slot, record)| (*slot, record.path))
                .collect();
            assert!(!blocks.is_empty());
            assert_eq!(finalized, blocks);
        });
    }

    #[test]
    fn a_chain_sync_late_start_that_state_syncs_is_vacuous() {
        let mut scenario = small_join(7, 311);
        let (run, mut selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        let anchor = verdict.anchored[0].anchor.expect("it state synced").slot;
        let scope = &mut selection.needs.scopes[0];
        scope.until = Until::Slot(331);
        scope.joined.as_mut().expect("a join's scope").catch_up = CatchUp::ChainSync;
        let verdict = judge(&run.records, &selection);
        assert_eq!(
            vacuous(&verdict),
            [format!(
                "node 3 joined at slot 311: expected a Chain Sync catch-up, but it State Synced \
                 at slot {anchor}"
            )]
        );
        assert!(
            verdict.to_string().contains(&format!(
                "  milestone chain-synced(node 3): NOT held, it State Synced at slot {anchor} \
                 (joined at slot 311)\n"
            )),
            "{verdict}"
        );
    }

    #[test]
    fn a_restart_that_state_syncs_keeps_what_it_emitted_before_the_outage_judged() {
        let mut scenario = plain()
            .slots(420)
            .sync_profile(SyncProfile::Small)
            .crash(Slot(20), 3, Loses::Memory)
            .restart(Slot(360), 3, Persist::Kept);
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let anchors = run
            .swarm
            .with_node(&NodeId::dummy(3), |sim| sim.anchors().to_vec());
        let (incarnation, anchor) = *anchors.last().expect("it state synced");
        assert_eq!(incarnation, 1);
        let end = verdict.floor.scopes[0].end_for(3);
        assert_eq!(verdict.floor.scopes[0].anchors[&3].slot, anchor.0);
        assert_eq!(end, (anchor.0 + 1).max(380));
        assert_eq!(verdict.floor.nodes[&3].judged, [(0, 18), (end, 420)]);
        let mut scenario = plain()
            .slots(420)
            .sync_profile(SyncProfile::Small)
            .crash(Slot(20), 3, Loses::Memory)
            .restart(Slot(360), 3, Persist::Kept);
        let (run, mut selection) = sequential_run(&mut scenario);
        selection.needs.scopes[0].until = Until::Slot(30);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.floor.scopes[0].end_for(3), anchor.0 + 1);
        assert!(
            verdict.to_string().contains(&format!(
                "Persist::Kept): 2 slots in flight before the crash, then the recovery allowance \
                 (10 slots) and K (10 slots) after the restart; extended to slot {} by its State \
                 Sync anchor at slot {}, below which it emits nothing\n",
                anchor.0 + 1,
                anchor.0
            )),
            "{verdict}"
        );
        let anchoring = selection.needs.scopes[0].anchored_in.expect("anchored");
        assert_eq!(anchoring.bound, 410);
        selection.needs.scopes[0].anchored_in = Some(Anchoring {
            bound: anchor.0,
            ..anchoring
        });
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.floor.status, FloorStatus::Failed, "{verdict}");
        assert!(
            verdict.to_string().contains(&format!(
                "; anchored at slot {0}, past the bound of slot {0}, so the anchor does not \
                 extend the scope\n",
                anchor.0
            )),
            "{verdict}"
        );
        selection.needs.scopes[0].anchored_in = None;
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.floor.status, FloorStatus::Failed, "{verdict}");
    }

    #[test]
    fn a_partition_that_state_syncs_its_node_is_extended_to_the_anchor() {
        let mut scenario = plain()
            .slots(480)
            .sync_profile(SyncProfile::Small)
            .sim_drop_during(Slot(20), Slot(340), [3], |_| {
                let three = NodeId::dummy(3);
                Box::new(move |link, _| link.from == three || link.to == three)
            });
        let (run, mut selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let anchor = verdict.floor.scopes[0].anchors[&3];
        assert_eq!(
            selection.needs.scopes[0].anchored_in.map(|a| a.bound),
            Some(390)
        );
        assert!(anchor.slot >= 340, "{verdict}");
        selection.needs.scopes[0].until = Until::Slot(300);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert_eq!(
            verdict.floor.nodes[&3].judged,
            [(0, 18), (anchor.slot + 1, 480)]
        );
        assert!(
            verdict.to_string().contains(&format!(
                "(10 slots); extended to slot {} by its State Sync anchor at slot {}, below which \
                 it emits nothing\n",
                anchor.slot + 1,
                anchor.slot
            )),
            "{verdict}"
        );
    }

    #[test]
    fn a_restart_over_a_lost_ledger_store_keeps_the_vote_persist() {
        let mut scenario = plain().slots(60).crash(Slot(20), 3, Loses::Memory).restart(
            Slot(24),
            3,
            Persist::LedgerLost,
        );
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.ops.iter().all(|op| op.activated), "{verdict}");
        assert!(safety(&verdict, Safety::NoEquivocation).exempt.is_empty());
        run.swarm.with_node(&NodeId::dummy(3), |sim| {
            assert_eq!(sim.incarnation(), 1);
            assert_eq!(sim.persist_era(), 0);
            assert!(sim.executed().expect("executed").slot >= Slot(50));
        });
        let text = verdict.to_string();
        assert!(
            text.contains("  .restart(Slot(24), 3, Persist::LedgerLost): native; only the Ledger"),
            "{text}"
        );
    }

    #[test]
    fn a_lost_ledger_log_on_file_stores_keeps_the_vote_persist() {
        let mut scenario = plain()
            .slots(60)
            .storage(Storage::File)
            .crash(Slot(20), 3, Loses::Memory)
            .restart(Slot(24), 3, Persist::LedgerLost);
        let (run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert!(verdict.ops.iter().all(|op| op.activated), "{verdict}");
        assert!(safety(&verdict, Safety::NoEquivocation).exempt.is_empty());
        run.swarm.with_node(&NodeId::dummy(3), |sim| {
            assert_eq!(sim.persist_era(), 0);
            assert!(sim.executed().expect("executed").slot >= Slot(50));
        });
    }

    #[test]
    fn a_torn_restart_whose_tail_was_not_dropped_is_vacuous() {
        let torn = Persist::Torn {
            logs: vec![PersistLog::Cadence, PersistLog::Ledger],
        };
        let mut scenario = plain()
            .slots(60)
            .storage(Storage::File)
            .crash(Slot(20), 3, Loses::Memory)
            .restart(Slot(24), 3, torn);
        let (mut run, selection) = sequential_run(&mut scenario);
        let verdict = judge(&run.records, &selection);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let tails = &mut run.records.nodes[3].torn_tails;
        assert_eq!(tails.len(), 2, "{tails:?}");
        tails.retain(|tail| tail.log == PersistLog::Cadence);
        let verdict = judge(&run.records, &selection);
        assert_eq!(
            vacuous(&verdict),
            [
                ".restart(Slot(24), 3, Persist::Torn { logs: vec![PersistLog::Cadence, \
              PersistLog::Ledger] }) never took effect"
            ],
            "{verdict}"
        );
        let text = verdict.to_string();
        let line = text
            .lines()
            .find(|line| line.starts_with("  op .restart"))
            .expect("the torn restart's line");
        assert!(
            line.contains("torn tail at boot; ledger.log: ")
                && line.ends_with(", kept no torn tail at boot"),
            "{verdict}"
        );
    }

    fn digest(scenario: Scenario) -> u64 {
        run_digest(&sequential_run(&mut scenario.sim_sequential()).0.swarm)
    }

    #[test]
    fn a_clock_offset_lowers_to_the_node_s_clock_and_scopes_nothing() {
        let ahead = Offset::from_millis(150);
        let typed = digest(plain().clock_offset(1, ahead));
        let hatch = digest(plain().sim_node(1, move |spec| {
            spec.validator().with_clock_offset(clock_diff(ahead))
        }));
        assert_eq!(typed, hatch);
        assert_ne!(typed, digest(plain()));
        let verdict = verdict_of(&mut plain().clock_offset(1, ahead));
        assert_eq!(verdict.floor.checked(), 4 * 40, "{verdict}");
        assert_eq!(verdict.selection.needs.clock_tail, None);
    }

    #[test]
    fn a_behavior_lowers_to_the_wrapped_router_and_judges_the_node_byzantine() {
        let typed = digest(plain().behavior(1, Mute::new));
        assert_eq!(typed, digest(plain().sim_node(1, NodeSpec::mute)));
        assert_ne!(typed, digest(plain()));
        let verdict = verdict_of(&mut plain().behavior(1, Mute::new));
        let text = verdict.to_string();
        assert!(
            text.contains("byzantine (left out of the safety oracles): 1"),
            "{text}"
        );
        assert!(!text.contains("activation not checked"), "{text}");
        assert_eq!(verdict.floor.checked(), 3 * 40, "{verdict}");
    }

    #[test]
    fn a_node_config_lowers_to_the_node_s_config_and_scopes_nothing() {
        let typed = digest(plain().node_config(1, |config| {
            config.node.proposal.source = SourceKind::Fixed;
        }));
        assert_eq!(typed, digest(plain().node_source(1, Source::Fixed)));
        assert_ne!(typed, digest(plain()));
        let verdict = verdict_of(&mut plain().node_config(1, |config| {
            config.node.proposal.source = SourceKind::Fixed;
        }));
        assert_eq!(verdict.floor.checked(), 4 * 40, "{verdict}");
    }

    #[test]
    fn a_lagging_quorum_runs_past_the_end_and_keeps_the_tail_judged() {
        for timing in [TimingPreset::Sim, TimingPreset::Wan { delta_ms: 400 }] {
            for lag_ms in [160, 1_000, 3_000] {
                let behind = Offset::from_millis(-lag_ms);
                let mut scenario = Scenario::new(Question::Protocol, 4)
                    .seed(7)
                    .slots(60)
                    .scheme(Scheme::D33Secp)
                    .timing(timing)
                    .clock_offset(1, behind)
                    .clock_offset(3, behind)
                    .clock_offset(0, Offset::from_millis(1_000))
                    .sim_probe(Slot(59), |swarm, _| {
                        let last = swarm.with_node(&NodeId::dummy(0), |node| {
                            node.blocks().keys().next_back().copied()
                        });
                        assert!(last < Some(Slot(59)), "{last:?}");
                    });
                let verdict = verdict_of(&mut scenario);
                assert_eq!(
                    verdict.result,
                    Final::Pass,
                    "{timing} {lag_ms}ms: {verdict}"
                );
                assert_eq!(verdict.floor.checked(), 4 * 60, "{verdict}");
                let needs = &verdict.selection.needs;
                let extension = Duration::from_millis(lag_ms as u64) + needs.delta() * 3;
                assert_eq!(needs.run_end(), Offset::end_of(60) + extension);
                let text = verdict.to_string();
                assert!(!text.contains("scoped out"), "{text}");
                assert!(
                    text.contains(&format!(
                        "  precondition: run end: 2 clocks run behind, more than f = 1, so \
                         finality runs at the pace of the quorum's clocks, {:?} behind; the run \
                         goes on {extension:?} past its usual end (that lag and 3 delta), so the \
                         last slots finalize within it and stay judged\n",
                        Duration::from_millis(lag_ms as u64)
                    )),
                    "{text}"
                );
            }
        }
    }

    #[test]
    fn a_crash_never_restarted_lets_one_lagging_clock_hold_back_every_quorum() {
        let lag = Duration::from_secs(3);
        let mut scenario = Scenario::new(Question::Protocol, 4)
            .seed(7)
            .slots(60)
            .scheme(Scheme::D33LeanSig)
            .clock_offset(3, Offset::from_millis(-3_000))
            .crash(Slot(5), 0, Loses::Memory);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let needs = &verdict.selection.needs;
        assert_eq!(
            needs.run_end(),
            Offset::end_of(60) + lag + needs.delta() * 3
        );
        assert_eq!(verdict.floor.nodes[&3].checked(), 60, "{verdict}");
        let text = verdict.to_string();
        assert!(
            text.contains(
                "  precondition: run end: 1 clock runs behind and node 0 is down at the run's end \
                 or may stay silent (a .crash never restarted, .byzantine, .sim_node or a \
                 whole-run .sim_drop), so every quorum of n - f = 3 counts a clock behind, so \
                 finality runs at the pace of the quorum's clocks, 3s behind;"
            ),
            "{text}"
        );
        let restarted = Scenario::new(Question::Protocol, 4)
            .seed(7)
            .slots(60)
            .scheme(Scheme::D33LeanSig)
            .clock_offset(3, Offset::from_millis(-3_000))
            .crash(Slot(5), 0, Loses::Memory)
            .restart(Slot(20), 0, Persist::Kept);
        assert_eq!(restarted.needs().expect("needs").clock_tail, None);
    }

    #[test]
    fn a_silent_validator_lets_one_lagging_clock_hold_back_every_quorum() {
        let lagging = || {
            Scenario::new(Question::Protocol, 4)
                .seed(7)
                .slots(60)
                .scheme(Scheme::D33LeanSig)
                .clock_offset(3, Offset::from_millis(-3_000))
        };
        let mut scenario = lagging().byzantine(0).sim_node(0, NodeSpec::mute);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let needs = &verdict.selection.needs;
        assert_eq!(
            needs.run_end(),
            Offset::end_of(60) + Duration::from_secs(3) + needs.delta() * 3
        );
        let text = verdict.to_string();
        assert!(
            text.contains(
                "  precondition: run end: 1 clock runs behind and node 0 is down at the run's end \
                 or may stay silent (a .crash never restarted, .byzantine, .sim_node or a \
                 whole-run .sim_drop), so every quorum"
            ),
            "{text}"
        );
        let deaf = |_: &Config| -> DropRule { Box::new(|_, _| true) };
        let dropped = lagging().sim_drop([0], deaf).needs().expect("needs");
        assert_eq!(dropped.clock_tail.map(|tail| tail.silent), Some([0].into()));
        let windowed = lagging()
            .sim_drop_during(Slot(5), Slot(10), [0], deaf)
            .needs()
            .expect("needs");
        assert_eq!(windowed.clock_tail, None);
    }

    const FORGED: Slot = Slot(20);

    fn finalized_bottom() -> WireMessage {
        let message = CadenceWireMsg::Finalized {
            slot: FORGED,
            metablock: Lanes::new(4, |_| Entry::Excluded),
        };
        cadence_message(message)
    }

    fn one_sender_each() -> impl Iterator<Item = Injection> {
        (0..4).map(|to| Injection {
            at: Offset::deadline(12),
            to,
            claimed: (to + 1) % 4,
            message: finalized_bottom(),
        })
    }

    #[test]
    fn an_injection_lowers_to_swarm_inject_and_counts_what_it_delivered() {
        let typed = digest(plain().inject(one_sender_each()));
        let hatch = digest(plain().sim_at(Slot(11), |swarm, _| {
            for injection in one_sender_each() {
                let message = SimMessage::new(injection.message, WirePriority::High);
                let (to, claimed) = (
                    NodeId::dummy(injection.to),
                    NodeId::dummy(injection.claimed),
                );
                swarm.inject(time_at(injection.at), &to, claimed, message);
            }
        }));
        assert_eq!(typed, hatch);
        assert_ne!(typed, digest(plain()));
        let verdict = verdict_of(&mut plain().inject(one_sender_each()));
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        assert_eq!(
            verdict.injected,
            [Injected {
                op: ".inject(..) at 1.4s".to_owned(),
                messages: 4,
                delivered: 4,
                accepted: None,
            }]
        );
        for node in 0..4 {
            assert_eq!(verdict.floor.nodes[&node].judged, [(0, 10), (22, 40)]);
        }
        let text = verdict.to_string();
        assert!(
            text.contains(
                "  op .inject(..) at 1.4s: delivered 4 of 4 messages to a live recipient\n"
            ),
            "{text}"
        );
    }

    #[test]
    fn a_transport_run_counts_what_the_transport_handed_to_the_node() {
        let stranger = Injection {
            at: Offset::deadline(12),
            to: 1,
            claimed: 9,
            message: finalized_bottom(),
        };
        let verdict = verdict_of(&mut plain().inject(one_sender_each()).inject([stranger]));
        assert_eq!(verdict.result, Final::Pass, "{verdict}");
        let injected = |messages, accepted| Injected {
            op: ".inject(..) at 1.4s".to_owned(),
            messages,
            delivered: messages,
            accepted: Some(accepted),
        };
        assert_eq!(verdict.injected, [injected(4, 4), injected(1, 0)]);
        let text = verdict.to_string();
        for line in [
            "  op .inject(..) at 1.4s: delivered 4 of 4 messages to a live recipient; the \
             transport handed 4 to the node\n",
            "  op .inject(..) at 1.4s: delivered 1 of 1 messages to a live recipient; the \
             transport dropped all of them\n",
        ] {
            assert!(text.contains(line), "{text}");
        }
        let json = serde_json::to_value(&verdict).expect("serializes");
        assert_eq!(json["injected"][0]["accepted"], 4);
        assert_eq!(json["injected"][1]["accepted"], 0);
        let plain = serde_json::to_value(verdict_of(&mut plain().inject(one_sender_each())))
            .expect("serializes");
        assert!(plain["injected"][0].get("accepted").is_none(), "{plain}");
    }

    #[test]
    fn an_injection_that_reaches_no_live_recipient_is_vacuous() {
        let at_crash = Injection {
            at: Offset::deadline(14),
            to: 3,
            claimed: 0,
            message: finalized_bottom(),
        };
        let mut scenario = plain()
            .sim_at(Slot(12), |swarm, _| {
                crash_at(swarm, NodeId::dummy(3), at_deadline(13));
                restart_at(swarm, NodeId::dummy(3), at_deadline(18));
            })
            .inject([at_crash]);
        let verdict = verdict_of(&mut scenario);
        assert_eq!(
            vacuous(&verdict),
            [".inject(..) at 1.6s delivered nothing: every recipient was down"]
        );
        assert!(
            verdict
                .to_string()
                .contains("op .inject(..) at 1.6s: delivered NOTHING of 1 messages"),
            "{verdict}"
        );
    }
}
