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

use std::{collections::BTreeSet, fs, path::PathBuf, time::Duration};

use monad_mcp_common::MAX_VALIDATORS;
use monad_pq_api::Slot;
use monad_pq_net::wire::{MAX_MESSAGE_LEN, WireMessage};

use super::{
    tests::{injection, plain},
    *,
};
use crate::{
    oracle::Safety,
    rules::{Hold, Match, Trigger},
    scenario::{Injection, LinkFault, PersistLog, Scenario, Source, Stores},
    sim::Mute,
};

const BEGIN: &str = "<!-- catalog:begin -->";
const END: &str = "<!-- catalog:end -->";
const UPDATE: &str = "PQ_UPDATE_CATALOG";

trait Variants: Sized {
    fn from_index(index: usize) -> Option<Self>;
    fn index(&self) -> usize;

    fn all() -> Vec<Self> {
        (0..).map_while(Self::from_index).collect()
    }
}

impl Variants for Op {
    fn from_index(index: usize) -> Option<Self> {
        let node = 1;
        match index {
            0 => Some(Self::Crash {
                node,
                loses: Loses::Memory,
            }),
            1 => Some(Self::Restart {
                node,
                persist: Persist::Kept,
            }),
            2 => Some(Self::Join {
                node,
                stores: Stores::Empty,
            }),
            _ => None,
        }
    }

    fn index(&self) -> usize {
        match self {
            Self::Crash { .. } => 0,
            Self::Restart { .. } => 1,
            Self::Join { .. } => 2,
        }
    }
}

impl Variants for Loses {
    fn from_index(index: usize) -> Option<Self> {
        [Self::Memory, Self::QueuedWrites, Self::Fds]
            .get(index)
            .copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::Memory => 0,
            Self::QueuedWrites => 1,
            Self::Fds => 2,
        }
    }
}

impl Variants for Persist {
    fn from_index(index: usize) -> Option<Self> {
        match index {
            0 => Some(Self::Kept),
            1 => Some(Self::Lost),
            2 => Some(Self::LedgerLost),
            3 => Some(Self::Torn {
                logs: vec![PersistLog::Ledger],
            }),
            _ => None,
        }
    }

    fn index(&self) -> usize {
        match self {
            Self::Kept => 0,
            Self::Lost => 1,
            Self::LedgerLost => 2,
            Self::Torn { .. } => 3,
        }
    }
}

impl Variants for Stores {
    fn from_index(index: usize) -> Option<Self> {
        [Self::Empty, Self::Stale { frozen_at: Slot(5) }]
            .get(index)
            .copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::Empty => 0,
            Self::Stale { .. } => 1,
        }
    }
}

impl Variants for Storage {
    fn from_index(index: usize) -> Option<Self> {
        [Self::Memory, Self::File].get(index).copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::Memory => 0,
            Self::File => 1,
        }
    }
}

impl Variants for FragmentAttack {
    fn from_index(index: usize) -> Option<Self> {
        [Self::Conflicting, Self::CountMismatch, Self::SpamPartials]
            .get(index)
            .copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::Conflicting => 0,
            Self::CountMismatch => 1,
            Self::SpamPartials => 2,
        }
    }
}

impl Variants for Question {
    fn from_index(index: usize) -> Option<Self> {
        [Self::Protocol, Self::Runtime, Self::Operations]
            .get(index)
            .copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::Protocol => 0,
            Self::Runtime => 1,
            Self::Operations => 2,
        }
    }
}

impl Variants for Backend {
    fn from_index(index: usize) -> Option<Self> {
        Self::CHEAPEST_FIRST.get(index).copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::Sim => 0,
            Self::InProcess => 1,
            Self::Udp => 2,
        }
    }
}

impl Variants for WireAction {
    fn from_index(index: usize) -> Option<Self> {
        [Self::Drop, Self::Delay, Self::Hold, Self::Duplicate]
            .get(index)
            .copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::Drop => 0,
            Self::Delay => 1,
            Self::Hold => 2,
            Self::Duplicate => 3,
        }
    }
}

impl Variants for FrameMatch {
    fn from_index(index: usize) -> Option<Self> {
        [Self::LastFragment { every: 1 }, Self::LongerThan(0)]
            .get(index)
            .copied()
    }

    fn index(&self) -> usize {
        match self {
            Self::LastFragment { .. } => 0,
            Self::LongerThan(_) => 1,
        }
    }
}

struct Row {
    what: String,
    cells: Vec<String>,
}

impl Row {
    fn new(what: impl Into<String>, cell: impl Fn(Backend) -> String) -> Self {
        Self {
            what: what.into(),
            cells: Backend::all().into_iter().map(cell).collect(),
        }
    }
}

fn restarting() -> Scenario {
    plain(4)
        .crash(Slot(11), 2, Loses::Memory)
        .restart(Slot(12), 2, Persist::Kept)
}

fn ops() -> Vec<(String, Op)> {
    let mut ops: Vec<(String, Op)> = Loses::all()
        .into_iter()
        .map(|loses| {
            let what = format!("`.crash(.., Loses::{loses:?})`");
            (what, Op::Crash { node: 1, loses })
        })
        .collect();
    ops.extend(Persist::all().into_iter().map(|persist| {
        let what = format!("`.restart(.., {persist})`");
        (what, Op::Restart { node: 1, persist })
    }));
    ops.extend(Stores::all().into_iter().map(|stores| {
        let what = format!("`.join(.., {stores})`");
        (what, Op::Join { node: 1, stores })
    }));
    ops
}

fn op_cell(backend: Backend, op: &Op, storage: Storage) -> String {
    let label = backend.op_label(op, storage);
    match (op, backend.op_detail(op)) {
        (Op::Crash { .. }, Some(detail)) => format!("{label}; {detail}"),
        _ => label.to_string(),
    }
}

fn op_rows() -> Vec<Row> {
    let mut rows = Vec::new();
    for (what, op) in ops() {
        let op = &op;
        let label = |storage| move |backend| op_cell(backend, op, storage);
        let per_storage: Vec<Row> = Storage::all()
            .into_iter()
            .map(|storage| {
                let what = format!("{what} on `.storage(Storage::{storage:?})`");
                Row::new(what, label(storage))
            })
            .collect();
        match per_storage
            .iter()
            .all(|row| row.cells == per_storage[0].cells)
        {
            true => rows.push(Row::new(what.clone(), label(Storage::default()))),
            false => rows.extend(per_storage),
        }
    }
    rows
}

fn typed_row(what: &str, scenario: Scenario) -> Row {
    let op = &what[1..=what.find('(').expect("a method name")];
    let needs = scenario
        .needs()
        .unwrap_or_else(|refusal| panic!("{what}: {refusal}"));
    Row::new(what, |backend| {
        let labels: BTreeSet<String> = backend
            .labels(&needs)
            .into_iter()
            .filter(|named| named.op.starts_with(op))
            .map(|named| named.label.to_string())
            .collect();
        assert_eq!(labels.len(), 1, "{what} on {backend}: {labels:?}");
        labels.into_iter().collect()
    })
}

fn wire_scenarios() -> Vec<(&'static str, Scenario)> {
    let window = || Slot(10)..Slot(20);
    let by = Duration::from_millis(5);
    let under = TIMER_RESOLUTION / 2;
    let held = Hold {
        until: Trigger::Booted {
            node: 2,
            incarnation: 1,
        },
        after: by,
        cap: Offset::deadline(19),
    };
    let holding = restarting().hold_until(
        window(),
        Match::any().from([0]).to([1]).kinds(["vote"]),
        held,
    );
    let link = |link| plain(4).link(window(), [0], [1], link);
    vec![
        (
            "`.partition(..)`",
            plain(4).partition(window(), [[0, 1], [2, 3]]),
        ),
        ("`.isolate(..)`", plain(4).isolate(window(), 2)),
        (
            "`.drop_kind(..)`",
            plain(4).drop_kind(window(), [1], [0], ["vote"]),
        ),
        (
            "`.drop_kind(..)` or any kind matcher naming proposal-resp, metablock-resp or \
             state-resp",
            plain(4).drop_kind(window(), [1], [0], ["proposal-resp"]),
        ),
        (
            "`.delay(..)` by at least the timer resolution",
            plain(4).delay(window(), [1], [0], ["vote"], by),
        ),
        (
            "`.delay(..)` by less than the timer resolution",
            plain(4).delay(window(), [1], [0], ["vote"], under),
        ),
        (
            "`.late_votes(..)` by at least the timer resolution",
            plain(4).late_votes(window(), 3, by),
        ),
        (
            "`.late_votes(..)` by less than the timer resolution",
            plain(4).late_votes(window(), 3, under),
        ),
        (
            "`.link(..)` with a delay of at least the timer resolution, with or without jitter",
            link(LinkFault {
                delay: by,
                jitter: by,
                ..LinkFault::default()
            }),
        ),
        (
            "`.link(..)` with a delay of less than the timer resolution",
            link(LinkFault {
                delay: under,
                ..LinkFault::default()
            }),
        ),
        (
            "`.link(..)` with jitter and no delay",
            link(LinkFault {
                jitter: by,
                ..LinkFault::default()
            }),
        ),
        (
            "`.link(..)` with loss",
            link(LinkFault {
                loss: 0.5,
                ..LinkFault::default()
            }),
        ),
        (
            "`.link(..)` with duplicate",
            link(LinkFault {
                duplicate: 0.5,
                ..LinkFault::default()
            }),
        ),
        (
            "`.drop_last_fragment(..)`",
            plain(4).drop_last_fragment(window(), 2),
        ),
        (
            "`.delay_past_ttl(..)`",
            plain(4).delay_past_ttl(window(), 2, ["da-signed-header"]),
        ),
        ("`.mtu(..)`", plain(4).mtu(window(), 512)),
        ("`.hold_until(..)`", holding),
    ]
}

fn typed_rows() -> Vec<Row> {
    let at = Offset::deadline(12);
    let mut rows: Vec<Row> = wire_scenarios()
        .into_iter()
        .map(|(what, scenario)| typed_row(what, scenario))
        .collect();
    rows.push(Row::new("`.link_latency(..)`, `.jitter(..)`", |backend| {
        backend.link_label().to_string()
    }));
    rows.push(Row::new("`.geo_network(..)`", |backend| {
        backend.geo_label().to_string()
    }));
    rows.push(Row::new("`.clock_offset(..)`", |backend| {
        backend.clock_label().to_string()
    }));
    rows.push(typed_row(
        "`.inject(..)`",
        plain(4).inject([injection(at, 2, 1)]),
    ));
    rows.push(typed_row(
        "`.inject(..)` with a message over the transport's largest",
        plain(4).inject([Injection {
            message: WireMessage::ChainSync(vec![0; MAX_MESSAGE_LEN + 1].into()),
            ..injection(at, 2, 1)
        }]),
    ));
    rows.extend(FragmentAttack::all().into_iter().map(|kind| {
        Row::new(
            format!("`.inject_fragment(FragmentAttack::{kind:?}, ..)`"),
            |backend| backend.fragment_label(kind).to_string(),
        )
    }));
    rows.extend([
        typed_row(
            "`.txs(..)`",
            plain(4)
                .source(Source::Mempool)
                .txs([0], at..Offset::deadline(14), 10),
        ),
        typed_row("`.check(..)`", plain(4).check(|_, _| {})),
        typed_row("`.behavior(..)`", plain(4).behavior(1, Mute::new)),
        typed_row(
            "`.double_vote(..)`",
            plain(4)
                .double_vote(1, Slot(10))
                .outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation))),
        ),
        typed_row(
            "`.expect_restart_hazard(..)`",
            restarting().expect_restart_hazard(2),
        ),
        typed_row(
            "`.expect_open_revote(..)`",
            restarting().expect_open_revote(2),
        ),
        typed_row("`.node_config(..)`", plain(4).node_config(2, |_| {})),
    ]);
    let hatched = plain(4).sim_check(|_, _| {}).needs().expect("needs");
    rows.push(Row::new("`.sim_*` hatches", |backend| {
        let unmet = backend.unmet(&hatched);
        match unmet.first() {
            None => Label::Native.to_string(),
            Some(why) => format!("unsupported: {}", why.trim_start_matches(".sim_check(..) ")),
        }
    }));
    rows
}

fn refusal_rows() -> Vec<Row> {
    let unmet = |scenario: Scenario| {
        let needs = scenario.needs().expect("needs");
        move |backend: Backend| match backend.unmet(&needs).as_slice() {
            [] => "runs".to_owned(),
            unmet => format!("refused: {}", unmet.join("; ")),
        }
    };
    let mut rows: Vec<Row> = Question::all()
        .into_iter()
        .map(|question| {
            let scenario = Scenario::new(question, 4)
                .seed(1)
                .slots(100)
                .scheme(Scheme::D33LeanSig);
            Row::new(format!("`Question::{question:?}`"), unmet(scenario))
        })
        .collect();
    rows.push(Row::new(
        "a hollow scheme",
        unmet(plain(4).scheme(Scheme::D33HollowLeanSig)),
    ));
    rows
}

fn table(head: &str, rows: &[Row]) -> String {
    let backends: Vec<String> = Backend::all().iter().map(Backend::to_string).collect();
    let mut out = format!("| {head} | {} |\n", backends.join(" | "));
    out.push_str(&format!("|---{}|\n", "|---".repeat(backends.len())));
    for row in rows {
        let cells: Vec<String> = row
            .cells
            .iter()
            .map(|cell| cell.replace('|', "\\|"))
            .collect();
        out.push_str(&format!("| {} | {} |\n", row.what, cells.join(" | ")));
    }
    out
}

fn limits() -> String {
    let mut out =
        "| backend | node cap | timing-faithful n | model |\n|---|---|---|---|\n".to_owned();
    for backend in Backend::all() {
        let (cap, faithful) = match backend.limits() {
            Some(limits) => (
                limits.max_nodes.to_string(),
                limits.timing_faithful_nodes.to_string(),
            ),
            None => (MAX_VALIDATORS.to_string(), "any (virtual time)".to_owned()),
        };
        out.push_str(&format!(
            "| {backend} | {cap} | {faithful} | {} |\n",
            backend.model()
        ));
    }
    out
}

fn catalog() -> String {
    let mut ops = op_rows();
    ops.extend(typed_rows());
    format!(
        "\n{}\nA `.rule(Rule {{ .. }})` is labelled by its action and matcher, as the template \
         rows above.\n\n{}\n{}",
        table("op", &ops),
        limits(),
        table("scenario", &refusal_rows())
    )
}

fn guide() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("GUIDE.md")
}

#[test]
fn guide_catalog_matches_the_selector() {
    let path = guide();
    let text = fs::read_to_string(&path).expect("GUIDE.md");
    let start = text.find(BEGIN).expect("catalog begin marker") + BEGIN.len();
    let end = start + text[start..].find(END).expect("catalog end marker");
    let (written, generated) = (&text[start..end], catalog());
    if written == generated {
        return;
    }
    if env::var_os(UPDATE).is_some() {
        let updated = format!("{}{generated}{}", &text[..start], &text[end..]);
        fs::write(&path, updated).expect("GUIDE.md written");
        return;
    }
    let differs = written
        .lines()
        .zip(generated.lines())
        .enumerate()
        .find(|(_, (old, new))| old != new);
    let stale = match differs {
        Some((line, (old, new))) => format!(
            "at block line {}:\n  written:   {old}\n  generated: {new}",
            line + 1
        ),
        None => format!(
            "at its end: written has {} lines, generated has {}",
            written.lines().count(),
            generated.lines().count()
        ),
    };
    panic!("the catalog in GUIDE.md is stale {stale}\nrerun with {UPDATE}=1 to rewrite it");
}

fn covered<T: Variants>(rows: impl IntoIterator<Item = T>) {
    let all = T::all();
    assert!(all.iter().map(T::index).eq(0..all.len()));
    let seen: BTreeSet<usize> = rows.into_iter().map(|row| row.index()).collect();
    assert_eq!(seen, (0..all.len()).collect());
}

#[test]
fn every_variant_has_a_catalog_row() {
    covered(ops().into_iter().map(|(_, op)| op));
    covered(Loses::all());
    covered(Persist::all());
    covered(Stores::all());
    covered(Storage::all());
    covered(FragmentAttack::all());
    covered(Question::all());
    covered(Backend::all());
    let scopes: Vec<WireScope> = wire_scenarios()
        .into_iter()
        .flat_map(|(_, scenario)| scenario.needs().expect("needs").wire_rules)
        .collect();
    covered(scopes.iter().map(|scope| scope.action));
    covered(scopes.iter().filter_map(|scope| scope.frames));
}
