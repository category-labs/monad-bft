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

use std::{collections::BTreeMap, env, ffi::OsString, fmt};

use monad_pq_api::da::Scheme;
use serde::Serialize;

use crate::{
    configgen::{SIM_SCHEME_ENV, parse_scheme, scheme_name, scheme_spellings},
    scenario::{Loses, Needs, Op, Outcome, Persist, Question, Step, outages},
    sim::parallel_check_threads,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Backend {
    Sim,
    InProcess,
    Udp,
}

fn is_hollow(scheme: Scheme) -> bool {
    matches!(scheme, Scheme::D33HollowSecp | Scheme::D33HollowLeanSig)
}

impl Backend {
    const CHEAPEST_FIRST: [Self; 3] = [Self::Sim, Self::InProcess, Self::Udp];

    fn built(self) -> bool {
        self == Self::Sim
    }

    fn serves(self, question: Question) -> bool {
        match question {
            Question::Protocol => true,
            Question::Runtime => self != Self::Sim,
            Question::Operations => self == Self::Udp,
        }
    }

    fn model(self) -> &'static str {
        match self {
            Self::Sim => {
                "no transport (whole messages: no frames, fragments or sender check), \
                 compute cost not modelled, virtual time"
            }
            Self::InProcess => "no kernel buffers, compute shared by every node",
            Self::Udp => "real processes and sockets through the mux",
        }
    }

    fn op_label(self, op: &Op) -> Label {
        match (self, op) {
            (
                _,
                Op::Crash {
                    loses: Loses::Memory,
                    ..
                },
            ) => Label::Native,
            (
                Self::Sim,
                Op::Crash {
                    loses: Loses::QueuedWrites,
                    ..
                },
            ) => Label::Unsupported("the sim has no ledger writer queue"),
            (
                Self::InProcess,
                Op::Crash {
                    loses: Loses::QueuedWrites,
                    ..
                },
            ) => Label::Emulated("the ledger writer finishes the block in hand"),
            (
                Self::Sim | Self::InProcess,
                Op::Crash {
                    loses: Loses::Fds, ..
                },
            ) => Label::Unsupported("the node is no process of its own"),
            (Self::Udp, Op::Crash { .. }) => Label::Native,
            (
                Self::Sim,
                Op::Restart {
                    persist: Persist::Torn { .. },
                    ..
                },
            ) => Label::Unsupported("the sim's stores are in memory, with no log tail to tear"),
            (_, Op::Restart { .. }) => Label::Native,
            (_, Op::Join { .. }) => Label::Native,
        }
    }

    fn unmet(self, needs: &Needs) -> Vec<String> {
        let mut unmet = Vec::new();
        if let Some(pin) = needs.pin.filter(|pin| *pin != self) {
            unmet.push(format!("the scenario is pinned to {pin}"));
        }
        if !self.serves(needs.question) {
            unmet.push(format!("does not serve a {} question", needs.question));
        }
        if !self.built() {
            unmet.push("not built yet (build step 3)".to_owned());
        }
        if self == Self::Udp && is_hollow(needs.scheme) {
            unmet.push(format!(
                "scheme {} is unsupported: the stock binary is built without enable_hollow",
                scheme_name(needs.scheme)
            ));
        }
        for step in &needs.schedule {
            match self.op_label(&step.op) {
                Label::Native => {}
                Label::Emulated(_) if needs.allow_emulated.contains(&step.op.kind()) => {}
                Label::Emulated(why) => unmet.push(format!(
                    "{step} runs emulated ({why}); allow it with .allow_emulated(OpKind::{:?})",
                    step.op.kind()
                )),
                Label::Unsupported(why) => unmet.push(format!("{step} is unsupported: {why}")),
            }
        }
        if self != Self::Sim {
            unmet.extend(
                needs
                    .sim_hatches
                    .iter()
                    .map(|hatch| format!("{hatch} acts on the sim's swarm")),
            );
        }
        unmet
    }
}

impl fmt::Display for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Sim => "sim",
            Self::InProcess => "in-process",
            Self::Udp => "udp",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "label", content = "reason", rename_all = "snake_case")]
pub(crate) enum Label {
    Native,
    Emulated(&'static str),
    Unsupported(&'static str),
}

impl fmt::Display for Label {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Native => f.write_str("native"),
            Self::Emulated(why) => write!(f, "emulated: {why}"),
            Self::Unsupported(why) => write!(f, "unsupported: {why}"),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub(crate) struct Env(BTreeMap<String, String>);

impl Env {
    pub(crate) fn ambient() -> Self {
        Self::from_vars(env::vars_os())
    }

    fn from_vars(vars: impl IntoIterator<Item = (OsString, OsString)>) -> Self {
        Self(
            vars.into_iter()
                .filter_map(|(name, value)| {
                    let name = name.into_string().ok()?;
                    let ours = name.starts_with("PQ_") && !name.starts_with("PQ_HARNESS_");
                    ours.then(|| (name, value.to_string_lossy().into_owned()))
                })
                .collect(),
        )
    }

    fn contradiction(&self, needs: &Needs) -> Option<String> {
        let value = self.0.get(SIM_SCHEME_ENV)?;
        match parse_scheme(value) {
            Some(scheme) if scheme == needs.scheme => None,
            Some(_) => Some(format!(
                "{SIM_SCHEME_ENV}={value} contradicts the scenario's scheme {}: unset it, \
                 the scenario value names the scheme",
                scheme_name(needs.scheme)
            )),
            None => Some(format!(
                "{SIM_SCHEME_ENV}={value} names no scheme: unset it, or spell one of {}",
                scheme_spellings()
            )),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct OpLabel {
    pub step: Step,
    pub label: Label,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct Selection {
    pub backend: Backend,
    pub reason: String,
    pub labels: Vec<OpLabel>,
    pub preconditions: Vec<String>,
    #[serde(skip)]
    pub env: Env,
    #[serde(skip)]
    pub needs: Needs,
}

impl fmt::Display for Selection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "{}: {}", self.backend, self.reason)?;
        writeln!(f, "  seed {}, n = {}", self.needs.seed, self.needs.nodes)?;
        writeln!(f, "  model: {}", self.backend.model())?;
        for OpLabel { step, label } in &self.labels {
            writeln!(f, "  {step}: {label}")?;
        }
        for hatch in &self.needs.sim_hatches {
            writeln!(f, "  {hatch}: a sim-only closure, not minimizable")?;
        }
        if self.backend == Backend::Sim {
            if self.needs.sim_parallel_check {
                writeln!(
                    f,
                    "  determinism: the checks run on the sequential run, and a parallel run on \
                     {} threads must give its run_digest (.sim_sequential() opts out)",
                    parallel_check_threads()
                )?;
            } else {
                writeln!(f, "  determinism: sequential only (.sim_sequential())")?;
            }
        }
        for precondition in &self.preconditions {
            writeln!(f, "  precondition: {precondition}")?;
        }
        for (name, value) in &self.env.0 {
            writeln!(f, "  env: {name}={value}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Refusal {
    Scenario(Vec<String>),
    NoBackend(Vec<(Backend, Vec<String>)>),
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Scenario(reasons) => {
                writeln!(f, "refused before genesis:")?;
                for reason in reasons {
                    writeln!(f, "  {reason}")?;
                }
            }
            Self::NoBackend(backends) => {
                writeln!(f, "refused: no backend meets the scenario's needs")?;
                for (backend, unmet) in backends {
                    writeln!(f, "  {backend}: {}", unmet.join("; "))?;
                }
            }
        }
        Ok(())
    }
}

fn preconditions(backend: Backend, needs: &Needs) -> Vec<String> {
    let sync = match &needs.sync.derived_reason {
        Some(why) => format!("sync profile {}, derived: {why}", needs.sync.profile),
        None => format!("sync profile {}", needs.sync.profile),
    };
    let mut preconditions = vec![
        format!("scheme {}", scheme_name(needs.scheme)),
        format!("timing {}", needs.timing),
        sync,
    ];
    preconditions.extend(needs.sync.restarts.iter().cloned());
    preconditions.extend(quorum_lost(needs));
    if backend == Backend::Sim {
        preconditions.push("persist logs in memory: the file format is not exercised".to_owned());
    }
    preconditions
}

fn quorum_lost(needs: &Needs) -> Vec<String> {
    let mut changes: Vec<(u64, i64)> = Vec::new();
    for outage in outages(&needs.schedule) {
        changes.push((outage.down.0, 1));
        if let Some((step, _)) = outage.restart {
            changes.push((step.at.0, -1));
        }
    }
    for step in &needs.schedule {
        if let Op::Join { stores, .. } = step.op {
            changes.push((stores.frozen_at().0, 1));
            changes.push((step.at.0, -1));
        }
    }
    changes.sort();
    let f = (needs.nodes - 1) / 3;
    let mut down = 0;
    let mut lost: Option<(i64, u64)> = None;
    let mut labels = Vec::new();
    for (slot, change) in changes {
        down += change;
        match &mut lost {
            None if down as u64 > f => lost = Some((down, slot)),
            Some((most, from)) if down as u64 <= f => {
                labels.push(format!(
                    "{most} of {} down from slot {from} exceeds f = {f}: finalization stalls \
                     from slot {from} until slot {slot}, when a quorum is back",
                    needs.nodes
                ));
                lost = None;
            }
            Some((most, _)) => *most = (*most).max(down),
            None => {}
        }
    }
    if let Some((most, from)) = lost {
        let consequence = match needs.outcome {
            Outcome::Assert => "the floor will fail",
            Outcome::ExpectViolation(_) | Outcome::Characterize => "no slot finalizes after it",
        };
        labels.push(format!(
            "{most} of {} down from slot {from} exceeds f = {f}: {consequence}",
            needs.nodes
        ));
    }
    labels
}

pub(crate) fn select(needs: Needs, env: Env) -> Result<Selection, Refusal> {
    if let Some(contradiction) = env.contradiction(&needs) {
        return Err(Refusal::Scenario(vec![contradiction]));
    }
    let mut backends = Vec::new();
    for backend in Backend::CHEAPEST_FIRST {
        let unmet = backend.unmet(&needs);
        if unmet.is_empty() {
            let reason = match needs.pin {
                Some(_) => "pinned by the scenario".to_owned(),
                None => format!(
                    "the cheapest backend for a {} question on which every op runs",
                    needs.question
                ),
            };
            let labels = needs
                .schedule
                .iter()
                .map(|step| OpLabel {
                    step: step.clone(),
                    label: backend.op_label(&step.op),
                })
                .collect();
            return Ok(Selection {
                backend,
                reason,
                labels,
                preconditions: preconditions(backend, &needs),
                env,
                needs,
            });
        }
        backends.push((backend, unmet));
    }
    Err(Refusal::NoBackend(backends))
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeSet, os::unix::ffi::OsStringExt as _};

    use monad_pq_api::Slot;

    use super::*;
    use crate::{
        configgen::SyncProfile,
        oracle::Safety,
        scenario::{OpKind, Outcome, PersistLog, Scenario, Source, Stores},
    };

    fn plan(scenario: &Scenario, env: Env) -> Result<Selection, Refusal> {
        select(scenario.needs()?, env)
    }

    fn plain(nodes: u64) -> Scenario {
        Scenario::new(Question::Protocol, nodes)
            .seed(1)
            .slots(100)
            .scheme(Scheme::D33LeanSig)
    }

    fn env(name: &str, value: &str) -> Env {
        Env::from_vars([(name.into(), value.into())])
    }

    fn refused(scenario: Scenario) -> Vec<String> {
        match scenario.needs().expect_err("refused") {
            Refusal::Scenario(reasons) => reasons,
            refusal => panic!("not a scenario refusal: {refusal}"),
        }
    }

    fn unmet(refusal: &Refusal, backend: Backend) -> Vec<String> {
        let Refusal::NoBackend(backends) = refusal else {
            panic!("not a backend refusal: {refusal}");
        };
        backends
            .iter()
            .find(|(each, _)| *each == backend)
            .expect("a row per backend")
            .1
            .clone()
    }

    #[test]
    fn a_plain_protocol_scenario_runs_on_the_sim() {
        let selection = plan(&plain(4), Env::default()).expect("selected");
        assert_eq!(selection.backend, Backend::Sim);
        assert_eq!(selection.needs.sync.profile, SyncProfile::Default);
        assert!(selection.needs.sync.derived_reason.is_none());
        assert_eq!(
            selection.preconditions[..3],
            ["scheme d33_leansig", "timing sim", "sync profile default"]
        );
        let header = selection.to_string();
        assert!(header.contains("seed 1, n = 4"), "{header}");
        assert!(header.contains("protocol question"), "{header}");
    }

    #[test]
    fn crash_and_restart_label_native_on_the_sim() {
        let scenario =
            plain(4)
                .crash(Slot(10), 2, Loses::Memory)
                .restart(Slot(20), 2, Persist::Lost);
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert_eq!(selection.backend, Backend::Sim);
        let labels: Vec<Label> = selection.labels.iter().map(|op| op.label).collect();
        assert_eq!(labels, [Label::Native, Label::Native]);
        let header = selection.to_string();
        assert!(
            header.contains(".restart(Slot(20), 2, Persist::Lost): native"),
            "{header}"
        );
    }

    #[test]
    fn a_scenario_without_a_scheme_is_refused_listing_the_schemes() {
        let reasons = refused(Scenario::new(Question::Protocol, 4).slots(10));
        assert_eq!(reasons.len(), 1);
        assert!(reasons[0].contains("names no DA scheme"), "{reasons:?}");
        assert!(reasons[0].contains("Scheme::D33HollowSecp"), "{reasons:?}");
    }

    #[test]
    fn an_ambient_scheme_that_contradicts_the_value_is_refused() {
        let refusal = plan(&plain(4), env(SIM_SCHEME_ENV, "d33_hollow")).expect_err("refused");
        assert!(refusal.to_string().contains("contradicts"), "{refusal}");
        let selection = plan(&plain(4), env(SIM_SCHEME_ENV, "d33")).expect("the same scheme");
        assert_eq!(
            selection.env.0.get(SIM_SCHEME_ENV).map(String::as_str),
            Some("d33")
        );
        let refusal = plan(&plain(4), env(SIM_SCHEME_ENV, "rot13")).expect_err("refused");
        assert!(refusal.to_string().contains("d33_hollow_secp"), "{refusal}");
    }

    #[test]
    fn the_ambient_env_skips_harness_and_non_utf8_names() {
        let bad = OsString::from_vec(vec![b'P', b'Q', b'_', 0xff]);
        let env = Env::from_vars([
            ("PQ_SIM_THREADS".into(), "4".into()),
            ("PQ_HARNESS_DESCRIBE".into(), "/tmp/x".into()),
            ("HOME".into(), "/home".into()),
            (bad.clone(), "1".into()),
            ("PQ_ODD".into(), bad),
        ]);
        let names: Vec<&str> = env.0.keys().map(String::as_str).collect();
        assert_eq!(names, ["PQ_ODD", "PQ_SIM_THREADS"]);
        assert_eq!(env.0["PQ_ODD"], "PQ_\u{fffd}");
    }

    #[test]
    fn n_past_the_validator_bound_is_refused_citing_it() {
        let reasons = refused(plain(500));
        assert_eq!(reasons.len(), 1);
        assert!(
            reasons[0].contains("monad_mcp_common::MAX_VALIDATORS = 300"),
            "{reasons:?}"
        );
        let reasons = refused(Scenario::new(Question::Protocol, 0));
        assert_eq!(
            reasons,
            [
                "the scenario has no nodes",
                "the scenario runs no slots: set .slots(n)"
            ]
        );
    }

    #[test]
    fn an_op_the_sim_cannot_run_is_refused_not_run_on_the_sim() {
        let scenario =
            plain(4)
                .crash(Slot(10), 1, Loses::QueuedWrites)
                .restart(Slot(20), 1, Persist::Kept);
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        assert!(unmet(&refusal, Backend::Sim)[0].contains("no ledger writer queue"));
        let in_process = unmet(&refusal, Backend::InProcess);
        assert!(in_process.iter().any(|why| why.contains("allow_emulated")));
        let torn = Persist::Torn {
            logs: vec![PersistLog::Ledger],
        };
        let scenario = plain(4)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, torn);
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        assert!(unmet(&refusal, Backend::Sim)[0].contains("in memory"));
    }

    #[test]
    fn allowing_emulation_leaves_only_the_missing_backend() {
        let scenario = plain(4)
            .crash(Slot(10), 1, Loses::QueuedWrites)
            .restart(Slot(20), 1, Persist::Kept)
            .allow_emulated(OpKind::Crash);
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        assert_eq!(
            unmet(&refusal, Backend::InProcess),
            ["not built yet (build step 3)"]
        );
    }

    #[test]
    fn runtime_questions_and_pins_skip_the_sim() {
        let scenario = Scenario::new(Question::Runtime, 4)
            .slots(10)
            .scheme(Scheme::D33LeanSig);
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        assert_eq!(
            unmet(&refusal, Backend::Sim),
            ["does not serve a runtime question"]
        );
        let refusal = plan(&plain(4).pin(Backend::Udp), Env::default()).expect_err("refused");
        assert!(unmet(&refusal, Backend::Sim)[0].contains("pinned to udp"));
        let selection = plan(&plain(4).pin(Backend::Sim), Env::default()).expect("pinned");
        assert_eq!(selection.reason, "pinned by the scenario");
    }

    #[test]
    fn a_hollow_scheme_rules_out_udp() {
        let scenario = plain(4).scheme(Scheme::D33HollowLeanSig).pin(Backend::Udp);
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        let udp = unmet(&refusal, Backend::Udp);
        assert!(udp.iter().any(|why| why.contains("enable_hollow")));
    }

    #[test]
    fn a_sim_hatch_keeps_the_scenario_on_the_sim_and_is_labelled() {
        let scenario = plain(4)
            .pin(Backend::InProcess)
            .sim_check(|_, _| {})
            .sim_node(2, |node| node.validator())
            .sim_at(Slot(5), |_, _| {});
        let refusal = plan(&scenario, Env::default()).expect_err("refused");
        let in_process = unmet(&refusal, Backend::InProcess);
        assert!(in_process.contains(&".sim_check(..) acts on the sim's swarm".to_owned()));
        assert!(in_process.contains(&".sim_node(2, ..) acts on the sim's swarm".to_owned()));
        assert!(in_process.contains(&".sim_at(Slot(5), ..) acts on the sim's swarm".to_owned()));
        let scenario = plain(4).sim_network(|_| crate::sim::reliable());
        let header = plan(&scenario, Env::default())
            .expect("selected")
            .to_string();
        assert!(
            header.contains(".sim_network(..): a sim-only closure, not minimizable"),
            "{header}"
        );
    }

    #[test]
    fn hatches_out_of_range_are_refused() {
        let reasons = refused(
            plain(4)
                .sim_node(4, |node| node.validator())
                .sim_node(1, |node| node.validator())
                .sim_node(1, |node| node.validator())
                .sim_at(Slot(100), |_, _| {}),
        );
        assert_eq!(
            reasons,
            [
                ".sim_node(4, ..): node ids are 0..4",
                ".sim_node(1, ..): a node takes one .sim_node",
                ".sim_at(Slot(100), ..): the run ends at slot 100",
            ]
        );
    }

    #[test]
    fn a_second_network_is_refused() {
        let reasons = refused(
            plain(4)
                .sim_network(|_| crate::sim::reliable())
                .sim_network(|_| crate::sim::reliable()),
        );
        assert_eq!(
            reasons,
            [
                ".sim_network(..) is given 2 times: a run has one network, so combine its drop \
              rules with drop_any"
            ]
        );
    }

    #[test]
    fn the_header_says_where_the_checks_run() {
        let header = plan(&plain(4), Env::default())
            .expect("selected")
            .to_string();
        assert!(
            header.contains("the checks run on the sequential run, and a parallel run"),
            "{header}"
        );
        let header = plan(&plain(4).sim_sequential(), Env::default())
            .expect("selected")
            .to_string();
        assert!(header.contains("sequential only"), "{header}");
    }

    #[test]
    fn the_needs_expose_the_timing_as_durations() {
        let needs = plain(4).needs().expect("needs");
        assert_eq!(needs.delta(), std::time::Duration::from_millis(150));
        assert_eq!(needs.slot_interval(), std::time::Duration::from_millis(100));
    }

    #[test]
    fn every_outcome_mode_is_selected() {
        for outcome in [
            Outcome::ExpectViolation(None),
            Outcome::ExpectViolation(Some(Safety::NoEquivocation)),
            Outcome::Characterize,
        ] {
            let selection = plan(&plain(4).outcome(outcome), Env::default()).expect("selected");
            assert_eq!(selection.needs.outcome, outcome);
        }
    }

    #[test]
    fn byzantine_nodes_are_at_most_f() {
        let needs = plain(4).byzantine(3).needs().expect("one of four");
        assert_eq!(needs.byzantine, BTreeSet::from([3]));
        assert_eq!(needs.scopes[0].why, "declared byzantine");
        let reasons = refused(plain(4).byzantine(2).byzantine(3).byzantine(9));
        assert_eq!(
            reasons,
            [
                ".byzantine(9): node ids are 0..4",
                "3 nodes are declared byzantine, and n = 4 tolerates at most f = 1"
            ]
        );
    }

    #[test]
    fn scopes_are_derived_from_the_ops_and_the_hatches() {
        let needs = plain(4)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept)
            .crash(Slot(30), 2, Loses::Memory)
            .sim_at(Slot(40), |_, _| {})
            .needs()
            .expect("needs");
        let scopes: Vec<String> = needs.scopes.iter().map(|scope| scope.to_string()).collect();
        assert_eq!(
            scopes,
            [
                "every node, slots 40..: .sim_at(Slot(40), ..) is a closure over the whole swarm",
                "node 1, slots 8..40: crashed at Slot(10) (2 slots in flight before it), \
                 restarted at Slot(20), then the recovery allowance (10 slots) and K (10 slots)",
                "node 2, slots 28..: crashed at Slot(30) (2 slots in flight before it) and never \
                 restarted",
            ]
        );
    }

    #[test]
    fn more_than_f_down_at_once_is_labelled_never_refused() {
        let scenario = plain(4)
            .slots(60)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept)
            .crash(Slot(20), 2, Loses::Memory)
            .crash(Slot(30), 3, Loses::Memory);
        let selection = plan(&scenario, Env::default()).expect("selected");
        let label = "2 of 4 down from slot 30 exceeds f = 1: the floor will fail".to_owned();
        assert!(selection.preconditions.contains(&label), "{selection}");
        let scenario = scenario.restart(Slot(40), 3, Persist::Kept);
        let selection = plan(&scenario, Env::default()).expect("selected");
        let label = "2 of 4 down from slot 30 exceeds f = 1: finalization stalls from slot 30 \
                     until slot 40, when a quorum is back"
            .to_owned();
        assert!(selection.preconditions.contains(&label), "{selection}");
        let scenario = scenario
            .crash(Slot(50), 1, Loses::Memory)
            .crash(Slot(50), 3, Loses::Memory);
        let selection = plan(&scenario, Env::default()).expect("selected");
        let quorum: Vec<&String> = selection
            .preconditions
            .iter()
            .filter(|precondition| precondition.contains("exceeds f"))
            .collect();
        assert_eq!(
            quorum,
            [
                &label,
                &"3 of 4 down from slot 50 exceeds f = 1: the floor will fail".to_owned()
            ],
            "{selection}"
        );
        let scenario = plain(4)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(20), 1, Persist::Kept)
            .crash(Slot(20), 2, Loses::Memory);
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert!(
            !selection
                .preconditions
                .iter()
                .any(|precondition| precondition.contains("exceeds f")),
            "{selection}"
        );
    }

    #[test]
    fn a_restart_far_behind_is_labelled_never_refused() {
        let scenario = plain(4)
            .slots(3_200)
            .crash(Slot(10), 1, Loses::Memory)
            .restart(Slot(3_100), 1, Persist::Kept)
            .crash(Slot(20), 2, Loses::Memory)
            .restart(Slot(30), 2, Persist::Lost);
        let selection = plan(&scenario, Env::default()).expect("selected");
        assert_eq!(selection.needs.sync.profile, SyncProfile::Default);
        assert_eq!(selection.needs.sync.restarts.len(), 1);
        let label = &selection.needs.sync.restarts[0];
        assert!(label.contains("3090 slots behind"), "{label}");
        assert!(label.contains("expected to State Sync"), "{label}");
        assert!(selection.preconditions.contains(label));
    }

    #[test]
    fn a_join_short_of_the_default_threshold_derives_the_small_profile() {
        let scenario = plain(4).slots(600).join(Slot(400), 3, Stores::Empty);
        let needs = scenario.needs().expect("needs");
        assert_eq!(needs.sync.profile, SyncProfile::Small);
        assert!(needs.sync.derived_reason.is_some());
        let selection = select(needs, Env::default()).expect("selected");
        assert!(
            selection
                .preconditions
                .iter()
                .any(|line| line.starts_with("sync profile small, derived: .join(Slot(400)"))
        );
    }

    #[test]
    fn a_join_past_the_default_threshold_keeps_the_default_profile() {
        let scenario = plain(4).slots(3_200).join(
            Slot(3_100),
            2,
            Stores::Stale {
                frozen_at: Slot(50),
            },
        );
        let needs = scenario.needs().expect("needs");
        assert_eq!(needs.sync.profile, SyncProfile::Default);
        assert!(needs.sync.derived_reason.is_none());
    }

    #[test]
    fn the_sync_threshold_needs_a_margin() {
        let reasons = refused(plain(4).slots(600).join(Slot(310), 3, Stores::Empty));
        assert_eq!(reasons.len(), 1);
        assert!(reasons[0].contains("310 slots behind"), "{reasons:?}");
        assert!(
            reasons[0].contains("join at Slot(311) or later"),
            "{reasons:?}"
        );
        let needs = plain(4)
            .slots(600)
            .join(Slot(311), 3, Stores::Empty)
            .needs()
            .expect("past the margin");
        assert_eq!(needs.sync.profile, SyncProfile::Small);
    }

    #[test]
    fn a_join_needs_room_to_sync() {
        let reasons = refused(plain(4).slots(360).join(Slot(320), 3, Stores::Empty));
        assert_eq!(
            reasons,
            [
                ".join(Slot(320), 3, Stores::Empty) leaves 40 slots after the join, and a join \
              needs 50 to sync: set .slots(370) or more"
            ]
        );
    }

    #[test]
    fn a_vacuous_join_is_refused_naming_what_would_work() {
        let reasons = refused(plain(4).slots(600).join(
            Slot(400),
            3,
            Stores::Stale {
                frozen_at: Slot(200),
            },
        ));
        assert_eq!(reasons.len(), 1);
        let why = &reasons[0];
        assert!(why.contains("vacuous"), "{why}");
        assert!(
            why.contains("freeze its stores at Slot(89) or earlier"),
            "{why}"
        );
        assert!(why.contains("join at Slot(511) or later, or"), "{why}");
        assert!(
            why.contains(
                ".crash(Slot(0), 3, Loses::Memory) and .restart(Slot(400), 3, Persist::Lost)"
            ),
            "{why}"
        );
        let reasons = refused(
            plain(4)
                .slots(600)
                .join(Slot(400), 3, Stores::Empty)
                .sync_profile(SyncProfile::Default),
        );
        assert!(reasons[0].contains("default sync profile"), "{reasons:?}");
        assert!(
            reasons[0].contains("join at Slot(3011) or later with .slots(3061)"),
            "{reasons:?}"
        );
        assert!(
            reasons[0].contains("remove .sync_profile(..)"),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_malformed_schedule_is_refused_with_each_reason() {
        let reasons = refused(
            plain(4)
                .restart(Slot(10), 1, Persist::Kept)
                .crash(Slot(20), 2, Loses::Memory)
                .crash(Slot(30), 2, Loses::Memory)
                .crash(Slot(40), 9, Loses::Memory)
                .crash(Slot(200), 0, Loses::Memory),
        );
        assert_eq!(
            reasons,
            [
                ".restart(Slot(10), 1, Persist::Kept): node 1 was not crashed",
                ".crash(Slot(30), 2, Loses::Memory): node 2 is down since Slot(20)",
                ".crash(Slot(40), 9, Loses::Memory): node ids are 0..4",
                ".crash(Slot(200), 0, Loses::Memory): the run ends at slot 100",
            ]
        );
    }

    #[test]
    fn restarts_and_crashes_need_a_live_incarnation_between_them() {
        let reasons = refused(
            plain(4)
                .crash(Slot(10), 1, Loses::Memory)
                .restart(Slot(10), 1, Persist::Kept)
                .crash(Slot(20), 2, Loses::Memory)
                .restart(Slot(30), 2, Persist::Kept)
                .crash(Slot(30), 2, Loses::Memory),
        );
        assert_eq!(
            reasons,
            [
                ".restart(Slot(10), 1, Persist::Kept): not after its crash at Slot(10); restart \
                 at Slot(11) or later",
                ".crash(Slot(30), 2, Loses::Memory): node 2 came up at Slot(30), a zero-length \
                 incarnation",
            ]
        );
    }

    #[test]
    fn joins_are_first_ops_and_happen_once() {
        let stale = Stores::Stale {
            frozen_at: Slot(400),
        };
        let reasons = refused(
            plain(4)
                .slots(1_000)
                .crash(Slot(5), 1, Loses::Memory)
                .join(Slot(400), 1, Stores::Empty)
                .join(Slot(500), 1, Stores::Empty)
                .join(Slot(400), 2, stale)
                .join(Slot(400), 3, Stores::Empty)
                .crash(Slot(400), 3, Loses::Memory),
        );
        assert_eq!(
            reasons,
            [
                ".crash(Slot(5), 1, Loses::Memory): node 1 joins later, and its join is its \
                 first op",
                ".join(Slot(400), 2, Stores::Stale { frozen_at: Slot(400) }): its stores must \
                 freeze before it joins, at a slot below Slot(400)",
                ".crash(Slot(400), 3, Loses::Memory): node 3 came up at Slot(400), a \
                 zero-length incarnation",
                ".join(Slot(500), 1, Stores::Empty): node 1 was up before; a join is a node's \
                 first op, and a node joins once",
            ]
        );
    }

    #[test]
    fn torn_restarts_name_each_log_once() {
        let torn = |logs| Persist::Torn { logs };
        let reasons = refused(
            plain(4)
                .crash(Slot(10), 1, Loses::Memory)
                .restart(Slot(20), 1, torn(vec![]))
                .crash(Slot(10), 2, Loses::Memory)
                .restart(
                    Slot(20),
                    2,
                    torn(vec![PersistLog::Cadence, PersistLog::Cadence]),
                ),
        );
        assert_eq!(reasons.len(), 2, "{reasons:?}");
        assert!(reasons[0].ends_with("a torn restart names the logs it tears"));
        assert!(reasons[1].ends_with("a log is named twice"));
    }

    #[test]
    fn a_node_source_past_n_is_refused() {
        let reasons = refused(plain(4).node_source(4, Source::Mempool));
        assert_eq!(reasons, [".node_source(4, ..): node ids are 0..4"]);
    }

    #[test]
    fn the_needs_and_the_refusal_serialize() {
        let scenario = plain(4)
            .crash(Slot(10), 2, Loses::Memory)
            .restart(Slot(20), 2, Persist::Lost)
            .join(
                Slot(3_050),
                3,
                Stores::Stale {
                    frozen_at: Slot(20),
                },
            )
            .slots(3_200)
            .node_source(1, Source::Mempool)
            .sim_check(|_, _| {});
        let needs = serde_json::to_value(scenario.needs().expect("needs")).expect("serializes");
        assert_eq!(needs["scheme"], "d33_leansig");
        assert_eq!(needs["sync"]["profile"], "default");
        assert_eq!(needs["schedule"][0]["at"], 10);
        assert_eq!(needs["schedule"][0]["op"]["kind"], "crash");
        assert_eq!(
            needs["schedule"][2]["op"]["stores"]["stale"]["frozen_at"],
            20
        );
        assert_eq!(needs["sim_hatches"][0], ".sim_check(..)");
        let value = serde_json::to_value(&scenario).expect("serializes");
        assert_eq!(value["node_sources"]["1"], "mempool");
        let refusal = plan(&plain(4).pin(Backend::Udp), Env::default()).expect_err("refused");
        let refusal = serde_json::to_value(&refusal).expect("serializes");
        assert_eq!(refusal["no_backend"][0][0], "sim");
    }
}
