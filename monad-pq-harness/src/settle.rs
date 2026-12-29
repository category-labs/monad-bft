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
    env, fmt,
    io::{self, Write},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::Duration,
};

use rapidhash::v3::rapidhash_v3;
use rustix::process::{Pid, getppid};
use serde::Serialize;

use crate::{
    admission::{self, Admission, Lane},
    host::GENESIS_RESTARTS,
    known,
    oracle::{Final, Verdict},
    scenario::Scenario,
    select::{Backend, Selection, select},
};

const DISTORTED_SUMMARY: u64 = 5;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Tried {
    pub rep: u64,
    pub rerun: bool,
    pub attempt: u32,
}

#[derive(Debug)]
pub(crate) enum Attempted {
    Judged(Verdict),
    MarginMissed(Duration),
}

#[cfg(test)]
pub(crate) fn retried(mut attempt: impl FnMut(u32) -> Attempted) -> Verdict {
    let mut missed = Vec::new();
    for tried in 1..=GENESIS_RESTARTS + 1 {
        match attempt(tried) {
            Attempted::Judged(verdict) => return verdict,
            Attempted::MarginMissed(by) => missed.push(by),
        }
    }
    panic!("every attempt missed the genesis bind margin, by {missed:?}")
}

impl From<Verdict> for Attempted {
    fn from(verdict: Verdict) -> Self {
        Self::Judged(verdict)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Warned {
    AfterRerun,
    BindMargin,
    HostBound,
    Distorted,
}

impl fmt::Display for Warned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::AfterRerun => "inconclusive after a solo rerun",
            Self::BindMargin => "inconclusive (bind margin)",
            Self::HostBound => "inconclusive (host-bound)",
            Self::Distorted => "inconclusive (distorted)",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Note {
    Rerun,
    Warned(Warned),
    Intermittent,
    Reproduced,
    RerunWas(&'static str),
    AfterInconclusive,
    AfterMarginMissed,
    RerunMarginMissed,
}

impl fmt::Display for Note {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rerun => f.write_str("rerun"),
            Self::Warned(warned) => write!(f, "{warned}"),
            Self::Intermittent => f.write_str("intermittent 1/2"),
            Self::Reproduced => f.write_str("reproduced 2/2"),
            Self::RerunWas(kind) => write!(f, "rerun {kind}"),
            Self::AfterInconclusive => f.write_str("on a solo rerun after an inconclusive attempt"),
            Self::RerunMarginMissed => f.write_str("rerun margin-missed"),
            Self::AfterMarginMissed => {
                f.write_str("on a solo rerun after every attempt missed the genesis bind margin")
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct Rep {
    pub seed: u64,
    pub result: Final,
    pub note: Option<Note>,
    pub restarts: Vec<Duration>,
    distorted: bool,
    floor_only: bool,
    known: Option<&'static str>,
}

impl Rep {
    pub(crate) fn passed(&self) -> bool {
        self.result.passed() || matches!(self.note, Some(Note::Warned(_)))
    }

    fn kind(&self) -> &'static str {
        match self.note {
            Some(Note::Warned(_)) => "inconclusive",
            _ => self.result.kind(),
        }
    }

    fn known(&self) -> Option<&'static str> {
        match self.result {
            Final::Fail { known, .. } => known,
            _ => self.known,
        }
    }

    fn reasons(&self) -> Vec<String> {
        let mut reasons = self.result.reasons();
        if matches!(self.note, Some(Note::Warned(_))) && !self.restarts.is_empty() {
            reasons.push(self.restarted());
        }
        if let Some(issue) = self.known().and_then(known::issue) {
            reasons.push(format!(
                "known {} — {}; pinned by {}",
                issue.id, issue.summary, issue.pinned_test
            ));
        }
        reasons
    }

    fn restarted(&self) -> String {
        let missed: Vec<String> = self.restarts.iter().map(|by| format!("{by:?}")).collect();
        format!(
            "restarted: genesis bind margin missed by {}",
            missed.join(", ")
        )
    }
}

impl fmt::Display for Rep {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.note {
            Some(Note::Warned(warned)) => {
                return write!(f, "{warned}, warned: {}", self.reasons().join("; "));
            }
            Some(note) => write!(f, "{} [{note}]", self.result)?,
            None => write!(f, "{}", self.result)?,
        }
        if !self.restarts.is_empty() {
            write!(f, " [{}]", self.restarted())?;
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub(crate) struct Settled {
    pub reps: Vec<Rep>,
}

impl Settled {
    pub(crate) fn passed(&self) -> bool {
        self.reps.iter().all(Rep::passed)
    }

    pub(crate) fn tally(&self) -> String {
        let mut kinds: Vec<(&str, usize)> = Vec::new();
        for rep in &self.reps {
            match kinds.iter_mut().find(|(kind, _)| *kind == rep.kind()) {
                Some((_, count)) => *count += 1,
                None => kinds.push((rep.kind(), 1)),
            }
        }
        let total = self.reps.len();
        let kinds = kinds
            .iter()
            .map(|(kind, count)| format!("{count}/{total} {kind}"));
        kinds.collect::<Vec<_>>().join(", ")
    }
}

impl fmt::Display for Settled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let [rep] = &self.reps[..] {
            return write!(f, "{rep}");
        }
        write!(f, "{}", self.tally())?;
        for (index, rep) in self.reps.iter().enumerate() {
            write!(f, "; rep {} (seed {}): {rep}", index + 1, rep.seed)?;
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
pub(crate) struct Distortion {
    count: AtomicU64,
    summarized: AtomicBool,
}

impl Distortion {
    pub(crate) const fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            summarized: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    pub(crate) fn distorted_runs(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    fn distorted(&self) -> Option<String> {
        let count = self.count.fetch_add(1, Ordering::Relaxed) + 1;
        (count >= DISTORTED_SUMMARY && !self.summarized.swap(true, Ordering::Relaxed)).then(|| {
            format!(
                "::warning title=pq-harness::{count} timing runs distorted: host likely outside \
                 envelope"
            )
        })
    }
}

pub(crate) fn rep_seed(base: u64, rep: u64) -> u64 {
    match rep {
        0 => base,
        rep => rapidhash_v3(&[base.to_le_bytes(), rep.to_le_bytes()].concat()),
    }
}

#[derive(Default)]
struct Tries {
    attempts: u32,
    restarts: Vec<Duration>,
}

fn margin_missed() -> Final {
    Final::Fail {
        causes: vec![
            "host: the solo rerun missed the genesis bind margin on every attempt".to_owned(),
        ],
        known: None,
    }
}

fn warnable(rerun: &Verdict) -> bool {
    matches!(rerun.result, Final::Inconclusive { .. }) && !rerun.floor_failed()
}

pub(crate) type Attempt<'a> = dyn FnMut(&mut Scenario, &Selection, Tried) -> Attempted + 'a;

pub(crate) struct Runs<'a> {
    pub make: &'a dyn Fn() -> Scenario,
    pub reps: u64,
    pub base: &'a Selection,
    pub test: &'a str,
    pub admission: &'a Admission,
    pub distortion: &'a Distortion,
}

impl Runs<'_> {
    fn attempt(
        &self,
        seed: u64,
        rep: u64,
        rerun: bool,
        tries: &mut Tries,
        backend: &mut Attempt<'_>,
    ) -> Option<Verdict> {
        let test = self.test;
        let mut lease = None;
        for restart in 0..=GENESIS_RESTARTS {
            tries.attempts += 1;
            let tried = Tried {
                rep,
                rerun,
                attempt: tries.attempts,
            };
            let mut scenario = (self.make)();
            scenario.seed = seed;
            let needs = scenario
                .needs()
                .unwrap_or_else(|refusal| panic!("{test}: seed {seed}: {refusal}"));
            let selection = select(needs, self.base.env.clone())
                .unwrap_or_else(|refusal| panic!("{test}: seed {seed}: {refusal}"));
            let mut label = String::new();
            if self.reps > 1 {
                label.push_str(&format!(", rep {}/{}", rep + 1, self.reps));
            }
            if rerun {
                label.push_str(", solo rerun");
            }
            if restart > 0 {
                label.push_str(&format!(", restart {restart}/{GENESIS_RESTARTS}"));
            }
            println!("{test}: on {}, seed {seed}{label}", selection.variant());
            let lane = match rerun {
                true => Lane::Solo,
                false => admission::lane(&selection),
            };
            match &lease {
                Some(_) => print!("{test}: {lane}, lease held"),
                None => {
                    let admitted = self.admission.admit(test, lane);
                    print!("{test}: {lane}, admitted after {:?}", admitted.waited);
                    if !admitted.beside.is_empty() {
                        print!(" beside {}", admitted.beside.join(", "));
                    }
                    lease = Some(admitted);
                }
            }
            if selection.backend != Backend::Sim {
                let gated = self.admission.start_gate(selection.needs.nodes);
                print!(
                    "; run start gated {gated:?} (stagger {:?})",
                    self.admission.stagger(selection.needs.nodes)
                );
            }
            println!();
            match backend(&mut scenario, &selection, tried) {
                Attempted::Judged(verdict) => return Some(verdict),
                Attempted::MarginMissed(by) => {
                    println!("{test}: restarted: genesis bind margin missed by {by:?}");
                    tries.restarts.push(by);
                }
            }
        }
        None
    }

    fn rep(&self, rep: u64, backend: &mut Attempt<'_>) -> Rep {
        let seed = rep_seed(self.base.needs.seed, rep);
        let mut tries = Tries::default();
        let Some(first) = self.attempt(seed, rep, false, &mut tries, backend) else {
            let solo = self.attempt(seed, rep, true, &mut tries, backend);
            let (result, note) = match &solo {
                None => (margin_missed(), None),
                Some(solo) if solo.result.passed() => {
                    (solo.result.clone(), Some(Note::Warned(Warned::BindMargin)))
                }
                Some(solo) if warnable(solo) => {
                    (solo.result.clone(), Some(Note::Warned(Warned::AfterRerun)))
                }
                Some(solo) => (solo.result.clone(), Some(Note::AfterMarginMissed)),
            };
            return Rep {
                seed,
                result,
                note,
                restarts: tries.restarts,
                distorted: solo.as_ref().is_some_and(Verdict::distorted),
                floor_only: false,
                known: solo.as_ref().and_then(Verdict::known),
            };
        };
        let runtime = first.selection.backend != Backend::Sim;
        let distorted = first.distorted();
        let distorted_floor = first.distorted_floor();
        let floor_only = first.floor_only();
        let known = first.known();
        let settled = |result: Final, note, restarts| Rep {
            seed,
            result,
            note,
            restarts,
            distorted,
            floor_only,
            known,
        };
        match &first.result {
            result if result.passed() || !runtime => {
                return settled(first.result.clone(), None, tries.restarts);
            }
            Final::Vacuous { .. } => return settled(first.result.clone(), None, tries.restarts),
            Final::Fail { .. } if first.safety_violated() => {
                return settled(first.result.clone(), None, tries.restarts);
            }
            Final::Inconclusive { .. } if first.selection.host_bound() && !distorted_floor => {
                let note = Some(Note::Warned(Warned::HostBound));
                return settled(first.result.clone(), note, tries.restarts);
            }
            _ => {}
        }
        let second = self.attempt(seed, rep, true, &mut tries, backend);
        if distorted_floor && let Some(second) = &second {
            let (result, note) = match &second.result {
                solo if solo.passed() => (first.result.clone(), Note::Warned(Warned::Distorted)),
                solo if second.floor_failed() => (solo.clone(), Note::Reproduced),
                solo @ Final::Inconclusive { .. } => {
                    (solo.clone(), Note::Warned(Warned::AfterRerun))
                }
                solo => (solo.clone(), Note::AfterInconclusive),
            };
            return settled(result, Some(note), tries.restarts);
        }
        let (result, note) = match (&first.result, &second) {
            (Final::Inconclusive { .. }, None) => (margin_missed(), Note::AfterInconclusive),
            (failed, None) => (failed.clone(), Note::RerunMarginMissed),
            (Final::Inconclusive { .. }, Some(second)) if second.result.passed() => {
                (second.result.clone(), Note::Rerun)
            }
            (Final::Inconclusive { .. }, Some(second)) if warnable(second) => {
                (second.result.clone(), Note::Warned(Warned::AfterRerun))
            }
            (Final::Inconclusive { .. }, Some(second)) => {
                (second.result.clone(), Note::AfterInconclusive)
            }
            (failed, Some(second)) => match &second.result {
                Final::Fail { .. } => (failed.clone(), Note::Reproduced),
                rerun if rerun.passed() => (failed.clone(), Note::Intermittent),
                rerun => (failed.clone(), Note::RerunWas(rerun.kind())),
            },
        };
        settled(result, Some(note), tries.restarts)
    }

    fn log(&self, index: u64, rep: &Rep, what: &str) {
        let line = LogLine {
            run: run_key(),
            test: self.test,
            rep: index,
            seed: rep.seed,
            warning: what,
            reasons: rep.reasons(),
            known: rep.known(),
        };
        let line = serde_json::to_string(&line).expect("a warning serializes");
        if let Err(error) = self.admission.warn(&line) {
            eprintln!("{}: {error}", self.admission.warnings().display());
        }
    }

    fn report(&self, index: u64, rep: &Rep) {
        match rep.note {
            Some(Note::Warned(warned)) => {
                let _ = writeln!(
                    io::stderr(),
                    "{}",
                    annotation(self.test, warned, &rep.reasons())
                );
                self.log(index, rep, &warned.to_string());
            }
            Some(Note::Intermittent) if rep.floor_only => {
                self.log(index, rep, &Note::Intermittent.to_string());
            }
            _ => {}
        }
        if rep.distorted
            && let Some(summary) = self.distortion.distorted()
        {
            let _ = writeln!(io::stderr(), "{summary}");
        }
    }

    pub(crate) fn settle(&self, backend: &mut Attempt<'_>) -> Settled {
        let test = self.test;
        let mut settled = Settled::default();
        for index in 0..self.reps {
            let rep = self.rep(index, backend);
            self.report(index, &rep);
            match (self.reps, rep.note) {
                (1, None) if rep.restarts.is_empty() => {}
                (1, _) => println!("{test}: settled: {rep}"),
                (reps, _) => println!("{test}: rep {}/{reps}: {rep}", index + 1),
            }
            settled.reps.push(rep);
        }
        if self.reps > 1 {
            println!("{test}: {} reps: {}", self.reps, settled.tally());
        }
        settled
    }
}

#[derive(Serialize)]
struct LogLine<'a> {
    run: String,
    test: &'a str,
    rep: u64,
    seed: u64,
    warning: &'a str,
    reasons: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    known: Option<&'static str>,
}

fn escaped(text: &str) -> String {
    text.replace('%', "%25")
        .replace('\r', "%0D")
        .replace('\n', "%0A")
}

pub(crate) fn annotation(test: &str, warned: Warned, reasons: &[String]) -> String {
    escaped(&format!(
        "::warning title=pq-harness::{test} {warned}: {}",
        reasons.join("; ")
    ))
}

fn run_key() -> String {
    let github = |name| env::var(name).unwrap_or_default();
    match env::var("GITHUB_RUN_ID") {
        Ok(run) => format!(
            "{run}-{}-{}",
            github("GITHUB_RUN_ATTEMPT"),
            github("GITHUB_JOB")
        ),
        Err(_) => {
            let parent = u32::try_from(Pid::as_raw(getppid())).unwrap_or_default();
            let started = admission::starttime(parent).unwrap_or_default();
            format!("{parent}@{started}")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rep_zero_keeps_the_base_seed_and_later_reps_differ() {
        let seeds: Vec<u64> = (0..4).map(|rep| rep_seed(7, rep)).collect();
        assert_eq!(seeds[0], 7);
        let mut distinct = seeds.clone();
        distinct.sort_unstable();
        distinct.dedup();
        assert_eq!(distinct.len(), 4);
        assert_ne!(rep_seed(8, 1), seeds[1]);
    }

    #[test]
    fn the_distortion_summary_prints_once_at_the_threshold() {
        let distortion = Distortion::new();
        let lines: Vec<Option<String>> = (0..DISTORTED_SUMMARY + 2)
            .map(|_| distortion.distorted())
            .collect();
        let printed: Vec<usize> = (0..lines.len()).filter(|at| lines[*at].is_some()).collect();
        assert_eq!(printed, [DISTORTED_SUMMARY as usize - 1]);
        assert_eq!(
            lines[printed[0]].as_deref(),
            Some(
                "::warning title=pq-harness::5 timing runs distorted: host likely outside envelope"
            )
        );
    }

    #[test]
    fn a_distorted_warning_keeps_the_known_issue_of_its_downgraded_failure() {
        let rep = Rep {
            seed: 1,
            result: Final::Inconclusive {
                reasons: vec!["distorted: the host probe stalled".to_owned()],
            },
            note: Some(Note::Warned(Warned::Distorted)),
            restarts: Vec::new(),
            distorted: true,
            floor_only: false,
            known: Some("F-sender-auth"),
        };
        assert!(rep.passed());
        assert_eq!(rep.known(), Some("F-sender-auth"));
        assert!(
            rep.reasons()
                .iter()
                .any(|reason| reason.starts_with("known F-sender-auth — ")),
            "{rep}"
        );
    }

    #[test]
    fn a_logged_failure_keeps_its_known_issue() {
        let rep = Rep {
            seed: 1,
            result: Final::Fail {
                causes: vec!["liveness floor: no block node 3 at slot 4".to_owned()],
                known: Some("F-sender-auth"),
            },
            note: Some(Note::Intermittent),
            restarts: Vec::new(),
            distorted: false,
            floor_only: true,
            known: None,
        };
        assert_eq!(rep.known(), Some("F-sender-auth"));
        let reasons = rep.reasons();
        assert_eq!(reasons.len(), 2);
        assert!(
            reasons[1].starts_with("known F-sender-auth — "),
            "{reasons:?}"
        );
    }

    #[test]
    fn a_warning_is_one_github_annotation_line() {
        let reasons = ["late by 50%".to_owned(), "two\nlines".to_owned()];
        assert_eq!(
            annotation("a::test", Warned::AfterRerun, &reasons),
            "::warning title=pq-harness::a::test inconclusive after a solo rerun: late by 50%25; \
             two%0Alines"
        );
    }
}
