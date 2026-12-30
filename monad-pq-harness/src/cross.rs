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

use std::{collections::BTreeMap, fmt};

use crate::{
    oracle::{DISTORTED_REASON, FLOOR_CAUSE, Final, FloorStatus, UNOBSERVED_CAUSE},
    select::{Backend, Selection},
    settle::{Attempt, LogLine, Rep, Runs, Settled},
};

pub(crate) const CROSS_ENV: &str = "PQ_CROSS_BACKEND";
const RUNTIME_REPS: u64 = 3;
const EXPLAINED: [&str; 3] = [FLOOR_CAUSE, UNOBSERVED_CAUSE, DISTORTED_REASON];

pub(crate) struct Leg {
    pub backend: Backend,
    pub variant: String,
    pub settled: Settled,
}

pub(crate) struct At {
    pub backend: String,
    pub rep: u64,
    pub seed: u64,
}

pub(crate) struct Finding {
    pub warning: &'static str,
    pub at: Option<At>,
    pub reasons: Vec<String>,
}

impl fmt::Display for Finding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(at) = &self.at {
            write!(f, "{} rep {} (seed {}): ", at.backend, at.rep + 1, at.seed)?;
        }
        write!(f, "{}: {}", self.warning, self.reasons.join("; "))
    }
}

pub(crate) struct Compared {
    pub legs: Vec<Leg>,
    pub red: Vec<Finding>,
    pub notes: Vec<Finding>,
}

impl Compared {
    pub(crate) fn passed(&self) -> bool {
        self.red.is_empty()
    }

    fn report(&self, runs: &Runs<'_>) {
        println!("{}: {self}", runs.test);
        let logged = [("red", &self.red), ("fidelity note", &self.notes)];
        for (kind, findings) in logged {
            for finding in findings {
                let at = finding.at.as_ref();
                LogLine {
                    rep: at.map(|at| at.rep + 1),
                    seed: at.map(|at| at.seed),
                    backend: at.map(|at| at.backend.as_str()),
                    cross_backend: Some(kind),
                    ..LogLine::new(runs.test, finding.warning, finding.reasons.clone())
                }
                .append(runs.admission);
            }
        }
    }
}

impl fmt::Display for Compared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let tallies: Vec<String> = self
            .legs
            .iter()
            .map(|leg| format!("{} {}", leg.variant, leg.settled.tally()))
            .collect();
        write!(f, "cross-backend: {}", tallies.join("; "))?;
        for red in &self.red {
            write!(f, "\n  red: {red}")?;
        }
        for note in &self.notes {
            write!(f, "\n  fidelity note: {note}")?;
        }
        Ok(())
    }
}

pub(crate) fn rerun(
    runs: &Runs<'_>,
    primary: Settled,
    others: &[Selection],
    backend: &mut Attempt<'_>,
) -> Compared {
    let mut legs = vec![Leg {
        backend: runs.base.backend,
        variant: runs.base.variant(),
        settled: primary,
    }];
    for selection in others {
        let reps = match selection.backend {
            Backend::Sim => runs.reps,
            Backend::InProcess | Backend::Udp => runs.reps.max(RUNTIME_REPS),
        };
        println!(
            "{}: cross-backend rerun on {}, {reps} reps",
            runs.test,
            selection.variant()
        );
        let leg = Runs {
            base: selection,
            reps,
            ..*runs
        };
        legs.push(Leg {
            backend: selection.backend,
            variant: selection.variant(),
            settled: leg.settle(backend),
        });
    }
    let compared = compare(legs);
    compared.report(runs);
    compared
}

fn own(rep: &Rep) -> Vec<String> {
    if rep.passed() || matches!(rep.result, Final::Vacuous { .. }) {
        return Vec::new();
    }
    let reasons = rep.result.reasons().into_iter();
    reasons
        .filter(|reason| !EXPLAINED.iter().any(|prefix| reason.starts_with(prefix)))
        .collect()
}

fn floor(status: FloorStatus) -> &'static str {
    match status {
        FloorStatus::Held => "held",
        FloorStatus::Failed => "failed",
        FloorStatus::Skipped => "skipped",
        FloorStatus::Reported => "reported",
    }
}

fn differs(
    legs: &[Leg],
    warning: &'static str,
    class: impl Fn(&Rep) -> Option<&'static str>,
) -> Option<Finding> {
    let classed: Vec<(&str, usize, BTreeMap<&str, usize>)> = legs
        .iter()
        .filter_map(|leg| {
            let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
            for rep in &leg.settled.reps {
                *counts.entry(class(rep)?).or_default() += 1;
            }
            Some((leg.variant.as_str(), leg.settled.reps.len(), counts))
        })
        .collect();
    let first = classed.first()?;
    if classed
        .iter()
        .all(|(_, _, counts)| counts.keys().eq(first.2.keys()))
    {
        return None;
    }
    let reasons = classed.iter().map(|(variant, total, counts)| {
        let counts: Vec<String> = counts
            .iter()
            .map(|(class, count)| format!("{class} {count}/{total}"))
            .collect();
        format!("{variant} {}", counts.join(", "))
    });
    Some(Finding {
        warning,
        at: None,
        reasons: reasons.collect(),
    })
}

pub(crate) fn compare(legs: Vec<Leg>) -> Compared {
    let mut red = Vec::new();
    let mut notes = Vec::new();
    for leg in &legs {
        for (index, rep) in leg.settled.reps.iter().enumerate() {
            let at = || {
                Some(At {
                    backend: leg.variant.clone(),
                    rep: index as u64,
                    seed: rep.seed,
                })
            };
            if let Some(axes) = rep
                .axes
                .as_ref()
                .filter(|axes| !axes.check_panics.is_empty())
            {
                notes.push(Finding {
                    warning: "a .check panicked",
                    at: at(),
                    reasons: axes.check_panics.clone(),
                });
            }
            if leg.backend == Backend::Sim && matches!(rep.result, Final::Inconclusive { .. }) {
                notes.push(Finding {
                    warning: "inconclusive on the sim",
                    at: at(),
                    reasons: rep.result.reasons(),
                });
                continue;
            }
            let own = own(rep);
            if !own.is_empty() {
                red.push(Finding {
                    warning: "fails on its own",
                    at: at(),
                    reasons: own,
                });
            }
        }
    }
    let differing = [
        differs(&legs, "the expected violation differs", |rep| {
            let observed = rep.axes.as_ref()?.expected_observed?;
            Some(match observed {
                true => "observed",
                false => "not observed",
            })
        }),
        differs(&legs, "the liveness floor differs", |rep| {
            Some(floor(rep.axes.as_ref()?.floor))
        }),
        differs(&legs, "vacuity differs", |rep| {
            Some(match rep.result {
                Final::Vacuous { .. } => "vacuous",
                _ => "not vacuous",
            })
        }),
    ];
    notes.extend(differing.into_iter().flatten());
    Compared { legs, red, notes }
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{Slot, da::Scheme};

    use super::*;
    use crate::{
        oracle::{Safety, Verdict},
        runner::verdict_of,
        scenario::{Outcome, Question, Scenario},
        settle::Note,
    };

    fn clean() -> Verdict {
        let mut scenario = Scenario::new(Question::Protocol, 4)
            .seed(3)
            .slots(12)
            .scheme(Scheme::D33Secp);
        verdict_of(&mut scenario)
    }

    fn with(result: Final, floor: FloorStatus) -> Verdict {
        let mut verdict = clean();
        verdict.result = result;
        verdict.floor.status = floor;
        verdict
    }

    fn failed(causes: &[String], floor: FloorStatus) -> Verdict {
        let causes = causes.to_vec();
        with(
            Final::Fail {
                causes,
                known: None,
            },
            floor,
        )
    }

    fn leg(variant: &str, reps: Vec<Rep>) -> Leg {
        let backend = match variant {
            "sim" => Backend::Sim,
            "udp" => Backend::Udp,
            _ => Backend::InProcess,
        };
        Leg {
            backend,
            variant: variant.to_owned(),
            settled: Settled { reps },
        }
    }

    fn passed() -> Rep {
        Rep::judged(&clean(), None)
    }

    fn texts(findings: &[Finding]) -> Vec<String> {
        findings.iter().map(Finding::to_string).collect()
    }

    const SAFETY: &str = "no-equivocation violated: node 1 at slot 4";

    #[test]
    fn a_safety_disagreement_is_red() {
        let violated = failed(&[SAFETY.to_owned()], FloorStatus::Held);
        let compared = compare(vec![
            leg("sim", vec![passed()]),
            leg(
                "in-process",
                vec![
                    passed(),
                    Rep::judged(&violated, Some(Note::Reproduced)),
                    passed(),
                ],
            ),
        ]);
        assert!(!compared.passed());
        assert_eq!(
            texts(&compared.red),
            [format!(
                "in-process rep 2 (seed 3): fails on its own: {SAFETY}"
            )]
        );
        assert!(compared.notes.is_empty(), "{compared}");
    }

    #[test]
    fn only_the_causes_beside_the_floor_and_an_unobserved_expectation_are_red() {
        let causes = [
            format!("{FLOOR_CAUSE}no block node 3 at slot 4"),
            format!("{UNOBSERVED_CAUSE}agreement was not observed"),
            SAFETY.to_owned(),
        ];
        let compared = compare(vec![leg(
            "udp",
            vec![Rep::judged(&failed(&causes, FloorStatus::Failed), None)],
        )]);
        assert_eq!(
            texts(&compared.red),
            [format!("udp rep 1 (seed 3): fails on its own: {SAFETY}")]
        );
    }

    #[test]
    fn a_distorted_floor_failure_reproduced_solo_is_a_note() {
        let distorted = with(
            Final::Inconclusive {
                reasons: vec![
                    format!("{DISTORTED_REASON}the host probe's p99 sleep 80ms"),
                    format!("{FLOOR_CAUSE}no block node 3 at slot 4"),
                ],
            },
            FloorStatus::Failed,
        );
        let compared = compare(vec![
            leg("sim", vec![passed()]),
            leg(
                "in-process",
                vec![Rep::judged(&distorted, Some(Note::Reproduced))],
            ),
        ]);
        assert!(compared.passed(), "{compared}");
        assert_eq!(
            texts(&compared.notes),
            ["the liveness floor differs: sim held 1/1; in-process failed 1/1"]
        );
    }

    #[test]
    fn an_expected_violation_seen_in_process_but_not_on_the_sim_is_a_note() {
        let mut scenario = Scenario::new(Question::Protocol, 4)
            .seed(3)
            .slots(20)
            .scheme(Scheme::D33Secp)
            .double_vote(1, Slot(4))
            .outcome(Outcome::ExpectViolation(Some(Safety::NoEquivocation)));
        let observed = verdict_of(&mut scenario);
        let mut unobserved = observed.clone();
        for report in &mut unobserved.safety {
            report.violations.clear();
        }
        unobserved.result = Final::Fail {
            causes: vec![format!(
                "{UNOBSERVED_CAUSE}no-equivocation was not observed"
            )],
            known: None,
        };
        let compared = compare(vec![
            leg("sim", vec![Rep::judged(&unobserved, None)]),
            leg(
                "in-process",
                vec![Rep::judged(&observed, None), Rep::judged(&observed, None)],
            ),
        ]);
        assert!(compared.passed(), "{compared}");
        assert_eq!(
            texts(&compared.notes),
            ["the expected violation differs: sim not observed 1/1; in-process observed 2/2"]
        );
    }

    #[test]
    fn floor_differences_are_notes() {
        let floor = format!("{FLOOR_CAUSE}no block node 3 at slot 4");
        let skipped = with(Final::Pass, FloorStatus::Skipped);
        let compared = compare(vec![
            leg("sim", vec![passed()]),
            leg(
                "udp",
                vec![
                    passed(),
                    Rep::judged(
                        &failed(&[floor], FloorStatus::Failed),
                        Some(Note::Reproduced),
                    ),
                    Rep::judged(&skipped, None),
                ],
            ),
        ]);
        assert!(compared.passed(), "{compared}");
        assert_eq!(
            texts(&compared.notes),
            ["the liveness floor differs: sim held 1/1; udp failed 1/3, held 1/3, skipped 1/3"]
        );
    }

    #[test]
    fn an_inconclusive_crossed_sim_rep_is_a_note() {
        let inconclusive = with(
            Final::Inconclusive {
                reasons: vec!["a test left the run unmeasured".to_owned()],
            },
            FloorStatus::Held,
        );
        let compared = compare(vec![
            leg("in-process", vec![passed()]),
            leg("sim", vec![Rep::judged(&inconclusive, None)]),
        ]);
        assert!(compared.passed(), "{compared}");
        assert_eq!(
            texts(&compared.notes),
            ["sim rep 1 (seed 3): inconclusive on the sim: a test left the run unmeasured"]
        );
    }

    #[test]
    fn a_vacuous_backend_beside_a_passing_one_is_a_note() {
        let vacuous = with(
            Final::Vacuous {
                reasons: vec!["agreement compared nothing".to_owned()],
            },
            FloorStatus::Held,
        );
        let compared = compare(vec![
            leg("sim", vec![passed()]),
            leg("in-process", vec![Rep::judged(&vacuous, None)]),
        ]);
        assert!(compared.passed(), "{compared}");
        assert_eq!(
            texts(&compared.notes),
            ["vacuity differs: sim not vacuous 1/1; in-process vacuous 1/1"]
        );
    }
}
