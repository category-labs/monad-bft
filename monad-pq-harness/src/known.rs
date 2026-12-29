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

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    oracle::{Safety, Violation},
    scenario::{Needs, f},
};

pub(crate) struct Failure<'a> {
    pub needs: &'a Needs,
    pub violated: &'a [Safety],
    pub disagreements: &'a [Violation],
    pub floor: bool,
    pub missing: BTreeSet<u64>,
    pub other: bool,
}

pub(crate) struct KnownIssue {
    pub id: &'static str,
    pub summary: &'static str,
    pub pinned_test: &'static str,
    pub matches: fn(&Failure) -> bool,
}

const KNOWN: &[KnownIssue] = &[
    KnownIssue {
        id: "F-sender-auth",
        summary: "the transport takes the claimed sender as is and Finalized and Coda \
                  messages are unsigned, so f+1 senders forged at one validator make it \
                  finalize or decide a metablock nobody decided, with no self-heal after a \
                  forged finalization",
        pinned_test: "spoofing::finalized_forged_from_f_plus_one_senders_forks_the_target_today",
        matches: |failure| {
            let quorate = quorate_targets(failure.needs, &UNSIGNED);
            failure.violated == [Safety::Agreement]
                && !quorate.is_empty()
                && only_targets_dissent(failure.disagreements, &quorate)
                && (!failure.floor || failure.missing.is_subset(&quorate))
        },
    },
    KnownIssue {
        id: "F-cs-echo-above",
        summary: "a validator echoes f+1 chain votes for a cap above its tip, so f+1 forged \
                  chain votes at every validator stop the chain",
        pinned_test: "spoofing::chain_votes_forged_from_f_plus_one_senders_stop_the_chain_today",
        matches: |failure| {
            failure.violated.is_empty()
                && failure.floor
                && quorate_targets(failure.needs, &["chain-vote"]).len() as u64
                    == failure.needs.nodes
        },
    },
];

const UNSIGNED: [&str; 4] = ["finalized", "coda-vote1", "coda-vote2", "coda-echo"];

fn quorate_targets(needs: &Needs, kinds: &[&str]) -> BTreeSet<u64> {
    let mut quorate = BTreeSet::new();
    for kind in kinds {
        let mut senders: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
        for by_target in needs
            .injects
            .iter()
            .filter_map(|inject| inject.forged.get(kind))
        {
            for (target, claimed) in by_target {
                senders.entry(*target).or_default().extend(claimed);
            }
        }
        quorate.extend(
            senders
                .into_iter()
                .filter(|(_, claimed)| claimed.len() as u64 > f(needs.nodes))
                .map(|(target, _)| target),
        );
    }
    quorate
}

fn only_targets_dissent(disagreements: &[Violation], targets: &BTreeSet<u64>) -> bool {
    !disagreements.is_empty()
        && disagreements.iter().all(|violation| {
            violation
                .origins
                .iter()
                .filter(|group| !group.iter().all(|node| targets.contains(node)))
                .count()
                <= 1
        })
}

pub(crate) fn classify(failure: &Failure) -> Option<&'static str> {
    if failure.other {
        return None;
    }
    KNOWN
        .iter()
        .find(|issue| (issue.matches)(failure))
        .map(|issue| issue.id)
}

pub(crate) fn issue(id: &str) -> Option<&'static KnownIssue> {
    KNOWN.iter().find(|issue| issue.id == id)
}

#[cfg(test)]
mod tests {
    use monad_pq_api::{
        Entry, Lane, Lanes, Slot,
        chain_sync::{ChainHash, ChainSyncMessage, ChainVote},
        da::Scheme,
    };
    use monad_pq_cadence::CadenceWireMsg;
    use monad_pq_coda::{CodaMessage, CodaValue};
    use monad_pq_net::wire::WireMessage;

    use super::*;
    use crate::{
        offset::Offset,
        oracle::Final,
        scenario::{Injection, Question, Scenario},
        sim::{cadence_message, chain_sync_message},
    };

    fn finalized() -> WireMessage {
        cadence_message(CadenceWireMsg::Finalized {
            slot: Slot(20),
            metablock: Lanes::new(4, |_| Entry::Excluded),
        })
    }

    fn chain_vote() -> WireMessage {
        chain_sync_message(ChainSyncMessage::ChainVote(ChainVote {
            cap: Slot(100_000),
            chain_hash: ChainHash([0xF0; 32]),
        }))
    }

    fn needs_of(injections: Vec<Injection>) -> Needs {
        let scenario = Scenario::new(Question::Protocol, 4)
            .seed(7)
            .slots(40)
            .scheme(Scheme::D33Secp);
        let scenario = if injections.is_empty() {
            scenario
        } else {
            scenario.inject(injections)
        };
        scenario.needs().expect("needs")
    }

    fn forged(message: &WireMessage, targets: &[u64], senders: u64) -> Needs {
        needs_of(
            targets
                .iter()
                .flat_map(|to| {
                    (1..=senders).map(move |i| Injection {
                        at: Offset::deadline(12),
                        to: *to,
                        claimed: (to + i) % 4,
                        message: message.clone(),
                    })
                })
                .collect(),
        )
    }

    fn node_3_dissents() -> Vec<Violation> {
        vec![Violation {
            slot: 20,
            origins: vec![vec![0, 1, 2], vec![3]],
            what: "different Cadence commits".to_owned(),
        }]
    }

    fn classified(needs: &Needs, violated: &[Safety], floor: bool) -> Option<&'static str> {
        let missing = match floor {
            true => (0..needs.nodes).collect(),
            false => BTreeSet::new(),
        };
        classify(&Failure {
            needs,
            violated,
            disagreements: &node_3_dissents(),
            floor,
            missing,
            other: false,
        })
    }

    #[test]
    fn every_pinned_test_exists_and_is_not_ignored() {
        for entry in KNOWN {
            let (module, name) = entry.pinned_test.split_once("::").expect(entry.id);
            let path = format!("{}/tests/scenarios/{module}.rs", env!("CARGO_MANIFEST_DIR"));
            let source = std::fs::read_to_string(&path).expect(&path);
            let at = source
                .find(&format!("fn {name}()"))
                .unwrap_or_else(|| panic!("{}: no {name} in {path}", entry.id));
            let attached: Vec<&str> = source[..at]
                .lines()
                .rev()
                .skip(1)
                .map(str::trim)
                .take_while(|line| line.starts_with("#[") || line.starts_with("//"))
                .collect();
            assert!(
                !attached.iter().any(|line| line.contains("ignore")),
                "{}: {name} is ignored",
                entry.id
            );
            let in_scenarios = source[..at]
                .rfind("scenario! {")
                .is_some_and(|open| !source[open..at].contains("\n}"));
            assert!(
                in_scenarios || attached.contains(&"#[test]"),
                "{}: {name} is not a test",
                entry.id
            );
            assert!(issue(entry.id).is_some() && !entry.summary.is_empty());
        }
    }

    #[test]
    fn forged_finalized_from_f_plus_one_senders_breaking_agreement_is_sender_auth() {
        let needs = forged(&finalized(), &[3], 2);
        assert_eq!(
            classified(&needs, &[Safety::Agreement], false),
            Some("F-sender-auth")
        );
        let result = Final::Fail {
            causes: vec!["agreement violated: slot 20".to_owned()],
            known: Some("F-sender-auth"),
        };
        assert!(!result.passed());
        assert_eq!(
            result.to_string(),
            format!(
                "fail (known F-sender-auth — {}; pinned by \
                 spoofing::finalized_forged_from_f_plus_one_senders_forks_the_target_today): \
                 agreement violated: slot 20",
                KNOWN[0].summary
            )
        );
    }

    #[test]
    fn a_forged_finalization_that_stalls_only_its_targets_is_still_sender_auth() {
        let needs = forged(&finalized(), &[3], 2);
        let disagreements = node_3_dissents();
        let stalled = |missing: &[u64]| Failure {
            needs: &needs,
            violated: &[Safety::Agreement],
            disagreements: &disagreements,
            floor: true,
            missing: missing.iter().copied().collect(),
            other: false,
        };
        assert_eq!(classify(&stalled(&[3])), Some("F-sender-auth"));
        assert_eq!(classify(&stalled(&[2, 3])), None);
        assert_eq!(classify(&stalled(&[2])), None);
    }

    #[test]
    fn an_agreement_violation_away_from_the_forged_targets_is_not_sender_auth() {
        let split_at = |needs: &Needs, origins: Vec<Vec<u64>>| {
            classify(&Failure {
                needs,
                violated: &[Safety::Agreement],
                disagreements: &[Violation {
                    slot: 20,
                    origins,
                    what: "different Cadence commits".to_owned(),
                }],
                floor: false,
                missing: BTreeSet::new(),
                other: false,
            })
        };
        let needs = forged(&finalized(), &[3], 2);
        let split = |origins| split_at(&needs, origins);
        assert_eq!(split(vec![vec![0, 1, 2], vec![3]]), Some("F-sender-auth"));
        assert_eq!(split(vec![vec![0, 1, 3], vec![2]]), None);
        assert_eq!(split(vec![vec![0, 1], vec![2], vec![3]]), None);
        let everyone = forged(&finalized(), &[0, 1, 2, 3], 2);
        assert_eq!(
            split_at(&everyone, vec![vec![0, 1], vec![2], vec![3]]),
            Some("F-sender-auth")
        );
    }

    #[test]
    fn forged_coda_messages_from_f_plus_one_senders_breaking_agreement_is_sender_auth() {
        let echo = cadence_message(CadenceWireMsg::Coda {
            slot: Slot(20),
            message: CodaMessage::Echo {
                view: 1,
                lane: Lane::from_u8(0).expect("a lane"),
                value: CodaValue::Empty,
            },
        });
        let needs = forged(&echo, &[3], 2);
        assert_eq!(
            classified(&needs, &[Safety::Agreement], false),
            Some("F-sender-auth")
        );
        let within_f = forged(&echo, &[3], 1);
        assert_eq!(classified(&within_f, &[Safety::Agreement], false), None);
        let mixed = needs_of(
            [(finalized(), 0), (echo, 1)]
                .map(|(message, claimed)| Injection {
                    at: Offset::deadline(12),
                    to: 3,
                    claimed,
                    message,
                })
                .into(),
        );
        assert_eq!(classified(&mixed, &[Safety::Agreement], false), None);
    }

    #[test]
    fn forged_chain_votes_from_f_plus_one_senders_at_every_validator_is_cs_echo_above() {
        let needs = forged(&chain_vote(), &[0, 1, 2, 3], 2);
        assert_eq!(classified(&needs, &[], true), Some("F-cs-echo-above"));
    }

    #[test]
    fn forged_senders_spread_across_targets_stay_unknown() {
        let finalized = needs_of(
            [(2, 0), (3, 1)]
                .map(|(to, claimed)| Injection {
                    at: Offset::deadline(12),
                    to,
                    claimed,
                    message: finalized(),
                })
                .into(),
        );
        assert_eq!(classified(&finalized, &[Safety::Agreement], false), None);
        let partial = forged(&chain_vote(), &[0, 1, 2], 2);
        assert_eq!(classified(&partial, &[], true), None);
    }

    #[test]
    fn failures_the_registry_does_not_explain_stay_unknown() {
        let within_f = forged(&finalized(), &[3], 1);
        assert_eq!(classified(&within_f, &[Safety::Agreement], false), None);
        let chain_votes = forged(&chain_vote(), &[3], 2);
        assert_eq!(classified(&chain_votes, &[Safety::Agreement], false), None);
        let finalized = forged(&finalized(), &[0, 1, 2, 3], 2);
        assert_eq!(classified(&finalized, &[], true), None);
        assert_eq!(
            classified(&finalized, &[Safety::NoEquivocation], false),
            None
        );
        assert_eq!(
            classify(&Failure {
                needs: &finalized,
                violated: &[Safety::Agreement],
                disagreements: &node_3_dissents(),
                floor: false,
                missing: BTreeSet::new(),
                other: true,
            }),
            None
        );
        assert_eq!(classified(&needs_of(Vec::new()), &[], true), None);
    }
}
