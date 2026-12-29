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

use std::env;

use monad_pq_harness::{prelude::*, sim::Mute};

use super::{
    double_vote::double_voter,
    fragments::headers_poisoned,
    persist::restart_after_voting_unheld,
    restart::{crash_and_restart, late_validator},
    spoofing::{finalized_forged_from_strangers, finalized_from_strangers_and_f_senders},
    txs::client_txs,
};

pub(crate) fn clean_runtime() -> Scenario {
    clean_runtime_of(4)
}

fn clean_runtime_of(nodes: u64) -> Scenario {
    Scenario::new(Question::Runtime, nodes)
        .seed(0xB007)
        .slots(30)
        .scheme(Scheme::D33LeanSig)
}

fn measured() -> Scenario {
    let nodes =
        env::var("PQ_MEASURE_NODES").map_or(4, |nodes| nodes.parse().expect("a node count"));
    let backend = match env::var("PQ_MEASURE_BACKEND").as_deref() {
        Ok("udp") => Backend::Udp,
        _ => Backend::InProcess,
    };
    let outcome = match env::var("PQ_MEASURE_OUTCOME").as_deref() {
        Ok("characterize") => Outcome::Characterize,
        _ => Outcome::Assert,
    };
    clean_runtime_of(nodes).outcome(outcome).pin(backend)
}

scenario! {
    #[ignore = "a measurement: PQ_MEASURE_NODES, PQ_MEASURE_BACKEND, PQ_MEASURE_OUTCOME, PQ_HARNESS_STAGGER_MS"]
    fn a_clean_run_at_the_measured_size() {
        measured()
    }

    fn a_clean_runtime_run_boots_in_process_and_passes_the_floor() {
        clean_runtime().pin(Backend::InProcess)
    }

    fn a_muted_node_is_byzantine_in_process_and_the_rest_pass_the_floor() {
        Scenario::new(Question::Runtime, 4)
            .seed(0x3B17)
            .slots(30)
            .scheme(Scheme::D33Secp)
            .behavior(3, Mute::new)
            .pin(Backend::InProcess)
    }

    fn a_double_voter_fires_no_equivocation_in_process() {
        double_voter().pin(Backend::InProcess)
    }

    fn a_crashed_validator_recovers_from_its_kept_stores_in_process() {
        crash_and_restart().pin(Backend::InProcess)
    }

    fn restart_after_voting_unheld_persist_lost_is_characterized_in_process() {
        restart_after_voting_unheld(Persist::Lost, Outcome::Characterize).pin(Backend::InProcess)
    }

    fn a_late_validator_catches_up_by_chain_sync_in_process() {
        late_validator().pin(Backend::InProcess)
    }

    fn restart_after_voting_unheld_persist_kept_recovers_in_process() {
        restart_after_voting_unheld(Persist::Kept, Outcome::Assert).pin(Backend::InProcess)
    }

    fn restart_after_voting_unheld_torn_cadence_log_drops_the_torn_tail_in_process() {
        restart_after_voting_unheld(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Assert,
        )
        .storage(Storage::File)
        .pin(Backend::InProcess)
    }

    fn restart_after_voting_unheld_ledger_lost_recovers_in_process() {
        restart_after_voting_unheld(Persist::LedgerLost, Outcome::Assert).pin(Backend::InProcess)
    }

    fn every_client_tx_commits_once_in_process() {
        client_txs().pin(Backend::InProcess)
    }

    fn conflicting_fragments_kill_the_proposers_signed_headers_in_process() {
        headers_poisoned(FragmentAttack::Conflicting).pin(Backend::InProcess)
    }

    fn count_mismatched_fragments_kill_the_proposers_signed_headers_in_process() {
        headers_poisoned(FragmentAttack::CountMismatch).pin(Backend::InProcess)
    }

    fn finalized_forged_from_strangers_is_dropped_by_the_transport_in_process() {
        finalized_forged_from_strangers(4).pin(Backend::InProcess)
    }

    fn finalized_forged_from_strangers_is_dropped_and_from_f_senders_handed_over_in_process() {
        finalized_from_strangers_and_f_senders(4).pin(Backend::InProcess)
    }
}
