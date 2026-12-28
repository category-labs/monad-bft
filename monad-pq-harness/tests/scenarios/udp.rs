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

use monad_pq_harness::{prelude::*, sim::Mute};

use super::{
    double_vote::double_voter,
    inprocess::clean_runtime,
    persist::restart_after_voting_unheld,
    restart::{crash_and_restart, late_validator},
    spoofing::{finalized_forged_from_strangers, finalized_from_strangers_and_f_senders},
    txs::client_txs,
};

scenario! {
    fn a_clean_run_on_hosted_children_passes_the_floor() {
        clean_runtime().pin(Backend::Udp)
    }

    fn a_muted_node_is_byzantine_on_udp_and_the_rest_pass_the_floor() {
        Scenario::new(Question::Runtime, 4)
            .seed(0x3B17)
            .slots(30)
            .scheme(Scheme::D33Secp)
            .behavior(3, Mute::new)
            .pin(Backend::Udp)
    }

    fn a_double_voter_fires_no_equivocation_on_udp() {
        double_voter().pin(Backend::Udp)
    }

    fn a_crashed_validator_recovers_from_its_kept_stores_on_udp() {
        crash_and_restart().pin(Backend::Udp)
    }

    fn restart_after_voting_unheld_persist_kept_recovers_on_udp() {
        restart_after_voting_unheld(Persist::Kept, Outcome::Assert).pin(Backend::Udp)
    }

    fn restart_after_voting_unheld_persist_lost_is_characterized_on_udp() {
        restart_after_voting_unheld(Persist::Lost, Outcome::Characterize).pin(Backend::Udp)
    }

    fn restart_after_voting_unheld_torn_cadence_log_drops_the_torn_tail_on_udp() {
        restart_after_voting_unheld(
            Persist::Torn {
                logs: vec![PersistLog::Cadence],
            },
            Outcome::Assert,
        )
        .storage(Storage::File)
        .pin(Backend::Udp)
    }

    fn restart_after_voting_unheld_ledger_lost_recovers_on_udp() {
        restart_after_voting_unheld(Persist::LedgerLost, Outcome::Assert).pin(Backend::Udp)
    }

    fn a_late_validator_catches_up_by_chain_sync_on_udp() {
        late_validator().pin(Backend::Udp)
    }

    fn every_client_tx_commits_once_on_udp() {
        client_txs().pin(Backend::Udp)
    }

    fn finalized_forged_from_strangers_is_dropped_by_the_transport_on_udp() {
        finalized_forged_from_strangers(4).pin(Backend::Udp)
    }

    fn finalized_forged_from_strangers_is_dropped_and_from_f_senders_handed_over_on_udp() {
        finalized_from_strangers_and_f_senders(4).pin(Backend::Udp)
    }
}
