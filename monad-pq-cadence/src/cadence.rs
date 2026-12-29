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

//! The Cadence component: Quantum Chorus slots on the fixed slot schedule,
//! behind monad_pq_api::Component.

use std::{
    collections::{BTreeMap, VecDeque},
    mem,
    num::NonZeroU64,
};

use monad_mcp_common::stub::NodeCredential;
use monad_pq_api::{
    Component, EpochHandle, PersistCommand, Slot, Timestamp, TimestampDelta,
    cadence::{CadenceInput, CadenceOutput},
};
use tracing::warn;

use super::{
    book::BookLimits,
    gate::Schedule,
    message::CadenceWireMsg,
    persist::{ConductorPersist, PersistKey, PersistValue, SlotPersist},
    runtime::{Recovered, Runtime, RuntimeConfig, RuntimeOutput},
    slot::chorus::ChorusConfig,
};

// deviation(F-cadence-config): no lane count; each slot's ProposerSet in
// the EpochHandle fixes it, as in mcp ChorusContext
#[derive(Clone)]
pub struct CadenceConfig {
    pub credential: NodeCredential,
    // capital Delta of the paper
    pub delta: TimestampDelta,
    // D_s = D_0 + s·τ; a slot opens `lead` before its deadline
    pub schedule: Schedule,
    // B: slot s opens only once the validator halted in every slot ≤ s − B
    pub concurrency: NonZeroU64,
    // the bound on the difference of two correct clocks
    pub clock_skew: TimestampDelta,
    // W: the decline book decides nothing at or beyond cap + W
    pub book_window: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum InvalidCadenceConfig {
    // B·τ < lead + Δ: a slot could not halt before the gate needs its seat,
    // so the validator would decline slots in the fault-free case
    ConcurrencyBelowLead,
    // W < 2B
    BookWindowBelowConcurrency,
}

impl std::fmt::Display for InvalidCadenceConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ConcurrencyBelowLead => {
                write!(f, "concurrency · slot interval is below lead + delta")
            }
            Self::BookWindowBelowConcurrency => {
                write!(f, "the book window is below twice the concurrency")
            }
        }
    }
}

impl std::error::Error for InvalidCadenceConfig {}

// TIMEOUT of monad-pq-coda in Δ: a validator that entered a view and heard
// its leader casts its first vote this long after its entry at the latest.
const CODA_VIEW_TIMEOUT_DELTAS: u64 = 4;
// From the first entry into a view to the first entry into a higher one, in
// Δ: 2 until every correct validator entered, the timeout, and one each for
// VOTE-1, CANDIDATE and SAFE.
const CODA_FAILED_VIEW_DELTAS: u64 = CODA_VIEW_TIMEOUT_DELTAS + 5;
// From the first entry into a view with a correct leader to the decision,
// in Δ: 2 until the leader entered, and one each for PROPOSAL, VOTE-1 and
// VOTE-2.
const CODA_DECIDING_VIEW_DELTAS: u64 = 5;
// Λ − ℓ_fb in Δ: 2 until a first correct validator takes part, 3 until all
// do, 3 until a validator that has not finalized gives Coda its input (1
// for the votes, 1 for the path votes and the data deadline, 1 for the
// clean sets), 1 until its first Coda message makes those that finalized
// give theirs, and 2 from Coda's decision to the last halt. The derivation
// needs all of it.
const HALT_BEFORE_CODA_DELTAS: u64 = 11;

impl CadenceConfig {
    /// The lead that lets a proposal sealed `seal_lead` before the deadline
    /// find the slot open at every correct validator: `max(Δ, L + skew)`.
    pub fn default_lead(
        delta: TimestampDelta,
        seal_lead: TimestampDelta,
        clock_skew: TimestampDelta,
    ) -> TimestampDelta {
        delta.max(seal_lead + clock_skew)
    }

    /// `Λ` in Δ, the bound on the time from `max(GST, D)` to the halt of a
    /// slot at every correct validator: `11 + ℓ_fb`, with Coda's latency
    /// `ℓ_fb = (T + 5)k + 5`, `T = 4` its view timeout in Δ and `k` the
    /// views until a correct leader
    /// ([`Self::views_to_a_correct_leader`]). That is `16 + 9k`.
    ///
    /// `Λ = 2Δ + d + ℓ_Q`. If no correct validator takes part before
    /// `max(GST, D) + 2Δ`, the slot ends empty within `3Δ`. Otherwise all
    /// of them take part within `d = 3Δ` of the first one, and from the
    /// time `P` at which all take part they halt within
    /// `ℓ_Q = 4Δ + ℓ_fb + 2Δ`.
    ///
    /// Before Coda. By `P + Δ` every correct validator holds every correct
    /// vote. By `P + 2Δ` it has sent its path vote: a lane whose root DA has
    /// not resolved gets the fallback entry ⊥ at the data deadline
    /// `D + 2Δ`, which is at most `P + 2Δ`. By `P + 3Δ` it holds every
    /// correct path vote and has a clean set on every lane, if DA resolved
    /// the root of every correct fast entry by then (one pull and its
    /// answer from `P + Δ`: the base's premise). A validator that has not
    /// finalized then gives Coda its input. One that has finalized gives it
    /// when a Coda message of another validator arrives (the slot instance's
    /// P-fallback-on-demand). If every correct validator has finalized by
    /// `P + 3Δ` and none gave its input, all hold a quorum of `Finalized`
    /// and halt by `P + 4Δ`. Otherwise the first Coda message of one that
    /// gave its input reaches the others by `P + 4Δ`, and all have given
    /// theirs by then: `T0 ≤ P + 4Δ`.
    ///
    /// Coda, one instance per lane, from the time `T0` at which every
    /// correct validator takes part and has given its input. Let `W` be the
    /// highest view a correct validator entered by `T0`. A validator enters
    /// a view on 2f+1 SAFE and sends SAFE on f+1, so 2Δ after the first
    /// entry, or after `T0`, every correct validator entered the view. Each
    /// casts VOTE-1 within the timeout of its entry; Δ later each holds
    /// these votes and sends CANDIDATE for a value they all name, Δ later
    /// SAFE, Δ later it enters the next view: `(T + 5)Δ` for a view, also
    /// for `W`, whatever state it is in. Without an entered view the dummy
    /// view takes 3Δ of them. A view above `W` whose leader is correct
    /// decides within 5Δ of its first entry: the leader proposes within
    /// 2Δ, every correct validator hears it within the quick timeout and
    /// votes for its value. The leader rotates over the validators, so one
    /// of the views `W + 1 ..= W + k` has a correct leader, and it is
    /// entered by `T0 + (T + 5)kΔ`.
    ///
    /// After Coda. A correct validator that decided sends `Finalized`; a
    /// quorum of them halts a slot. If none halted before all decided, all
    /// halt Δ later; otherwise all halt within 2Δ of the first halt.
    ///
    /// The bound assumes that a message is delivered within Δ after GST,
    /// also to a validator that opens the slot late. Here what a declined
    /// slot dropped comes again with the sender's next repeat, so the
    /// repeater's longest gap adds to the bound, which has no slack for it.
    pub fn halt_bound_deltas(views_to_a_correct_leader: u64) -> u64 {
        CODA_FAILED_VIEW_DELTAS
            .saturating_mul(views_to_a_correct_leader)
            .saturating_add(CODA_DECIDING_VIEW_DELTAS)
            .saturating_add(HALT_BEFORE_CODA_DELTAS)
    }

    /// The gate width that never blocks a slot after GST: `⌈(lead + Λ)/τ⌉`,
    /// `Λ` as in [`Self::halt_bound_deltas`] for the stakes.
    ///
    /// The formal model opens a slot at `D − Δ`; a lead above Δ lies outside
    /// its configuration, so the slot holds its seat for `lead + Λ` and the
    /// lead is added to Λ for that reason.
    pub fn default_concurrency(
        schedule: &Schedule,
        delta: TimestampDelta,
        stakes: &[u64],
    ) -> NonZeroU64 {
        let lambda = Self::halt_bound_deltas(Self::views_to_a_correct_leader(stakes));
        let span = u128::from(schedule.lead.as_nanos())
            + u128::from(delta.as_nanos()) * u128::from(lambda);
        let tau = u128::from(schedule.slot_interval.as_nanos()).max(1);
        let width = u64::try_from(span.div_ceil(tau)).unwrap_or(u64::MAX);
        NonZeroU64::new(width).unwrap_or(NonZeroU64::MIN)
    }

    /// `k`: the views of Coda until one has a correct leader, after GST.
    /// The leader of view `v ≥ 1` is the validator `(v − 1) mod n`, in every
    /// lane of every slot; the dummy view 0 has none. So as many
    /// consecutive views as there can be faulty validators may have a
    /// faulty leader. The faulty validators hold so little stake that the
    /// others are a quorum (more than ⌊2T/3⌋ of the total `T`): at most
    /// ⌊(T − 1)/3⌋. The most validators that can hold that little are the
    /// lightest ones, so `k` is one more than the length of the longest
    /// prefix of the stakes in ascending order whose sum is at most
    /// ⌊(T − 1)/3⌋. With equal stakes this is `f + 1`, `f = ⌊(n − 1)/3⌋`;
    /// with unequal stakes it can be larger: one validator with 70 % of the
    /// stake and nine sharing the rest give `k = 10`.
    pub fn views_to_a_correct_leader(stakes: &[u64]) -> u64 {
        let total: u128 = stakes.iter().map(|stake| u128::from(*stake)).sum();
        let budget = total.saturating_sub(1) / 3;
        let mut ascending = stakes.to_vec();
        ascending.sort_unstable();
        let mut sum: u128 = 0;
        let mut faulty: u64 = 0;
        for stake in ascending {
            sum += u128::from(stake);
            if sum > budget {
                break;
            }
            faulty += 1;
        }
        faulty + 1
    }

    /// `max(2B, 1024)`.
    pub fn default_book_window(concurrency: NonZeroU64) -> u64 {
        concurrency.get().saturating_mul(2).max(1024)
    }

    pub fn validate(&self) -> Result<(), InvalidCadenceConfig> {
        let b = u128::from(self.concurrency.get());
        let width = b * u128::from(self.schedule.slot_interval.as_nanos());
        let needed = u128::from(self.schedule.lead.as_nanos()) + u128::from(self.delta.as_nanos());
        if width < needed {
            return Err(InvalidCadenceConfig::ConcurrencyBelowLead);
        }
        if u128::from(self.book_window) < b * 2 {
            return Err(InvalidCadenceConfig::BookWindowBelowConcurrency);
        }
        Ok(())
    }

    fn runtime(&self) -> RuntimeConfig {
        RuntimeConfig {
            chorus: ChorusConfig {
                delta: self.delta,
                credential: self.credential.clone(),
            },
            schedule: self.schedule,
            concurrency: self.concurrency,
            clock_skew: self.clock_skew,
            limits: BookLimits {
                window: self.book_window,
                ..BookLimits::default()
            },
        }
    }
}

type Output = CadenceOutput<CadenceWireMsg>;
type Command = PersistCommand<PersistKey, PersistValue>;

pub struct Cadence {
    config: CadenceConfig,
    epoch_handle: EpochHandle,
    // None until recovered() or the first input
    runtime: Option<Runtime>,

    recovered_records: BTreeMap<Slot, SlotPersist>,
    recovered_conductor: ConductorPersist,

    // deviation(F-persist-gate): the outputs of a call are held back until
    // its persist commands are drained by poll_persists
    persists: Vec<Command>,
    staged: VecDeque<Output>,
    released: VecDeque<Output>,
}

impl Cadence {
    pub fn new(config: CadenceConfig, epoch_handle: EpochHandle) -> Self {
        Self {
            config,
            epoch_handle,
            runtime: None,
            recovered_records: BTreeMap::new(),
            recovered_conductor: ConductorPersist::default(),
            persists: Vec::new(),
            staged: VecDeque::new(),
            released: VecDeque::new(),
        }
    }

    // deviation(F-start): the gate takes its first step at recovered(), or
    // at the first input if the driver never calls it
    fn runtime(&mut self, now: Timestamp) -> &mut Runtime {
        if self.runtime.is_none() {
            let recovered = Recovered {
                conductor: mem::take(&mut self.recovered_conductor),
                records: mem::take(&mut self.recovered_records),
            };
            let runtime = Runtime::new(
                self.config.runtime(),
                self.epoch_handle.clone(),
                recovered,
                now,
            );
            self.runtime = Some(runtime);
        }
        self.runtime.as_mut().expect("started")
    }

    fn collect(&mut self) {
        let Some(runtime) = self.runtime.as_mut() else {
            return;
        };
        while let Some(output) = runtime.poll() {
            let output = match output {
                RuntimeOutput::Message(outbound) => Output::Message(outbound),
                RuntimeOutput::Lifecycle(event) => Output::Lifecycle(event),
                RuntimeOutput::Local(slot, command) => Output::DACommand(slot, command),
                RuntimeOutput::SpeculativeCommit(slot, metablock) => {
                    Output::SpeculativeCommit(slot, metablock)
                }
                RuntimeOutput::Commit(slot, metablock, path) => {
                    Output::Commit(slot, metablock, path)
                }
                RuntimeOutput::PersistSlot(slot, record) => {
                    let command =
                        Command::Persist(PersistKey::Slot(slot), PersistValue::Slot(record));
                    self.persists.push(command);
                    continue;
                }
                RuntimeOutput::PersistConductor(conductor) => {
                    let value = PersistValue::Conductor(conductor);
                    self.persists
                        .push(Command::Persist(PersistKey::Conductor, value));
                    continue;
                }
                RuntimeOutput::ForgetBelow(cap) => {
                    let below = PersistKey::Slot(cap);
                    self.persists.push(Command::Forget { below });
                    continue;
                }
            };
            self.staged.push_back(output);
        }
        if self.persists.is_empty() {
            self.released.append(&mut self.staged);
        }
    }
}

/// What a test sees of the state of a running Cadence: the gate, the
/// instances and the memory the runtime holds.
#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) struct Probe {
    pub next_open: u64,
    // the first slot the epoch handle does not know, as far as looked
    pub limit: u64,
    pub cap: u64,
    pub agreed_cap: u64,
    // every slot this incarnation declined
    pub declined: super::interval::IntervalSet,
    pub opened_unhalted: u64,
    pub coda_instances: usize,
    pub participating: Vec<u64>,
    pub instances: usize,
    pub early: usize,
    pub book_footprint: usize,
    pub timers: usize,
    pub rejected: usize,
}

#[cfg(test)]
impl Cadence {
    pub(crate) fn probe(&self) -> Option<Probe> {
        let runtime = self.runtime.as_ref()?;
        let gate = runtime.gate();
        Some(Probe {
            next_open: gate.next_open(),
            limit: runtime.limit(),
            cap: gate.cap(),
            agreed_cap: runtime.agreed_cap(),
            declined: runtime.declined_log().clone(),
            opened_unhalted: gate.opened_unhalted(),
            coda_instances: runtime.coda_instances(),
            participating: runtime.participating_slots(),
            instances: runtime.instance_slots().len(),
            early: runtime.early_kept(),
            book_footprint: runtime.book().footprint(),
            timers: runtime.timers_len(),
            rejected: runtime.rejected_len(),
        })
    }
}

impl Component for Cadence {
    type Input = CadenceInput<CadenceWireMsg>;
    type Output = Output;
    type PersistK = PersistKey;
    type PersistV = PersistValue;

    fn handle(&mut self, now: Timestamp, input: Self::Input) {
        match input {
            CadenceInput::Epoch(epoch_handle) => {
                // not a start: the handle may precede recovery
                self.epoch_handle = epoch_handle.clone();
                if let Some(runtime) = self.runtime.as_mut() {
                    runtime.set_epoch(now, epoch_handle);
                }
            }
            CadenceInput::Message(inbound) => {
                self.runtime(now)
                    .receive(now, inbound.sender, inbound.message);
            }
            CadenceInput::DAEvent(slot, event) => self.runtime(now).handle_input(now, slot, event),
            CadenceInput::ChainCert(cert) => {
                // deviation(F-cert-local): the signer set is not re-counted here
                self.runtime(now).handle_chain_cert(now, cert.vote.cap);
            }
            CadenceInput::StateCert(cert) => {
                // the vote's slot is the last executed one: the cap is the next
                let cap = cert.vote.slot.checked_next().unwrap_or(Slot::MAX_CAP);
                self.runtime(now).handle_state_cert(cap)
            }
        }
        self.collect();
    }

    fn poll(&mut self) -> Option<Output> {
        self.released.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        self.runtime.as_ref()?.next_due()
    }

    fn handle_due(&mut self, now: Timestamp) {
        self.runtime(now).handle_due(now);
        self.collect();
    }

    fn poll_persists(&mut self) -> Vec<Command> {
        self.released.append(&mut self.staged);
        mem::take(&mut self.persists)
    }

    fn recover(&mut self, key: PersistKey, value: PersistValue) {
        assert!(self.runtime.is_none(), "recover after start");
        match (key, value) {
            (PersistKey::Slot(slot), PersistValue::Slot(record)) => {
                self.recovered_records.insert(slot, record);
            }
            (PersistKey::Conductor, PersistValue::Conductor(conductor)) => {
                self.recovered_conductor = conductor;
            }
            (key, _) => warn!(?key, "persisted value does not match its key"),
        }
    }

    fn recovered(&mut self, now: Timestamp) {
        self.runtime(now);
        self.collect();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schedule() -> Schedule {
        let tau = TimestampDelta::from_millis(100);
        Schedule::new(Timestamp::from_millis(200), tau, tau)
    }

    // the count-based bound: k = f + 1
    fn by_count(n: u64) -> NonZeroU64 {
        let k = (n - 1) / 3 + 1;
        let delta = 50u64;
        let span = 100 + delta * (11 + 9 * k + 5);
        NonZeroU64::new(span.div_ceil(100)).unwrap()
    }

    // The constants against the ones of monad-pq-coda, T = 4, and against
    // the terms of the derivation: 2Δ until a first correct validator takes
    // part, 3Δ until all do, 3Δ until the clean sets, 1Δ until those that
    // finalized are asked, (T + 5)k + 5 for Coda, 2Δ until the last halt.
    #[test]
    fn the_halt_bound_is_sixteen_and_nine_per_view() {
        for k in [1u64, 2, 11, 64] {
            assert_eq!(CadenceConfig::halt_bound_deltas(k), 16 + 9 * k);
            let coda = (CODA_VIEW_TIMEOUT_DELTAS + 5) * k + 5;
            assert_eq!(
                CadenceConfig::halt_bound_deltas(k),
                2 + 3 + 3 + 1 + coda + 2
            );
        }
        assert_eq!(CadenceConfig::halt_bound_deltas(u64::MAX), u64::MAX);
    }

    #[test]
    fn equal_stakes_give_f_plus_one_views() {
        let delta = TimestampDelta::from_millis(50);
        for n in [1u64, 2, 3, 4, 6, 7, 9, 10, 190] {
            let stakes = vec![7; n as usize];
            let k = CadenceConfig::views_to_a_correct_leader(&stakes);
            assert_eq!(k, (n - 1) / 3 + 1, "n = {n}");
            let b = CadenceConfig::default_concurrency(&schedule(), delta, &stakes);
            assert_eq!(b, by_count(n), "n = {n}");
        }
    }

    // One validator with 70 % of the stake, nine with 30 % together: all
    // nine may be faulty, and lead nine views in a row.
    #[test]
    fn a_heavy_validator_leaves_more_faulty_leaders_than_the_count() {
        let mut stakes = vec![210];
        stakes.extend([10; 9]);
        assert_eq!(CadenceConfig::views_to_a_correct_leader(&stakes), 10);
        let delta = TimestampDelta::from_millis(50);
        let b = CadenceConfig::default_concurrency(&schedule(), delta, &stakes);
        // (100 ms + 50 ms · (11 + 9 · 10 + 5)) / 100 ms
        assert_eq!(b.get(), 54);
        assert!(b > by_count(10));
        // the lightest first: 1 + 1 + 1 + 30 = 33 is at most ⌊122/3⌋ = 40,
        // one more 30 is not
        let stakes = [30, 1, 30, 1, 30, 1, 30];
        assert_eq!(CadenceConfig::views_to_a_correct_leader(&stakes), 5);
    }
}
