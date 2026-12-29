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

//! Chain Sync, the finalization log. It joins each slot's metablock (from
//! Cadence, or pulled from peers) with the included proposals (from DA, or
//! pulled from peers) and emits one `BlockEntry` per slot in slot order.
//!
//! The log is dense: the conductor opens every slot number from Slot(0) and
//! every opened slot commits (an all-Excluded metablock if nothing was
//! included), so slot s is emitted only after every slot below it, from
//! Slot(0) or from State Sync's latest `Anchor` + 1 (F-cs-jump).
//!
//! Two frontiers: the metablock tip (every slot below has a known metablock,
//! chained into R) drives chain votes, certificates, lag detection and
//! metablock serving; the emit tip (every slot below is emitted) also waits
//! for proposals. deviation(F-cs-vote-point): votes follow the metablock tip,
//! not the emitted BlockEntry.
//!
//! # Chain votes are cumulative (F-cs-cumulative)
//!
//! A chain vote `(cap, R_{cap-1})` says that its sender finalized every slot
//! below `cap` with the metablocks the hash fixes. R chains the metablock
//! hashes, so the vote fixes the chain below every lower cap too: it is its
//! sender's vote for each of them. Finalizing and chaining slot s implies
//! the same for every slot below s. The rules that follow from it:
//!
//! - **One vote per poll.** The tip vote is cast when the outputs are
//!   polled, for the tip reached by every input handled until then. A run of
//!   slots that chains in one step of the node (the empty slots of a stall,
//!   committed at once when it heals) costs one vote, not one per slot. In
//!   steady state the tip moves one slot per step: one vote per slot.
//! - **A vote on our chain counts for every cap up to its own.** Per
//!   validator the node keeps the highest cap at which a vote of it equals
//!   the hash of our own chain (`Support`). A `ChainCert` forms at the
//!   highest cap of our chain that validators with a quorum of the stake
//!   are counted at or beyond, with our hash at that cap. A vote above our
//!   tip cannot be compared; it counts once our chain reaches its cap.
//! - **A quorum for one cap and hash still certifies it**, also above our
//!   tip, as before: a lagging node jumps on it.
//! - **Pulled chains are checked the same way.** The pull aims at the
//!   highest cap within reach that f+1 vote at or beyond. Pulled metablocks
//!   are accepted below the highest cap that f+1 validators vote at or
//!   beyond, each with a vote that the chain through the pulled metablocks
//!   hashes to at the vote's own cap. A responder's span runs to its own
//!   vote (at most `span_tail` past the target), since that is the chain
//!   its vote is compared with.
//! - **Only the highest own vote repeats**, and it replaces the earlier
//!   ones in the repeater (`ChainSyncMessage::repeat_key`): what they said
//!   lies inside it. The `vote_refresh` timer resends it when no new vote
//!   follows.
//! - **A repeated vote is answered.** A validator whose tip is below ours
//!   cannot compare our latest vote. If it repeats its vote (its repeater or
//!   its refresh: it has no cert for it), and we are past its cap on the
//!   same chain, it gets our vote at its cap, alone, at most once per
//!   `vote_refresh`. It counts that as any vote for that cap.
//!
//! Safety. A cert at cap c has, by either rule, validators with a quorum of
//! the stake whose votes fix the chain below c to the certified hash: for
//! the cumulative rule each counted vote `(c', h')`, c' >= c, was compared
//! with our own R at c', and equal R at c' means an equal chain below c',
//! hence below c (collision resistance of the hash, as for a single cap).
//! So the cert is a quorum of matching `Finalized` for every slot below c,
//! which is what it was before; no vote counts that the node did not
//! compare, and a vote for another chain or for a cap we do not hold counts
//! for nothing. Acceptance of pulled metablocks needs f+1 by stake of such
//! votes, one of them a correct validator's, whose finalized chain below
//! its cap the accepted prefix therefore equals (P-cs-f1 unchanged). An
//! answer is a vote of ours for a cap and hash of our own chain, never a
//! second vote at a cap where an echo of ours named another hash. Votes
//! are unsigned, as before (F-cs-echo-forged).
//!
//! Liveness. Validators whose tips differ each vote their own tip. The
//! validators at or beyond the highest cap c that a quorum reached certify
//! c when they hold the votes; a validator below c certifies its own tip
//! from the answers, and c once its chain reaches it. A lagging node sees
//! f+1 latest votes at or beyond some cap, pulls from one of the voters up
//! to that voter's own vote and accepts up to the highest cap that f+1 of
//! the votes it holds reach on the pulled chain. Every correct validator's
//! latest vote stays on the wire (repeater until its cert, then refresh).

pub mod hash;
mod record;
#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    ops::Range,
};

use alloy_rlp::RlpEncodable;
use bytes::Bytes;
use monad_mcp_common::spec::ProposalHeader as _;
use monad_pq_api::{
    Component, Entry, EpochHandle, Inbound, Lane, Lanes, Metablock, NodeId, Outbound,
    PersistCommand, ProposalId, ProposalScope, Qos, Recipients, RepeatUntil, SignedProposalHeader,
    Slot, SlotLifecycle, Timestamp, TimestampDelta, ValidatorIndex, ValidatorSet,
    chain_sync::{
        BlockEntry, ChainCert, ChainHash, ChainSyncInput, ChainSyncMessage, ChainSyncOutput,
        ChainVote,
    },
};
use monad_pq_da::{ProposalCheck, check_proposal, header_authentic};

use self::hash::chain_hash;
use super::quorum::{Electorate, Support, VoteTally, same_validators};

#[derive(Clone, Debug)]
pub struct ChainSyncConfig {
    // pull only when f+1 validators vote a cap this many slots past the
    // metablock tip, so Cadence's own commits are not raced
    pub lag_threshold: u64,
    // slots per MetablockReq; a MetablockResp of more than 7 slots of 5
    // lanes exceeds one 1472 B frame (F-compat)
    pub metablock_batch: u64,
    // pulled but unvalidated slots kept above the metablock tip. The pull
    // reach is also bounded by `retention`, what peers still serve
    pub max_catch_up: u64,
    pub pull_retry: TimestampDelta,
    // a pull responder without progress for this long is replaced; until
    // then requests are resent to it and its late answers still count
    pub responder_timeout: TimestampDelta,
    // after a metablock is accepted, how long DA has to resolve its
    // proposals before they are requested from peers (and the retry period)
    pub proposal_timeout: TimestampDelta,
    // slots above the emit tip whose missing proposals are requested
    pub proposal_window: u64,
    // the latest own vote is resent once this long after the last send,
    // the paper's cumulative FinalizedUpTo (§6). deviation(F-cs-repeat)
    // Also the least time between two answers to one validator's repeated
    // votes (F-cs-cumulative)
    pub vote_refresh: TimestampDelta,
    // emitted slots kept (and persisted) below the emit tip, for serving;
    // also the most metablocks held above the emit tip. Memory: lanes ×
    // proposal size × retention, twice in the binary (budget: F-cs-jump)
    pub retention: u64,
    // votes kept below the latest certificate's cap
    pub vote_window: u64,
    pub max_votes_per_validator: usize,
    // A pull responder's span runs past the pull target to the responder's
    // own vote, by at most this many slots. At least the slots a correct
    // validator's tip can be past its agreed cap (Cadence's book window),
    // which is as far as a correct vote lies past the cap that f+1 vote at
    // or beyond; a vote further out is not followed. deviation(F-cs-cumulative)
    pub span_tail: u64,
}

impl Default for ChainSyncConfig {
    fn default() -> Self {
        Self {
            lag_threshold: 4,
            metablock_batch: 6,
            // with `retention`, any lag under State Sync's live_to_statesync
            // (3000 slots, 5 min at 100 ms) is pulled block by block
            max_catch_up: 3_000,
            pull_retry: TimestampDelta::from_millis(200),
            responder_timeout: TimestampDelta::from_millis(1_000),
            proposal_timeout: TimestampDelta::from_millis(500),
            proposal_window: 64,
            vote_refresh: TimestampDelta::from_millis(1_000),
            // a margin over live_to_statesync: peers still serve the slots a
            // node just under that lag needs next
            retention: 4_000,
            vote_window: 64,
            max_votes_per_validator: 128,
            span_tail: 1_024,
        }
    }
}

// What Chain Sync persists per slot. A slot is written when its metablock
// is accepted, again when it is chained, and again when it is emitted.
// Decoding checks the proposals against the metablock (record.rs).
#[derive(Clone, PartialEq, Eq, Debug, RlpEncodable)]
#[rlp(trailing)]
pub struct LogRecord {
    pub metablock: Metablock,
    // committed from pulled metablocks under f+1 chain votes, not by Cadence
    pub via_sync: bool,
    // R_s, once every slot below is known
    pub chain_hash: Option<ChainHash>,
    // once emitted
    pub proposals: Option<Lanes<Emitted>>,
}

// A lane of an emitted slot: an included lane has its proposer's header,
// served with the bytes, and the bytes, None for an invalid proposal.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Emitted {
    Excluded,
    Included {
        header: SignedProposalHeader,
        bytes: Option<Bytes>,
    },
}

impl Emitted {
    // as in `BlockEntry::proposals`
    pub fn bytes(&self) -> Option<Bytes> {
        match self {
            Self::Excluded => None,
            Self::Included { bytes, .. } => bytes.clone(),
        }
    }
}

// the answers to the pull of one lane's pid, each bounded by the validators
#[derive(Default)]
struct Answers {
    // answered None (invalid) under the proposer's header
    invalid: ValidatorSet,
    // answered what failed a check: their later answers are ignored
    failed: ValidatorSet,
    // hollow only: the bytes answered, with who answered them (once each)
    unverified: Vec<(Bytes, ValidatorSet)>,
}

// a pid's resolution, by DA or a peer
struct Resolution {
    pid: ProposalId,
    header: SignedProposalHeader,
    message: Option<Bytes>,
}

struct Accepted {
    metablock: Metablock,
    via_sync: bool,
}

// requests in flight to the responder at once; twice as many recent ones
// stay open, so late answers still count
const MAX_OUTSTANDING: usize = 4;

// One responder serves one validation span (the tip to the pull target at
// its selection or, if higher, to its own vote), so a mismatch blames
// exactly it. Its tenure ends when the span is validated, on a mismatch,
// after `responder_timeout` without progress, past a deadline proportional
// to the span, or once it falls further behind the target than at its
// selection.
struct Pull {
    // the highest cap within reach that f+1 validators vote at or beyond
    target: Slot,
    // rotates the choice of a new responder
    attempt: usize,
    next_due: Timestamp,
    responder: Option<NodeId>,
    // the last progress from the responder, or its selection
    since: Timestamp,
    // the responder's span ends below this cap: the target or, if higher,
    // the responder's own highest vote within reach at its selection
    span_end: Slot,
    // responder_timeout per batch of its span, from its selection
    deadline: Timestamp,
    selected_at: Timestamp,
    // slots from the buffer frontier to the target at its selection
    gap: u64,
    // the next request round follows an answer (send only new ranges),
    // not a retry (resend every open one)
    progressed: bool,
    // recent requests to the responder, answered in any order
    outstanding: VecDeque<Range<Slot>>,
    // responders caught serving metablocks that miss the votes
    caught: BTreeSet<NodeId>,
}

pub struct ChainSync {
    config: ChainSyncConfig,
    me: NodeId,
    epoch: Option<EpochHandle>,

    // final metablocks: retained chained slots and unchained Cadence commits
    accepted: BTreeMap<Slot, Accepted>,
    // R_s for retained s below the metablock tip
    hashes: BTreeMap<Slot, ChainHash>,
    meta_tip: Slot,
    tip_hash: ChainHash,
    // pulled from peers (with the responder), not yet matched against f+1
    // chain votes
    pulled: BTreeMap<Slot, (Metablock, NodeId)>,
    // false after recovering a log whose first record is not chained: R is
    // unknown, so nothing is chained or voted until an Anchor. deviation(F-cs-anchor-lost)
    anchored: bool,
    pull: Option<Pull>,

    // DA's (and peers') resolutions; a scope may resolve several pids
    resolved: BTreeMap<(Slot, Lane), Vec<Resolution>>,
    // per included lane we are pulling, the answers for its pid, counted
    // under the current epoch handle
    answers: BTreeMap<(Slot, Lane), Answers>,
    proposal_due: BTreeMap<Slot, Timestamp>,
    next_emit: Slot,
    emitted: BTreeMap<Slot, Lanes<Emitted>>,

    votes: VoteTally<ChainHash>,
    // per validator, the highest cap at which a vote of it is on our chain
    support: Support,
    own_votes: BTreeMap<Slot, ChainHash>,
    latest_vote: Option<ChainVote>,
    last_vote_at: Option<Timestamp>,
    // the tip may have moved since the last poll: vote for it at the next
    tip_vote_due: bool,
    // per validator, when a repeated vote of it was last answered
    answered: BTreeMap<ValidatorIndex, Timestamp>,
    // the time of the last call
    clock: Timestamp,
    // the cap of the latest certificate; FIRST: none yet
    latest_cert: Slot,

    dirty: BTreeSet<Slot>,
    forgotten_below: Slot,
    outbox: VecDeque<ChainSyncOutput>,
    persists: Vec<PersistCommand<Slot, LogRecord>>,
}

impl ChainSync {
    pub fn new(config: ChainSyncConfig, me: NodeId) -> Self {
        let votes = VoteTally::new(config.max_votes_per_validator);
        Self {
            config,
            me,
            epoch: None,
            accepted: BTreeMap::new(),
            hashes: BTreeMap::new(),
            meta_tip: Slot::FIRST,
            tip_hash: ChainHash::default(),
            pulled: BTreeMap::new(),
            anchored: true,
            pull: None,
            resolved: BTreeMap::new(),
            answers: BTreeMap::new(),
            proposal_due: BTreeMap::new(),
            next_emit: Slot::FIRST,
            emitted: BTreeMap::new(),
            votes,
            support: Support::default(),
            own_votes: BTreeMap::new(),
            latest_vote: None,
            last_vote_at: None,
            tip_vote_due: false,
            answered: BTreeMap::new(),
            clock: Timestamp::MIN,
            latest_cert: Slot::FIRST,
            dirty: BTreeSet::new(),
            forgotten_below: Slot::FIRST,
            outbox: VecDeque::new(),
            persists: Vec::new(),
        }
    }

    // every slot below has a chained metablock
    pub fn metablock_tip(&self) -> Slot {
        self.meta_tip
    }

    // every slot below is emitted
    pub fn emit_tip(&self) -> Slot {
        self.next_emit
    }

    // deviation(F-cs-path): ChainSyncOutput cannot say how a slot was
    // committed; the node can ask here for a retained slot
    pub fn committed_via_chain_sync(&self, slot: Slot) -> Option<bool> {
        self.accepted.get(&slot).map(|accepted| accepted.via_sync)
    }

    // deviation(F-cs-reach): the cap f+1 validators vote at or beyond that
    // this node cannot pull up to, since it lies past `reach()`. State Sync
    // takes over past its `live_to_statesync` and brings the node back with
    // an Anchor (F-cs-jump)
    pub fn out_of_reach(&self) -> Option<Slot> {
        let cap = self.claimed(Slot::MAX_CAP)?;
        (cap > self.reach()).then_some(cap)
    }

    // The highest cap up to `limit` that validators with more than 1/3 of
    // the stake vote at or beyond, each with its highest vote up to `limit`:
    // a correct validator finalized the chain below it. The votes may name
    // different caps, so no hash goes with it. deviation(F-cs-cumulative)
    fn claimed(&self, limit: Slot) -> Option<Slot> {
        let electorate = self.electorate(self.meta_tip)?;
        let mut voters = ValidatorSet::default();
        for (voter, cap) in self.votes.claims(limit) {
            voters.insert(voter);
            if electorate.is_small(&voters) {
                return Some(cap);
            }
        }
        None
    }

    // R_{cap-1} of our chain, if retained
    fn hash_at(&self, cap: Slot) -> Option<ChainHash> {
        if !self.anchored || cap > self.meta_tip {
            return None;
        }
        if cap == self.meta_tip {
            return Some(self.tip_hash);
        }
        self.hashes.get(&Self::vote_slot(cap)?).copied()
    }

    // The highest slot (exclusive) this node pulls metablocks for: within
    // `max_catch_up` of the metablock tip and `retention` of the emit tip,
    // so a stuck emit tip bounds the pulled buffer and a pull never aims
    // past what peers still serve. Cadence commits are kept regardless.
    fn reach(&self) -> Slot {
        let by_tip = self
            .meta_tip
            .checked_add(self.config.max_catch_up)
            .unwrap_or(Slot::MAX);
        let by_emit = self
            .next_emit
            .checked_add(self.config.retention.max(1))
            .unwrap_or(Slot::MAX);
        by_tip.min(by_emit)
    }

    fn electorate(&self, slot: Slot) -> Option<Electorate> {
        Electorate::at(self.epoch.as_ref()?, slot, &self.me)
    }

    // the slot whose validators count votes for cap
    fn vote_slot(cap: Slot) -> Option<Slot> {
        cap.checked_sub(1)
    }

    fn next(slot: Slot) -> Slot {
        slot.checked_next().expect("slot overflow")
    }

    fn handle_lifecycle(&mut self, event: SlotLifecycle) {
        // Opened, Completed and ExecAgreed carry nothing the log needs: a
        // slot's data are overdue relative to its acceptance, deviation(F-cs-lifecycle)
        if let SlotLifecycle::CapAgreed { cap } = event {
            self.prune_votes(cap);
        }
    }

    // whether R_slot is on our retained chain: None if neither R_slot nor
    // R_{slot+1} is retained
    fn on_our_chain(&self, slot: Slot, certified: ChainHash) -> Option<bool> {
        if let Some(own) = self.hashes.get(&slot) {
            return Some(*own == certified);
        }
        let start = Self::next(slot);
        let next = self.hashes.get(&start)?;
        let accepted = self.accepted.get(&start)?;
        Some(chain_hash(certified, &accepted.metablock) == *next)
    }

    // deviation(F-cs-jump): emit from slot + 1. On our chain: re-emit the
    // retained entries from there, or skip a stuck emission; else restart
    fn anchor(&mut self, slot: Slot, chain_hash: ChainHash, certified: bool) {
        let start = Self::next(slot);
        let mut off_chain = false;
        if self.anchored {
            match self.on_our_chain(slot, chain_hash) {
                // the Ledger may have dropped them (an empty Ledger store)
                Some(true) if start < self.next_emit => return self.reemit_from(start),
                Some(true) if start == self.next_emit => return,
                // a known hash at slot or slot + 1: start <= meta_tip
                Some(true) => return self.skip_emission_to(start),
                Some(false) => {
                    let source = match certified {
                        true => "a quorum-certified state",
                        false => "our Ledger's recovered state",
                    };
                    tracing::error!(
                        ?slot,
                        ?chain_hash,
                        "chain sync: our chain disagrees with {source}; resetting"
                    );
                    off_chain = true;
                }
                None if start == self.next_emit => return,
                None => {}
            }
        }
        tracing::warn!(
            emit_tip = self.next_emit.0,
            metablock_tip = self.meta_tip.0,
            anchored = self.anchored,
            anchor = slot.0,
            "chain sync: anchored by a state sync; slots up to the anchor are skipped"
        );
        self.meta_tip = start;
        self.next_emit = start;
        self.tip_hash = chain_hash;
        self.anchored = true;
        if off_chain {
            // nothing of ours at or above it stands: pulled anew; our votes
            // from start are withdrawn, also from the tally, and cast anew
            self.accepted.clear();
            drop(self.own_votes.split_off(&start));
            self.latest_vote = self.latest_vote.filter(|vote| vote.cap < start);
            if let Some(me) = self.electorate(slot).and_then(|electorate| electorate.me) {
                self.votes.forget(me, start);
            }
        }
        // Cadence commits at or above the anchor chain next
        self.accepted = self.accepted.split_off(&start);
        self.hashes.clear();
        // what was checked against the chain we held does not stand
        self.recheck_votes();
        self.emitted.clear();
        // unvalidated, and attributed to a pull that ends here
        self.pulled.clear();
        self.pull = None;
        let below = (start, Lane::new_unchecked(0));
        self.resolved = self.resolved.split_off(&below);
        self.answers = self.answers.split_off(&below);
        self.proposal_due = self.proposal_due.split_off(&start);
        self.dirty = self.dirty.split_off(&start);
        // the records at or above start are rewritten once chained; until
        // then a restart is frozen and the boot anchor resolves it
        self.forgotten_below = start;
        // off our chain, the stored records above it go too
        let below = if off_chain { Slot::MAX } else { start };
        self.persists.push(PersistCommand::Forget { below });
    }

    // a stale anchor on our chain: the Ledger is at `start` - 1, so the
    // retained entries from `start` go out again (it ignores what it has)
    fn reemit_from(&mut self, start: Slot) {
        let slots: Vec<Slot> = self.emitted.range(start..).map(|(slot, _)| *slot).collect();
        tracing::info!(
            from = start.0,
            count = slots.len(),
            "chain sync: re-emitting for a stale anchor"
        );
        for slot in slots {
            self.outbox
                .push_back(ChainSyncOutput::BlockEntry(self.block_entry(slot)));
        }
    }

    // the anchor is on our chain but the emit tip is stuck below it (its
    // proposals pruned at peers): emit from `start`, keep the chained log
    fn skip_emission_to(&mut self, start: Slot) {
        tracing::warn!(
            emit_tip = self.next_emit.0,
            metablock_tip = self.meta_tip.0,
            anchor_next = start.0,
            "chain sync: an anchor on our chain skips the stuck emission"
        );
        self.next_emit = start;
        self.accepted = self.accepted.split_off(&start);
        self.hashes = self.hashes.split_off(&start);
        self.emitted = self.emitted.split_off(&start);
        let below = (start, Lane::new_unchecked(0));
        self.resolved = self.resolved.split_off(&below);
        self.answers = self.answers.split_off(&below);
        self.proposal_due = self.proposal_due.split_off(&start);
        self.dirty = self.dirty.split_off(&start);
        self.forgotten_below = start;
        self.persists.push(PersistCommand::Forget { below: start });
    }

    fn commit(&mut self, slot: Slot, metablock: Metablock) {
        if let Some(accepted) = self.accepted.get(&slot) {
            if accepted.metablock != metablock {
                tracing::error!(?slot, "Cadence committed a second, different metablock");
            }
            return;
        }
        if slot < self.meta_tip {
            // chained and pruned already
            return;
        }
        // never dropped, even past the reach: a Cadence commit is final and,
        // if every node dropped it, gone. deviation(F-cs-reach)
        if self
            .pulled
            .get(&slot)
            .is_some_and(|(pulled, _)| *pulled != metablock)
        {
            tracing::warn!(
                ?slot,
                "a pulled metablock conflicts with Cadence; dropping the pull"
            );
            self.pulled.clear();
        }
        self.pulled.remove(&slot);
        self.accept(slot, metablock, false);
    }

    fn accept(&mut self, slot: Slot, metablock: Metablock, via_sync: bool) {
        self.accepted.insert(
            slot,
            Accepted {
                metablock,
                via_sync,
            },
        );
        self.dirty.insert(slot);
    }

    fn resolve(
        &mut self,
        slot: Slot,
        lane: Lane,
        header: SignedProposalHeader,
        message: Option<Bytes>,
    ) {
        if slot < self.next_emit {
            return;
        }
        let pid = header.pid();
        let known = self.resolved.entry((slot, lane)).or_default();
        if known.iter().all(|known| known.pid != pid) {
            known.push(Resolution {
                pid,
                header,
                message,
            });
        }
    }

    fn resolution(&self, slot: Slot, lane: Lane, pid: &ProposalId) -> Option<&Resolution> {
        self.resolved
            .get(&(slot, lane))?
            .iter()
            .find(|known| known.pid == *pid)
    }

    fn receive(&mut self, now: Timestamp, sender: NodeId, message: ChainSyncMessage) {
        match message {
            ChainSyncMessage::ChainVote(vote) => self.on_vote(now, sender, vote),
            ChainSyncMessage::ProposalReq { scope, pid } => self.serve_proposal(sender, scope, pid),
            ChainSyncMessage::ProposalResp {
                scope,
                header,
                bytes,
            } => self.on_proposal(sender, scope, header, bytes),
            ChainSyncMessage::MetablockReq { slots } => self.serve_metablocks(sender, slots),
            ChainSyncMessage::MetablockResp { metablocks } => {
                self.on_metablocks(now, sender, metablocks)
            }
        }
    }

    fn on_vote(&mut self, now: Timestamp, sender: NodeId, vote: ChainVote) {
        let Some(slot) = Self::vote_slot(vote.cap) else {
            return;
        };
        let Some(electorate) = self.electorate(slot) else {
            return;
        };
        let Some(voter) = electorate.index_of(&sender) else {
            return;
        };
        if self.votes.has(voter, vote.cap, vote.chain_hash) {
            return self.answer(now, sender, voter, vote, &electorate);
        }
        let Some(voters) = self.votes.insert(voter, vote.cap, vote.chain_hash) else {
            return;
        };
        self.check_cert(vote, voters, &electorate);
        self.check_vote(voter, vote);
        if electorate.is_small(&voters) {
            self.echo(now, vote, &electorate);
        }
    }

    // deviation(F-cs-cumulative): a vote on our chain counts its voter for
    // every cap up to its own
    fn check_vote(&mut self, voter: ValidatorIndex, vote: ChainVote) {
        if self.hash_at(vote.cap) == Some(vote.chain_hash) && self.support.raise(voter, vote.cap) {
            self.check_support();
        }
    }

    // the votes at the caps the tip passed since `from`, now checkable
    fn check_votes_from(&mut self, from: Slot) {
        if from >= self.meta_tip {
            return;
        }
        let caps = Self::next(from)..=self.meta_tip;
        let mut raised = false;
        for (cap, chain_hash, voters) in self.votes.voted_in(caps) {
            if self.hash_at(cap) != Some(chain_hash) {
                continue;
            }
            for voter in voters.iter() {
                raised |= self.support.raise(voter, cap);
            }
        }
        if raised {
            self.check_support();
        }
    }

    // after the chain or the validator table changed under the votes
    fn recheck_votes(&mut self) {
        self.support.clear();
        for (cap, chain_hash, voters) in self.votes.voted_in(..=self.meta_tip) {
            if self.hash_at(cap) != Some(chain_hash) {
                continue;
            }
            for voter in voters.iter() {
                self.support.raise(voter, cap);
            }
        }
        self.check_support();
    }

    // deviation(F-cs-cumulative): a cert at the highest cap of our chain
    // that validators with a quorum of the stake vote at or beyond, each
    // with a vote on our chain
    fn check_support(&mut self) {
        let quorum = |cap: Slot, voters: &ValidatorSet| {
            let electorate = Self::vote_slot(cap).and_then(|slot| self.electorate(slot));
            electorate.is_some_and(|electorate| electorate.is_quorum(voters))
        };
        let Some((cap, signers)) = self.support.highest_reached(Some(self.latest_cert), quorum)
        else {
            return;
        };
        // None: pruned from the retained chain since it was checked
        if let Some(chain_hash) = self.hash_at(cap) {
            self.certify(ChainVote { cap, chain_hash }, signers);
        }
    }

    // deviation(F-cs-cumulative): a validator that repeats a vote has no
    // cert for it. We are past its cap on the same chain and our latest
    // vote, the only one we repeat, names another cap, which the validator
    // cannot check while its tip is below it. So it gets our vote at its
    // cap, alone and at most once per `vote_refresh`: a vote for a vote,
    // nothing for a first one, and nothing once it votes beyond that cap
    fn answer(
        &mut self,
        now: Timestamp,
        sender: NodeId,
        voter: ValidatorIndex,
        vote: ChainVote,
        electorate: &Electorate,
    ) {
        if electorate.me.is_none() || sender == self.me {
            return;
        }
        let past = self.latest_vote.is_some_and(|latest| latest.cap > vote.cap);
        let stays = self.votes.highest_of(voter, Slot::MAX_CAP) == Some(vote.cap);
        if !past || !stays || self.hash_at(vote.cap) != Some(vote.chain_hash) {
            return;
        }
        // never a second, different vote of ours at a cap (an echo above
        // the tip that our chain then missed)
        let own = self.own_votes.get(&vote.cap);
        if own.is_some_and(|own| *own != vote.chain_hash) {
            return;
        }
        let last = self.answered.get(&voter);
        if last.is_some_and(|last| now < *last + self.config.vote_refresh) {
            return;
        }
        self.answered.insert(voter, now);
        self.outbox.push_back(ChainSyncOutput::Send(Outbound {
            to: Recipients::Node(sender),
            message: ChainSyncMessage::ChainVote(vote),
            qos: Qos::default(),
        }));
    }

    // page: "echo on f+1", unless it contradicts our own chain at that cap
    fn echo(&mut self, now: Timestamp, vote: ChainVote, electorate: &Electorate) {
        if electorate.me.is_none() || self.own_votes.contains_key(&vote.cap) {
            return;
        }
        if vote.cap <= self.meta_tip {
            let slot = Self::vote_slot(vote.cap).expect("cap above zero");
            match self.hashes.get(&slot) {
                Some(own) if *own == vote.chain_hash => {}
                Some(_) => {
                    tracing::error!(?vote, "f+1 chain votes contradict our chain");
                    return;
                }
                // older than what we retain
                None => return,
            }
        }
        self.cast(now, vote, electorate);
    }

    fn cast(&mut self, now: Timestamp, vote: ChainVote, electorate: &Electorate) {
        let Some(me) = electorate.me else {
            return;
        };
        let slot = Self::vote_slot(vote.cap).expect("cap above zero");
        self.own_votes.insert(vote.cap, vote.chain_hash);
        // Only our highest vote repeats: it replaces the earlier ones in the
        // repeater (`ChainSyncMessage::repeat_key`), which it covers. A vote
        // below it (an echo, or the tip below an echoed cap) is sent once,
        // or it would replace the higher one. deviation(F-cs-cumulative)
        let highest = self.latest_vote.is_none_or(|latest| latest.cap < vote.cap);
        if highest {
            self.latest_vote = Some(vote);
        }
        self.last_vote_at = Some(now);
        let qos = Qos {
            repeat_until: highest.then_some(RepeatUntil::CapAdvanced(slot)),
            ..Qos::default()
        };
        self.outbox.push_back(ChainSyncOutput::Send(Outbound {
            to: Recipients::Validators(slot, electorate.everyone()),
            message: ChainSyncMessage::ChainVote(vote),
            qos,
        }));
        if let Some(voters) = self.votes.insert(me, vote.cap, vote.chain_hash) {
            self.check_cert(vote, voters, electorate);
            self.check_vote(me, vote);
        }
    }

    // a quorum of votes for this very cap and hash, also above our tip
    fn check_cert(&mut self, vote: ChainVote, signers: ValidatorSet, electorate: &Electorate) {
        if electorate.is_quorum(&signers) {
            self.certify(vote, signers);
        }
    }

    fn certify(&mut self, vote: ChainVote, signers: ValidatorSet) {
        if vote.cap <= self.latest_cert {
            return;
        }
        self.latest_cert = vote.cap;
        self.outbox
            .push_back(ChainSyncOutput::ChainCert(ChainCert { vote, signers }));
        self.prune_votes(vote.cap);
    }

    fn prune_votes(&mut self, cap: Slot) {
        let mut floor = cap
            .checked_sub(self.config.vote_window)
            .unwrap_or(Slot::FIRST);
        // the votes the current pull span validates against stay (one span)
        if let Some(pull) = &self.pull {
            floor = floor.min(pull.span_end);
        }
        self.votes.prune_below(floor);
        self.own_votes = self.own_votes.split_off(&floor);
    }

    fn set_epoch(&mut self, epoch: EpochHandle) {
        let swapped = self
            .epoch
            .as_ref()
            .is_some_and(|old| !same_validators(old, &epoch));
        self.epoch = Some(epoch);
        // indices of the old handle may name other validators
        self.answers.clear();
        if !swapped {
            return;
        }
        // the new table would re-weigh stored votes; ours count again
        self.votes.clear();
        for (cap, chain_hash) in self.own_votes.clone() {
            let me = Self::vote_slot(cap)
                .and_then(|slot| self.electorate(slot))
                .and_then(|electorate| electorate.me);
            if let Some(me) = me {
                self.votes.insert(me, cap, chain_hash);
            }
        }
        self.answered.clear();
        self.recheck_votes();
    }

    // A vote for the metablock tip, once per tip and once per poll: the tip
    // may pass any number of slots between two polls, and the vote for the
    // last one attests them all. deviation(F-cs-cumulative)
    fn vote_tip(&mut self, now: Timestamp) {
        if !std::mem::take(&mut self.tip_vote_due) || !self.anchored {
            return;
        }
        let Some(slot) = Self::vote_slot(self.meta_tip) else {
            return;
        };
        let vote = ChainVote {
            cap: self.meta_tip,
            chain_hash: self.tip_hash,
        };
        match self.own_votes.get(&vote.cap) {
            Some(own) if *own == vote.chain_hash => {}
            Some(_) => tracing::error!(?vote, "our chain differs from a vote we echoed"),
            None => {
                if let Some(electorate) = self.electorate(slot) {
                    self.cast(now, vote, &electorate);
                }
            }
        }
    }

    // only what we hold, with its header: None only for a proposal we know
    // is invalid
    fn serve_proposal(&mut self, sender: NodeId, scope: ProposalScope, pid: ProposalId) {
        let ProposalScope { slot, lane } = scope;
        // the lane comes from the wire: checked access only
        let from_log = match self.emitted.get(&slot).and_then(|lanes| lanes.get(lane)) {
            Some(Emitted::Included { header, bytes }) if header.pid() == pid => {
                Some((header.clone(), bytes.clone()))
            }
            _ => None,
        };
        let held = from_log.or_else(|| {
            let known = self.resolution(slot, lane, &pid)?;
            Some((known.header.clone(), known.message.clone()))
        });
        let Some((header, bytes)) = held else {
            return;
        };
        self.outbox.push_back(ChainSyncOutput::Send(Outbound {
            to: Recipients::Node(sender),
            message: ChainSyncMessage::ProposalResp {
                scope,
                header,
                bytes,
            },
            qos: Qos::default(),
        }));
    }

    // deviation(F-cs-proposal-check): one response that `check_proposal` matches
    // resolves; an invalid proposal (None) needs f+1 validators answering None
    fn on_proposal(
        &mut self,
        sender: NodeId,
        scope: ProposalScope,
        header: SignedProposalHeader,
        bytes: Option<Bytes>,
    ) {
        let ProposalScope { slot, lane } = scope;
        let pid = header.pid();
        let wanted = slot >= self.next_emit
            && slot < self.proposal_limit()
            && self.accepted.get(&slot).is_some_and(|accepted| {
                accepted.metablock.get(lane) == Some(&Entry::Included(pid))
            })
            && self.resolution(slot, lane, &pid).is_none();
        if !wanted {
            return;
        }
        let Some(electorate) = self.electorate(slot) else {
            return;
        };
        let Some(responder) = electorate.index_of(&sender) else {
            return;
        };
        let epoch = self.epoch.as_ref().expect("an electorate has an epoch");
        let answers = self.answers.entry((slot, lane)).or_default();
        if answers.failed.contains(responder) {
            return;
        }
        let resolved = match bytes {
            Some(bytes) => match check_proposal(epoch, scope, &header, &bytes) {
                ProposalCheck::Matches => Some(Some(bytes)),
                ProposalCheck::Mismatch => {
                    tracing::debug!(?scope, ?sender, "a proposal that does not match its header");
                    answers.failed.insert(responder);
                    None
                }
                // deviation(F-cs-proposal-check): a hollow (sim-only) root is
                // not rebuilt, so f+1 validators must answer the same bytes
                ProposalCheck::Unverifiable => {
                    let answered = |(_, voters): &(Bytes, ValidatorSet)| voters.contains(responder);
                    if answers.unverified.iter().any(answered) {
                        return;
                    }
                    let voters = match answers.unverified.iter_mut().find(|(b, _)| *b == bytes) {
                        Some((_, voters)) => {
                            voters.insert(responder);
                            *voters
                        }
                        None => {
                            let voters = ValidatorSet::from_iter([responder]);
                            answers.unverified.push((bytes.clone(), voters));
                            voters
                        }
                    };
                    electorate.is_small(&voters).then_some(Some(bytes))
                }
            },
            // the header goes with the None we serve: only the proposer's
            None if !header_authentic(epoch, scope, &header) => {
                answers.failed.insert(responder);
                None
            }
            None => {
                answers.invalid.insert(responder);
                electorate.is_small(&answers.invalid).then_some(None)
            }
        };
        if let Some(message) = resolved {
            self.answers.remove(&(slot, lane));
            self.resolve(slot, lane, header, message);
        }
    }

    fn serve_metablocks(&mut self, sender: NodeId, slots: Range<Slot>) {
        // BTreeMap::range panics on a reversed range; the sim skips the codec
        if slots.start > slots.end {
            return;
        }
        let batch = self.config.metablock_batch as usize;
        let metablocks: BTreeMap<Slot, Metablock> = self
            .accepted
            .range(slots)
            .take(batch)
            .map(|(slot, accepted)| (*slot, accepted.metablock.clone()))
            .collect();
        if metablocks.is_empty() {
            return;
        }
        self.outbox.push_back(ChainSyncOutput::Send(Outbound {
            to: Recipients::Node(sender),
            message: ChainSyncMessage::MetablockResp { metablocks },
            qos: Qos::default(),
        }));
    }

    // unvalidated until the chain through them meets f+1 matching votes;
    // heard only from the responder, within its outstanding requests
    fn on_metablocks(
        &mut self,
        now: Timestamp,
        sender: NodeId,
        metablocks: BTreeMap<Slot, Metablock>,
    ) {
        let Some(pull) = &mut self.pull else {
            return;
        };
        if pull.responder != Some(sender) {
            return;
        }
        let requested = |slot: &Slot| pull.outstanding.iter().any(|slots| slots.contains(slot));
        let answered: Vec<Slot> = metablocks.keys().copied().filter(requested).collect();
        if answered.is_empty() {
            return;
        }
        pull.outstanding
            .retain(|slots| !answered.iter().any(|slot| slots.contains(slot)));
        let limit = self.reach();
        let mut fresh = Vec::new();
        for (slot, metablock) in metablocks {
            if !answered.contains(&slot) || slot < self.meta_tip || slot >= limit {
                continue;
            }
            if let Some(accepted) = self.accepted.get(&slot) {
                if accepted.metablock != metablock {
                    tracing::warn!(?slot, "a pulled metablock conflicts with a final one");
                    self.blame_responder();
                    return;
                }
                continue;
            }
            fresh.push((slot, (metablock, sender)));
        }
        let added = !fresh.is_empty();
        self.pulled.extend(fresh);
        // progress: ask for the next batch at once
        if added && let Some(pull) = &mut self.pull {
            pull.next_due = now;
            pull.since = now;
            pull.progressed = true;
        }
    }

    // the responder served metablocks that miss the votes (or a final
    // metablock): drop all it sent unvalidated and never ask it again
    fn blame_responder(&mut self) {
        self.pulled.clear();
        if let Some(pull) = &mut self.pull
            && let Some(responder) = pull.responder.take()
        {
            pull.caught.insert(responder);
            pull.outstanding.clear();
        }
    }

    // chain every accepted slot at the metablock tip
    fn chain_accepted(&mut self) {
        if !self.anchored {
            return;
        }
        while let Some(accepted) = self.accepted.get(&self.meta_tip) {
            self.tip_hash = chain_hash(self.tip_hash, &accepted.metablock);
            self.hashes.insert(self.meta_tip, self.tip_hash);
            self.dirty.insert(self.meta_tip);
            self.proposal_due
                .entry(self.meta_tip)
                .or_insert(Timestamp::MIN);
            self.meta_tip = Self::next(self.meta_tip);
        }
        self.pulled = self.pulled.split_off(&self.meta_tip);
    }

    // Accept the pulled slots below the highest cap that f+1 validators
    // vote at or beyond, each with a vote that the chain through the pulled
    // slots hashes to at the vote's cap: such a vote attests the chain
    // below every cap up to its own. Paper §6 finalizes on f+1,
    // deviation(P-cs-f1, F-cs-cumulative)
    fn accept_pulled(&mut self) -> bool {
        if self.pulled.is_empty() || !self.anchored {
            return false;
        }
        let mut hash = self.tip_hash;
        let mut slot = self.meta_tip;
        // the caps of the walk with votes for its hash, ascending
        let mut matched: Vec<(Slot, ValidatorSet)> = Vec::new();
        let mut mismatch = None;
        loop {
            let metablock = match self.accepted.get(&slot) {
                Some(accepted) => &accepted.metablock,
                None => match self.pulled.get(&slot) {
                    Some((pulled, _)) => pulled,
                    None => break,
                },
            };
            hash = chain_hash(hash, metablock);
            let cap = Self::next(slot);
            let Some(electorate) = self.electorate(slot) else {
                break;
            };
            let voted = self
                .votes
                .matching(cap, |voters| electorate.is_small(voters));
            if voted.is_some_and(|voted| voted != hash) {
                mismatch = Some(cap);
                break;
            }
            let voters = self.votes.voters(cap, hash);
            if !voters.is_empty() {
                matched.push((cap, voters));
            }
            slot = cap;
        }
        // from the highest matched cap down, the voters at and beyond a cap
        let mut voters = ValidatorSet::default();
        let mut accept_below = None;
        for (cap, at_cap) in matched.iter().rev() {
            voters = voters.union(at_cap);
            let electorate = Self::vote_slot(*cap).and_then(|slot| self.electorate(slot));
            if electorate.is_some_and(|electorate| electorate.is_small(&voters)) {
                accept_below = Some(*cap);
                break;
            }
        }
        // the prefix through the highest cap with f+1 matching votes stands
        let validated_below = accept_below.unwrap_or(self.meta_tip);
        let rest = self.pulled.split_off(&validated_below);
        let validated = std::mem::replace(&mut self.pulled, rest);
        if let Some(cap) = mismatch {
            // every unvalidated metablock came from the one responder
            tracing::warn!(?cap, "pulled metablocks do not hash to the f+1 vote");
            self.blame_responder();
        }
        let accepted_any = !validated.is_empty();
        for (slot, (metablock, _)) in validated {
            self.accept(slot, metablock, true);
        }
        accepted_any
    }

    fn check_pull(&mut self, now: Timestamp) {
        // a target past the reach could never be validated or served
        // deviation(F-cs-anchor): aim at the highest one within it
        let target = self.claimed(self.reach());
        let lag = self.config.lag_threshold;
        let active = target.is_some_and(|target| {
            let far = target.get() > self.meta_tip.get().saturating_add(lag);
            far || (self.pull.is_some() && target > self.meta_tip)
        });
        let Some(target) = target.filter(|_| active) else {
            // what a responder sent past the validated prefix goes with it:
            // the next pull's responder answers only for its own
            if self.pull.take().is_some() {
                self.pulled.clear();
            }
            return;
        };
        let pull = self.pull.get_or_insert(Pull {
            target,
            attempt: 0,
            next_due: now,
            responder: None,
            since: now,
            span_end: target,
            deadline: now,
            selected_at: now,
            gap: 0,
            progressed: false,
            outstanding: VecDeque::new(),
            caught: BTreeSet::new(),
        });
        pull.target = target;
        if pull.next_due <= now {
            self.request_metablocks(now);
        }
    }

    fn request_metablocks(&mut self, now: Timestamp) {
        let Some(pull) = &mut self.pull else {
            return;
        };
        pull.next_due = now + self.config.pull_retry;
        let (target, attempt) = (pull.target, pull.attempt);
        let slot = Self::vote_slot(target).expect("cap above zero");
        let Some(electorate) = self.electorate(slot) else {
            return;
        };
        let reach = self.reach();
        let mut voters = self.votes.voters_from(target);
        if let Some(me) = electorate.me {
            voters.remove(me);
        }
        let all: Vec<NodeId> = voters
            .iter()
            .filter_map(|voter| electorate.node(voter))
            .collect();
        let timeout = self.config.responder_timeout;
        let Some(pull) = &mut self.pull else {
            return;
        };
        let mut candidates: Vec<NodeId> = all
            .iter()
            .filter(|node| !pull.caught.contains(node))
            .copied()
            .collect();
        if candidates.is_empty() {
            // every voter was caught lying (more than f liars cannot all
            // be voters of an f+1 hash): forgive and start over
            pull.caught.clear();
            candidates = all;
        }
        if candidates.is_empty() {
            return;
        }
        // the votes at the span's cap were pruned after all: aim at the
        // current target, same responder and turn
        if pull.responder.is_some() && pull.span_end < self.votes.floor() {
            pull.span_end = target;
        }
        let frontier = {
            let known =
                |slot: &Slot| self.accepted.contains_key(slot) || self.pulled.contains_key(slot);
            let mut frontier = self.meta_tip;
            while known(&frontier) {
                frontier = Self::next(frontier);
            }
            frontier
        };
        let gap_now = target.get().saturating_sub(frontier.get());
        let falling_behind = gap_now > pull.gap && now >= pull.selected_at + timeout;
        let tenure_over = self.meta_tip >= pull.span_end || now >= pull.deadline || falling_behind;
        let keep = pull.responder.filter(|responder| {
            candidates.contains(responder) && now < pull.since + timeout && !tenure_over
        });
        let responder = match keep {
            Some(responder) => responder,
            None => {
                // a new responder serves a new span from the tip
                let responder = candidates[attempt % candidates.len()];
                pull.attempt += 1;
                if pull.responder.is_some() {
                    self.pulled.clear();
                }
                // The span runs to the responder's own highest vote within
                // reach, if past the target, by at most `span_tail`: its
                // vote says it holds that chain, and the chain through its
                // cap is what its vote is checked against. The tail is
                // owed at the rate of a pipeline of batches per timeout.
                // deviation(F-cs-cumulative)
                let tail_end = target.checked_add(self.config.span_tail);
                let tail_end = tail_end.unwrap_or(Slot::MAX).min(reach).max(target);
                let own = electorate.index_of(&responder);
                let own = own.and_then(|own| self.votes.highest_of(own, tail_end));
                let span_end = own.map_or(target, |own| own.max(target));
                let batch = self.config.metablock_batch.max(1);
                let span = target.get().saturating_sub(self.meta_tip.get());
                let tail = span_end.get().saturating_sub(target.get());
                let tail_batches = tail.div_ceil(batch).div_ceil(MAX_OUTSTANDING as u64);
                let batches = (span.div_ceil(batch) + tail_batches).max(1);
                pull.responder = Some(responder);
                pull.since = now;
                pull.selected_at = now;
                pull.span_end = span_end;
                pull.deadline = now + timeout * batches as usize;
                pull.gap = span;
                pull.outstanding.clear();
                responder
            }
        };
        let resend_open = !std::mem::take(&mut pull.progressed);
        // span_end <= reach: a full buffer has met it
        let limit = pull.span_end;
        let known =
            |slot: &Slot| self.accepted.contains_key(slot) || self.pulled.contains_key(slot);
        // up to MAX_OUTSTANDING batches of missing slots, in flight at once
        let mut wanted = Vec::new();
        let mut start = self.meta_tip;
        while wanted.len() < MAX_OUTSTANDING {
            while start < limit && known(&start) {
                start = Self::next(start);
            }
            let end = start
                .checked_add(self.config.metablock_batch)
                .unwrap_or(Slot::MAX)
                .min(limit);
            if start >= end {
                break;
            }
            wanted.push(start..end);
            start = end;
        }
        let Some(pull) = &mut self.pull else {
            return;
        };
        // an answered request is dropped by on_metablocks; one whose slots
        // all arrived otherwise is done too
        let missing = |slots: &Range<Slot>| {
            let mut slot = slots.start;
            while slot < slots.end {
                if !self.accepted.contains_key(&slot) && !self.pulled.contains_key(&slot) {
                    return true;
                }
                slot = Self::next(slot);
            }
            false
        };
        pull.outstanding.retain(|slots| missing(slots));
        let mut sends = Vec::new();
        for slots in wanted {
            if pull.outstanding.contains(&slots) {
                // a retry resends what is still open; an answer does not
                if resend_open {
                    sends.push(slots);
                }
            } else {
                pull.outstanding.push_back(slots.clone());
                sends.push(slots);
            }
        }
        while pull.outstanding.len() > 2 * MAX_OUTSTANDING {
            pull.outstanding.pop_front();
        }
        for slots in sends {
            self.outbox.push_back(ChainSyncOutput::Send(Outbound {
                to: Recipients::Node(responder),
                message: ChainSyncMessage::MetablockReq { slots },
                qos: Qos::default(),
            }));
        }
    }

    fn request_proposals(&mut self, slot: Slot) {
        let Some(accepted) = self.accepted.get(&slot) else {
            return;
        };
        let Some(electorate) = self.electorate(slot) else {
            return;
        };
        let mut requests = Vec::new();
        for (lane, entry) in accepted.metablock.indexed_iter() {
            let Entry::Included(pid) = entry else {
                continue;
            };
            if self.resolution(slot, lane, pid).is_none() {
                requests.push((ProposalScope::new(slot, lane), *pid));
            }
        }
        for (scope, pid) in requests {
            self.outbox.push_back(ChainSyncOutput::Send(Outbound {
                to: Recipients::Validators(slot, electorate.others()),
                message: ChainSyncMessage::ProposalReq { scope, pid },
                qos: Qos::default(),
            }));
        }
    }

    // the proposals of the slot, if every included lane is resolved
    fn proposals_of(&self, slot: Slot) -> Option<Lanes<Emitted>> {
        let accepted = self.accepted.get(&slot)?;
        let mut proposals = Vec::new();
        for (lane, entry) in accepted.metablock.indexed_iter() {
            let proposal = match entry {
                Entry::Included(pid) => {
                    let known = self.resolution(slot, lane, pid)?;
                    Emitted::Included {
                        header: known.header.clone(),
                        bytes: known.message.clone(),
                    }
                }
                Entry::Excluded => Emitted::Excluded,
            };
            proposals.push(proposal);
        }
        Lanes::from_vec(proposals)
    }

    // the entry of an emitted slot
    fn block_entry(&self, slot: Slot) -> BlockEntry {
        BlockEntry {
            slot,
            entries: self.accepted[&slot].metablock.clone(),
            proposals: self.emitted[&slot].as_ref().map(Emitted::bytes),
            chain_hash: self.hashes[&slot],
        }
    }

    fn emit_ready(&mut self) {
        while self.next_emit < self.meta_tip {
            let slot = self.next_emit;
            let Some(proposals) = self.proposals_of(slot) else {
                break;
            };
            self.emitted.insert(slot, proposals);
            self.outbox
                .push_back(ChainSyncOutput::BlockEntry(self.block_entry(slot)));
            self.dirty.insert(slot);
            self.proposal_due.remove(&slot);
            self.next_emit = Self::next(slot);
        }
        let below = (self.next_emit, Lane::new_unchecked(0));
        self.resolved = self.resolved.split_off(&below);
        self.answers = self.answers.split_off(&below);
        self.prune_log();
    }

    fn prune_log(&mut self) {
        let keep_from = self
            .next_emit
            // at least the last entry, or a restart resumes at slot 0
            .checked_sub(self.config.retention.max(1))
            .unwrap_or(Slot::FIRST);
        if keep_from <= self.forgotten_below {
            return;
        }
        self.forgotten_below = keep_from;
        self.emitted = self.emitted.split_off(&keep_from);
        self.accepted = self.accepted.split_off(&keep_from);
        self.hashes = self.hashes.split_off(&keep_from);
        self.persists
            .push(PersistCommand::Forget { below: keep_from });
    }

    fn flush_persists(&mut self) {
        for slot in std::mem::take(&mut self.dirty) {
            let Some(accepted) = self.accepted.get(&slot) else {
                continue;
            };
            let record = LogRecord {
                metablock: accepted.metablock.clone(),
                via_sync: accepted.via_sync,
                chain_hash: self.hashes.get(&slot).copied(),
                proposals: self.emitted.get(&slot).cloned(),
            };
            self.persists.push(PersistCommand::Persist(slot, record));
        }
    }

    fn progress(&mut self, now: Timestamp) {
        self.clock = now;
        let tip = self.meta_tip;
        loop {
            self.chain_accepted();
            if !self.accept_pulled() {
                break;
            }
        }
        self.check_votes_from(tip);
        // cast at the next poll, after every input handled until then
        self.tip_vote_due = true;
        self.arm_proposal_requests(now);
        self.emit_ready();
        self.check_pull(now);
        self.flush_persists();
    }

    // proposals are pulled only for slots below this, so a deep catch-up
    // does not request every proposal at once
    fn proposal_limit(&self) -> Slot {
        self.next_emit
            .checked_add(self.config.proposal_window)
            .unwrap_or(Slot::MAX)
    }

    // newly chained slots get their first proposal deadline
    fn arm_proposal_requests(&mut self, now: Timestamp) {
        let timeout = self.config.proposal_timeout;
        for due in self.proposal_due.values_mut() {
            if *due == Timestamp::MIN {
                *due = now + timeout;
            }
        }
    }
}

impl Component for ChainSync {
    type Input = ChainSyncInput;
    type Output = ChainSyncOutput;
    type PersistK = Slot;
    type PersistV = LogRecord;

    fn handle(&mut self, now: Timestamp, input: ChainSyncInput) {
        match input {
            ChainSyncInput::Epoch(epoch) => self.set_epoch(epoch),
            ChainSyncInput::Lifecycle(event) => self.handle_lifecycle(event),
            ChainSyncInput::Commit(slot, metablock) => self.commit(slot, metablock),
            ChainSyncInput::Resolved(scope, header, message) => {
                self.resolve(scope.slot, scope.lane, header, message)
            }
            ChainSyncInput::Received(Inbound { sender, message }) => {
                self.receive(now, sender, message)
            }
            ChainSyncInput::Anchor {
                slot,
                chain_hash,
                certified,
            } => self.anchor(slot, chain_hash, certified),
        }
        self.progress(now);
    }

    fn poll(&mut self) -> Option<ChainSyncOutput> {
        self.vote_tip(self.clock);
        self.outbox.pop_front()
    }

    fn next_due(&self) -> Option<Timestamp> {
        let proposals = self
            .proposal_due
            .range(..self.proposal_limit())
            .map(|(_, due)| *due)
            .min();
        let pull = self.pull.as_ref().map(|pull| pull.next_due);
        let refresh = self
            .last_vote_at
            .filter(|_| self.latest_vote.is_some())
            .map(|at| at + self.config.vote_refresh);
        [proposals, pull, refresh].into_iter().flatten().min()
    }

    fn handle_due(&mut self, now: Timestamp) {
        let due: Vec<Slot> = self
            .proposal_due
            .range(..self.proposal_limit())
            .filter(|(_, due)| **due <= now)
            .map(|(slot, _)| *slot)
            .collect();
        for slot in due {
            self.request_proposals(slot);
            self.proposal_due
                .insert(slot, now + self.config.proposal_timeout);
        }
        let refresh_due = self
            .last_vote_at
            .is_some_and(|at| at + self.config.vote_refresh <= now);
        if let Some(vote) = self.latest_vote.filter(|_| refresh_due) {
            let slot = Self::vote_slot(vote.cap).expect("cap above zero");
            if let Some(electorate) = self.electorate(slot) {
                self.outbox.push_back(ChainSyncOutput::Send(Outbound {
                    to: Recipients::Validators(slot, electorate.everyone()),
                    message: ChainSyncMessage::ChainVote(vote),
                    qos: Qos::default(),
                }));
            }
            self.last_vote_at = Some(now);
        }
        self.progress(now);
    }

    fn poll_persists(&mut self) -> Vec<PersistCommand<Slot, LogRecord>> {
        std::mem::take(&mut self.persists)
    }

    fn recover(&mut self, slot: Slot, record: LogRecord) {
        let LogRecord {
            metablock,
            via_sync,
            chain_hash,
            proposals,
        } = record;
        if let Some(chain_hash) = chain_hash {
            self.hashes.insert(slot, chain_hash);
            if let Some(proposals) = proposals {
                self.emitted.insert(slot, proposals);
            }
        }
        self.accepted.insert(
            slot,
            Accepted {
                metablock,
                via_sync,
            },
        );
    }

    // resume the tips from the log, re-emit the retained entries (Ledger
    // ignores what it has executed) and revote the tip
    fn recovered(&mut self, now: Timestamp) {
        let Some(first) = self.accepted.keys().next().copied() else {
            return;
        };
        self.forgotten_below = first;
        let mut tip = first;
        while self.hashes.contains_key(&tip) {
            tip = Self::next(tip);
        }
        if tip == first && first != Slot::FIRST {
            // R_{first-1} is unknown: chaining from the default hash would
            // vote a wrong chain, so the log stays frozen until an Anchor
            tracing::warn!(?first, "the log's first retained slot is not chained");
            self.anchored = false;
        }
        if let Some(last) = Self::vote_slot(tip).filter(|_| tip > first) {
            self.tip_hash = self.hashes[&last];
        }
        self.meta_tip = tip;
        let mut emit = first;
        while self.emitted.contains_key(&emit) {
            emit = Self::next(emit);
        }
        self.next_emit = emit;
        let retained: Vec<Slot> = self.emitted.keys().copied().collect();
        for slot in retained {
            self.outbox
                .push_back(ChainSyncOutput::BlockEntry(self.block_entry(slot)));
        }
        let pending: Vec<Slot> = self.accepted.range(emit..).map(|(slot, _)| *slot).collect();
        for slot in pending {
            self.proposal_due.insert(slot, now);
        }
        self.progress(now);
    }
}
