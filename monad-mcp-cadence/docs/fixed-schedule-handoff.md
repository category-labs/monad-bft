# Cadence on a fixed schedule: handoff for the implementation

This document collects what is known about the *fixed schedule* proposal for
Cadence (called "A" in the discussions) so that an implementation can start
from it. It points to the authoritative sources, records the decisions and
their reasons, maps the proposal onto the current code, and lists what is
open. It does not contain a design for the implementation.

- Written 4 December 2026, on branch `lars/mcp/fixed-schedule`, on top of
  `mcp-dev` at `07c996271`.
- Code references name files and symbols, not line numbers.
- Sections 5 to 9 are findings and notes from a design session, not from the
  formalization. They are marked where they are opinion.

## 1. Where the information is

| What | Where | Notes |
|---|---|---|
| The rules, the claims and why they hold | Lean repository `larskuhtz/cadence`, `docs/FixedSchedule.md` | **Authoritative.** Read §1 to §5 first. Latest state is on branch `fixed-schedule-review-x`, the head of a stack of draft pull requests #109 to #122, not merged when this was written. Branch `fixed-schedule` holds only the plan |
| The rules in exact form | same repository: `Cadence/Chorus.lean` (the `decline` action and the `declined` relation), `Cadence/FixedSchedule/` (the gate), `Cadence/Composed/`, `Cadence/Blocks.lean`, `Cadence/Batching.lean` | The model is the most precise statement of each rule |
| What the proofs assume of the environment | same repository, `docs/Premises.md` §0 | Partial synchrony, synchronized clocks, fair scheduling, zero local-step latency, MVBA leader rotation, MVBA validity bound to the slot |
| How the model differs from the paper | same repository, `docs/PaperAlignment.md` §0 | Lists the paper's statements the change replaces, restates or drops |
| Conformance monitor | same repository, `docs/Monitor.md`, `traces/` | Replays implementation traces against the Chorus model. Has traces for declining (`declined_slot.jsonl`, `reject_decline_after_participate.jsonl`, `reject_record_before_participate.jsonl`) |
| The Cadence paper and internal supplement | Overleaf repository of the paper: `src/p2_problem_definition.tex`, `p2_framework.tex`, `p2_conductor_proofs.tex`, `alg_voting.tex`, `alg_fast.tex`, `alg_fallback.tex`, `supplementary-internal.tex` | `p2_conductor_proofs.tex` is the formal Conductor that `main.tex` includes |
| The MCP specification (translation, execution) | Overleaf repository of the specification, `main.tex` | Defines a translated block for every round that "may be empty" |
| Quantum Cadence | Overleaf repository of that paper, `sections/` | See section 10 |
| Overview page: the proposal, its adaptation to Quantum Cadence, the alternative D, the paper's baseline, review notes | https://claude.ai/artifact/MjjfcRF66192P7yAyBfTpW | Shared within the organization. A summary, not a source of truth |

An earlier design note, *Cadence variant A: fixed schedule with range votes*
(2 December 2026), is cited by `FixedSchedule.md`. It was superseded by that
document and has been deleted. What was still useful in it is in sections 7
and 8 here.

## 2. The proposal in brief

The schedule of slot deadlines is fixed from genesis: `D_s = D_1 + (s − 1)·τ`.
Validators have synchronized clocks, so everybody always agrees on it. Three
rules replace the Conductor's windows, its agreement step (the ACS), the
window certificates and the skipping of slots.

1. **Gate.** A validator opens slot `s` at the first time at which the time is
   at least `start(s) = D_s − Δ`, it has opened every smaller slot, and it has
   completed every slot up to `s − B`. One parameter, `B`.
2. **Decline.** A validator that has not opened `s` when `D_s` passes declines
   it: it votes `⊥` for every proposer of `s`. Until its gate reaches `s` it
   only takes the steps an empty outcome needs: it forms the all-`⊥`
   certificates, casts the commit vote for the empty outcome and finalizes it.
   It has no fallback step for a slot it has not opened. A slot that every
   correct validator declines finalizes empty; a slot that only some decline
   can still finalize non-empty, once the others' gates reach it.
3. **Range messages.** The decline votes of consecutive slots are sent under
   one signature, and so are their empty commit votes. A range message is an
   encoding of the per-slot messages and decides nothing by itself.

Two supporting rules:

- **Recording a proposal needs participation.** A validator records a proposal
  for voting only while it participates in the slot and the deadline has not
  passed. Chunks that arrive earlier are kept.
- **Decryption shares.** A vote that is `⊥` in every entry is valid without a
  share. A positive entry counts only once its sender's share has arrived. A
  validator that declined releases its share in the step in which it
  participates.

No slot is skipped, so the log has no gaps. A **slot** is the deadline-indexed
instance and may be empty. A **block** is a slot whose certified entries are
not all `⊥`; blocks are numbered consecutively, and the ledger and execution
see blocks only.

Claims, with `Λ = 2Δ + d_tot + ℓ` (in the model `8Δ + ℓ_MVBA` at zero
local-step latency) and the single parameter assumption `Δ + Λ ≤ B·τ`:
every slot has its vector in every correct log by `max(GST, D_s) + Λ`;
recovery and censorship resistance from `GST + Λ`; at most `B` open slots.
See `FixedSchedule.md` §3 for the full table and for the three statements
about slot consensus that become weaker.

## 3. Decisions and their reasons

| Decision | Reason |
|---|---|
| Remove the ACS and keep the schedule fixed, instead of keeping the paper's ACS and running it only after a stall (alternative "D" on the overview page) | The schedule follows from synchronized clocks, which the protocol assumes anyway. The protocol should re-align to the schedule after a stall, not recalibrate the schedule. No agreement beside the slot consensus is needed, and no prerequisite (tickets, an ACS implementation). Ethereum's consensus is precedent for a slot clock that is never re-anchored |
| No windows | Without the ACS a window only limits how far a validator opens slots ahead of its completed prefix. The gate does that with one parameter and a tighter bound |
| Decline at the deadline, without waiting for the gate | Overdue slots collect their `⊥` votes in parallel, so recovery is constant, while the bound `B` still limits full participation |
| No fallback step while declined | Otherwise an adversary that delays one correct `⊥` vote and adds one Byzantine positive vote forces a fallback for every slot of a backlog (`FixedSchedule.md` §4.6) |
| Range messages are an encoding, not a decision | A separate "skip" decision would be unsafe: the fallback path of a single slot can certify a proposal with f+1 positive votes, which f Byzantine validators and one correct validator that opened the slot on time can supply |
| "Slot" keeps the paper's meaning; "block" is a non-empty slot | Slot numbers are needed by everything evaluated before the prefix is final (deadlines, the gate, proposer schedule, the validator set of a slot, ticket freshness, execution delay, observation cutoff). Block numbers are for what is computed after sequencing |
| The chain certificate's recursive hash folds over blocks only | Each entry embeds its slot number, so the fold with the certified slot determines which slots were empty, and the hash does not depend on the length of a stall |

Variants that were considered and dropped: a fixed schedule with windows and
no declining (catch-up of one window per round, with bursts that can push
slots onto the fallback path), a gate on the number of open slots (retained
state grows with a stall), no gate (unbounded open slots under asynchrony),
and an "anchor slot" with a local deadline in place of the ACS (relaxes the
Conductor's identical-deadlines property).

## 4. What is settled and what is not

- **Proven in the Lean model:** safety of the composed system with logs
  without gaps; liveness, recovery, censorship resistance and bounded
  concurrency of the composed system under the premises of `Premises.md` §0;
  share availability; agreement and numbering of blocks.
- **Not merged:** all fourteen pull requests were open when this was written.
- **Awaiting the owner's review:** the rule for what a range message signs
  (`FixedSchedule.md` §2.6 and §8, D8).
- **Open gap:** no composed run with a stall before GST has been built, so
  declining has evidence one slot at a time, not at the level of the whole
  system (`FixedSchedule.md` §9). No witness has a validator that declines a
  slot and later participates in it.
- **Carried by a premise:** the binding of the MVBA's validity to the slot,
  which the paper's protocol ensures (`Premises.md` §5.1). An implementation
  must keep that binding; a slot-aware validity in the model is planned.
- **Assumed of a run, and relevant to the implementation:** the decline is
  punctual. It happens at a time `t` with `D_s ≤ t ≤ max(GST, D_s)`, so by
  `max(GST, D_s)` every correct validator has opened the slot or declined it.
- **What the proofs correspond to:** the paper at revision `48cac9a`, with the
  gate in place of the main body's Conductor. The internal supplement's
  practical Conductor (execution-aware admission, window certificates) is
  outside the verified surface.
- **Below the model:** range messages (modelled as the per-slot messages they
  stand for), whether a released key decrypts, local work, memory, execution.
- **Deferred choice:** the fallback timer of a validator that participates
  late stays relative to the deadline (`FixedSchedule.md` §8, D7).

## 5. The current code, as far as the proposal touches it

Checked at `07c996271`.

**Conductor** (`monad-mcp-cadence/src/conductor/`)

- `cadence.rs`: `CadenceConductor`, `ConductorConfig` (`slots_per_window`,
  `sync_boundary_slots`, `slot_interval`, `genesis_deadline`,
  `lag_threshold`), `CompletionTracker` (turns out-of-order finalizations
  into a contiguous cap), `open_window`, `open_window_after_jump`,
  `natural_first_slot_deadline`, `CapAdvance`, `ConductorMessage`.
- `deadline_agreement.rs`: `DeadlineAgreementManager`; `try_propose` fires
  when the cap passes the sync-boundary slot and proposes
  `natural_first_slot_deadline`, so every correct node proposes the same
  value.
- `acs/`: `NopAcs` (decides its own proposal, no messages) and `MedianAcs`
  (waits for all `n` proposals). The node uses `NopAcs`
  (`monad-mcp-node/src/component/cadence.rs`), so **the deployed schedule is
  already the fixed one**; only the opening is by window.
- A window's slots are all opened at once (`ConductorOutput::OpenSlots`), each
  with its deadline.
- `CapAdvance` is unsigned. A peer cap at least `lag_threshold` ahead is
  trusted and makes the node jump. The code comments say it stands in for a
  chain certificate.

**Runtime** (`monad-mcp-cadence/src/runtime.rs`, `slot_manager.rs`)

- `CadenceRuntime` opens slot instances on `OpenSlots`, schedules the deadline
  timer, and calls `conductor.handle_slot_finalization(now, slot)` on
  `SlotOutput::Finalize`. The Conductor receives the slot number and the local
  time, not the finalization data.
- `SlotOutput::Fault` completes a slot without telling the Conductor. Nothing
  emits it today.
- A message for a slot without an instance is dropped; the sender's repeats
  deliver it later.

**Chorus** (`monad-mcp-cadence/src/slot/`)

- `chorus.rs`: `handle_deadline` casts the batch vote and arms
  `TimerEvent::FallbackTransition` (at `D + Δ`) and then
  `TimerEvent::FallbackDecision` (at `D + 2Δ`). Both retry every `Δ` until
  their condition holds; they are checkpoints, not timeouts that force
  progress.
- `fast.rs`: `Phase` (`Initial`, `Vote`, `FastCommitVote`, `FallbackVote`),
  `on_deadline`, `try_fallback_transition`, `on_fallback_deadline`, `Entry`
  (`Positive(pid)` or `Negative`), `BatchVoteMsg` with one `SignedEntry` per
  lane, so **votes are signed per lane today**.
- A slot whose deadline has passed when it is opened votes immediately, which
  is the paper's behaviour for a late opener.
- The batch vote has no decryption share yet (a code comment says such fields
  may be added by other components).
- Finalization certificates are repeated until the cap passes the slot
  (`RepeatUntil::CapAdvanced` in `chorus.rs` and
  `slot/fallback/monad_mvba/mod.rs`; handled in
  `monad-mcp-node/src/network/`).
- The fallback agreement is `slot/fallback/monad_mvba/`.

**Proposing** (`monad-mcp-proposing/src/planner/fixed_lead.rs`)

- The planner seals a proposal at `deadline − lead`, withholds it within
  `min_lead` of the deadline and skips it after the deadline.
- The *chaining gate* (`chained`): the proposal for slot `r` is sealed only
  once the cap has passed `r − y`, with `y` the observation cutoff. It stands
  in for the paper's ticket.

**Configuration** (`monad-mcp-node/src/config.rs`, `deploy/config/*/node.toml`)

- Defaults: `slot_interval` 100 ms, `slots_per_window` 100,
  `sync_boundary_slots` 80, `lag_threshold` 20, `num_lanes` 5,
  `OBSERVATION_CUTOFF` 5, `propose_before_deadline` 500 ms,
  `withhold_before_deadline` 0. The deploy configurations use 150 ms and
  100 ms for the last two.

**Not implemented:** translation and execution of finalized slots
(`monad-mcp-node/src/router.rs` has a todo for the ledger and execution
boundary), chain and execution certificates, tickets.

**Simulation:** `monad-mcp-cadence-sim` (`tests/cadence_conductor.rs`,
`chorus.rs`, `fallback_mvba.rs`, `proposals.rs`).

## 6. What the rules touch

Not a design; a list of the places a design has to address.

| Rule | Places |
|---|---|
| Fixed schedule, no ACS, no windows | `conductor/cadence.rs` (windows, `open_window`, `open_window_after_jump`), `conductor/deadline_agreement.rs`, `conductor/acs/`, `ConductorMessage::DeadlineAgreement`, `ConductorConfig` and the node configuration (`slots_per_window`, `sync_boundary_slots`), the simulator's Conductor tests |
| Gate | The Conductor's opening rule: per slot, from the completed prefix and `B`; `genesis_deadline` becomes a chain parameter |
| Decline | The runtime (at a slot's deadline, if the slot is not open) and Chorus (a declined state, the empty-outcome steps allowed while declined, everything else gated on participation) |
| A slot that finalized while declined | When the gate reaches it: participate, complete and abandon in one step (`FixedSchedule.md` §2.5) |
| Recording needs participation | Where a validator records a chunk for voting (`slot/availability.rs`, `fast.rs`, and the data-availability component that feeds them) |
| Shares | Not present in the code yet; the rule applies when they are added |
| Range messages | Vote, commit vote and certificate encodings and their verification; see section 8 |
| Blocks | Ledger (`monad-mcp-ledger`), the future translation step, the chain certificate's hash |
| Catch-up | The unsigned `CapAdvance` and the jump; a chain certificate |

## 7. Prerequisites and open implementation decisions

**Prerequisites that do not exist in the code**

- A chain certificate, for a validator that catches up.
- Persistence of a decline vote across a crash (a validator signs its
  first-round vote once).
- Block numbering separate from slot numbers.

**Open decisions**

- The value of `B`. The parameter assumption gives `B ≥ (Δ + Λ)/τ` with real
  values of `Δ` and of the MVBA's latency.
- An execution condition in the gate. The paper's practical Conductor also
  requires execution to have caught up; the proposal's gate only requires
  completion. With declining the condition would fit: a validator whose
  execution lags declines, and load drops.
- A retention policy for votes and chunks of declined slots (section 9).
- The fallback timer for a validator that participates late (D7).
- How the planner's chaining gate and the new gate relate, since both depend
  on the completed prefix.
- Whether and how to stage range messages (section 8).

## 8. Range messages: notes for the implementation

- **They are an optimization of the encoding.** The Lean model has only the
  per-slot messages. Declining can be implemented and tested with per-slot
  `⊥` votes first, and range forms added later without changing behaviour.
- **What a range message signs** (`FixedSchedule.md` §2.6, pending review):
  its own type tag and the range, distinct from every per-slot message type.
  A range signature counts toward a certificate of slot `x` only when `x` lies
  in the range.
- **A range vote only ever carries `⊥` entries.** A vote for a proposal names
  the proposal and carries a chunk and a share, so it stays per slot.
- **A certificate may mix range signatures and per-slot signatures.** A
  receiver treats a range message as the per-slot messages it stands for.
- **A validator extends its range as deadlines pass.** A `⊥` vote said twice
  is one vote.
- **Signatures over different ranges are different messages.** BLS signatures
  over different messages can still be aggregated; the certificate then lists
  each distinct range with its signers, and verification costs one pairing per
  distinct range plus one. Signers of the same range are grouped by adding
  their public keys.
- **Correct validators' ranges largely coincide**, because they decline at the
  same deadlines. The ends can differ by the spread of their clocks.
- **Building a certificate for a set of slots** (notes from the design
  session, not reviewed): taking the 2f+1 votes that reach furthest covers the
  longest range; the set of validators covering a slot only changes at an
  endpoint of a vote, so the number of certificates needed is bounded by about
  twice the number of validators, whatever the length of the range. Rounding
  the end of a range down to a coarse step makes correct votes coincide more
  often. A minimum range length keeps brief lateness on the per-slot path.
- Today's votes are signed per lane. The paper's vote-compression note (one
  signature over all lanes of a slot) is the per-slot counterpart of a range
  vote.

## 9. Review notes for the implementation

Opinion from the design session. The model cannot show these, because it
assumes a reliable network and has no execution.

- **A lagging correct validator now votes "no".** In the paper, a validator
  that opens a slot after its deadline still votes for every proposer whose
  chunk reached it before the deadline. Here a validator that has not opened
  the slot by its deadline declines it and votes `⊥` for every proposer. The fast path for a proposal therefore needs
  2f+1 validators that are on time; a slot with fewer goes to the fallback or
  ends empty instead of finalizing late. This argues for a generous `B`.
- **Retention.** A validator keeps what it receives for a declined slot that
  is not finalized. During a long stall that grows with the backlog, and
  Byzantine proposers can send chunks for every backlog slot they own. A node
  can drop positive votes and chunks for slots far beyond its gate and fetch
  them again when the slot opens, using the existing repeats and chunk pull.
- **Fallback instances before GST.** A backlog of `K` slots can cost `K`
  fallback instances, at most `B` at a time.
- **Local work after a stall** grows with the backlog; the constant `Λ` counts
  message delays only.

## 10. Testing and validation

- **Simulator scenarios worth having** (`monad-mcp-cadence-sim`): a global
  stall followed by recovery, with the time to finalize everything overdue; a
  validator that is cut off and returns; a slot in which some validators
  participate and vote for a proposal while others have declined; the backlog
  attack of `FixedSchedule.md` §4.6; steady state with no declines, to confirm
  nothing changes.
- **The Lean conformance monitor** replays implementation traces against the
  Chorus model (`docs/Monitor.md` in the Lean repository). Its declining
  traces show the expected labels.
- **Quantities to observe:** open slots per validator (at most `B`), time from
  `max(GST, D_s)` to finalization (at most `Λ`), fallback instances per stall.

## 11. Follow-ups outside this repository

- The MCP specification defines a translated block for every round. Counting
  blocks only changes that text, and each round-counted rule (execution
  delay, observation cutoff, replay history) needs to be assigned to the slot
  number or the block number.
- The Cadence paper has no text for the fixed schedule.
- Quantum Cadence: the proposal carries over and removes the need for the
  signature-free ACS that paper outlines. Declining is the ordinary all-`⊥`
  vote, the no-fallback rule means no fallback path-vote entry and no input to
  Coda before opening, and range votes need no certificate formats. One
  requirement is specific to it: a validator that is behind must be able to
  finalize and halt in a slot it has not opened, with any outcome, through the
  halting gadget or `FinalizedUpTo`. An assessment only; see chapter 2 of the
  overview page.

## 12. Implementation status

A first implementation is on branch `worktree-fixed-schedule-impl`, on top of
this document. `fixed-schedule-design.md` in this directory describes how the
rules map onto the code (§1 to §5), and its §6 lists the fixes made after
review and simulation, where the implementation departs from the rules, and
what the evaluation against the windowed Conductor showed.

A second pass implements the range messages of §8, end to end. It covers:
* range votes and range commits;
* their certificates, including per-slot certificates that mix range and
  per-slot signatures;
* the mixed form of the aggregate-signature API, with pairing costs metered;
* "range slots": declined slots hold no instance until a per-slot message or
  the gate needs one, within a bound;
* test-only constructors for Byzantine senders.

Its design, the review fixes and the comparison against the original
protocol are in §7 of `fixed-schedule-design.md`.
