# Cadence on a fixed schedule: implementation design

Companion to `fixed-schedule-handoff.md`. The rules are those of
`docs/FixedSchedule.md` §2 in the Lean repository (`larskuhtz/cadence`, branch
`fixed-schedule-review-x`), which is authoritative. This document fixes how
the rules map onto this crate. Section numbers `§x.y` refer to
`FixedSchedule.md`.

## 0. Scope of the first pass

In scope: the gate (§2.1), declining (§2.2), recording needs participation
(§2.3), the glue (§2.5), removal of windows / deadline agreement / ACS, the
node configuration, the simulator.

Out of scope, with the reason:

- **Range messages (§2.6).** An encoding of per-slot messages that "decides
  nothing by itself"; the handoff (§8) says declining can be implemented and
  tested with per-slot `⊥` votes first. We count messages in the simulator to
  quantify what ranges would save.
- **Decryption shares (§2.4).** Not in the code. The rule is recorded as a
  comment where the share would go (the batch vote).
- **Blocks (§2.7), chain certificate, persistence of the decline vote.** Not
  in the code (handoff §7).
- **Catch-up.** The unsigned `CapAdvance` jump stays as the stand-in for a
  chain certificate / state sync. It is orthogonal to the change.

## 1. Orchestrator: `GateConductor` replaces `CadenceConductor`

`conductor/cadence.rs` (windows), `conductor/deadline_agreement.rs` and
`conductor/acs/` are removed. `ConductorMessage` keeps only `CapAdvance`.
`CompletionTracker` and the `CapAdvance` jump are kept.

Configuration (`GateConfig`, replacing `ConductorConfig`):

| Field | Meaning |
|---|---|
| `genesis_deadline` | `D_0`. The schedule is `D_s = D_0 + s·τ`, fixed forever |
| `slot_interval` | `τ` |
| `open_lead` | the paper's `Δ` in `start(s) = D_s − Δ`: how long before its deadline a slot may open. Should be at least the proposer's lead (`propose_before_deadline`), so that chunks find the slot open |
| `concurrency` | `B ≥ 1`. Parameter assumption `open_lead + Λ ≤ B·τ` |
| `lag_threshold` | unchanged (catch-up jump) |

State: `next_open` (every slot below is opened or was completed before the
gate reached it), `next_deadline` (every slot below has had its deadline
processed), the `CompletionTracker`, one pending alarm.

`step(now)`, run on every input (alarm, finalization, message):

1. **Gate.** While `now ≥ start(next_open)` and `cap + B > next_open`
   (`cap` = completed prefix, exclusive; this is "completed every `s'` with
   `s' + B ≤ s`"): if `next_open` is already completed (finalized while
   declined, or below a jumped cap), skip it silently — §2.5's
   "participate, complete, abandon in one step, sending nothing";
   otherwise emit `OpenSlot { slot, deadline }`. Advance `next_open`.
2. **Decline.** While `D(next_deadline) ≤ now`: if `next_deadline ≥ next_open`
   and it is not completed, emit `DeclineSlot { slot, deadline }`. Advance.
   Opened slots' deadlines are the runtime's per-instance timer, as today.
   Opening is processed before declining at the same instant.
3. Schedule one alarm at the earliest of `start(next_open)` (only if the
   gate is blocked on time, not on completion) and `D(next_deadline)`.

Completion = finalization reported by the runtime (`handle_slot_finalization`);
the tracker is unchanged. A finalization of a slot that is not yet opened
counts as completed; since opening is in order this is the same gate as
§2.5's "pass on once opened".

`CapAdvance` jump: applied when at least `lag_threshold` slots below the
peer's cap are not completed locally (the count of missing slots, not the
distance between caps: after a stall a backlog of declined slots finalizes in
a burst, and a distance rule would jump a node past the one slot it is still
finishing); then `next_open = max(next_open, cap)` and
`next_deadline = max(next_deadline, cap)`.

Start: `GateConductor::resume(config, epoch_handle, first_slot)` treats every
slot below `first_slot` as completed, like a jump; `genesis` resumes at slot 0.
A node starts at the first slot whose `start(s)` is not in the past, so a late
start or a restart does not decline every slot since genesis. This is the
stand-in until a chain certificate and persisted state exist.

`Conductor` trait: `handle_alarm(&mut self, at: Timestamp, alarm)` (the gate
needs the time). `ConductorOutput::OpenSlots(map)` is replaced by
`OpenSlot { slot, deadline }` and `DeclineSlot { slot, deadline }`.
`DummyConductor` is adapted to emit `OpenSlot`.

## 2. Runtime and slot manager (the glue)

- `SlotManager::open` becomes `get_or_create(slot)`: an instance exists from
  the earlier of opening and declining, until the cap passes it. Same refusals
  (below cap, closed).
- `OpenSlot { slot, deadline }`: get-or-create, `participate(late_by)` with
  `late_by = now − deadline` saturating, schedule the `Deadline(slot)` timer
  at `deadline` (fires at once if passed), emit `Lifecycle::Opened`.
- `DeclineSlot { slot, deadline }`: get-or-create, call `handle_deadline()`
  on the (non-participating) instance at once, emit `Lifecycle::Declined`.
  A slot that finalizes while declined gets `Declined`, `Finalized` and
  `Completed` but never `Opened` (§2.5: the gate passes it silently).
- `SlotOutput::Finalize`: unchanged (output, report to conductor, close).
- **DA input buffering (§2.3, "chunks that arrive earlier are kept").**
  `handle_input` for a slot without an instance, at or above the cap and not
  closed, is buffered and replayed into the instance on creation. Cleared on
  cap advance; bounded to slots below `cap + 256` and 64 inputs per slot.
  Network messages for slots without an instance are still dropped (repeats
  deliver them in production).
- **DA (§2.3, real node).** The DA layer admits a slot on `Opened` or
  `Declined`, a declined slot only below `cap + declined_slot_horizon`, so the
  chunks of a declined slot are kept. Chunks that arrive before the deadline
  of a slot the gate holds back are still rejected (pulls recover them).

## 3. Slot consensus

`SlotConsensus` gains `fn participate(&mut self, late_by: TimestampDelta)`.
An instance is created not participating. `handle_deadline` keeps its name;
the instance decides what the deadline means:

- participating: today's behaviour (vote with recorded proposals, arm
  `FallbackTransition` at `D + Δ`);
- not participating: **decline** — sign and broadcast the all-`⊥` batch vote
  (no recording), arm no timer.

`handle_deadline` is idempotent (a second call does nothing).

`participate(late_by)` after a decline: arm `FallbackTransition` at
`Δ − late_by` saturating (D7: the fallback timer stays relative to the
deadline), then retry what participation unlocks (below). Before the deadline
it only sets the flag.

**What a non-participating (declined) Chorus instance may do** (§2.2): take in
every message and DA event (vote pools, certificates, availability state are
updated as today); form fast QCs per lane; cast the fast commit vote and
broadcast the fast block **only if every entry is `⊥`**; MVBA messages are
fed to the MVBA (it buffers them) but its sends are dropped; finalize **only on a
fast commit QC whose entries are all `⊥`** (formed or adopted), re-broadcasting
it as today. Everything else waits for `participate`:

- a fast block with a positive entry: no commit vote, no broadcast; retried on
  `participate`;
- any other finalization (positive fast QC, MVBA decision): held (first one
  wins; slot safety makes them agree) and finalized on `participate`;
- no `FallbackTransition`/`FallbackDecision` timers, no fallback vote, no
  `EnterFallbackCert` entry, no MVBA proposal.

`DummySlotConsensus`: `participate` is a no-op, a declined deadline votes as a
participating one does.

## 4. Node and configuration

`monad-mcp-node`: `slots_per_window` and `sync_boundary_slots` are replaced by
`open_lead` (default `propose_before_deadline`, 500 ms) and `concurrency`
(`B`, default chosen from `open_lead + Λ ≤ B·τ`). Deploy configurations are
updated. `NopAcs` disappears from the component type.

## 5. Simulator

Generic swarm code adapts to the new outputs. A scenario harness measures,
per node: finalization time and path per slot, open slots over time (opened −
completed), declines, fallback instances, messages sent. A partial-synchrony
network model delays (rather than drops) messages sent before GST until GST.

## 6. Changes made during implementation and evaluation

The first pass followed §1 to §5 above. An independent review and the
simulations then found the following. Each item says what changed and why;
where the change touches a rule of `FixedSchedule.md`, it says so.

### 6.1 Fixes

| Change | Why | Commit |
|---|---|---|
| The gate can start at a given slot (`GateConductor::resume`); a node starts at the first slot whose `start(s)` is not in the past | With `genesis` as the only constructor, a node started or restarted long after genesis declined every slot since genesis in one step: one instance and one broadcast per slot (about 864k after a day at 100 ms). Older slots are left to the catch-up jump, as the windowed Conductor did. A stand-in until a chain certificate and persisted state exist | `febc99432`, `40833acc9` |
| The `CapAdvance` jump counts the slots below the peer cap that are not completed locally, not the distance between caps | After a stall the backlog of declined slots finalizes empty in a burst (about 30 slots in 100 ms), so the peers' caps run more than `lag_threshold` ahead of a node that is still finishing one slot on the fallback path. The distance rule jumped that node past the slot (scenario F5, seed 7) | `e7bb75116` |
| `participate` acts on everything held: a fast block, a commit certificate, an enter-fallback certificate | A positive fast block formed from peers' votes before this validator's deadline was dropped on `participate` after the phase had moved, so the validator never commit-voted | `4f278d641` |
| A declined instance drops the MVBA's sends; the MVBA is still fed | The MVBA could answer a block request, a message outside the empty outcome (§2.2, Quiescence) | `4f278d641` |
| `SlotLifecycle::Declined`; the DA layer admits a slot on `Opened` or `Declined`, a declined one only below `cap + declined_slot_horizon` | The DA layer created slot state only on `Opened`, so the chunks of a declined slot were rejected, against §2.3 ("kept for recovering the proposal in any case") | `fd861d2ea` |
| The runtime's buffer of inputs for slots without an instance is bounded (`cap + 256`, 64 per slot) | It was unbounded per future slot | `92db222f4` |
| The default `B` documents that `Λ = 11Δ` assumes one MVBA view | B affects on-time opening and recovery, not safety | `3cc5dd3ad` |

### 6.2 Where the implementation departs from this design or from the rules

- **Late opening without a prior decline.** If `participate(late_by > 0)`
  reaches an instance whose deadline was never handled (a late timer), the
  instance declines first, then participates. §2.3 forbids recording after
  the deadline, so the vote is all-`⊥` either way.
- **Chunk release.** A declined slot asks DA to release its chunks when it
  participates, not at the deadline.
- **Whole outcomes, not per-proposer steps.** §2.2 allows a declined validator
  per-proposer `⊥` steps while another proposer's entry is positive. The
  implementation commit-votes and finalizes only outcomes that are `⊥` in every
  entry. This is a subset of the allowed steps and does not affect the bounds
  of §4.3 (case B has every entry `⊥`).
- **Chunks before the decline.** Chunks that arrive before the deadline of a
  slot the gate is holding back (neither opened nor declined) are still
  rejected by DA; pulls recover them after the decline. Keeping them needs DA
  to know the schedule.
- **Not implemented** (out of scope, §0): range messages, decryption shares,
  blocks, persistence of the decline vote, chain certificate.

### 6.3 What the evaluation showed

Simulations (`monad-mcp-cadence-sim`, `tests/eval_scenarios.rs`,
`tests/eval_stress.rs`; n = 4 or 7, τ = Δ = 100 ms, `open_lead` = 300 ms,
`B` = 14) against the windowed Conductor (W = 20, p = 16, NopAcs):

- Safety (agreement) holds in every run; at most `B` slots are open.
- Steady state, jitter, slow validators and fallbacks in steady state:
  identical to the windowed Conductor.
- After a global stall every overdue slot finalizes one round after GST,
  independent of the stall's length: 40 ms after a 3 s or a 10 s stall,
  against 80 and 240 ms (118 against 158 and 318 ms with spread arrival;
  260 against 300 and 460 ms with fallbacks in flight). 10 to 25 % fewer
  messages after GST.
- A validator that is cut off sends one all-`⊥` vote per declined slot (858
  extra messages for 30 s at n = 4). Range messages remove this.
- `B` must be generous: at `B` = 4 slow validators and fallbacks cost
  non-empty slots (16 against 250 positive slots with two validators at
  200 ms inbound). See the sweep in §6.4.
- A liveness issue of the MVBA that predates this change: with a one-way
  delay above the view timeout to a set of validators every quorum
  intersects, the fallback path never terminates (both protocols). Under the
  gate, later slots then finalize empty, and the log does not progress past
  the stuck slot.

### 6.4 Choice of `B`

Sweep (`tests/eval_b_sweep.rs`, ignored by default): `B` ∈ {2 … 50}, the
scenarios of §6.3, three seeds, and `open_lead` ∈ {100, 300, 500}.

With `L` the completion latency of slot `s − B` at a validator, measured from
its deadline, the gate opens `s` at `max(start(s), D_s − (B·τ − L))`. That
gives four regimes for a validator, and each threshold the sweep measured
matches them:

| Condition | Effect |
|---|---|
| `B·τ ≥ open_lead + L` | opens on time |
| `L + min_lead < B·τ < open_lead + L` | opens late; its proposal still ships with a shorter lead. No measured cost |
| `L ≤ B·τ ≤ L + min_lead` | participates, but the planner withholds its own proposal |
| `B·τ < L` | declines: votes `⊥` (handoff §9) |

- **Non-empty slots.** Their number depends only on the 2f+1 validators that
  make up a quorum staying out of the last two regimes. Each scenario reaches
  its plateau at `B` = 2 to 6 (τ = 100 ms). Below that, results collapse when
  the quorum needs slow validators: 2 of 86 non-empty slots at `B` = 2 with
  two validators at 150 ms inbound, against 86 at `B` ≥ 6.
- **No sweet spot.** No measured metric gets worse as `B` grows. Messages and
  fallbacks are unchanged. Steady-state open slots are
  `⌈(open_lead + L)/τ⌉` whatever `B` is. Live instances during a stall are
  set by the backlog, since declined slots hold an instance too.
- **What `B` bounds.** `B` bounds the participating instances: those that
  record chunks, seal, and run the MVBA. `B·τ` is also how much lag a
  validator tolerates before it declines and votes `⊥`.
- **Costs of a large `B` the simulator cannot show.** Concurrent MVBA
  instances before GST, local work, and memory per participating slot. If
  `B` exceeds `lag_threshold`, a node lagging by between `lag_threshold` and
  `B` slots may be jumped forward rather than decline; this case is untested.
- **`open_lead`.** It does not move the plateau. It must exceed
  `min_lead` + dissemination time: at `open_lead` = `min_lead` = 100 ms no
  proposal ships.

**Recommendation.** `B = ⌈(open_lead + Δ + ℓ_MVBA(k))/τ⌉`, with `k` the
number of failed MVBA views to absorb. In production (Δ = 150 ms, τ = 100 ms,
`open_lead` = 500 ms), assuming each failed view adds about 3Δ (not checked
against the MVBA's timer code):

| Fallback assumed | `B` |
|---|---|
| one good MVBA view | 22 (the current default) |
| one failed view | 26 |
| two failed views | 31 |

A range of 22 to 30 is recommended. Below about 8, losses begin under
fallbacks or slow validators.

### 6.5 Byzantine validators and production repeats

The simulator gained message repeats with production's semantics, Byzantine
validators, and a run of the §4.6 backlog attack (`tests/eval_attack.rs`;
branches `lars/mcp-sim/{partial-sync-network,output-metrics,repeats,byzantine}`
on `mcp-dev`, merged as `lars/mcp-sim/all`). The attacker is f validators
casting a signed positive vote for every slot, including slots they never
opened, and withholding their fast-path messages. During a 3 or 10 s stall,
one correct ⊥ vote per slot is held until GST + 1 s. Agreement held in every
run, on both protocols.

- **Fallbacks are bounded per moment, not in total.** Under the gate a
  declined slot never enters the fallback path. Once the prefix advances after
  GST, the gate opens the backlog in batches of up to `B`, and each such slot
  still holds 2f ⊥ votes and f positive ones until the held vote arrives. It
  then goes to the fallback path: 65 fallbacks for a 10 s stall at n = 4, at
  most 14 at once. This is the cost §4.6 states ("`K` fallback instances, at
  most `B` at a time") with the effective GST at the release of the held vote.
  It is not a safety issue.
- **The windowed Conductor is no better.** It saw fewer fallbacks (12) only
  because it drops messages for slots without an instance, so the forged votes
  for slots beyond its window were lost. An attacker that re-sends them every
  200 ms gets 47 to 52. Under the gate the backlog still finalizes sooner
  (1.02 against 1.2 s after GST), with more non-empty slots.
- **Equivocation.** Equivocating validators changed nothing on either
  protocol.
- **Repeats.** Production repeats changed no outcome in the cut-off and stress
  scenarios; they cost 5 to 19 % more messages.

**An issue of the gate with production's repeater.** After a 10 s stall that
drops messages (rather than delaying them), with repeats on, the gate
produces mostly empty slots for about twice as long as the windowed Conductor:
8 against 49 non-empty slots, with the backlog done 9.5 s after GST against
4.7 s (`a2_n4_stall10s_own`, seed 7). The mechanism:

1. The gate's decline votes go out punctually during the stall and are lost.
2. The repeater re-sends a message only once it is at least one interval
   (5 s) old, so the votes for the last slots before GST wait for a second
   tick.
3. Until those slots finalize, the prefix is stuck, and every newer slot is
   declined and finalizes empty.

The windowed Conductor avoids this because slots beyond its window cast
fresh votes when they open after GST. The proofs assume that a message sent
before GST is delivered by GST + Δ; a repeater with a 5 s interval provides
that only to within 5 s.

**Range messages close this gap.** A validator extends its range vote at
every deadline, and each extension re-sends, in one message, every ⊥ vote of
the range, including those lost in the stall. Short of ranges, the repeater
can re-send the votes of declined, unfinalized slots on a period of about Δ,
or at once when a peer is heard from again.

## 7. Range messages and range slots (second pass)

The first pass sent the decline votes and the empty commit votes per slot, and
created a slot instance for every declined slot. That is correct, but a stall of
`K` slots costs `K` instances at every validator and `K` messages per kind and
peer. Re-sending covers lost messages only in the per-slot form (§6.5, A2).
This pass implements spec §2.6 and hand-off §8, together with the "range slot"
encoding: slots that have only `⊥` traffic share one constant-size store.

### 7.1 Aggregate signatures over different messages

The existing `SignatureCollection` aggregates signatures over one common
message. A range certificate aggregates signatures over different ranges, so
the API grows a *mixed* form, limited to range encodings rather than arbitrary
data.

* **`spec::vote::SlotRange { start, end }`** is a half-open slot range, RLP
  `[start, end]`, with `start < end`. It never crosses an epoch boundary.
* **`RangeVoteDomain` and `RangeCommitDomain`** are new signing domains,
  `⟨range-vote, a, b⟩` and `⟨range-commit, a, b⟩`. Their bytes are
  `range_signing_bytes::<D>(range)`, which is `signing_bytes_of::<D>(&[a, b])`.
* **What a member of a collection signed** is either the certificate's own
  per-slot data or `Range(r)` under the range domain that the vote type
  allows. The collection lists the signers of its own data, then each
  distinct range with its signers. Signer sets are pairwise disjoint, and
  there is one aggregate signature.
* **`aggregate_mixed`, `verify_mixed(own_data, range_domain, slot)` and
  `try_aggregate_mixed`** sit beside the old calls, which become the
  no-range special case. `verify_mixed` checks the aggregate signature and
  that every range contains `slot` (D8). It returns the signers.
* **The vote types that a range may stand for.** `Entry::Negative` at
  `(x, j)` may be signed by a `RangeVote` containing `x`. A
  `FastCommitVote` that is empty at slot `x` may be signed by a
  `RangeCommit` containing `x`. Every other vote is per slot only.
  `IsVote::range_domain(&self)` defaults to `None`.
* **Multi-slot certificates** (`RangeFastBlock`, `RangeCommitQc`) hold only
  range groups. Each one certifies its `SlotRange` iff every slot in the range
  is covered by a strong quorum of the groups' signers.

**Verification cost.** The stub is not cryptographic, so it *meters* what
BLS would cost:
* a single signature costs 2 pairings;
* an aggregate over `k` distinct messages costs `k + 1` pairings;
* adding public keys and signatures is counted separately, as cheap.

The counters are thread-local in `monad_mcp_common::stub`
(`verify_stats()`, `reset_verify_stats()`), and the simulator reports them
per run. No bounding of the distinct ranges per certificate is attempted yet
("pay for the pairings"). Correct validators' ranges coincide up to clock
spread, so `k` is small in practice. The metering shows whether it is.

### 7.2 Messages

`CadenceMessage` gains a third variant, `Range(RangeMessage)`, which the
runtime handles. A range message is not slot-scoped.

| message | signs | stands for |
|---|---|---|
| `RangeVote { range, sig }` | `⟨range-vote, a, b⟩` | `Negative` at every lane of each slot in the range |
| `RangeCommit { range, sig }` | `⟨range-commit, a, b⟩` | the empty `FastCommitVote` of each slot in the range |
| `RangeFastBlock { range, sigcol }` | range-vote groups | the all-`⊥` `FastBlock` of each slot in the range |
| `RangeCommitQc { range, sigcol }` | range-commit groups | the empty `FastCommitQc` of each slot in the range |

**The sender's ranges.**
* *The validator's own vote range* is the run of slots it has declined,
  `[a, b)`, from the first decline after it last opened a slot before that
  slot's deadline, up to the latest decline. Declines are contiguous, because
  the gate opens slots in order.
* *The validator's own commit range* is the latest run of slots that it
  declined, does not hold an instance for, and knows an all-`⊥` fast block
  for.
* *Extension.* At each extension, the validator re-signs and re-sends the
  whole range to every peer. A `⊥` said twice is one vote, so a lost message
  is covered by the next one (A2).
* *Fast block and certificate.* A validator that forms a `RangeFastBlock` or
  `RangeCommitQc` covering slots it has not yet certified broadcasts the
  certificate, as in the per-slot path.
* *Pacing.* `range_send_every` (default 1 slot) lets the evaluation trade
  vote latency against messages.

### 7.3 The range store (receiver state)

`RangeStore` lives beside `SlotManager` in the runtime, per epoch:

* **Signatures kept.** For each validator it keeps at most `K = 4` range votes
  and `K` range commits whose end is above the cap. A range contained in
  another range from the same validator is dropped. When the limit is
  reached, the range starting furthest from the cap is evicted (§7.7). A
  range that would be evicted at once is rejected before its signature is
  checked.
* **Certificates kept.** It keeps at most `K` received certificates of each
  kind, with the same eviction. A certificate over slots this validator
  certified already is not verified.
* **Memory.** The store is `O(n·K)` regardless of the length of a stall, and
  it is pruned on cap advance.
* **Coverage.** The signers that cover slot `x` are the validators with a kept
  range containing `x`. Coverage changes only at endpoints, so it is computed
  over the sorted endpoints. The work is per range, not per slot.

A slot `x` is **in the range region** if it is declined by this validator, at
least the cap, and has no instance. For region slots:

* Strong-quorum coverage by range votes, or a kept `RangeFastBlock`
  containing `x`, makes the all-`⊥` fast block known. The validator then
  extends its own commit range and, if it formed the certificate itself,
  broadcasts the `RangeFastBlock`.
* Strong-quorum coverage by range commits, or a kept `RangeCommitQc`
  containing `x`, finalizes `x` as empty. The runtime outputs
  `Finalized(x, S::empty_finalization(ctx))`, and the conductor records the
  completion as for any finalized slot. A certificate formed here is
  broadcast.
* Slots above the latest decline are not acted on. Their range messages stay
  in the store and take effect when the slot is declined, which is the
  per-slot behaviour of dropping messages for slots without an instance,
  minus the loss.

### 7.4 Materialization

A slot instance is created (materialized) when:

1. the gate opens the slot, which is unchanged; or
2. a per-slot message arrives for a declined slot `x` with
   `cap ≤ x < max(cap, finalized + 1) + materialize_horizon`. The horizon
   defaults to `B + lag_threshold`. DA inputs do not materialize a slot (see
   §7.7).

**What is dropped.** Per-slot messages for region slots beyond the horizon are
dropped, as messages for slots without an instance are today. This is safe and
does not lose honest progress, for two reasons:
* correct validators only open slots below their own `cap + B`;
* a validator whose cap lags by `lag_threshold` jumps.

**The bound.** At most `materialize_horizon` instances exist, whatever a
Byzantine sender does. This is the bound on Byzantine-triggered
materialization.

**Seeding.** A materialized region slot is seeded in this order:
1. its own decline (`handle_deadline`);
2. its own range commit, if this validator range-committed `x`. This is
   taken from the validator's own record, not from the bounded store;
3. every kept range vote and range commit containing `x`, as per-slot votes
   with range signatures;
4. the all-`⊥` fast block, from a kept certificate, one sent here, or one
   formed from the kept range votes;
5. every kept commit certificate containing `x`;
6. `participate`, if the gate opened it.

The instance's own commit vote is the range commit when the range commit
already covered `x`, so it casts no fallback vote. While an instance exists, incoming range messages
containing `x` are fed into it as well. Certificates that the instance forms
may then mix per-slot and range signatures.

### 7.5 Test-only API for Byzantine senders

Constructors that bypass the honest code paths are behind
`#[cfg(any(test, feature = "test-utils"))]`, named `*_for_test`, and documented
as such. They cover:
* `BatchVoteMsg`;
* `FallbackVoteMsg`;
* the MVBA messages;
* the range messages.

They replace the simulator's RLP-mirror forgery.

### 7.6 Results

The simulator evaluation (`eval_scenarios`, `eval_stress`, `eval_attack`)
was run on this branch with ranges (the default) and without them
(`EVAL_RANGES=off`, the per-slot baseline). Each run reports its costs:
* verify counts and pairings;
* per node: the most live instances, the largest range store, slots
  materialized, slots finalized without an instance, and the range messages
  of each kind sent.

Pairings are comparable only between these two configurations, because both
verify each vote signature once (§7.7).

All 95 runs are safe in both configurations, and ranges never finalize fewer
slots. Over all runs, ranges send 12% fewer messages (964k against 1091k) and
cost 26% fewer pairings (1.88M against 2.55M).

| run | config | msgs | pairings | max instances | overdue max |
|---|---|---|---|---|---|
| `s2_global_10s` | per-slot | 9312 | 18600 | 101 | 40 ms |
| | ranges | 5340 | 10264 | 14 | 40 ms |
| `a2_n4_stall10s_other` | per-slot | 11175 | 24804 | 101 | 9540 ms |
| | ranges | 7449 | 11640 | 15 | 4760 ms |
| `a2_n4_stall3s_other` | per-slot | 6369 | 16452 | 31 | 6760 ms |
| | ranges | 6405 | 10452 | 15 | 6760 ms |
| `s3_cutoff_30s` | per-slot | 21312 | 39000 | 301 | 20 ms |
| | ranges | 21333 | 37846 | 14 | 20 ms |
| `f2_slow1_n4_1500_b14` | per-slot | 5538 | 10966 | 16 | – |
| | ranges | 5556 | 10182 | 14 | – |

These runs use n = 4. The largest range store in any run is 16 messages
(n = 7), well within its `O(n·K)` bound.

In the 10 s Byzantine stalls (A1, A2), more slots finalize on the fast path
(177 against 33 positive slots in `a2_n4_stall10s_other`), and the overdue
time halves.

The remaining message overhead is at most 1–2%. It occurs in short A2 stalls
and with slow validators (F2, F3), where a range vote goes out beside the
per-slot messages of slots that are also opened. Before the commit range
covered the materialized slots, the 3 s A2 stall sent 20% more messages
(7629 against 6369).

### 7.7 Implementation notes and deviations

* **Uniform certificates only.** A received or formed `RangeFastBlock` or
  `RangeCommitQc` must be uniform: every group contains the whole range. Then
  `fast_block_at` and `commit_qc_at` give the per-slot certificate of every
  slot in the range, so an empty region slot finalizes as
  `SlotFinalization::Fast` with that certificate. No new `FinalizationData`
  variant is needed. Coverage segments are formed per range and are uniform
  by construction.
* **The horizon** is measured from `max(cap, highest finalized slot + 1)`,
  not from the cap. A cap held back by a few missing slots does not jump,
  because the jump counts missing slots rather than distance. Measured from
  the cap, the horizon then excluded slots that a peer could still certify.
  This was found by `repeats::a_short_partition_heals_through_repeats`. The
  bound is still `materialize_horizon` past the finalized frontier.
* **DA inputs do not materialize.** They are buffered, as for any slot without
  an instance, and replayed if the gate opens the slot. A declined slot's
  instance votes `⊥` whatever it holds. Materializing on DA inputs doubled the
  per-slot `⊥` votes of a cut-off node.
* **Covered deadline.** A materialized slot that the own range vote already
  declines is seeded with `handle_covered_deadline`. That records the `⊥`
  vote without sending a per-slot one, because the range vote is that vote.
* **The own commit is the validator's own record.** `materialize` adopts the
  own range commit whenever `own.committed` holds the slot, even when the
  store evicted it; the bounded store is not consulted for this. Without that,
  attacker-split pieces could evict the own commit and its fast block. The
  instance then stayed in the vote phase and, opened late, cast a fallback
  vote after a commit vote. The regression test is
  `a_range_committed_slot_casts_no_fallback_vote_after_eviction`.
* **The commit range covers materialized slots that committed empty.** An
  instance reports `committed_empty()` once its commit vote is cast and is the
  empty one. The own commit range then holds the slot instead of splitting
  there, and such an instance of a range-declined slot sends no per-slot
  commit vote. The range never holds a slot whose instance commit-voted
  otherwise or has not voted yet.
* **Flush at the end of the instant.** Range sends are decided right away but
  sent from a timer at `now`. A burst of range messages, such as the backlog
  of a stall at GST, then gets one commit extension and one certificate per
  run, not one per message. A queued certificate that another queued one
  contains is not sent.
* **Resend.** Every own range message is kept until each of its slots is
  finalized here:
  * the last extension of each vote run;
  * each commit run and piece;
  * each certificate formed here.

  Each message is re-sent on its own, never merged across an opened slot,
  once it was last sent `range_resend` ago (default 5 s). Range messages
  carry no repeat QoS, because the repeat layer is per slot. The timer stops
  when nothing is outstanding and no growth is unsent. The regression test is
  `a_lost_final_extension_of_an_earlier_run_is_resent_until_final`.
* **Eviction keeps what the cap waits on.** A full store evicts the range
  starting furthest from the cap, and of those the shortest. The lowest
  unfinalized slots are the ones the finalized prefix needs. When the cap
  passes them, room frees up for the next range, which the sender's resend
  brings back. A Byzantine sender crowds out only its own per-validator
  entries. Among certificates it can crowd out only with valid ones, which
  certify real slots, and a certificate that contains them displaces them.
* **Signatures verified once.** A vote pool verifies each signature when it is
  admitted. A tally then aggregates what the pool holds without verifying
  again. A vote with a bad signature is not recorded, so it takes no voter's
  place. A range signature that the runtime verified for its message enters
  each pool through `add_verified_vote`. This applies with ranges on and
  off.
* **Closed slots as runs.** The slot manager keeps its closed slots as runs,
  and finalization from ranges skips them. A stall that finalizes without
  instances costs one run, not one entry per slot, while one slot holds the
  cap.
* **Per epoch.** The store is keyed by the validator index of the range's
  epoch. A range never crosses an epoch boundary, but a store that holds
  ranges of two epochs must be split per epoch. This is a TODO in
  `range_store.rs`.
* **`RuntimeConfig.ranges`** (default on) switches the whole mechanism off,
  for A/B evaluation. Range messages from peers are still handled.
* **Repeated range signatures.** Feeding a range vote or range commit to an
  instance skips the lanes where the voter already voted. Each extension
  re-sends the whole range.
* **Byzantine tests in the simulator.** The Byzantine senders use the
  `*_for_test` constructors (feature `test-utils`). Range messages need none,
  because `RangeVoteMsg::new_signed` signs any range. Two Byzantine tests in
  `tests/byzantine.rs` cover:
  * a range-spam sender, with disjoint small ranges, then ranges over the
    whole epoch and past it;
  * a materialization flood during a stall.

### 7.8 Against the windowed Conductor (NopAcs)

**What was compared.** Every suite was run on both sides: `eval_scenarios`,
`eval_stress`, `eval_attack`, `repeats` and `byzantine`.
* *This branch:* the gate with ranges, `B = 14`, `open_lead = 300 ms`.
* *The baseline:* `lars/mcp-sim/all` (e88ac0af2), the windowed Conductor as
  implemented today, with the same simulator features: `W = 20`,
  `sync_boundary = 16`, `lag_threshold = 20`, and `NopAcs`. This is the
  configuration `monad-mcp-node` runs.

**The baseline is not the paper's Conductor.** Its deadline agreement is
degenerate, in two ways:
* `NopAcs` sends no messages and decides the validator's own proposal.
* The proposal is always the window's natural deadline,
  `D_0 + first_slot·τ` (`deadline_agreement.rs`, "TODO: compute next
  deadline using at").

So no deadline is ever moved, and `MedianAcs` would decide the same value.
The baseline is the genesis schedule, opened window by window. Window `w+1`
opens once the completion cap passes slot 16 of window `w`.

**How the baseline recovers from a stall.** Its open slots decline at their
deadlines. After GST they finalize empty or through the fallback path. The
next window opens with deadlines that have already passed, and the cycle
repeats. A validator that falls `lag_threshold` behind a peer's cap jumps,
as in the gate. The difference measured here is therefore:
* window-granular opening against per-slot opening;
* range encoding against per-slot encoding.

It is not ACS-based rescheduling against a fixed schedule. A Conductor that
reschedules after a stall, so that it resumes with fresh deadlines instead of
a backlog, has not been compared because it does not exist in the code.

The 76 scenarios the two sides share are matched by name. The stress runs map
to their `_b14` variants. All runs are safe on both sides.

**Totals over the shared scenarios.**

| | original | gate + ranges | change |
|---|---|---|---|
| slots finalized | 38070 | 41901 | +10% |
| non-empty slots | 23226 | 23868 | +3% |
| consensus messages | 856119 | 784494 | −8% |
| fallbacks | 1705 | 1203 | −29% |
| most open slots per node | 24 | 14 (B) | |

**Representative runs (n = 4 unless noted).**

| run | msgs | fallbacks | overdue max | recovery | p99 latency |
|---|---|---|---|---|---|
| `s2_global_10s` | 9312 → 5340 | 0 → 0 | 240 → 40 ms | 200 → 0 ms | 40 → 40 ms |
| `a1r_n7_stall10s_other` | 32538 → 21552 | 260 → 55 | 1200 → 360 ms | 1200 → 0 ms | 40 → 40 ms |
| `a2_n4_stall10s_other` | 11346 → 7449 | 6 → 6 | 4960 → 4760 ms | 5000 → 0 ms | 3000 → 40 ms |
| `a2_n7_stall3s_other` | 20862 → 21342 | 10 → 10 | 6800 → 6760 ms | 6900 → 0 ms | 4840 → 40 ms |
| `f3_slow2_n4_500_60s` | 13296 → 40674 | 0 → 0 | | | 1000 → 520 ms |
| `s3_cutoff_30s` | 20454 → 21333 | 0 → 0 | 20 → 20 ms | 0 → 0 ms | 40 → 40 ms |

In `f3_slow2_n4_500_60s` the original protocol finalizes 60 slots and the gate
2340. The extra messages come from the extra slots finalized.

**Where the gate is better.**
* In every stall and attack scenario it sends fewer messages and needs no
  more fallbacks, with recovery 0 ms against 0.1–6.9 s.
* With two slow validators (F3, 500–1500 ms) the original protocol stops
  after 60 slots. The gate keeps finalizing (300–2340 slots), with more
  messages because it finalizes more.

**Where it is worse.**
* `r1_s4_cutoff_drop_1s` (one validator cut off for 1 s with message loss):
  * 440 slots finalized against 445;
  * 20 slots closed unfinalized against 15;
  * recovery 1400 ms against 1000 ms.

  The result is the same with ranges off, so it comes from the gate's
  catch-up jump and not from ranges.
* About 2–3% more messages in short A2 stalls with n = 7 and in the long
  cut-offs (S3, S4). There a range vote travels beside per-slot messages of
  slots the others have opened.

**Verification cost.** The baseline has no verify metering, so pairings are
compared only with ranges on and off on this branch (§7.6): 26% fewer with
ranges. The largest number of distinct messages in one aggregate verify is
reported per run as `max_messages_per_aggregate`. Across all runs it is at most 2:
one range plus one per-slot message, so a range certificate costs at most 3
pairings to verify.
