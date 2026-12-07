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
