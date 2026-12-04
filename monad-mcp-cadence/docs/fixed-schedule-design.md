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
