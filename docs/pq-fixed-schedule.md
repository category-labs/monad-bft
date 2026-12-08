# Quantum Cadence on a fixed slot schedule: implementation design

Status: specification of the prototype implemented in `monad-pq-chorus` and `monad-pq-node`
on branch `lars/pq/fixed-schedule` (base `mcp-dev-pq-claude`). Authority for the rules:
`quantum-cadence` (Lean), branch `fixed-schedule-witnesses`, `docs/FixedSchedule.md`. The
baseline it replaces is described in `docs/pq-cadence.md`.

Sections 1 to 10 give the architecture and the decisions; section 11 records where the
implementation lives and how it refines them. Findings are in
`docs/pq-fixed-schedule-findings.md`, the evaluation in `docs/pq-eval-fixed-schedule.md`.

## 1. What changes

Today the PQ client runs the classic `CadenceRuntime<QuantumChorus, CadenceConductor<NopAcs>>`:
windows of 100 slots opened by the cap, about 120 slots in flight, catch-up by an unsigned,
trusted `CapAdvance` jump that leaves gaps in the ledger. There is no signature-free ACS and no
`FinalizedUpTo` (deviations D5/D13 of `pq-cadence.md`).

The fixed schedule replaces all of that with three rules:

```
schedule   D_s = D_0 + s·τ            start(s) = D_s − lead      (lead defaults to max(Δ, L + skew))
gate       open s at the first time at which  now ≥ start(s),  every smaller slot is open,
           and the validator has halted in every slot ≤ s − B      (⇔ s < cap + B)
decline    at D_s, if s is not open: cast the ordinary all-⊥ vote; from then on take only the
           steps of the empty outcome and of the halting gadget
range      every all-⊥ vote, all-fast-⊥ path vote and empty Finalized cast at or after the
           deadline, in an opened or a declined slot alike, travels in the sender's range of
           that kind: one message per run of consecutive slots; a range is an encoding of
           per-slot messages
```

Decline is control flow only: it decides which steps a validator may take in a slot, not how
its messages look. A vote with every entry ⊥ is the same message whether the slot was opened
or declined (the specification has one per-slot row for both), and it goes out in the same
range.

`cap` is the length of the contiguous prefix of slots the validator has **halted** in, opened or
not. Slots are 0-based, as in the code and in Lean.

No `monad-mcp-*` crate is modified. The classic runtime, conductor, `NopAcs`, windows,
`CapAdvance` and `lag_threshold` are no longer used by the PQ crates.

## 2. Architecture

A PQ-side runtime `FixedScheduleRuntime` (in `monad-pq-chorus`, module `schedule/`) replaces
`CadenceRuntime` + `SlotManager` + `Conductor`. It owns

- the **gate** (`schedule/gate.rs`): pure state machine, `step(now)` returns slots to open and
  slots to decline and the next alarm;
- the **slot instances** (`QuantumChorus`), which exist only for slots that are *opened* and not
  yet halted, or *materialized* (see 4.3);
- the **decline book** (`schedule/book.rs`): the instance-less state of all slots at or above
  the cap, kept as interval sets;
- the **outcome log**: the finalized meta-block of every slot, emitted to the node in slot order
  without gaps;
- **retransmission** of ranges and the status-driven serving of `Finalized` (section 6).

It presents to the node the same kind of interface as `CadenceRuntime` (`receive`,
`handle_input`, `handle_due`, `next_due`, outputs with sends, local outputs and lifecycle
events), so the node, the DA crate and the ledger change as little as possible.

### 2.1 Slot states

For a slot `s ≥ cap`, from the validator's point of view:

| state | meaning | who handles messages |
|---|---|---|
| future | `now < D_s`, not opened | nothing; messages dropped (the validator is not active) |
| opened | gate opened it; instance exists | the instance |
| declined | `D_s` passed unopened; own all-⊥ vote cast | the book; an instance only if materialized |
| passive | boot-guarded (section 7): no own vote ever | the book, gadget only |
| halted | 2f+1-quorum of matching `Finalized` seen | nothing; outcome is in the log |

Transitions: future → opened (gate, before `D_s`), future → declined (deadline), declined →
opened (gate, late: the instance continues from the declined state with its vote cast),
any → halted. An opened slot never takes the decline path (finding F-C2-1): within one
`step(now)` the gate opens first and declines second.

## 3. The gate

State: `next_open` (every smaller slot is opened), `next_decline` (every smaller slot is opened
or declined or passive), `cap`, and the halted set above the cap.

`step(now)`:
1. while `start(next_open) ≤ now` and `next_open < cap + B`: open `next_open`. A slot that is
   already halted is opened as a no-op (it is complete at once). Otherwise an instance is
   created (4.2).
2. while `D(next_decline) ≤ now`: if the slot is not opened, decline it (or mark it passive).
3. alarm at `min(start(next_open) if next_open < cap + B, D(next_decline))`.

The gate is re-stepped whenever the cap advances (eager opening). Completion of a slot = halted
and opened; the gate needs only `cap`.

`B` is the gate width. It defaults to the proven bound, the least value with
`lead + Λ ≤ B·τ`, where `Λ = 9Δ + ℓ_fb`, `ℓ_fb = (9k + 5)Δ`, `k = f + 1` (round-robin Coda
leaders): `B = ⌈(lead + Λ)/τ⌉`, 86 / 230 / 1 184 at n = 8 / 32 / 190 with Δ = 200 ms,
τ = 100 ms, lead = 400 ms. It is configurable. `B` bounds the open instances, and with them
memory (at most `B` instances, at most `B` in Coda). A configured `B` must satisfy
`B·τ ≥ lead + Δ`; below it a slot that halts only at its deadline opens its successor `B`
slots on too late for proposals, and every later slot stays empty (FS-18). What a stall costs
does not depend on `B` (§6).

## 4. Declined slots

### 4.1 The book

For every validator `v` the book keeps three interval sets over slots `≥ cap`:

- `V[v]`: slots for which `v` sent an **all-⊥ vote** (range or per-slot),
- `P[v]`: slots for which `v` sent an **all-fast-⊥ path vote**,
- `F[v]`: slots for which `v` sent **Finalized(empty)**,

and a sparse per-slot tally of non-empty `Finalized` messages (one per sender and slot).
`V[me]`, `P[me]`, `F[me]` are the validator's own all-⊥ messages: those of the slots it
declined and those its opened instances cast (§5). The rules below never act on a slot with
an instance, so the own sets count only where the slot was declined.

Rules, evaluated by sweeping interval endpoints, for a slot `s` that is declined and not opened:

1. *path vote*: `|{v : s ∈ V[v]}| ≥ strong` ⟹ add `s` to `P[me]`.
2. *fast-finalize empty*: `|{v : s ∈ P[v]}| ≥ strong` ⟹ finalize `s` empty, add `s` to `F[me]`.
3. *gadget*: `weak` matching `Finalized` for `s` (empty: from `F`; non-empty: from the tally)
   ⟹ finalize that meta-block and send `Finalized` for it; `strong` matching ⟹ halt.

`weak = f + 1`, `strong = ⌈(n + f + 1)/2⌉`, the thresholds `QuantumChorus` uses.

A passive slot runs only rule 3 and never adds to `V[me]` or `P[me]`.

This is exactly the set of steps the specification allows a validator that only declined. It
relies on the specification's weaker delivery premise: positive votes and path votes that are
not all-fast-⊥ for a declined, unopened slot are dropped. A vote that is ⊥ in some lanes only
is dropped as well.

Bounds. Ranges are clipped to `[cap, last slot with D_s ≤ now + skew]`; a correct validator
never declines before the deadline, so nothing above that is owed. Each sender is limited to
`MAX_INTERVALS` intervals per kind; beyond that the interval furthest above the cap is evicted
(the sender retransmits). Everything below the cap is trimmed.

### 4.2 Opening a slot

- not declined (the normal case, before `D_s`): create the instance, `participate` / `propose`.
- declined, not halted: create the instance, mark the own all-⊥ vote as cast and, if `s` is in
  `P[me]` / finalized, seed the own path vote and the finalized outcome; inject the book's
  entries for `s` (votes, path votes, `Finalized`) as already-verified per-slot messages; then
  `participate` with the time already elapsed since `D_s`, so that the `D+Δ` and `D+2Δ` gates
  are computed against the fixed deadline. From here the instance handles the slot; the book
  keeps receiving ranges and forwards the part that covers `s` into the instance.
- halted: nothing to do.

The instance must never send a message that conflicts with what the book already sent for the
slot. This is an invariant the tests check.

### 4.3 Non-empty outcomes without opening

When rule 3 finalizes a non-empty meta-block for an unopened slot, the validator needs the
proposals behind the roots. The runtime then *materializes* an instance in declined mode (not
participating) seeded as in 4.2; it performs the existing finalize side effects (pin, pull
roots and headers) and halts through the gadget. It never votes positively, never enters Coda.
Materialized instances are not counted against `B` (they are not open).

### 4.4 Coda only in opened slots

A declined, unopened slot has no fallback step. Only opened slots reach Coda, so at most `B`
Coda instances run at a time. Coda's view timer is a fixed `5Δ` local timer, which meets the
(T-bounded) premise; this must stay true (no back-off).

## 5. Messages

New wire messages, outside the per-slot `PqSlotMessage` routing:

```
RangeVote      { sender, from, to, sig }     all-⊥ Vote for every slot in [from, to)
RangePathVote  { sender, from, to, sig }     all-fast-⊥ PathVote for every slot in [from, to)
RangeFinalized { sender, from, to }          Finalized(empty) for every slot in [from, to)
Status         { sender, cap }               retransmission hint, not trusted for safety
```

`RangeVote` and `RangePathVote` are signed under their own domains over `(kind, from, to)`.
`RangeFinalized` is unsigned, as the per-slot `Finalized` is today (authenticated-channel
assumption, `pq-cadence.md` §6.1); the proposal's "one signature each" for `Finalized` applies
once per-slot `Finalized` is signed.

A range counts as the sender's per-slot message for every slot it covers. Per-slot and range
forms are interchangeable at the receiver: an all-⊥ per-slot `Vote` for a slot without an
instance enters `V`; a range covering a slot with an instance is injected into it. A sender
that has an all-⊥ range and a different per-slot vote for the same slot has equivocated; the
instance's existing conflicting-vote evidence covers it once both reach an instance.

A validator sends every all-⊥ vote, all-fast-⊥ path vote and `Finalized(empty)` it casts at
or after a slot's deadline as a range, whether it declined the slot or opened it: an opened
slot that votes ⊥ at its deadline (no chunk of any lane arrived), path-votes fast-⊥ at every
index, or finalizes the empty meta-block adds the slot to its own run of that kind like a
declined slot does. A vote with a root at some index, a path vote with any other entry, a
non-empty `Finalized`, and every Coda message stay per slot. On every extension it signs and
broadcasts the maximal own interval that contains the new slots, in the same runtime input in
which the message is cast (no added latency), one signature per kind and grown run for
everything cast in that input (covering earlier losses). Before the deadline an all-⊥ message
is possible only in a slot without an occupied lane; it stays per slot, so a range never
reaches a slot whose deadline has not passed.

## 6. Retransmission and catch-up

- **Ranges.** Every `retransmit_interval` the validator rebroadcasts its merged `V[me]` and
  `P[me]` intervals at or above its cap. After a stall of `K` slots this is one message per
  kind, not `K`; the opened slots' all-⊥ messages are in the same runs, so it does not depend
  on `B` either.
- **Open slots.** Each opened, unhalted slot retransmits its own per-slot messages (votes with
  a root, path votes that are not all-fast-⊥, non-empty `Finalized`, Coda) as in the classic
  runtime, with the per-slot backoff of `pq-cadence.md` D27 (on by default, see §11). What its
  ranges carry it does not repeat. In a stall only the few slots that had proposals when it
  began have such messages, so a stall costs one range vote per deadline plus their
  per-slot messages at the backoff limit, whatever `B` and the stall length (FS-17).
- **Status.** Every `status_interval` a validator broadcasts `Status{cap}`. A validator that
  receives `Status{c}` with `c` below its own cap sends that peer, at most once per
  `serve_interval`, its `Finalized` for slots `[c, c + W)`: empty runs as `RangeFinalized`,
  non-empty slots as per-slot `Finalized`. `W` is at least `2B`.
- **No trusted jump.** `Status` only schedules retransmission. A validator that is behind
  finalizes and halts every slot through the gadget on `strong` matching `Finalized`, so its
  log has no gaps. This replaces `CapAdvance`, `lag_threshold` and the repeater's
  `certificate_retention` rule.
- The outcome log needed to serve `Finalized` is retained for `finalized_retention` slots; a
  validator further behind than that needs state sync, which is out of scope.

Catch-up of an all-empty backlog is one round. Catch-up of `K` non-empty slots takes about
`K / W` rounds of `serve_interval`: the proven `Λ` counts message delays, not volume. The
evaluation measures this.

## 7. Restart

Nothing is persisted. A slot is opened no earlier than `start(s)`, so a restarted validator can
have voted only in slots with `start(s) ≤` crash time `≤` boot time. The boot guard therefore
marks exactly the slots with `start(s) ≤ boot + skew` passive (gadget only, no own vote, no
decline) and takes part normally from the first later slot. This replaces the window-based
guard of about two windows (20 s on `mcp_test`) by `lead + skew`. The guard lives in the
runtime, not in the router. A node booting at genesis has no passive slots.

## 8. Node integration

- `Lifecycle::Opened` keeps its meaning for DA, transaction ingress and the planner; it is also
  emitted for materialized instances where DA needs the slot. A slot must be open at every
  validator before any proposer seals for it, so `lead ≥ L + skew` (planner seal lead L, clock
  skew bound `skew`); the default lead is `max(Δ, L + skew)` with `skew` defaulting to Δ, and a
  smaller configured lead is warned about. With `lead = L`, a proposer whose clock runs ahead
  sealed before the receivers had opened the slot, and DA dropped its chunks (FS-25).
- `ChainGate` becomes the in-order finalized prefix of the outcome log.
- Config: `slot_interval`, `genesis_deadline`, `lead`, `concurrency` (`B`), `status_interval`,
  `serve_interval`, `serve_window`, `finalized_retention`; the window parameters,
  `lag_threshold` and the window-based checks go.

## 9. Properties checked in tests and simulation

From the Lean checklist (`fixed-schedule-witnesses`):

- safety: logs of correct validators agree position by position; no gap; blocks numbered alike;
- gate: at most `B` slots opened and not halted; a slot is opened only with all smaller opened;
- quiescence: nothing sent for a future slot; for a declined, unopened slot only the all-⊥
  vote, the all-fast-⊥ path vote and `Finalized`; Coda only in opened slots;
- no own conflicting messages across book and instance;
- punctual decline: by `D_s` every correct validator has opened or declined `s`;
- timing after GST: every slot halted by `max(GST, D_s) + Λ`; every slot with
  `start(s) ≥ GST + Λ` opened on time; a correct proposer's root included from then on.

Scenarios the Lean witnesses do not cover and the simulation must: a stall longer than `B`
slots with catch-up at GST; mixed slots (some decline, some participate, fallback); Coda view
changes during catch-up; Byzantine range-versus-per-slot conflicts; a Byzantine positive vote
in every backlog slot; `Status` abuse; restart and late join.

## 10. Deviations from the classic implementation (`lars/mcp/fixed-schedule-impl`)

| classic | here | why |
|---|---|---|
| range logic inside the shared `CadenceRuntime` | a PQ runtime; classic crates untouched | ranges and decline do not fit the `Conductor` trait |
| unsigned `CapAdvance` jump, holes in the log | status-driven `Finalized` serving, gadget only | a jump is trusted and skips slots |
| own range re-signed and resent per slot | merged ranges on retransmission | a cut-off node saves nothing otherwise |
| range resend and repeater as two mechanisms | one retransmission owner (the runtime) | |
| nothing on restart beyond resuming at the next start | schedule-based passive slots | a vote before the crash can only be in a started slot |
| several unrelated horizons | one: `[cap, slots with D_s ≤ now + skew]` | |
| `B` < `lag_threshold` interplay untested | no `lag_threshold` | |
| N-delivery: a halted slot keeps re-sending to laggards (spec) | a halted slot stops retransmitting; laggards ask with `Status` (lag > 2Δ) and are served up to W slots at once (R-8) | the repeater cost 25× `Finalized` per slot in steady state; serving is paid only when someone lags |

## 11. Implementation notes

The runtime lives in `monad-pq-chorus/src/schedule/`: `gate.rs`, `interval.rs` (`IntervalSet`,
`KeptRanges`, `quorum_cover`), `message.rs` (ranges, `Status`, the `FixedScheduleWire`, i.e. the
`CadenceMessage::Conductor` arm), `book.rs` (`DeclineBook`), `timers.rs` and `runtime.rs`
(`FixedScheduleRuntime`). The declined and passive slot modes are in `slot/mod.rs`
(`QuantumChorus::not_participating`, `participate`, `inject_vote`, `inject_path_vote`). Findings
are in `docs/pq-fixed-schedule-findings.md`.

Deviations from and additions to the sections above:

- §4.1: the per-sender bounds are 8 kept ranges per kind (the one starting highest is evicted)
  and `2W` slots in the non-empty `Finalized` tally (the highest slot is evicted). Self-sent
  ranges are never inserted from the network.
- §4.2: a slot opened exactly at its deadline (lead 0, or a cap advance at `D_s`) is opened
  normally, with the deadline handled at once. Within one gate step, opening comes before
  declining.
- §4.3 / §8: a materialized instance is reported as `Lifecycle::Materialized`, not as `Opened`.
  The node must treat it like `Opened` for DA.
- §6: retransmission also covers `F[me]` (FS-15). `Status` goes out only while the deadline of
  the own cap is more than `status_lag = 2Δ` past, at most every 2Δ (FS-11); a peer serves it
  at once (`serve_delay = 0`, FS-4), at most once per `serve_interval` per peer, from the
  retained log only (`W = max(2B, 1024)`, FS-21; retention `max(W, 4096)`). Optional
  `finalized_repeats` (default 0) re-broadcast the own `Finalized` after a halt.
- §6 retransmission backoff (FS-17): the per-slot backoff of the slot instances
  (`pq-cadence.md` D27, `QuantumConfig::retransmit_backoff_limit`, node `[quantum]
  retransmit_backoff_limit`), **on by default**: after 3 firings without progress the interval
  doubles up to the limit, default 2Δ; a limit equal to `retransmit_interval` turns it off.
  The runtime adds one rule: any progress (a peer message that re-arms a backed-off chain in
  any instance, or a book decision) resets the chain of every instance, because the chains of
  a stalled slot fire in phase at every node. Range retransmission and `Status` are not backed
  off. Price: after GST a slot that stalled before it may wait up to limit − Δ for its first
  new message, beyond the premise (re-delivery within Δ) on which Λ and B rest; Λ and B are
  not changed for it.
- §3 / §6 horizon (R-4): the horizon is `first_start_after(now + skew)`, the slots that
  *start* within the skew, not only those with `D_s ≤ now + skew`. Ranges, all-⊥ votes and
  `Finalized` for them are kept in the book. Other per-slot messages (positive votes, path votes, Coda) for a
  slot the gate may still open (≥ max(next decline, next open)), from validators only, wait in
  a buffer of at most 64 per sender. They are replayed at the open and dropped when the slot is
  declined or passive. Nothing is sent for a buffered message: a node that is not active stays
  silent. `receive` handles the message before stepping the gate (R-9).
- §4.1 (R-5 / R-6): the book inserts per-slot `Finalized` only in [cap, cap + W)
  (`BookLimits::window`) and decides nothing beyond it; the non-empty tally is incremental. A
  `RangeFinalized` reaches an opened instance only if the book admits the run and the instance
  lacks that sender's `Finalized`. `settle` drains only the instances touched since the last
  drain. Failed signature checks are remembered (R-12) with the cache of the slot instances
  (`RejectedChecks`: keyed digests of sender and message under a random per-instance key, the
  oldest forgotten when full): 256 per slot instance, and 4 096 in the runtime for the
  signatures it checks itself (range votes, and per-slot votes of declined slots that go to the
  book). A resent bad signature costs a hash, not a verification.
- §4.4 / §9: "at most `B`" holds for the runtime's state between two inputs: opened and not
  halted slots (`Gate::opened_unhalted`, checked by the swarm monitor) and Coda instances (a
  subset of them, `RuntimeStats::max_coda`). Within one input the runtime may halt the cap
  slot, open slot `cap + B` and start its Coda; the node hands out the step's messages before
  its lifecycle outputs, so an observer of the output stream sees that slot's Coda message
  before the halt and the `Opened` (FS-24).
- §3 B (R-10): Λ = 9Δ + ((T + 4)k + 5)Δ with T = `coda_timeout_deltas`, which is the
  proven (9k + 5)Δ at T = 5.
- §8 DA retention (FS-23): the node keeps a closed slot's proposals and chunks
  max(`[da] completed_slot_retention`, `finalized_retention`) slots below the cap, so every
  slot that is served as `Finalized` can also be served as payload. That costs about 4.3 × the
  committed payload bytes per retained slot. A slot released with unresolved lanes (empty
  payload in the ledger) is logged and counted (`PqNode::payloadless_slots`).
- §7: the restart cap is the end of the contiguous log (the node: its ledger), in the node and
  in the swarm harness (R-11). If a restart cap below the log's end is
  given, the slots between the two are finalized again and must agree; the swarm monitor checks
  this.
- §9: the swarm monitor (`tests/common/monitor.rs`) checks every item except the post-GST timing
  bounds. The scenarios check those directly: openings at `start(s)` and the fast path after a
  heal or a reboot. Punctual decline is checked as "declined exactly at `D_s`", which holds
  because alarms are exact in simulation.
- Book-finalized empty slots emit `Final` without per-slot path votes (FS-5), and so does an
  opened slot finalized empty on the fast path after its deadline: its all-fast-⊥ path votes
  are ranges, and the covering `RangePathVote`s are the proof (§12).
- §5 all-⊥ messages of opened slots (FS-17): an instance created by the runtime
  (`PqSlotContext::bot_in_ranges`) does not broadcast an all-⊥ vote, an all-fast-⊥ path vote
  or `Finalized(empty)` cast at or after the deadline; it reports a `BotCast` and the runtime
  adds the slot to `V[me]` / `P[me]` / `F[me]`. Declines, the book's rules and these casts are
  collected for one settle round of the runtime input and signed and broadcast together at its
  end, one signature per kind and grown run, before any later gate step or materialization
  reads the signatures; the signed range is handed back to the instance as its own vote (path
  vote), and its own `Finalized(empty)` counts in its gadget at once. The instance's
  retransmission chain still runs, without a message, for the re-pulls of DA it carries. A
  range retransmission at the instant the same run was just broadcast is skipped, and the
  periodic step settles the gate before retransmitting, so a run that grows at a deadline goes
  out once. Evidence reads the range form: `PartialDissemination` lists all-⊥ voters as
  `negative_ranges` and counts them toward its threshold (a decliner's ⊥ cannot be told from an
  opened slot's and counts too; the lemma presumes a timely slot, which no correct validator
  declines), and `VoteDump` carries `range_votes` and `range_path_votes`. Conflicts between a
  range and a per-slot vote of one sender are `ConflictingRangeVote` /
  `ConflictingRangePathVote`; an instance keeps the first of the two.
- Known open liveness holes: FS-1 / R-2 (f + 1 simultaneous restarts, or one restart plus f
  silent validators, which needs persistence) and FS-2 (an inert slot). Open protocol items:
  R-1 (unauthenticated `Finalized` / `RangeFinalized` / `Status`; options in the findings doc)
  and R-7 (the boot guard trusts the wall clock).

## 12. Open points

- **Certificates for empty slots.** `PqEvent::Final` of a slot finalized empty from ranges
  lists only the per-slot path votes it holds, not the covering `RangePathVote`s (FS-5). A
  consumer that needs a certificate for such a slot needs those ranges. A range of ⊥ votes
  is described by two numbers, `⟨range-vote, a, b⟩`, and needs no proof per slot: a third
  party checks it for slot `x` by `a ≤ x < b` and one signature.

## 13. Notes for future work

Not part of the proposal in its current form.

- **Bundle signatures.** If one signature ever covers votes *with content* for several slots,
  and such signatures are used in certificates handed to other parties, each slot needs a
  Merkle proof of its vote against the signed root; that is still cheaper than a post-quantum
  signature per slot. Local certificates and equivocation evidence do not need it: the
  receiver holds the whole signed message.
- **Targeted resends.** Resend a range or a slot's messages only to peers that show a lack of
  them, instead of broadcasting every retransmission.
- **Catch-up from fewer servers.** Serve `Finalized` to a laggard from a stake-sufficient set
  of nearby peers (f + 1 for weak, 2f + 1 for strong) instead of all n − 1, and the payload
  from a few; today every peer serves the same window (FS-21).
