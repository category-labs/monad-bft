# The fixed slot schedule

This document describes the fixed slot schedule of Quantum Cadence as it is implemented in the
component architecture (`monad-pq-api` and the `monad-pq-*` crates). It replaces the windowed
conductor of `monad-pq-cadence`. The specification is `docs/FixedSchedule.md` in the
`quantum-cadence` formalization; the findings of this implementation are in
`docs/pq-fixed-schedule-findings.md`, the analysis of epochs in
`docs/pq-fixed-schedule-epochs.md`. Finding ids of the form F-… and P-… are defined in
`docs/pq-node-api/findings.md`; ids of the form FS-…, R-… and PF-… in
`docs/pq-fixed-schedule-findings.md`.

Notation: Δ is the message delay bound, τ the slot interval, n the number of validators, T the
total stake. A *quorum* is a set of validators with stake above ⌊2T/3⌋, a *small quorum* one with
stake above ⌊T/3⌋ (with equal stake: n − f and f + 1). ⊥ is "no proposal" on a lane. The *empty
outcome* of a slot is the metablock that is ⊥ on every lane.

## 1. The rules

Slots are numbered from 0. Slot s has the deadline `D_s = D_0 + s·τ` and the start
`start(s) = D_s − lead`, both on the validator's own clock. `D_0`, τ and `lead` are
configuration and equal at all validators. A validator keeps a *cap*: every slot below it is
halted. `B` is the gate width.

1. **Open.** A validator opens slot s at the first time at which `now ≥ start(s)`, every smaller
   slot is opened, and `s < cap + B`. An opened slot runs the protocol of the paper (Alg. 1:
   votes, path votes, fast path, Coda, halting gadget).
2. **Decline.** At `D_s`, a slot that is not open is *declined*: the validator casts the ordinary
   all-⊥ vote for it. In a declined slot it takes only the steps that lead to the empty outcome
   and the steps of the halting gadget: it never votes for a root, never casts a path vote other
   than all-fast-⊥, and takes no part in Coda.
3. **Range.** An all-⊥ vote, an all-fast-⊥ path vote and a `Finalized` of the empty outcome that
   are cast at or after the slot's deadline, in an opened slot as in a declined one, travel in a
   *range message*: one message of the sender for a run of consecutive slots. A range is an
   encoding of the per-slot messages of its slots, nothing more.

Three orderings are part of the rules:

- Within one step the gate opens before it declines, so a slot whose start and deadline have
  both passed and that the gate admits is opened (late), not declined.
- A received message is handled before the gate steps. A halt that arrives at exactly `D_s` can
  therefore open a slot that would otherwise be declined.
- No slot is declined before `D_s` on the local clock.

A declined slot may be opened later, when the cap admits it. It then takes part again (including
Coda), but its vote stays the all-⊥ vote it cast when it declined.

What the rules give: the slot number is a function of time, so a stall of any length produces no
gap in the slot sequence, every slot of the stall is decided (empty), and the first slot whose
start lies after the heal is proposed and decided on time. The cost of a stall is constant in
its length for memory and for retransmission, because the backlog is held and sent as ranges.

## 2. Where the parts live

| Part | Component / crate | What it does |
|---|---|---|
| Schedule and gate | Cadence, `monad-pq-cadence/src/gate.rs` | `Schedule {genesis_deadline, slot_interval, lead}`; `Gate` opens and declines, tracks the cap and the halted slots above it |
| Slot instance | Cadence, `src/slot/chorus.rs` | Alg. 1 for one opened slot, with a declined mode and the hand-off of late empty-outcome messages to ranges |
| Decline book | Cadence, `src/book.rs`, `src/interval.rs` | the declined slots as interval sets per sender and kind; rules 1 to 3 of §5 with stake-weighted sweeps |
| Runtime | Cadence, `src/runtime.rs` | composes gate, instances and book; signs and sends ranges; persistence; recovery |
| Range messages | `src/message.rs` | `RangeVote`, `RangePathVote`, `RangeFinalized` as variants of `CadenceWireMsg` |
| Retransmission | Network, `monad-pq-net/src/repeater.rs` | repeats every Cadence message until `CapAgreed`; a newer range replaces the older range of its run and the ranges of its kind inside it |
| Catch-up beyond repeats | Chain Sync, State Sync (`monad-pq-sync`) | chain votes and `ChainCert`, metablock and proposal pulls; State Sync past its reach |
| Configuration | `monad-pq-node/src/config.rs`, table `[pq]` | clock skew, lead, gate width, book window; validation |

Cadence has no window agreement and no wire message of its own for the schedule: the schedule is
configuration, and the cap comes from the local halts and from `ChainCert` (F-conductor-cap,
F-no-conductor-msg). There is no status or serving protocol inside Cadence; a validator that is
behind is served by the repeater and by Chain Sync (§8).

## 3. Slot states

For one validator, a slot at or above the cap is in one of these states.

| State | Meaning | Holder |
|---|---|---|
| unknown | the epoch handle does not cover the slot; nothing is done for it (§3.2) | — |
| future | neither opened nor declined yet | — |
| opened | the gate opened it; a participating instance exists | instance |
| declined | the deadline passed while it was not open; own all-⊥ vote cast | book |
| materialized | declined, then a small quorum sent a non-empty `Finalized`; an instance in declined mode runs the halting gadget for it | instance (declined mode) |
| declined, opened late | declined, then the gate opened it; the instance participates with the all-⊥ vote | instance |
| halted | the validator saw a quorum of matching `Finalized` (in the instance or in the book), or a chain cert passed the slot | gate |

Transitions:

```
future ──start(s), gate admits──▶ opened ──────────────────────────────▶ halted
future ──D_s, not open────────▶ declined ──book: quorum of Finalized(⊥)─▶ halted
                                declined ──small quorum, non-empty──▶ materialized ─▶ halted
                                declined ──gate admits──▶ opened late ─────────────▶ halted
any state below a chain cert's cap ───────────────────────────────────▶ halted (jump)
```

A slot that a chain cert passes while it is future is neither opened nor declined: the validator
sends nothing for it.

### 3.1 The gate

`Gate` holds the schedule, `B`, the cap, the set of halted slots above the cap, and two cursors:
`next_open` (every slot below it is opened or was passed by a jump) and `next_decline` (every
slot below it is opened or declined). One step at time `now`:

1. open slots while `next_open < cap + B` and `start(next_open) ≤ now`;
2. decline the slots from `max(next_decline, next_open)` up to the first slot whose deadline is
   after `now`.

`halt(s)` records a halt and advances the cap over the contiguous halted prefix. `jump(c)` sets
the cap to at least `c` for a chain cert and moves both cursors up to it. The gate's next alarm
is the earlier of the next start it could open at and the next deadline. The slot at the cap is
always openable unless the epoch handle does not know it (§3.2), so the gate cannot deadlock on
slots it knows (argued; the monitor checks "openable and not opened" after every call).

The cap used by the gate is `max(contiguous halted prefix, agreed cap)`, where the agreed cap is
the cap of the last `ChainCert`. The number of slots that are opened and not halted is at most
`B`. Materialized slots are not opened by the gate and are not counted against `B`
(PF-N1 in the findings).

### 3.2 Slots the epoch handle does not know

A slot for which `EpochHandle` has no validator set or no proposer set is neither opened nor
declined, and the book decides nothing for it. The gate holds a *limit*, the first such slot
(`Gate::set_limit`): it opens and declines only below the limit, and its alarm does not count
the slots at or above it. The runtime finds the limit before every gate step (`Runtime::bound`):
it looks up the slots from the gate's next slot to open up to the horizon of §6, each slot once
per handle, and stops at the first one the handle does not know. A received range is clipped at
the limit, and a per-slot message for a slot at or above it is dropped, so nothing is counted or
kept for such a slot. A slot that is unknown stays unknown until a new handle arrives
(`CadenceInput::Epoch`, `Runtime::set_epoch`): the limit is then searched again and the gate
continues with the ordinary rules, so the slot is opened late or declined late, never with a
guessed validator set. No slot is skipped, since a skipped slot would leave a gap in the log.

With the static epoch component (`monad-pq-epoch`) the handle covers every slot and the wait
never happens in a node. It is the hook for rule 4 of the epochs analysis
(`docs/pq-fixed-schedule-epochs.md`), which is otherwise not built. Test:
`scenarios::a_slot_out_of_bound_is_neither_opened_nor_declined` (a proposer schedule with a hole
at one slot; a later handle without the hole resumes all validators).

## 4. The slot instance in declined mode

An instance (`QuantumChorus`) is either *participating* or in *declined mode*. It is created
participating when the gate opens a slot the validator has not declined; participating with a
fixed all-⊥ vote when the gate opens a declined slot; and in declined mode when the book
materializes a slot. In declined mode the instance

- casts no vote (the all-⊥ vote is in the own vote range already);
- casts only the all-fast-⊥ path vote, and only from a quorum of ⊥ on every lane;
- finalizes on the fast path only the empty metablock;
- does not speculate, does not compute a clean set, does not adopt, and drops Coda messages;
- runs the halting gadget for any metablock: a small quorum of matching `Finalized` finalizes
  it, a quorum halts.

Positive votes and path votes other than all-fast-⊥ that arrive for a slot in declined mode are
dropped. The specification allows this: its delivery premise for declined validators is the
weaker one.

DA pins and the data deadline of Step 3 follow from this. A participating instance pins every
*candidate*, a root with a small quorum of positive votes, with its voters, beside the root of
its own vote, until DA resolves it or the slot halts. Its path vote waits for DA on a lane with
an unresolved root until the data deadline `D_s + 2Δ` at most; from then on such a lane gets the
fallback entry ⊥. The all-⊥ votes of ranges are votes as any other: a range that reaches an open
instance late is handed to it and its rules run again. An instance in declined mode holds no positive vote of
another validator, so it has no candidate, pins none, and its all-fast-⊥ path vote waits for no
data. A metablock with a root that it finalizes through the halting gadget is pinned with the
senders of the matching `Finalized`. At its halt every instance, in either mode, tells DA for
every lane which proposal stays wanted (`Halt`), and pins each finalized root that DA has not
resolved with every validator. A slot that the book halts never had an instance and never
pinned anything, so it owes DA nothing. After a restart the pins are sent again: that of the own
vote at once, those of the candidates as the votes of the others arrive again by their repeats.

When an instance casts an all-⊥ vote, an all-fast-⊥ path vote or an empty `Finalized` at or
after the slot's deadline, it does not emit a per-slot message. It hands the slot to the runtime
(`PqSlotOutput::Ranged(kind)`), which adds it to the own range of that kind. Before the
deadline, and for every other content, the per-slot message is sent as before.

A late-opened instance is seeded with the book's entries of the other validators for its slot
and with the own entries (`DeclineSeed`), so a message counted in the book is counted in the
instance, and no own message is cast twice.

## 5. The decline book

The book holds, for the slots at or above the cap, three interval sets per validator `v`:
`V[v]` (all-⊥ votes), `P[v]` (all-fast-⊥ path votes), `F[v]` (`Finalized` of the empty
outcome), fed by range messages and by per-slot messages of the same content. It also holds a
sparse tally of non-empty `Finalized` per slot. The own sets `V[me]`, `P[me]`, `F[me]` are the
validator's own messages of these kinds, both those of declined slots and those its opened slots
cast at or after their deadline; they are what the range messages encode.

For a slot that is declined, has no instance and is not halted, the book applies these rules.
They are all the steps of Alg. 1 that a validator may take in such a slot.

| Rule | Condition | Step |
|---|---|---|
| 1 | a quorum of stake in `V` | own all-fast-⊥ path vote (into `P[me]`) |
| 2 | a quorum of stake in `P` | finalize the empty metablock on the fast path: own `Finalized(⊥)` (into `F[me]`), commit with `CommitPath::Fast` |
| 3a | a small quorum of stake in `F` | finalize the empty metablock: own `Finalized(⊥)`, commit with `CommitPath::HaltingGadget` |
| 3b | a small quorum of stake in non-empty `Finalized` of one metablock | materialize: an instance in declined mode takes the slot over |
| 3c | a quorum of stake in `F` | halt: `Completed`, the gate records the halt |

The rules are evaluated as sweeps over the interval sets (`weighted_cover`): the result of a
rule is a set of runs, and the work depends on the number of runs, not on the number of slots.
The thresholds are the same stake thresholds that the slot instances use (P-quorum, F-quorum).
A validator counts once per slot and kind: the runs of a sender are disjoint, range form and
per-slot form land in the same set, and the first message of a sender for a slot and kind is
kept across the book, the early buffer and the instance (F-dedup-first). In particular a sender
that sends an empty and a non-empty `Finalized` for one slot counts in one tally only.

The book weighs one validator set, that of the epoch at start (F-book-validators). This is
exact with the static epoch component and must change with epochs
(`docs/pq-fixed-schedule-epochs.md` §5.3).

The book verifies nothing and keeps no signatures. For a received range the runtime asks two
questions: whether the book would take something from it (`admits`), and which instances among
the slots it covers hold no message of that sender and kind (`QuantumChorus::lacks`). If neither
wants it, the range is dropped unverified; otherwise its signature is checked once, it is handed
to each of those instances, and it is inserted into the book if the book admits it
(`Runtime::receive_range`). Delivery to instances therefore does not depend on the book: a run
beyond the book's bound of 8 still reaches the open slots it covers (PF-2;
`runtime::tests::a_range_the_book_does_not_admit_still_reaches_an_open_instance`).

Bounds: at most 8 runs per sender and kind (a ninth run drops the highest one); non-empty
`Finalized` are kept for `[cap, cap + W)` only, the first per sender and slot, at most 2 048 per
sender; the book decides nothing at or beyond `cap + W`, where `W` is the book window.

## 6. Messages and signing

`CadenceWireMsg` gains three variants. A `SlotRange` is half-open and not empty.

| Message | Content | Signed | Encodes, for every slot s in the range |
|---|---|---|---|
| `RangeVote {range, sig}` | `[5, from, to, sig]` | yes, domain `"\x0epq-chorus-rv1\n"` over the range | the sender's all-⊥ vote in s |
| `RangePathVote {range, sig}` | `[6, from, to, sig]` | yes, domain `"\x0epq-chorus-rp1\n"` over the range | the sender's all-fast-⊥ path vote in s |
| `RangeFinalized {range}` | `[7, from, to]` | no | the sender's `Finalized` of the empty metablock in s |

The domains differ from those of the per-slot vote and path vote, so no signature can be moved
between the two forms. `RangeFinalized` is unsigned like the per-slot `Finalized`
(F-cadence-unsigned); see §12.2 for what that costs.

A received range is clipped to `[cap, horizon)`, where the horizon is the first slot whose start
is after `now + clock_skew`: a correct sender cannot have cast a late message for a later slot.
It is also clipped at the first slot the epoch handle does not know (§3.2).
The signature is checked once for the range as received. Failed checks are remembered as digests
of (sender, message) in a first-in-first-out memory (`src/rejected.rs`, `FailedChecks`): 4 096
entries in the runtime, for ranges and for messages of slots without an instance. When it is
full the oldest entry is forgotten, so the newest failures are always remembered and a resent
bad signature costs a hash. A slot instance has a memory of its own, 8 digests per sender,
also first in first out. The memory decides whether a check is
made, never what it returns.

The component contract scopes every message to one slot. A range is scoped to its last slot
(F-range-scope): the repeater then drops it exactly when the agreed cap has passed every slot it
covers.

## 7. Sending and retransmission

After every entry point the runtime *settles*: it drains the instances that were touched,
evaluates the book, steps the gate (open, then decline), and repeats until nothing changes. Then
it signs and sends, once per kind and per run that grew, the own range from the start of the run
to its end. During a stall this is one `RangeVote` per deadline, to every validator; after the
heal the whole backlog of a validator is a constant number of messages per kind. No message
waits for a batch: a range is sent in the step in which its newest slot's message is cast, which
is the instant at which that slot's per-slot message would have been sent, and no timer collects
slots into a range (`Runtime::settle`, `Runtime::send_ranges`).

Cadence does not retransmit. Every message goes to Network with `RepeatUntil::CapAdvanced`, and
the Network repeater repeats it until `CapAgreed` passes its slot (F-repeat), backing off without
progress (F-repeat-backoff). For ranges the repeater has one addition (F-repeat-supersede): a
message may carry a *repeat key*, `(kind, first slot of the run)`. A keyed send removes, among
the pending entries with the same recipients,

- the entry with the same key (the run grew at its end), and
- every entry of the same kind whose key starts later and that is filed at or below the slot of
  the new message. A range is filed under its last slot (§6), so these are the ranges of the
  kind that lie inside the new one: what a run that grew at its start, or two runs that merged
  when the slot between them finalized empty, leave behind.

An entry that carries the same message again replaces nothing and keeps its repeat clock. A run
therefore has one live message, the newest, however it grew; the load of repeats does not grow
with the length of a stall. Own runs are trimmed at the agreed cap by whole runs only and never
shrink, so a newer range always contains every range it replaces.

What remains, and is a deviation from the specification's reading "one message alive through
the window" (argued, not proven):

- A range that grows every τ is replaced before its first repeat. Each slot is then covered by
  a succession of ranges, each sent at least once and the last one repeated.
- The rule compares recipients. Ranges go to the validators of their last slot; with the static
  epoch component that set is always the same. With validator sets that change, a range sent to
  another set would not be replaced and would repeat until the agreed cap passes it.
- A keyed send scans the pending entries (PF-9).

The messages of opened slots are per-slot messages and repeat as before. A validator that
restarts sends its own ranges again in full.

## 8. Catch-up

A validator can be behind for three reasons: it was cut off, it started late, or it restarted.
Three mechanisms bring it back, in the order of how far behind it is.

1. **Repeats and the halting gadget.** While the others have not agreed on a cap above the
   slots it misses, their per-slot `Finalized` and their `RangeFinalized` are still repeated. A
   small quorum of matching `Finalized` finalizes a slot at the validator, a quorum halts it:
   in an instance, in the book for empty slots (rule 3), or through materialization for
   non-empty ones. The payloads of a materialized slot are pulled by DA after its `Opened`.
2. **Chain Sync.** Validators send chain votes for the prefix they have committed. A chain
   vote is a range: it covers every slot below its cap. A validator sends one vote for the tip
   its log reached in one step, also when that step chained a run of slots (the empty slots of
   a healed stall), and only its highest vote is in repeat. A `ChainCert` forms at the highest
   cap of the validator's own chain that a quorum of stake votes at or beyond, each with a
   vote that matches the validator's chain at the vote's own cap, or at a cap and hash that a
   quorum votes for exactly (F-cs-cumulative). Cadence takes its cap as the agreed cap: the gate
   jumps, instances and book entries below it are dropped, `CapAgreed` is emitted. The slots
   below the cap are filled by Chain Sync's metablock and proposal pulls and committed with
   `CommitPath::ChainSync`. Because the majority's repeats end at its own `CapAgreed`, a
   validator cut off for longer than the latency of a cert is served by Chain Sync alone
   (F-repeat-minority); in the node scenarios this is the case for every cut-off backlog, also
   a short one (PF-N2).
3. **State Sync.** Past Chain Sync's reach (3 000 slots) State Sync takes over, as before.

**Why a chain cert is an admissible halting route.** The specification halts a slot at a
validator on a quorum of matching `Finalized`, and it treats a cumulative message as its
sender's per-slot `Finalized` for every slot it covers, leaving the binding of the content to
the implementation. A chain vote at cap c carries the hash of the log below c, so it is its
sender's `Finalized` for every slot below c with the metablock the hash fixes. The hash chains
the metablock hashes, so a vote at a cap c' above c fixes the log below c as well: two votes
match below c if they are for the same cap and hash, or if the receiver holds a chain that
hashes to each of them at the vote's own cap. A `ChainCert` at cap c is a quorum of stake in
chain votes at c or beyond that match below c in this sense, hence a quorum of matching
`Finalized` for every slot below c, and the jump is the strong step of the halting gadget for
all of them at once. A vote that the receiver cannot compare with a chain it holds counts only
for its own cap and hash.
The slots the jump passes are halted and were neither opened nor declined, which the gate rule
permits (a halted slot is never opened). This is an argument by reduction; chain votes and chain
certs themselves are not in the formal model.

## 9. Persistence and restart

What is written (keys `PersistKey::Slot(s)` and `PersistKey::Conductor`, F-persist-key):

| Value | Content | Written |
|---|---|---|
| `SlotPersist` | the own vote, path vote, adopted metablock, `Finalized`, the halted flag and Coda's state of one slot with an instance | when the instance changes it |
| `ConductorPersist` | the agreed cap and the own ranges: `V[me]`, `P[me]`, `F[me]`, and the runs the book finalized on the fast path and halted | at the end of a call in which any of it changed, as one value |

Outputs are released only when the persists of the same call are durable (the persist gate,
F-persist-gate): a range message, a commit or a lifecycle event leaves Cadence after the
conductor value that states it.

Write order within one call, and why every torn prefix is safe:

1. Slot records precede the conductor value. If the conductor write is lost, the record is
   authoritative: at recovery an all-⊥ message in a record whose slot is past its deadline is
   added to the own range of its kind, so it is sent again as a range with the same content.
2. On a chain cert, the conductor value with the new agreed cap precedes `Forget{below: cap}`:
   `Runtime::handle_chain_cert` only notes the cap to forget, and the settle emits the
   `Forget` after the conductor value. If the `Forget` is lost, recovery drops the records
   below the agreed cap itself. The other order would allow a restart without the records and
   without the cap, in which the validator would cast all-⊥ votes over slots that hold its
   positive votes (PF-1).
3. A conductor value written by the windowed conductor (the agreed cap alone) still decodes, as
   one with empty own ranges (`persist::tests::the_value_of_the_agreed_cap_alone_decodes`); a
   value cut inside the own ranges does not decode.

The test `tests::a_restart_from_every_prefix_of_a_call_sends_no_conflicting_message` restarts a
copy of one validator from every proper prefix of the writes of every call that writes
something, in a run with declines, materializations, halts that move the cap, late openings,
book finalizations and chain-cert jumps, and lets the monitor check that the copy sends nothing
that conflicts with what the validator sent before.

**Restart** (F-fixed-schedule-restart). Nothing but the recovered values survives. The gate
starts from the agreed cap and the persisted halts and opens and declines again what the time
and the cap allow. Then:

- A slot in the own vote range is declined, whatever the clock says. If the gate opens it, its
  instance carries the all-⊥ vote.
- A slot with a record is rebuilt as an instance with its own messages, in declined mode until
  the gate opens it.
- A record *shows participation* if it holds an own vote with a root, a path vote that is not
  all-fast-⊥, an adopted metablock or Coda's state (`Runtime::participated`); a declined or
  materialized slot has none of these. The gate had opened such a slot before the crash, and
  every slot below it. At recovery the gate therefore opens again every slot up to the highest
  one whose record shows participation, whatever the clock reads (`Gate::reopen`), as far as
  the cap admits (below `cap + B`) and below the first unknown slot (§3.2). These slots
  participate at once and count against `B` as before the crash. Without this a clock that is
  behind after the restart would keep them in declined mode, where votes with roots and Coda
  messages are dropped (PF-6;
  `tests::a_restart_with_a_clock_behind_reopens_the_slots_it_took_part_in`).
- A slot with a record that was only declined resumes Coda only if the gate opens it again
  (PF-15).
- The commits and completions of the slots at or above the agreed cap that the book had decided
  are replayed (F-recover-replay). The replay clips the own runs at the agreed cap, so its
  cost does not depend on how far below the cap a run starts. `Opened` is announced again for
  every rebuilt instance.
- The own ranges are sent again in full; the repeater kept none of them.

**Why there is no boot guard.** A design without persistence must keep a restarted validator
silent in every slot it may have voted in, and must decide by the wall clock which slots those
are; that removes its votes from quorums (a restart beside f silent validators stalls the chain
for good) and trusts the clock for safety. Here the question "did I vote in s, and what" is
answered by the records and the own ranges, which are durable before the messages are sent. A
restarted validator therefore takes part in every slot at once, sends no second, different
message, and does not consult the clock for that. A clock that is behind after the restart
delays openings and declines; it cannot produce a conflicting vote.

## 10. Lifecycle events and commits

Cadence is the only origin of `SlotLifecycle` (F-lifecycle-origin).

| Slot | `Opened` | Commit | `Completed` |
|---|---|---|---|
| opened on time or late | when the gate opens it, with deadline `D_s` | from the instance, any path | at the halt |
| declined, decided by the book | none | the empty metablock, `Fast` (rule 2) or `HaltingGadget` (rule 3a) | at rule 3c |
| materialized | when the book materializes it | the non-empty metablock, `HaltingGadget` | at the halt |
| passed by a chain cert | none | none from Cadence; Chain Sync commits it (`ChainSync`) | none |

- Every slot that Cadence decides commits, the empty ones included, because Chain Sync's log is
  dense (F-cs-dense): slot s is emitted only after every slot below it. A slot commits before it
  completes, and at most once per incarnation.
- A commit carries no certificate, for an empty slot as for any other: certificates are local
  counts (F-cert-local). A consumer that wants a proof that a slot finalized empty needs the
  range messages that cover the slot from senders with the threshold's stake. Each is two
  numbers (the bounds of the range) and, for `RangeVote` and `RangePathVote`, one signature
  over them, however many slots it covers; `RangeFinalized` is unsigned (§6), so only range
  votes and range path votes can serve as evidence for a third party. No such proof is
  assembled or exported today.
- `Opened` is emitted once per slot and incarnation. DA drops everything for a slot that is not
  opened, so a declined slot costs DA nothing, and a materialized slot gets its payloads only by
  pulls after its `Opened`.
- `CapAgreed{cap}` comes from a `ChainCert` above the last one, `ExecAgreed` from a `StateCert`
  (F-statecert). Local halts move the gate's cap but close nothing: repeats end at `CapAgreed`.
- Proposing takes no schedule: it seals a slot from its `Opened` event, and a transaction is
  not a message of the node (it enters at the mempool's ingress, F-tx-ingress), so a stall
  moves no transaction between validators.

## 11. Configuration

The `[pq]` table of the node configuration; τ, Δ and the seal lead `L`
(`proposal.propose_before_deadline`) come from the shared configuration.

| Field | Default | Meaning |
|---|---|---|
| `clock_skew_ms` | 2Δ | the bound on how far two correct clocks are apart that the node is configured for; enters the default lead and the horizon of §6 |
| `lead_ms` | `max(Δ, L + clock_skew)` | `lead`: a slot opens this long before its deadline |
| `concurrency` | `⌈(lead + Λ)/τ⌉` | the gate width `B` |
| `book_window` | `max(2B, 1024)` | `W`: the book decides nothing at or beyond `cap + W` |

`Λ = 11Δ + ((T_c + 5)·k + 5)Δ` bounds the time from a deadline to the halt after GST (derived
below; `CadenceConfig::halt_bound_deltas`). `T_c = 4` is Coda's view timeout in Δ (fixed and not
backed off), so `Λ = (16 + 9k)Δ`. `k` is the largest number of consecutive Coda views without a
correct leader, plus one (`CadenceConfig::views_to_a_correct_leader`). The leader of view
`v ≥ 1` is the validator with index `(v − 1) mod n`, the same in every lane and every slot; the
dummy view 0 has no leader. So as many consecutive views can have a faulty leader as there can
be faulty validators. The faulty validators hold so little stake that the others are a quorum,
that is at most ⌊(T − 1)/3⌋. `k` is therefore one plus the largest number of validators whose
stake together is at most ⌊(T − 1)/3⌋, which is the length of the longest such prefix of the
stakes in ascending order. With equal stake this is `f + 1` with `f = ⌊(n − 1)/3⌋`; with unequal
stake it can be larger: one validator with 70 % of the stake and nine with the rest give `k = 10`
(PF-3; `cadence::tests::equal_stakes_give_f_plus_one_views`,
`cadence::tests::a_heavy_validator_leaves_more_faulty_leaders_than_the_count`). The node
computes the default from the stakes of its validator set.

Examples, computed from the formulas above and not measured (equal stake, Δ = 200 ms,
τ = 100 ms, L = 200 ms, hence clock skew 400 ms and lead 600 ms; Λ = (16 + 9k)Δ):

| n | f | k | Λ | B = ⌈(lead + Λ)/τ⌉ | W = max(2B, 1024) |
|---|---|---|---|---|---|
| 4 | 1 | 2 | 6.8 s | 74 | 1 024 |
| 32 | 10 | 11 | 23.0 s | 236 | 1 024 |
| 190 | 63 | 64 | 118.4 s | 1 190 | 2 380 |

**The derivation of Λ.** The specification has `Λ = 2Δ + d_tot + ℓ_Q` with `d_tot = 3Δ` and
`ℓ_Q` the halting latency of a slot once every correct validator takes part. If no correct
validator takes part before `max(GST, D_s) + 2Δ`, the slot ends empty within `3Δ` (the declined
mode waits for no data); otherwise all take part within `d_tot` of the first. This part is the
specification's and does not depend on Coda or on Step 3. In the formal model
`ℓ_Q = 4Δ + ℓ_fb`, so its constant is `Λ = 9Δ + ℓ_fb = (14 + 9k)Δ`, 2Δ below the one of this
implementation; `(14 + 9k)Δ` is the formal model's bound and not a default of the code. The
protocol rules and their machine-checked proofs are maintained in the separate Quantum Cadence
formalization repository (`quantum-cadence`), not in this one. Here `ℓ_Q = 4Δ + ℓ_fb + 2Δ` is
derived from the slot consensus and from Coda as they are implemented, with
`ℓ_fb = ((T_c + 5)·k + 5)Δ = (9k + 5)Δ` Coda's latency. That gives `Λ = (16 + 9k)Δ`, the
value of the configuration, without slack.

Before Coda. Let every correct validator take part by `t` and `P = max(t, GST, D_s)`:

| By | What holds at every correct validator |
|---|---|
| `P` | it has cast its vote: at `D_s`, when it declined, or at once when it opened the slot late |
| `P + Δ` | it holds every correct vote. A root that correct validators with a small quorum of the stake voted for is a candidate and is pinned with all of them |
| `P + 2Δ` | it has sent its path vote: the round is over at `D_s + Δ` with the votes of a quorum, and a lane that still waits for DA gets the fallback entry ⊥ at the data deadline `D_s + 2Δ ≤ P + 2Δ` |
| `P + 3Δ` | it holds every correct path vote and accepts their entries and has a clean set on every lane. If it has not finalized, it adopts and gives Coda its input. For the root of a correct fast entry this needs DA: the root has a quorum of votes, so it is a candidate at every correct validator by `P + Δ`, and DA decodes it by one pull and its answer |
| `P + 4Δ` | it has given Coda its input, or it has halted. A validator that finalized before its clean sets were complete gives its input only when a Coda message of another validator arrives (`docs/pq-node-api/findings.md` P-fallback-on-demand). If no correct validator gave its input by `P + 3Δ`, all of them have finalized by then, each holds the `Finalized` of the others Δ later, and all halt. Otherwise the first Coda message of a correct validator that gave its input reaches every other one by `P + 4Δ`, and that one has its clean sets since `P + 3Δ` |

Two premises are the base's and are not checked here: DA answers a pull within one round trip
after GST, and a small quorum (by stake) of correct holders is enough to decode.

Coda. One instance runs per lane; the instances are independent, share the leader of a view
number and send their messages of one step in one message. Let `T0 ≤ P + 4Δ` be the time from
which every correct validator takes part and has given its input, and `W` the highest view of a
lane that a correct validator entered by `T0` (0: none). The rules are those of
`monad-pq-coda`: a validator sends SAFE for a value on a quorum of CANDIDATE or a small quorum
of SAFE, and enters a view on a quorum of SAFE; it casts VOTE-1 for the leader's proposal, or
for the value it entered with `T_c·Δ` after its entry, or `2Δ` after it if it has not heard the
leader in the view; it sends CANDIDATE for the next view for each value the first votes support
with a small quorum.

| By | What holds |
|---|---|
| `T0 + 2Δ` | every correct validator entered `W`: a small quorum of correct SAFE existed at the first entry, all send SAFE within Δ of receiving them, all hold a quorum Δ later. The same holds 2Δ after the first entry of every later view |
| `T0 + 6Δ` | every correct validator cast VOTE-1 in `W`, at the timeout of its entry at the latest |
| `T0 + 7Δ` | every correct validator holds all correct first votes of `W` and sent CANDIDATE for one common value: a value that a small quorum of the correct votes names, or EMPTY if there is none. A correct validator whose VOTE-2 rules a candidate out exists only if that value is the only one |
| `T0 + 8Δ` | every correct validator sent SAFE for it |
| `T0 + 9Δ` | every correct validator entered `W + 1` |

So `(T_c + 5)Δ = 9Δ` after `T0`, and after the first entry of any view, a higher view is
entered. With `W = 0` the first step is shorter: the dummy view has no timer, and view 1 is
entered by `T0 + 3Δ`. A view above `W` whose leader is correct cannot be passed over: a first
vote in it needs its proposal or an entry. In such a view the leader enters within 2Δ of the
first entry and proposes; every correct validator has heard the leader by then, so its timer
runs `4Δ` from its own entry, and the proposal comes within 3Δ of the first entry. All cast
VOTE-1 for the proposal, no other value becomes a candidate, all cast VOTE-2 within 4Δ and
decide within 5Δ. Among the views `W + 1, …, W + k` one has a correct leader; it is entered by
`T0 + 9kΔ`. Hence `ℓ_fb = (9k + 5)Δ`. The state at `T0` may be any: views entered before GST,
or after it by a part of the validators with the help of the faulty ones. A validator that is
behind does not need the views it missed: it keeps the messages of the four highest views of
each sender.

After Coda. A validator that decided every lane finalizes and sends `Finalized`. If no correct
validator halted before all decided, all halt Δ later. If one halted earlier, a small quorum of
correct `Finalized` was sent before, all finalize within Δ and halt within 2Δ of that halt. So
the last halt is at most 2Δ after the time by which Coda decides.

Sum: `2Δ + 3Δ + 4Δ + (9k + 5)Δ + 2Δ = (16 + 9k)Δ`, the constant of the configuration. The
constant was set for a Step 3 that waited until `D_s + 3Δ` and for the earlier Coda, whose view
timeout was 5Δ and whose view cost `(5 + 4)Δ`. The view of this Coda costs the same 9Δ
(`(4 + 5)Δ`: its entry takes a round more), so the term of Coda is unchanged. The one Δ that
Step 3 no longer needs is the Δ by which a validator that finalized gives Coda its input later
than one that did not. Coda's term counts from `T0` and holds for any state at `T0`, so inputs
that are Δ apart cost that Δ once: the dummy view has no timer, and a validator casts its vote
in it whatever view it has entered. The bound has no slack, and it rests on a premise the node
does not meet exactly: a message is delivered within Δ after GST, also to a validator that
opens the slot late. A slot in declined mode drops votes with roots, path votes and Coda
messages, and gets them again with the sender's next repeat, which comes up to the repeater's
back-off limit later (4Δ by default, 2Δ while the slot makes progress; §7). The time by which
all hold a message sent before `P` is then `P` plus that gap plus Δ, and Λ grows by the gap.
The same holds for the Coda message that asks a validator for its input (§13.3).

Not derived here: the boundary cases in which a message arrives exactly when a timer of Coda
expires, and that `2Δ + d_tot` of the specification holds with chain certs as a second source
of the cap. Test: `tests::coda_with_every_view_before_the_first_correct_leader_lost_halts_within_the_bound`
(seven validators, `k = 3`, the leaders of views 1 and 2 Byzantine and heard, so both views run
into the full timeout; every correct validator halts within Λ of the deadline and declines no
slot with the default `B`). The run takes 20Δ of the 43Δ; the worst case of the bound needs an
adversary that also delays every entry by 2Δ, which the test does not have.

Validation (a node refuses to start otherwise):

| Condition | Why |
|---|---|
| τ > 0, `concurrency` > 0 | well-formed |
| `lead` ≥ `L` | a proposal must not be sealed before its slot opens |
| `B·τ ≥ lead + Δ` | below it, a slot that halts only at its deadline lets slot s + B open too late for its proposers, and every later slot is empty (FS-18). With τ = 100 ms, Δ = 200 ms and the default lead of 600 ms the limit is `B ≥ (600 + 200)/100 = 8` slots; the default `B` is far above it (74 at n = 4) |
| `W ≥ 2B` | the book must cover the slots a full gate can leave behind |

A warning is logged when `lead < L + clock_skew`. The premise of the timed claims,
`Δ + Λ ≤ B·τ`, is met by the default `B` and is not enforced for a configured one: a smaller `B`
is legal and trades the recovery bound for memory. The node logs a warning when a configured
`concurrency` is below the default, since a slot may then be declined after GST although
nothing is wrong.

Three points where the node differs from the configuration of the formal model:

- The model's votes carry chunks; here Step 3 waits for DA until the data deadline, which costs
  Δ, and a validator that finalized starts the fallback only when another validator's Coda
  message arrives, which costs one more Δ (above).
- The model has `lead = Δ`. The default lead is larger (`L + 2Δ` at the usual values). The
  timed claims are stated for the model's configuration; for the default they are argued with
  `lead` in place of Δ in the gate premise, which is what the formula for `B` does.
- The default clock skew of 2Δ adds `2Δ/τ` slots to `B` and to the number of slots open in
  steady state. It is chosen so that proposals are not lost to clock offsets (FS-25); its cost
  is memory and DA state, not traffic.

## 12. Bounds on memory and work

| Quantity | Bound |
|---|---|
| instances opened by the gate and not halted | `B` |
| materialized instances | slots of `[cap, cap + W)`; not counted in `B` (PF-N1) |
| book, per sender and kind | 8 runs |
| non-empty `Finalized` tally | window `W`, 2 048 per sender, first per sender and slot |
| early buffer (§12.1) | votes and path votes with a root, for slots neither opened nor declined that start within the clock skew; one seat per sender, slot and kind; at most 64 per sender |
| memory of failed signature checks | first in first out: 4 096 digests in the runtime, 8 per sender in each slot instance |
| own ranges | one run per maximal stretch of late empty-outcome slots above the agreed cap; one signature per run and send |
| repeater entries for ranges | one per kind, run and set of recipients (§7) |
| work per received range | one verification if it adds something; book update and sweep in the number of runs |
| work at recovery | the replay of book-decided slots starts at the agreed cap |

A stall of K slots costs a validator one `RangeVote` signature and broadcast per deadline while
it lasts, K commits of the empty metablock and K `Completed` when it heals, and O(1) messages
per kind for the backlog. Past Cadence the K commits are local work per slot: K log records
(up to three writes each), K emitted blocks, K executions and K ledger records. Chain Sync and
State Sync send one chain vote and one state vote per run that commits and executes in one
step of the node, not per slot (F-cs-cumulative, F-ss-cumulative); the book decides at most
`W` slots past the agreed cap, so the backlog commits in about K / `W` such runs. A validator
whose cap is stuck keeps bounded state: the book stops at `cap + W`, and everything beyond is
learned through Chain Sync.

### 12.1 The early buffer

A validator whose clock is a little behind receives votes for a slot it has not opened yet. The
runtime keeps such a message and hands it to the instance at the opening
(`Runtime::keep_early`):

- Only votes and path votes with a root are kept, for a slot that is neither opened nor
  declined and lies below the horizon of §6. Messages of the empty outcome go to the book.
- A sender has one seat per slot and kind, and the first message is kept, as in the instance
  and in the book (F-dedup-first). A later message of the same sender, a forged one
  included, does not replace it. If the book already holds the sender's range for the slot and
  kind, the message is not kept.
- A sender has at most 64 seats in all. The slots are those that start within the clock skew,
  so this is a backstop for a large configured skew.
- Nothing is verified on entry. A forged message that comes first holds the seat until the
  opening; there the instance rejects it, and the sender's repeats bring the real message.
  The sender of a message is the node id of its transport session (F-transport-auth), so only
  the holder of a validator's transport key can take its seat.
- Coda messages are not kept. A correct validator sends them from its `D_s + 2Δ` on. With
  clocks at most 2Δ apart (the default skew) the receiver's clock has then passed `D_s`, so the
  slot is open or declined and not waiting in the buffer. In the remaining cases the repeater
  brings the message after the opening.
- There is no bound in bytes. Every kept message is bounded by the codec (at most
  `MAX_PROPOSER_SET_SIZE` entries and one signature), so the count bounds the size: at most 64
  such messages per validator of the set.
- The messages of a slot are dropped when the slot is declined or passed by a chain cert.

Tests: `runtime::tests::early_messages_wait_for_the_opening_bounded_and_unsent`,
`runtime::tests::a_later_spoof_does_not_evict_a_real_early_vote`,
`runtime::tests::the_early_messages_of_a_sender_are_bounded`,
`scenarios::early_messages_wait_for_the_opening_bounded_and_unsent`.

### 12.2 Not bounded

What is not bounded by this design and is inherited from the base: `Finalized` and
`RangeFinalized` are unsigned (F-cadence-unsigned). They count for the sender that the transport
names, which is the node id of an authenticated session (F-transport-auth). The handshake key
of a node is a stub derived from its node id, so every node can compute every key, and the
authentication holds only once a node has a transport key of its own. Until then a forged
`RangeFinalized` in the name of a small quorum finalizes the empty outcome for every covered
slot up to the book window, where the per-slot form needs one message per slot and sender
(PF-N4). With real transport keys the case needs the keys of a small quorum.

## 13. Properties and how they are checked

### 13.1 The monitor

The simulation harness of `monad-pq-cadence` runs an invariant monitor on every call into every
correct validator. It sees all outputs of the call and, after it, the gate and the store. It
checks, on the validator's own clock and across restarts:

- *Gate.* No slot is opened before its start, below the agreed cap, or twice; every opening has
  its `Opened` with deadline `D_s`; at most `B` opened slots are unhalted; no slot is declined
  before its deadline; after every call no slot is openable and not opened, and no slot past its
  deadline is neither opened nor declined; the caps are monotone and consistent.
- *Messages.* At most one vote, one path vote and one `Finalized` per slot and no second,
  different one, in any mix of per-slot and range form and across restarts; no positive vote
  after an all-⊥ one and the reverse; no message for a slot before it is opened or declined or
  below the agreed cap; no range that lies wholly below the agreed cap; no empty-outcome
  message sent per slot after its deadline; no range that reaches a slot before its deadline or
  covers a slot with a message with a root; a range of a run never shrinks; a declined slot
  has its all-⊥ vote.
- *Persistence.* Every slot sent in a range is in the persisted own ranges when it is sent.
- *Lifecycle and log.* A slot commits before it completes, once per incarnation and with the
  same value after a restart; a slot the validator never opened commits no root except through
  the halting gadget; the cap passes no uncommitted slot except by a chain cert; nothing is
  output for a slot that is neither opened nor declined.
- *Retransmission.* Every slot the validator sent in a range, at or above the agreed cap, is
  covered by a live repeat of a range of that kind.

The monitor's own checks are tested by mutation (`the_gate_checks_fire`,
`the_message_checks_fire`, `the_lifecycle_and_log_checks_fire`).

Beside the monitors, the harness checks across validators that correct commits agree and, in a
run without Byzantine validators, the speculation lemma: no validator speculates on a metablock
other than the one the slot decides. This check is not tested by mutation, and a copy of the
code with a bare timeout in Step 3 passed it (§15).

### 13.2 Tests

| Level | What | Where |
|---|---|---|
| unit | interval sets and sweeps, gate, book rules and bounds, range encoding and domains, the persisted values, the memory of failed checks, the default gate width, declined mode of the instance, recovery of an instance, range delivery and the early buffer in the runtime | `monad-pq-cadence/src/{interval,gate,book,message,persist,rejected,cadence,runtime}.rs`, `src/slot/chorus.rs` |
| Cadence scenarios under the monitor | steady state; a blocked slot declined and opened late; a full stall and its message count; traffic independent of B; materialization; mixed slots falling back to Coda; Coda view change during catch-up; Byzantine ranges, votes and `Finalized` in either order; floods; the early buffer; a stuck validator; restarts (one beside f silent validators, f + 1 together, with book-halted, materialized and late-opened slots, torn writes, from every prefix of the writes of a call, with a clock that is behind); chain-cert jumps of a late joiner and of a cut-off minority; an unknown slot; a halt at the deadline | `monad-pq-cadence/src/tests.rs`, `src/tests/scenarios.rs` |
| Cadence sweep | random runs with Byzantine validators (ranges, forged and conflicting messages), loss, stalls, restarts with torn writes and clock offsets, with and without proposers that send two rival roots on a lane, all under the monitor | `src/tests/sweep.rs` |
| repeater | supersession by key and of the ranges inside a range; other entries untouched; back-off undisturbed | `monad-pq-net/src/repeater.rs` |
| node scenarios | full stall healing on and off the slot grid; a restart during a stall (`stall.rs`); a minority cut off for 50, 300 and 2 000 slots, the last one ignored by default for its run time (`catchup.rs`); a minority behind a narrow gate (`partition.rs`); clock skew within and beyond the configured bound, a proposer ahead, a validator slightly behind (`skew.rs`); forged `RangeFinalized` (`spoofing.rs`); a long stall with large votes on a narrow uplink (`wan.rs`) | `monad-pq-node/tests/scenarios/` |
| node sweep | the randomized adversarial sweep of the node on both simulation engines | `monad-pq-node/tests/scenarios/sweep.rs` |

Test counts of the code as described here: `monad-pq-cadence` 188 passed and 3 ignored,
`monad-pq-coda` 81 and 1 ignored, `monad-pq-sync` 64, `monad-pq-net` 61, the node scenarios 60
passed and 9 ignored. The ignored tests:

| Crate | Test | Why it is ignored |
|---|---|---|
| `monad-pq-cadence` | `sweep::adversarial_sweep` | the long form of the sweep, run by hand over a range of seeds, with rival roots on demand |
| `monad-pq-cadence` | `sweep::the_da_replay_runs_are_live`, `tests::a_restarted_voter_does_not_stall_a_slot_whose_proposer_withholds` | F-da-replay: DA persists nothing, so a root whose holders restarted is not decoded again and its slot does not end |
| `monad-pq-coda` | `cost::one_message_under_a_flood` | a measurement |
| node scenarios | `sweep::a_long_randomized_adversarial_sweep` | the long sweep, run by hand over a range of seeds |
| node scenarios | `sweep::describe_a_seed` | prints the case of one seed |
| node scenarios | `catchup::a_minority_cut_off_for_2000_slots_misses_no_payload` | run time |
| node scenarios | `sweep::the_unchained_restart_runs_are_live`, `restart::a_validator_crashing_before_its_first_chained_slot_catches_up` | F-cs-unchained-restart: a validator that crashes before its first chained slot never emits a block |
| node scenarios | `restart::a_restart_of_all_validators_around_a_deadline_recovers` | F-da-replay |
| node scenarios | `spoofing::finalized_forged_from_f_plus_one_senders_changes_nothing`, `spoofing::range_finalized_forged_from_f_plus_one_senders_changes_nothing`, `spoofing::chain_votes_forged_from_f_plus_one_senders_change_nothing` | F-sender-auth with F-cadence-unsigned and F-cs-echo-forged: `Finalized`, `RangeFinalized` and chain votes are unsigned and the sender is not authenticated |

Sweep results on this code. The long Cadence sweep attributes a stall to F-da-replay when the
stalled slot needs a root that only restarted validators held and the run is live once the root
is given back; such a run is counted and is not an anomaly.

| Sweep | Runs | Result |
|---|---|---|
| Cadence (`sweep::adversarial_sweep`) | seeds 0 to 6 000 | no anomaly; 1 run met F-da-replay (seed 1190). 7 303 Byzantine validators, 8 338 restarts, 321 159 checks of punctual opening, 352 308 declined slots |
| Cadence, the same with rival roots | seeds 0 to 3 000 | no anomaly; 1 run met F-da-replay (seed 1190). 3 680 Byzantine validators, 4 236 restarts, 163 498 checks of punctual opening, 176 874 declined slots |
| node (`sweep.rs`) | seeds 0 to 2 000 | no failure |
| node, before the rule that a validator that finalized joins the fallback only when asked (P-fallback-on-demand in `docs/pq-node-api/findings.md`) | seeds 0 to 10 000 | no failure; 2 runs met F-cs-unchained-restart (seeds 2086 and 8396), which is independent of the fixed schedule |

### 13.3 Coverage of the specification's checklist

`docs/FixedSchedule.md` ends in a checklist of 35 obligations of an implementation. Condensed,
with M for the monitor (every call of every correct validator in every scenario and sweep run),
T for named tests and C for "holds by construction":

| Items | Subject | Status |
|---|---|---|
| 1 | schedule, `B ≥ 1`, `Δ + Λ ≤ B·τ` | C for the default `B`; an explicit `B` is only checked against `B·τ ≥ lead + Δ`, with a warning below the default |
| 2–6 | gate: no opening before the start, only above a closed prefix, at most `B` opened and unhalted, eager opening | M; a chain cert passes slots without opening them (§8) |
| 7 | completion only of halted slots | M and T; "at once" is not checked separately |
| 8–11 | decline at or after `D_s` with one all-⊥ vote ever; eager decline, also of slots never heard of; an opened slot is never declined; no second vote after a late opening | M, T |
| 12 | guard table of a slot that is only declined | M for messages and outputs, unit tests of the instance; speculation and chunk records of such a slot are not monitored |
| 13 | a non-participant finalizes only the empty outcome, or a root on a small quorum of `Finalized` | M, T |
| 14 | nothing sent or kept for a slot neither opened nor declined | M; deviation: messages for slots that start within the clock skew are kept, bounded, and replayed at the opening (T) |
| 15 | every enabled rule of an only-declined slot is taken | C (the book runs to a fixpoint on every receipt); no oracle of enabled rules |
| 16–18 | halt on a quorum of `Finalized`, echo on a small quorum, logs in order, gapless and equal | M, T, C |
| 19, 20 | cumulative `Finalized` and ranges: content, half-open bounds, only empty outcomes, first message wins | T, M |
| 21, 22 | every declined slot covered by a live message; retransmission after halting | M for the ranges (§13.1), C for per-slot messages; arrival by `max(GST, D_s) + Δ` is not checked directly |
| 23, 24 | a participant receives again what it dropped while declined; a declined slot keeps being stepped | C, T; deviation: a declined slot has no instance, the book steps it |
| 25 | openings within 3Δ of the first after GST | not checked |
| 26, 27 | every slot logged by `max(GST, D_s) + Λ`; slots starting after `GST + Λ` opened on time | sweep, with weaker margins than Λ |
| 28, 29 | censorship resistance after the heal; empty termination of a slot all declined | T; the 2Δ and 3Δ bounds are not checked |
| 30, 31 | slot and halting totality, bounded halting | the bounds are not checked; agreement and the sweep's liveness only |
| 32, 33 | one clock for deadlines and declines; Coda view timers and round-robin leaders | C, M, T; the timer lengths are Coda's, and Λ follows them (§11; `tests::coda_with_every_view_before_the_first_correct_leader_lost_halts_within_the_bound`) |
| 34 | persistence, no second vote after a crash | M (store holds every sent message and range slot), T, torn writes in the sweep |
| 35 | a message is handled before the rules due at the same instant | C, T |

Outside the checklist: the timed premises hold with weaker margins than the model assumes, since
the repeater's back-off limit is 4Δ and re-delivery after a heal, or to a validator that opens
a slot late, can take that long; Λ and `B` are not changed for it, and Λ has no slack for it
(§11). Epochs are not in the specification (§3.2 is the hook). Chain certs are
not in the model (§8).

## 14. Evaluation

Measured on the suite's global WAN model (Δ = 200 ms, default B, lead and skew bound) at n = 32
and n = 190, in three versions on `mcp-dev` at d6da7fb8f, with the same commands and seeds
(seed 1; seeds 2 and 3 for the S4 and S5 runs at n = 32, K = 300 and for the S4 time series at
K = 2 000):

- **M**, the window conductor the fixed schedule replaces, as it is. It groups slots in windows
  of 100 and agrees on the first deadline of every window by a Coda-based agreement.
- **M+**, the window conductor with the cumulative Chain Sync and State Sync votes (§8) and with
  the rule that a validator that finalized a slot joins the fallback only when asked (§11;
  P-fallback-on-demand in `docs/pq-node-api/findings.md`), ported to it (the remote branch
  `mcp-dev-claude-sync-fallback`).
- **P**, the fixed schedule, which has both changes.

M+ against P compares the two conductors with the same components below them. Figures below
are M / M+ / P.

The conductors answer a full stall differently. The window conductor decides the rest of its
open window and agrees on later deadlines for the windows after it; the fixed schedule keeps
every deadline and decides the slots of the stall empty. The suite's latency, on-time and
recovery figures are taken against the natural deadline and so do not compare between the
conductors for a stall; the figures below are in virtual time since the heal, or at the end of
runs of equal length. M and M+ compare on every figure.

- Steady state (S1): latency, on-time and paths are equal on all three. The fixed schedule
  sends no message for the schedule; the window agreement is 14 % of the messages of M and of
  M+ at n = 32 and 23 % at n = 190 (0.2 to 3 % of the bytes).
- During a full stall the fixed schedule sends a third of the window conductor's messages (656
  against 2 055 and 2 014 per second and validator at n = 32) and 0.29 to 0.62 of M+'s bytes,
  mostly one `RangeVote` per deadline and peer; no version's rate depends on the length of the
  stall. The two changes take the `coda` messages out of M's stall traffic and leave the rest.
- After the heal all three send signed headers within 100 ms and emit 10 blocks per second from
  one second on. The fixed schedule decides the K empty slots in 0.5 to 1.3 s. What stays: M
  and M+ have 46 to 49 empty slots whatever K, and their slot numbers are behind the natural
  schedule by K·τ − 4.3 s for good (25.8 s, 195.7 s and 995.7 s for K = 300, 2 000, 10 000); the
  fixed schedule has K − 1 to K + 2 empty slots and no shift. With no version in the loop of
  the next item, the blocks with payload 60 s after the heal are equal within 4 (646 / 646 /
  646 in seed 3, 646 / 646 / 650 at n = 190 with stub votes).
- All three enter the loop between the proposer's chaining gate and Coda after a heal
  (F-seal-coda-loop, PF-19): M in 7 of 9 S4 configurations, M+ in 6, the fixed schedule in 6,
  in three of them for 2.5 to 7 s, and not in the same ones as the window conductor; in seed 1
  it costs M and M+ 70 and the fixed schedule 37 empty slots over 19 s. Withholding seals with
  less than 150 ms of lead removes it on all three. M+ is in the loop where M is, except at
  n = 190 with ML-DSA-sized votes (one seed, not traced). 60 s after the heal the fixed
  schedule has 26 to 76 more blocks with payload than M+ where M+ is in the loop alone or for
  longer, and as many within 4 elsewhere.
- The first second after the heal does not grow with the length of the stall on any version.
  With stub votes at n = 32, for K = 300, 2 000 and 10 000, it costs 15.0, 15.0, 15.1 Mbit/s
  and 17.0, 14.2, 14.3 thousand messages per validator on M; 12.6, 13.1, 13.1 Mbit/s and 11.0,
  9.2, 9.2 thousand on M+; 14.5, 14.2, 11.8 Mbit/s and 4.3, 4.2, 6.1 thousand on the fixed
  schedule. With ML-DSA-sized votes it is 115 / 114 / 36 Mbit/s at n = 32, K = 300, since the
  window conductor's backlog is signed per slot. `coda` messages in that second are 187 / 36 /
  36 thousand (PF-18, fixed for the slots decided on the fast path, on M+ and on P alike).
- At n = 190 with ML-DSA-sized votes all three recover from a 300-slot stall. M and M+ hand
  their uplink 1 003 and 990 Mbit/s per validator for one second (the uplink carries 1 000) and
  emit one block in it; the fixed schedule hands it 169 and emits the backlog in 0.7 s. During
  the stall the rates are 227 / 227 / 66.5 Mbit/s per validator. With stub votes the first
  second is 62 / 45 / 39 Mbit/s per validator.
- A cut-off minority catches up through Chain Sync on all three (PF-N2), at the same bytes.
  Recovery at n = 32, K = 300, means over seeds 1 to 3: 5.5 / 4.7 / 5.1 s; M+ and the fixed
  schedule are equal in seeds 2 and 3, and M+ is 1.1 s shorter in seed 1. At n = 190 the window
  conductor is 0.8 s shorter (4.4 / 4.4 / 5.2 s, one seed, not traced). At K = 1 000 and 2 000
  it takes 15 to 83 s and the order changes (15.0 / 15.6 / 30.5 s and 82.7 / 57.8 / 50.8 s; one
  seed each).
- With 10 % loss (S3) M and the fixed schedule are equal within what one seed shows (221 and
  223 non-empty slots, a latency p99 of 573 ms on both), and so are they in S6 in its three
  variants (265 and 266 slots on time with the selective Coda leader), S7 and S8. M+ is worse
  than both with 10 % loss (202 non-empty slots, a latency p99 of 616 ms) and with the
  selective Coda leader (255 slots on time); one seed each, not traced.
- The simulator's memory is equal within 6 % in the stall runs at n = 32, K = 300, higher for
  the fixed schedule at K = 2 000 and 10 000 (2.1 / 2.1 / 2.3 GB, 6.4 / 6.4 / 7.2 GB) and lower
  at n = 190 (5.8 / 5.6 / 5.0 GB with stub votes).

Details, what is and is not comparable, limits and the records:
`docs/pq-eval-fixed-schedule.md`, `docs/pq-eval-data/fixed-schedule/`.

## 15. Open items

- `Finalized` and `RangeFinalized` are unsigned; ranges amplify a forged one, which needs
  forged transport sessions: open while the transport key is a stub (PF-N4, within
  F-cadence-unsigned and F-transport-auth).
- Step 3 waits for DA or for votes without a bound of its own (§4, §11). After GST the wait ends
  within 3Δ of the time at which all take part, under the premises on DA named in §11; they are
  the base's and are not tested here: if a root that correct validators with a small quorum of
  the stake voted for does not decode, the lane waits for good (PF-23). The speculation check
  of the harness did not fail in 400 seeds on a copy of the code with the old bare timeout, so
  the sweep does not exercise the case the rule is for (PF-22).
- After a restart a halted slot pins its finalized roots without holders and sends no `Halt`
  (the base's behaviour; the proposer and Chain Sync's proposal pull are what is left).
- Rule 4 for epochs is not built beyond the wait of §3.2; the book weighs one validator set.
- The checklist items listed as not checked in §13.3.
- A lead above Δ is outside the configuration of the formal model (§11).
- The default clock skew of 2Δ and its cost in `B` (§11). Beyond the configured skew, slots
  leave the fast path and lanes of other proposers are lost as well (PF-N3).
- The burst after the heal of a long stall (PF-18) is closed for the slots that are decided on
  the fast path. A validator that finalized a slot before it started the fallback starts it
  only when a Coda message of another validator arrives (§11; P-fallback-on-demand in
  `docs/pq-node-api/findings.md`), and a chain vote and a state vote count for every slot below
  them (§8, F-cs-cumulative, F-ss-cumulative). Measured on `mcp-dev` at d6da7fb8f at n = 32
  with stub votes, seed 1, for K = 300, 2 000 and 10 000: the first second after the heal
  costs 14.5, 14.2 and 11.8 Mbit/s and 4.3, 4.2 and 6.1 thousand messages per validator, of
  them 1.1, 0.7 and 0.6 thousand `coda` messages (36, 24 and 20 thousand over all validators,
  against the window conductor's 187, 130 and 130 thousand as it is, and 36, 20 and 20
  thousand with the same two changes ported to it); at n = 190, K = 300, 1.7 million `coda`
  messages against 8.4 million and 1.7 million. What is left:
  - The Coda messages of that second are those of the slots Coda decides: the 4 slots that had
    proposals when the stall began (inferred from the counts: with a withhold margin the second
    has 36 thousand `coda` messages and the rest of the run none). They repeat until the agreed
    cap passes the slot, not until the slot halts (F-cadence-abandon).
  - The slot consensus decides a decline range of at most `book_window` slots past the agreed
    cap, so a stall of K slots is emitted in about K / `book_window` steps. Each step costs a
    chain vote, a state vote and the ranges of the slots the gate opens late next (a node opened
    3, 242 and 2 153 slots late in the three runs): 0.4, 0.7 and 2.0 thousand chain and state
    votes and 0.6, 0.6 and 2.1 thousand range messages per validator in the first second,
    together 0.2, 0.4 and 1.2 Mbit/s (the link from the counts to the steps is inferred, not
    traced). The slots opened late send no Coda message.
  - Work that stays per slot is local: the commit, the log records, the execution and the
    ledger record of each slot.
  - The window conductor has the base's rule for the slots of its open window. With the two
    changes ported to it (§14, M+) its first second after the heal has 0.12 to 0.28 of its
    `coda` messages and 0.60 to 0.69 of its messages, and the cost with ML-DSA-sized votes stays
    (114 against 115 Mbit/s per validator at n = 32).
- A late joiner opens up to `B` slots late and sends a range over every past slot before its
  first chain cert lets it jump (PF-N5). After the jump it sends no range that lies below the
  agreed cap and has no range in repeat
  (`scenarios::a_late_joiner_and_a_cut_off_minority_jump_with_a_chain_cert`).
- The replay bound of §9 is tested for its outputs only
  (`runtime::tests::a_restart_replays_nothing_below_the_agreed_cap`, PF-10).
- With validator sets that change, a range sent to another set of recipients is not replaced
  in the repeater (§7).

### 15.1 Notes for future work

Proposals. None is implemented, and none is part of the fixed schedule in its current form.

- **Resending on evidence.** A validator could resend a per-slot vote only to a peer that shows
  it lacks it, or that reappears after a silence, instead of on the repeater's clock. That would
  remove most of what is still resent during a stall: the per-slot votes of the slots that were
  open when the stall began (§7, §14).
- **One ledger entry per run of empty slots** in place of one per slot. Today every empty slot
  commits and leaves a log record, an emitted block, an execution and a ledger record of its
  own (§10, §12).
- **One signature over votes with content for several slots.** Votes that name roots travel per
  slot, each with its own signature (§1, rule 3). If such votes were ever signed together, and
  those signatures used in a certificate handed to other parties, each slot would need a Merkle
  proof against the signed root, which is still smaller than a post-quantum signature per slot.
  Certificates kept locally and evidence of equivocation would not need it. Range messages do
  not need it either: a range is signed over its two bounds and has no content per slot (§6).

## 16. Relation to the prototype

The fixed schedule was first built as a prototype on the earlier PQ stack, as a runtime that
owned retransmission, catch-up and restart handling itself. This implementation keeps the rules,
the gate, the book and the declined mode, and seats everything else in the components that own
it here.

| In the prototype | Here |
|---|---|
| `Status` beacons and serving of `Finalized` to laggards | Chain Sync: chain votes, `ChainCert`, pulls (§8); no status protocol in Cadence |
| own retransmission of ranges and slots | the Network repeater with supersession by key (§7) |
| boot guard and passive mode after a restart | persisted own ranges and slot records; every slot active at once (§9) |
| thresholds by count (n − f, f + 1) | by stake, as the slot instances (§5) |
| a `Materialized` lifecycle state | `Opened`, emitted at materialization (§10) |
| forwarding horizon seeded by the runtime | none: the base has no forwarding of transactions (F-tx-ingress) |
| cap from local halts and peers' `Finalized` | local halts and `ChainCert` (§3.1) |

Findings of the prototype by what became of them (the full table is in
`docs/pq-fixed-schedule-findings.md` §4):

- **Closed by this architecture:** FS-1 and R-2 (correlated restarts stall the cap: closed by
  persistence), R-7 (the boot guard trusts the wall clock: no boot guard).
- **Not applicable:** FS-3, FS-4, FS-11, FS-12, FS-21, R-3 (all about `Status` and serving),
  R-8 (halted slots and the prototype's own retransmission).
- **Carried, fixed or kept as designed:** every other one; each is listed with its status in
  the findings document.
