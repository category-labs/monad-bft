# The fixed slot schedule and epoch management

Status: analysis. Nothing here is formalized, and of the implementation only one hook exists
(§7). Epoch management does not exist for Quantum Cadence yet: the Epoch component
(`monad-pq-epoch`) seals one static validator set and never changes it (F-epoch-static). The
analysis therefore takes MonadBFT's epoch management and the staking contract as the model of
what will be built. The schedule is described in `docs/pq-fixed-schedule.md`; its specification
is `docs/FixedSchedule.md` in the `quantum-cadence` formalization, which does not cover epochs.

## 1. Result

The hypothesis was: the fixed schedule is largely independent of epoch management, because
translation, execution and epoch management see blocks only, and the schedule changes how slots
are decided, not what a block is.

- **At block level the hypothesis holds.** Nothing the fixed schedule changes is visible to
  execution or to the staking contract. No change to either is needed. (§4)
- **On the consensus side there is one interaction that is specific to the fixed schedule.**
  An epoch switch is triggered by a block and takes effect at a slot. On a fixed schedule slots
  pass with the clock, without a quorum. So a slot's deadline can pass before anyone can know
  which validator set the slot belongs to. In MonadBFT a round passes only with a certificate,
  and the case needs more than `epoch_start_delay` failed rounds; here it needs a stall of
  `D·τ` at the wrong moment. (§5.1)
- **It has a simple resolution**, one rule: *a validator takes no step in a slot before it
  knows the slot's validator set*. Safety then follows by induction over epochs, there is no
  deadlock, and the timed claims keep their form with a later reference time. (§3, §6)
- **Three parameter conditions** come with it: `B ≤ D`, `D·τ ≥ lead + Λ + E` and
  `D + A − 1 < L`. Mainnet-like values meet them with a wide margin. (§3.3)
- **The price**: the recovery bound is no longer independent of the length of a stall in every
  case. It gains `3Δ` for each `D·τ` of stall beyond the first, and `E` once if a boundary
  block was in flight when the stall began. Stalls shorter than `D·τ` that do not hit a
  boundary block are unaffected. (§6.2)
- **The other interactions** (range messages over a seam, the gate width per epoch, validators
  that join or leave, the proposer schedule) need care in the implementation and one decision,
  but no new mechanism. Several are the same under any orchestration of Quantum Cadence and
  are marked so. (§5)

Two items need a decision by the owners of epoch management: how the proposer schedule's fixed
slot spans relate to stake epochs (§5.6), and whether a validator learns the next validator set
only by executing the boundary block or also from an epoch announcement (§5.5).

## 2. What exists

### 2.1 MonadBFT and the staking contract

| Fact | Where |
|---|---|
| Epochs are counted in blocks. Block `n` is the *boundary block* of its epoch if `n mod L = L − 1`. `L = 50 000` on mainnet. | `monad-types`, `SeqNum::is_boundary_block` |
| The switch is counted in rounds. When the boundary block proposed in round `r` is committed, the next epoch is scheduled to start at round `r + epoch_start_delay` (5 000). | `monad-validator/src/epoch_manager.rs` |
| Every vote, timeout, proposal and certificate carries its epoch, which must equal the epoch of its round; the validator set of that epoch verifies it. | `monad-consensus/src/validation/signing.rs` |
| The next validator set is read from the executed state of the boundary block. The reader waits until execution has finalized that block. | `monad-updaters/src/triedb_val_set.rs` |
| Entering an epoch whose validator set is unknown is not handled (panic). A boundary block committed after its start round has passed is not handled either: the rounds in between change their epoch after the fact. | `monad-state/src/consensus.rs`; no check in `schedule_epoch_start` |
| The staking contract is driven by three system transactions that the proposer puts into the block and that validators re-derive from the header: `Snapshot` in the boundary block, `EpochChange(e)` in the first block whose header epoch differs from its parent's, `Reward(author)` in every block. | `monad-system-calls/src/lib.rs` |
| Execution checks their order within a block (`Snapshot`, `EpochChange`, `Reward`) and nothing about *when* they occur. `EpochChange` needs a strictly greater epoch. A second `Snapshot` before the next `EpochChange` fails. | staking contract, `syscall_snapshot`, `syscall_on_epoch_change` |
| From the header, execution uses the block number, the timestamp (also to select its revision) and the base fee. The round is exposed to contracts as the block's slot number; epoch and author are otherwise only recorded. | `validate_monad_block.cpp`, `runloop_monad.cpp` |
| Timestamps must increase strictly from parent to child; voters also bound them by their clock. | `monad-eth-block-policy`, `monad-consensus-state` |
| A stake change takes effect one epoch later, two if it is made after the snapshot. Withdrawal is delayed by one epoch. At most 200 validators are active. | staking contract |

So MonadBFT already has two counters (blocks and rounds) and an epoch that is triggered by one
and takes effect on the other. Rounds without a block exist there too. For Cadence the round is
the slot.

### 2.2 Quantum Cadence in the component architecture

- **Epoch component.** `monad-pq-epoch` is a placeholder: the node builds one `EpochHandle`, the
  component seals it on its first poll and ignores `EpochInput::Lifecycle` and
  `EpochInput::Executed` (the edge from execution exists in the API and is unused). An
  `EpochHandle` answers `validators_at(slot)` and `proposers_at(slot)` and can fail for a slot
  it does not cover.
- **Cadence.** Cadence receives handles through `CadenceInput::Epoch`. The fixed-schedule
  runtime reads the validator set in four places: the thresholds and stake weights of the
  decline book (one validator set for all slots, that of the epoch at start: F-book-validators),
  the per-sender interval sets, the context of a slot instance (per slot, from the handle), and
  the default gate width `B`, which is computed from the stake distribution. Recipients of a
  message are sized from the current handle (F-epoch-recipients).
- **Unknown slots.** A slot for which the current handle has no validator set or no proposer
  set is neither opened nor declined. The gate holds a limit at the first such slot, opens and
  declines only below it, and a received range is clipped there; a new handle makes Cadence
  search the limit again and resume (`docs/pq-fixed-schedule.md` §3.2). A new handle replaces
  the old one, it does not extend it. This is the hook for rule 4 below; with the static
  handle it never triggers in a node, and it is tested in Cadence with a schedule that has a
  hole.
- **Recovery.** A restarted Cadence takes the validator set of the agreed cap from the handle
  it is constructed with and requires that this slot is covered. The gate opens again the
  slots the validator took part in before the crash, below the first unknown slot.
- **Proposer schedule.** The production schedule (`RotatingProposerSchedule` in
  `monad-mcp-epoch`) already has epochs, as **fixed slot spans**: `epoch = slot /
  slots_per_epoch`, a fixed number of rotations per epoch, one stake snapshot per span, and an
  anchor that carries the last leaders over the seam. Today one static snapshot feeds every span.
- **Catching up.** There is no status or serving protocol in Cadence. A validator that is
  behind is served by the Network repeater while the others have not agreed on a cap, then by
  Chain Sync (chain votes, `ChainCert`, pulls of metablocks and proposals), then by State Sync.
  All three address validators of the current handle.
- **No observer mode.** A node is a validator of every slot or it is not running Cadence. The
  declined mode of a slot instance is close to what an observer needs (only the halting gadget
  and the empty outcome) but it still casts the validator's own all-⊥ messages.

### 2.3 The schedule

Slots count deadlines; a block is a slot whose finalized metablock is not all-⊥; blocks are
numbered consecutively and the ledger and execution see blocks only. Logs of correct validators
agree position by position and have no gap, so every correct validator gives a block the same
number and the same slot.

## 3. The rule for epochs

### 3.1 Definitions

Parameters: `L` blocks per epoch, a delay of `D` slots, an alignment of `A` slots (`A = 1` for
none; see §5.6).

- The boundary block of epoch `e` is block `e·L − 1`. Let `b_e` be its slot.
- Epoch 1 starts at slot 0. Epoch `e + 1` starts at slot `S_{e+1} = ⌈(b_e + D) / A⌉ · A`.
- `V_s`, the validator set of slot `s`, is the set of the epoch that contains `s`. For epoch
  `e + 1` it is the snapshot in the state after the boundary block of epoch `e`.

This is MonadBFT's rule with slots for rounds. Since logs agree and execution is deterministic,
`S_e` and `V_s` are functions of the log prefix up to slot `s − D`.

### 3.2 Rule 4 (epochs)

> A validator *knows* slot `s` once its halted prefix determines the epoch of `s` and it holds
> that epoch's validator set. It takes no step of rules 1 to 3 in `s` before that: it does not
> open `s`, does not decline it, and counts no message for it. A node outside `V_s` is an
> *observer* of `s`: it takes only the steps of the halting gadget and sends nothing.

The epoch of `s` is determined by the halted prefix of length `cap` if no boundary block can
still fall into a slot `≤ s − D`. Two sufficient tests, the second includes the first:

- every slot `≤ s − D` is halted (`cap > s − D`);
- `⌈(cap + r − 1 + D) / A⌉ · A > s`, where `r ≥ 1` is the number of blocks still missing up to
  and including the next boundary block: a slot holds at most one block, so that boundary
  block cannot be in a slot before `cap + r − 1`.

The decline rule becomes: *at the first time at or after `D_s` at which `s` is known and not
open, decline `s`*. The gate is unchanged: with `B ≤ D`, a slot the gate may open (every slot
`≤ s − B` halted) has a determined epoch.

In the component architecture "known" has a natural carrier: slot `s` is known when an
`EpochHandle` that covers `s` has reached Cadence. The knowledge tests above then belong to the
Epoch component, which decides when it may seal a handle for a range of slots; Cadence only
waits (§7).

### 3.3 Parameter conditions

| Condition | Why | Mainnet-like values |
|---|---|---|
| `B ≤ D` | every slot the gate may open has a determined epoch | `B = 1 190` at n = 190 with equal stake, `D = 5 000`. 1 190 is the node's default `⌈(lead + Λ)/τ⌉` with the implementation's `Λ = (16 + 9k)Δ = 118.4 s` (`k = 64`, `lead = 0.6 s`); with the formal model's `Λ = 9Δ + ℓ_fb = (14 + 9k)Δ = 118.0 s` the same formula gives 1 186 |
| `D·τ ≥ lead + Λ + E` | the first slot of an epoch is opened on time: the boundary slot is halted by `Λ` after its deadline and the new set is known `E` later | `Λ = 118.4 s`, `lead = 0.6 s`, `D·τ = 500 s`: `E` may be 380 s |
| `D + A − 1 < L` | the next boundary block comes strictly after the first block of the epoch, so `Snapshot` and `EpochChange` alternate and no epoch is skipped | `L = 50 000` |

`E` bounds the time from halting in the boundary slot to holding the next validator set:
fetching the payload if the slot was not opened, translation, execution of the blocks up to the
boundary block, and the read. The third condition is MonadBFT's implicit
`epoch_start_delay < epoch_length`, tightened by the alignment.

A model check of the rule found the third condition: an epoch was skipped at block level with
`D < L ≤ D + A − 1`. The model is `docs/pq-eval-data/epoch_rule_model.py`, a self-contained
script. It draws random parameters that meet the conditions and random logs with stalls, and
checks that the two knowledge tests are sound (they never name a wrong epoch) and cover the gate
window and the next `D` slots, that header epochs step by one, and that `Snapshot` and
`EpochChange` alternate. Run again for this document: all checks pass, with 175 random logs
(2 922 boundary events) and with 1 000 (17 457); its counter-check with `D ≥ L` shows two
snapshots in a row. The model is
of the rule alone. It does not model the gate, messages or time.

Values are for τ = 100 ms and Δ = 200 ms, with the default lead and gate width of
`docs/pq-fixed-schedule.md` §11; `B` and `Λ` are computed from its formulas, not measured. If
an epoch is to last as long in time as today's (50 000 blocks of 400 ms), `L` and `D` are four
times larger and the margins grow. Under unequal stake `B` is larger: it grows with the number
of validators that together hold less than a third of the stake, which with 200 validators can
be up to 199. `B ≤ D` must be checked for the largest admitted value.

## 4. Block level: nothing changes

| What a block carries | Under the fixed schedule | Verdict |
|---|---|---|
| Block number | counts non-empty slots; equal at all correct validators (proven) | unchanged |
| Header epoch | the epoch of the block's slot, as MonadBFT uses the epoch of the block's round | unchanged |
| `Snapshot` | in block `e·L − 1`: a function of the block number | unchanged |
| `EpochChange` | in the first block whose slot is in a later epoch than its parent's slot. The switch may fall into a run of empty slots; the contract sees it at the next block, as it does after rounds without a block | unchanged |
| Order of the two | alternate, `Snapshot` first, under `D + A − 1 < L` (§3.3) | unchanged |
| `Reward` | one per block; an empty slot pays nothing, like a round without a block | unchanged |
| Timestamp | can be the slot deadline `D_s`: strictly increasing, the same at every validator, not chosen by a proposer. A block is finalized non-empty only if a small quorum of correct validators opened its slot before the deadline, so its timestamp was current when it was proposed | simpler than today |
| Round / slot number | the slot. Gaps are normal, as with rounds | unchanged |
| Thresholds keyed by round (block reward, consensus revision) | keyed by slot; on a fixed schedule a slot is a time | simpler than today |
| Length of the delay period (snapshot taken, epoch not changed) | fewer than `D + A` blocks, as today fewer than the delay in rounds | unchanged |

Not specific to the fixed schedule, but open for Cadence with any orchestration: `Reward` names
one author and a slot has several proposers; the system transactions must come from
translation, since no single proposer builds the block; and the ledger entry lacks the metadata
for them today (F-ledger-meta).

The premise that translation counts in blocks is taken as given. The MCP specification writes
its windows in rounds and lets a round have an empty block; which of them count slots and which
count blocks is a question for that specification, not for epochs.

## 5. Consensus side: the interactions

"FS" marks what is specific to the fixed schedule; "QC" what any orchestration of Quantum
Cadence has; "BFT" what MonadBFT has as well.

### 5.1 A slot whose validator set is not yet determined (FS)

At a deadline `D_s` with `s ≥ cap + D` a validator may be unable to tell whether a boundary
block lies in a slot `≤ s − D`. This happens when its backlog is longer than `D` slots and
reaches to where the boundary block can be. Three ways into it:

1. a boundary block is in flight (proposed, not finalized everywhere) when a stall begins, and
   the stall lasts longer than `D·τ`;
2. a stall lasts longer than `(D + r)·τ`, where `r` blocks are missing to the boundary: the
   validator cannot exclude that others produced those blocks;
3. a validator is cut off while the others cross a boundary.

Without rule 4 the validator would have to decline with a guessed validator set. A wrong guess
is a safety problem (votes counted against the wrong set and thresholds) or, if only correct
⊥ votes are involved, a liveness one. With rule 4 it waits; the slot is declined late, never
wrongly. Compared with MonadBFT, which changes the epoch of past rounds after the fact in the
corresponding case, this is the defined behaviour that is needed anyway.

A variant was considered and not recommended: every node that may be a validator of `s` sends
its ⊥ vote on time, and receivers count it once they know `V_s`. It saves `Δ` per wait and
costs a second sender class in the book and in the model.

### 5.2 The next validator set arrives late (FS in its effect, BFT in its cause)

If execution of the boundary block takes longer than `D·τ − lead − Λ`, the first slots of the
epoch cannot be opened on time. Under rule 4 they are declined when the set is known and
finalize empty; the chain loses those slots and nothing else. A schedule that follows the
protocol would wait instead; a fixed one cannot. MonadBFT panics in this case.

### 5.3 Range messages and the book over a seam (FS)

- A range is an encoding of per-slot messages, so a range that covers a seam is valid. It
  counts for its sender in exactly the covered slots `s` with the sender in `V_s`, with the
  stake it has there. A range that reaches into slots where its sender is no validator is not
  evidence against it.
- The signature covers the kind and the range and no epoch; none is needed.
- The book must evaluate its stake sweeps per epoch segment, with that epoch's stake and
  thresholds, and only for known slots. Today it weighs one validator set (F-book-validators).
  The sweeps are already stake-weighted, so the change is to cut the regions at the seams and
  to choose the weights per segment.
- Senders are the validators of the current and of the next epoch, at most 2n interval sets.
- A message for a slot the receiver does not know yet, or from a sender it cannot place yet, is
  kept (bounded, as the early buffer for slots about to start) or dropped; the repeater
  delivers it again. The model's delivery premise becomes "delivered, and counted from the time
  the receiver knows the slot".
- The horizon up to which a range is accepted (`docs/pq-fixed-schedule.md` §6) is a function of
  the clock and needs no change.

### 5.4 The gate width per epoch (FS)

`B` is derived from `Λ`, which grows with `k`, the number of consecutive Coda leaders that can
be faulty plus one, so the bound differs between epochs with different validator sets. Gate
totality needs all validators of a slot to use the same width. Either `B_s` is the width for
`V_s` (well defined, since a slot is only opened when known), or one chain constant for the
largest admitted set and the most skewed admitted stake is used. The constant is simpler and
costs memory only: neither traffic nor recovery depends on `B`. `B ≤ D` and `Δ + Λ ≤ B·τ` are
then checked once. Today `B` is computed at start from the validator set in the configuration.

### 5.5 Validators that join, leave or lag (QC; sharper without transferable certificates)

- **Joining.** The gate of a validator that is new in epoch `e + 1` looks back into slots of
  epoch `e`, where it is an observer. It must have halted in them. With Chain Sync it does not
  need the old validators' per-slot `Finalized`: a `ChainCert` halts every slot below its cap
  at once (`docs/pq-fixed-schedule.md` §8). What is needed is that chain votes reach nodes
  that are not in the current set, that such a node can verify a `ChainCert` against the set
  of the epoch that produced it, and that it can pull metablocks and proposals. Operationally a
  joining validator follows the chain as a full node before its epoch starts; the full-node
  path of this architecture is the same Chain Sync and State Sync.
- **Leaving.** A validator that leaves at `S_{e+1}` still owes its steps in every slot before
  `S_{e+1}` until a quorum of the old set has halted there and voted for the chain up to the
  seam, including the at most `B` open slots and any backlog. After a `ChainCert` at or above
  the seam exists, later nodes need nothing more from the old set for agreement on those slots.
  The cert is local, not transferable (F-cert-local): a node that was not there counts chain
  votes itself, so the old validators must keep answering chain votes for as long as nodes may
  still need them, or a transferable form must exist (the announcement below).
- **Lagging.** A validator that missed a boundary must know the new set before it can act in
  the new epoch. If the only way is to execute the chain up to the boundary block, its return
  takes as long as that execution, whatever the message delays. Within one epoch the schedule
  lets a validator that is behind vote at once.

One mechanism covers the three: an **epoch announcement**, signed by each validator of epoch
`e` once it knows the outcome: `⟨e + 1, S_{e+1}, hash of V_{e+1}, hash of the log up to b_e⟩`.
A node adopts it on a small quorum of matching announcements, the rule of the halting gadget; a
quorum of them forms a certificate that can be handed on, one per epoch, about 0.3 MB with
ML-DSA-44 at n = 190. It lets a lagging validator learn the set without executing, lets a node
that syncs state check the epoch table it is given, and bounds how long old validators are
needed. In this architecture it would be an output of the Epoch component, carried by Chain
Sync or State Sync. This is a recommendation, not a requirement of the fixed schedule.

Beyond the withdrawal delay (one epoch) signatures of an old set carry no stake. Catching up
on old chain votes must stop there, and State Sync from a trusted point take over, as in any
proof-of-stake chain.

### 5.6 The proposer schedule (QC; a decision for the owners of epoch management)

`RotatingProposerSchedule` assumes that an epoch is a fixed span of `slots_per_epoch` slots with
a fixed number of rotations. A stake epoch that starts at `b_e + D` has neither a fixed start
nor a known length. Three ways to reconcile them:

1. **Align (recommended).** Keep the schedule's spans as *schedule periods* on the slot grid and
   set `A = slots_per_epoch`: a new validator set takes effect at the first period seam at or
   after `b_e + D`. Each period uses the snapshot in force at its first slot. The schedule code
   and the anchor work as they are; the staking contract and execution are untouched; and
   validator sets change at instants known in advance up to the period, which suits a fixed
   schedule. Cost: `D + A − 1 < L`.
2. **Open-ended schedule.** Start the epoch at `b_e + D` and make the leader sequence
   extensible, since its length is not known at its start. This changes the schedule's
   algorithm and its anchor.
3. **Epochs on the slot grid throughout.** Define epochs as slot spans and take the snapshot in
   the first block at or after a cut `D` slots before each span. The slot-to-epoch map is then
   static, but the snapshot is no longer at a block number, an epoch can pass without a block,
   and the system transactions and the chain configuration change. The undetermined validator
   set of §5.1 remains (the set, not the epoch number, is unknown), so nothing is gained there.

Option 1 also fits `EpochHandle`: one handle per period, sealed when its set is known.

### 5.7 Items without an issue

| Item | Why |
|---|---|
| Coda | runs per opened slot with `V_s`; its leader rotation is per slot |
| DA | per slot, with the slot's validators and proposers; both are known `lead` before the deadline under the second condition of §3.3 (DA and Proposing lack an epoch input today, F-epoch-inputs; that gap is independent of the schedule) |
| Thresholds, lanes | per slot from `V_s`; already stake-weighted |
| Restart | which epoch a slot is in follows from the ledger and the state; rule 4 covers the slots a restarted validator does not know yet. The own ranges in the store are sets of slots and need no epoch. The epoch table (start slots, sets) must be persisted or re-derived, as in MonadBFT's forkpoint |
| Empty-slot commits | a run of empty slots may cross a seam; nothing in it depends on the epoch |
| Influence on `S_{e+1}` | an adversary can shift the slot of the boundary block before GST. Only determinism is needed; the schedule's leader order does not depend on the start slot |
| Changing τ or Δ | outside epochs: a change of the ruler is a fork at a slot, which on a fixed schedule is an exact time |
| The paper's Conductor | opens slots by agreement, so slots do not outrun the log by more than a window; it has §5.3 to §5.6 in its own form, and its window agreement needs a validator set at a seam as well. Not analysed further |

## 6. What it does to the proven claims

### 6.1 Safety

By induction over epochs. Logs agree up to the end of epoch `e` (the existing theorem, with the
validator set of each slot). `S_{e+1}` and `V_{e+1}` are functions of the log up to
`S_{e+1} − D`, which lies in epoch `e` or before, so all correct validators that act in epoch
`e + 1` hold the same set. Under rule 4 nobody acts otherwise. The per-slot theorems then apply
to the slots of epoch `e + 1`. The one-slot models are stated for one validator set and one `f`
and need no change; the composed model needs the set as a function of the slot, and observers.

### 6.2 Liveness and recovery

No deadlock: the lowest unhalted slot is always known (every smaller slot is halted), and so are
the next `D − 1`. A validator's knowledge only grows.

Let `K_s` be the time by which every correct validator of `s` knows `s`. The timed claims hold
with `max(T_s, K_s)` for `T_s`: every slot is in every correct log by `max(T_s, K_s) + Λ`, and
a slot with `start(s) ≥ max(GST + Λ, K_s)` is opened on time.

- **Synchronous operation.** `K_s ≤ start(s)` under the second condition of §3.3: nothing
  changes.
- **A stall shorter than `D·τ`, no boundary block in flight.** Every backlog slot is known at
  its deadline: nothing changes.
- **A boundary block in flight at a stall longer than `D·τ`.** The slots from `S_{e+1}` on wait
  for the boundary slot (by `GST + Λ`) and the new set (`E`), and are then declined and
  finalized empty: decided by `GST + Λ + E + 3Δ`.
- **A longer stall.** Knowledge advances in steps of `D + r − 1` slots, because each step needs
  the slots of the one before to be halted. Every step adds `3Δ` (empty termination). A stall
  of `K` slots costs at most `⌈K / D⌉` steps. With `D·τ = 500 s` a one-hour stall adds at most
  `8 · 3Δ ≈ 5 s`, and nothing if more than `K − D` blocks are missing to the boundary.

So "the bound does not grow with the length of a stall" becomes "grows by `3Δ` per `D·τ`". A
larger `D` shrinks it. It cannot be removed with a switch that is defined by the log and takes
effect a fixed number of slots later: a stall can always be longer.

The `E` term assumes every correct validator learns the set within `E`. For a validator that
missed many blocks that is the time to execute them, unless the announcement of §5.5 is used.

### 6.3 New premises and obligations

- (V-known): every correct validator of `s` knows `s` by `K_s`; discharged by liveness of the
  slots `≤ s − D` plus the bound `E`, or by the announcement.
- Halting totality for observers, with chain votes or `Finalized` delivered to the next
  validator set.
- The gate contract with a width per slot, or a constant width.
- Batching: a range counts per slot against that slot's set.
- A witness: a run with a seam in a backlog longer than `D`, and one with a joining and a
  leaving validator.

## 7. What exists and what would be needed

**Exists.** The unknown-slot wait in Cadence: a slot for which the current handle has no
validator set or no proposer set is neither opened nor declined, no message is counted or kept
for it, the book decides nothing for it, and the gate resumes when a handle that covers it
arrives (`scenarios::a_slot_out_of_bound_is_neither_opened_nor_declined` in
`monad-pq-cadence`). This is the Cadence half of "takes no step before it knows the slot".
Everything else below is not built.

**Needed.**

1. **Epoch component.** Follow the ordered log and the executed state (the `Executed` input
   exists): block count, boundary slot, aligned start slot, the next set. Seal one
   `EpochHandle` per epoch with its real slot range, when the knowledge tests of §3.2 allow it.
   Persist the epoch table.
2. **Gate.** Nothing beyond the wait, if handles are sealed as in item 1. The gate's alarm for
   a slot it waits on is the arrival of a handle, not a time. The default gate width is
   computed once, from the stakes of the validator set in the configuration.
3. **Book.** Stake weights and thresholds per epoch segment; senders of two epochs; sweeps cut
   at seams and clipped to known slots (replaces F-book-validators).
4. **Observer mode.** It does not exist. A node outside `V_s` must run slot `s` with the
   halting route only and send nothing. Two forms are possible: (a) Cadence does nothing for
   such a slot and the node takes it from Chain Sync alone (a `ChainCert` halts it, pulls fill
   it), which needs no new mode in Cadence but makes the node wait for certs; (b) an instance
   mode like the declined mode without the own all-⊥ messages, fed by `Finalized` of `V_s`.
   Form (a) is the smaller change and matches how a cut-off validator catches up today.
5. **Serving nodes outside the current set.** Chain Sync and State Sync answer and send chain
   votes to registered validators of the next epoch (and the transport needs them in its peer
   table, which is its allow list: F-transport-auth); a `ChainCert` is verified against the set of the epoch of its slots.
6. **Configuration.** `B` as a chain constant; refuse to start unless `B ≤ D`,
   `D·τ ≥ lead + Λ + E` (with a configured `E`) and `D + A − 1 < L`.
7. **Tests.** A seam in steady state; a stall longer than `D` with a boundary block in flight,
   heal on and off the slot grid; a minority cut off across a seam; a validator set that grows
   and one that shrinks (other stake, other `B`); a joiner that is behind; a late validator
   set.

## 8. Open questions

1. Alignment (§5.6): is option 1 acceptable to the owners of the proposer schedule, and what is
   `A`?
2. The epoch announcement (§5.5): adopt it, or require execution for the next set and State
   Sync for everything else?
3. `D`: 5 000 slots are 500 s at τ = 100 ms. A larger `D` costs later activation of stake and
   buys margin for `E` and fewer recovery steps.
4. Who is paid by `Reward` in a block with several proposers, and who generates the system
   transactions (general to Cadence).
5. How long a validator that left must keep answering chain votes, and how the staking
   contract's withdrawal delay relates to it.
6. Observer mode: form (a) or (b) of §7, item 4.
