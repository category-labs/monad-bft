# Fixed schedule: independent adversarial review

Scope: the fixed-schedule runtime as first implemented and integrated
(`monad-pq-chorus/src/schedule/*`, the changes to `monad-pq-chorus/src/slot/` and
`monad-pq-node/src/`), the design `docs/pq-fixed-schedule.md`, the findings known at the time
`docs/pq-fixed-schedule-findings.md` (FS-1..FS-22), the Lean spec (`quantum-cadence`,
`fixed-schedule-witnesses`, `docs/FixedSchedule.md`) and the paper. File and line references in
sections 1 and 2 are to the reviewed version; the code has moved since. The **status** column of
the table and the **Status** line of each finding give the state of the code in this stack (the
findings doc has the details); general issues of the prototype are referenced as I-n
(`docs/pq-issues.md`). Times and counts in the reproducers below are from the chorus swarm
harness (short links, Δ = 50 ms) and describe this proposal only; evaluation figures, all on
the global WAN, are in `docs/pq-eval-fixed-schedule.md`.

The review adds tests only (commit `pq-test: review reproducers and an adversarial sweep for the
fixed schedule`):

- `monad-pq-chorus/tests/review.rs`: the reproducers. A test that shows an open defect is
  `#[ignore]`d and names its finding; run them with
  `cargo test -p monad-pq-chorus --test review -- --ignored`. All four failed on the reviewed
  version. R-4 and R-6 pass since their fixes and are no longer ignored; R-1 and R-2 are open and
  stay ignored.
- `monad-pq-chorus/tests/review_sweep.rs`: the randomized adversarial sweep (section 3).
- `monad-pq-chorus/tests/common/{mod,node}.rs`: two harness hooks. `Params::tweak` adjusts the
  `ScheduleConfig`, and `Scenario::skews` gives each node's clock its own offset from simulation
  time (the node's runtime, alarms and DA script all run on its local clock).

Severity: **critical** means safety under the stated assumptions; **high** means safety under a
realistic weakening of them, or permanent loss of liveness within the fault budget; **medium**
means degraded liveness or timing, or a resource bound that can be broken; **low** means a corner
case or a latent defect; **info** means an observation. Class: safety, liveness, dos, conformance,
protocol.

## 1. Findings

| id | sev | class | finding | reproducer | status |
|---|---|---|---|---|---|
| R-1 | high | protocol / safety | Unauthenticated `Finalized` / `RangeFinalized` decide slots. Ranges and `Status` add amplification. | `review.rs::forged_finalized_does_not_decide_slots` | open (= I-3); transport comment corrected |
| R-2 | high | liveness | FS-1 needs only one restart, not f + 1: f silent Byzantine validators plus one restarted validator stall the cap for good. | `review.rs::one_restart_with_f_silent_validators_keeps_the_cap_moving`, sweep seed 7 | open (= I-6; FS-1) |
| R-4 | medium | liveness (timing) / dos | A validator whose clock is behind by less than `clock_skew` misses every slot and lives on `Status` serving. | `review.rs::a_validator_slightly_behind_keeps_up_without_status` | fixed |
| R-5 | medium | dos | CPU fan-out per message: an unsigned `RangeFinalized` reaches every instance it covers. Every input walks every instance. The non-empty tally is rebuilt on every evaluation. | analysis only | fixed |
| R-6 | medium | dos (memory) | A validator whose cap is stuck for good keeps every later finalized slot in `pending` (and in the node's collector), without bound. | `review.rs::a_stuck_validator_keeps_bounded_state` | fixed |
| R-3 | low | safety (latent) | `repeat_finalized` announces `Finalized(empty)` for a halted slot whose meta-block it can no longer find. | analysis only (no valid config reaches it today) | fixed |
| R-7 | low | protocol | The boot guard trusts the wall clock across restarts. A backward clock step makes slots opened before the crash active again, and a correct validator then double-votes. | analysis only | open (= I-7) |
| R-8 | low | conformance | Halted slots stop all retransmission. The spec's N-delivery for laggards is replaced by `Status` serving, which is gated on a 2Δ lag. This deviation is not in design §10. | analysis only (FS-4 measures it) | documented (design §10) |
| R-9 | info | conformance | `receive` steps the gate before it handles the message. A halt delivered exactly at `D_s` therefore declines `s` and then opens it late, instead of opening it. | analysis only | fixed |
| R-10 | info | conformance | `default_concurrency` assumes a 5Δ Coda timer. With `coda_timeout_deltas > 5` it under-sizes `B`. | analysis only | fixed |
| R-11 | info | test gap | The swarm harness restarts from the gate's cap, the node from the ledger's cap. A restarted node also cannot serve slots below its restart cap. | analysis only | fixed |
| R-12 | info | dos | No negative cache for bad signatures. Every range or per-slot message with an invalid signature that passes `admits` costs one ML-DSA verification, as often as it is resent. | analysis only | fixed (= I-8, shared cache) |

### R-1 (high, protocol / safety): unauthenticated `Finalized` decides slots; ranges and `Status` amplify it

**Evidence.**

- `PqMessage::Finalized` (`message.rs:95`) and `ScheduleMessage::RangeFinalized` / `Status`
  (`schedule/message.rs`) carry no signature. The sender id comes from the transport frame.
- `monad-pq-node/src/transport.rs:17-27` checks that a validator frame's UDP source address
  equals the claimed id's configured address. Its comment says this "stops off-path spoofing of a
  sender id". It does not: an off-path attacker who can send raw IP packets puts any source
  address into a datagram. Only BCP-38 ingress filtering stops that, and the attack needs no
  reply. Design D12 / R3 accept the risk "for testing".
- The fixed schedule makes `Finalized` the **only** way a validator that did not take part in a
  slot learns its outcome (declined, passive, laggard, restart). `CapAdvance` is gone, and the
  book finalizes a non-empty meta-block from `weak` per-slot `Finalized` (`book.rs:510-531`,
  materialize). That raises the stakes of the assumption.
- Amplification by ranges (`runtime.rs:536-551`). One `RangeFinalized{0, h}` per forged id lands
  in the book for every declined or passive slot, and is injected as `Finalized(empty)` into
  **every opened instance in the range**. Forged frames from 2f + 1 ids finalize **and halt** every
  slot up to the horizon empty, including slots that are being decided non-empty at that moment.
  That splits correct validators.
- Forged non-empty `Finalized(x)` with roots that do not exist finalizes `x`. The node's collector
  then waits on DA for proposals that nobody holds, which blocks the in-order ledger behind the
  slot (FS-19) until `give_up_below`.
- Reflection through `Status`. A spoofed `Status{cap: 0}` "from" victim V makes each of the n − 1
  validators send V up to `W` = 1024 per-slot `Finalized`, plus `RangeFinalized` runs
  (`runtime.rs:994-1040`). The rate limit is one serving per (server, V) per `serve_interval` =
  2Δ: up to about `(n − 1) · 10 · 1024` messages/s at V for a few spoofed datagrams. FS-12 covers
  a Byzantine `Status`. This variant needs no validator key.

**Reproducer.** `review.rs::forged_finalized_does_not_decide_slots` runs one runtime (n = 4) alone,
so its slots stall, and opened instances exist up to slot 12. It then feeds 3 forged
`RangeFinalized{0, 12}` and 3 forged `Finalized(x)` for slot 12, where `x` has made-up roots. In
result, **13 slots are appended from 6 frames**: slots 0-11 empty (opened ones included) and slot 12
as `x`.

**Fix.**

- Sign `Finalized` and `RangeFinalized`. The proposal already says "one signature each". One
  ML-DSA signature per range keeps the O(1) stall cost, and the spec's chain certificate
  (`halted_holds_quorum`, "signed Finalized from 2f + 1") then exists for real.
- Or require authenticated channels (`monad-wireauth`) before any deployment with untrusted
  networks.
- Correct the transport comment.
- For `Status`: serve only over authenticated channels or signed `Status`, and serve from f + 1
  peers rather than n − 1 (FS-21 already suggests this).

**Status.** Open (= I-3): no authentication was added. The transport comment, the deploy
README and `pq-cadence.md` D12 / R3 no longer claim that the source-address check stops spoofing
(`pq-doc: the source-address check does not stop spoofing; drop stale paths`). The reproducer
stays ignored; the options and their cost are in the findings doc.

### R-2 (high, liveness): one restart and f silent validators stall the cap for good (FS-1 sharpened)

**Evidence.** FS-1 pins "f + 1 validators restart together". What counts is the number of
validators that cannot vote in a slot, and Byzantine validators count toward it. A restarted
validator is passive in `[cap, first_active)` (`gate.rs`, `runtime.rs:296-301`, slot `Passive`
mode: no vote, no path vote, no Coda). Suppose it crashed inside a slot's voting window, between
`start(s)` and its own vote, or while the slot was in Coda. The slot then has at most n − f − 1
voters, and the halting gadget needs `strong` `Finalized` that no one can produce. Every correct
validator stops at `s`, and B slots later the gate stops opening. Nothing recovers this; the
design's escape is persistence (FS-1's plan).

**Reproducer.** `review.rs::one_restart_with_f_silent_validators_keeps_the_cap_moving`: n = 4,
node 3 silent, node 2 crashes at 1055 ms (after `start(10)` = 1050 ms, before its early vote at
about 1060 ms) and boots at 1500 ms. The logs of nodes 0, 1 and 2 stop at slot 10 forever. The
control run without the silent node passes (log ≥ 50). The sweep hit the same thing on its own
(seed 7: n = 4, one noise-only Byzantine, slot 1 in Coda under 60 % loss before GST, node 0
restarted at GST, every log stops at 1). The sweep counts that seed as beyond the fault budget.

**Impact.** The fault budget is f **including** validators that are rebooting or have recently
rebooted. A system that must tolerate f Byzantine validators and still survive a routine restart
needs the FS-1 persistence. It is not an optimization for correlated restarts.

**Fix.** FS-1's plan: persist the own signed votes, path votes and Coda state before sending,
plus a high-water mark. With that, a restarted validator re-sends instead of going passive.

**Status.** Open (= I-6, FS-1): needs persistence; the reproducer stays ignored.

### R-4 (medium, liveness/timing, dos): a validator slightly behind lives on `Status`

**Evidence.**

- `on_slot_message` (`runtime.rs:404-416`) drops every message for a slot without an instance at
  or above `horizon()`, the slots with `D_s ≤ now + skew` (`runtime.rs:383`). That includes
  positive votes, all path votes, and **all `Finalized`**.
- A validator whose clock is behind by ε opens `s` ε late.
- The others (fast path) halt within about 4 hops after `start(s)`, drop the instance
  (`runtime.rs:640`), and stop retransmission (`slot/mod.rs:1031`; `finalized_repeats` defaults
  to 0).
- So for ε a bit below `clock_skew` (≈ 42 ms and more here, `clock_skew` = Δ = 50 ms), the late
  validator gets nothing for the slot, and learns its outcome only once its cap deadline is 2Δ
  past and it asks with `Status`.

**Reproducer.** `review.rs::a_validator_slightly_behind_keeps_up_without_status`, n = 4, node 3's
clock at −45 ms:

- node 3 sends 25 `Status` in 5 s, and each one is served by all three peers;
- it appends every slot 85 or 185 ms after node 0, alternating (τ = 100 ms);
- its votes never count.

**Impact.**

- A validator that is "within tolerance" is permanently a laggard. It doubles as a steady `Status`
  load: n − 1 servings per 2Δ.
- If f validators are in this state, every remaining fault costs the fast path. FS-11's "0 Status
  in steady state" does not hold under clock skew.

**Fix.**

- Keep `Finalized` (and buffer, bounded, the votes) for slots with `start(s) ≤ now + skew`, not
  only `D_s ≤ now + skew`, and feed them when the gate opens the slot.
- Or keep one own `Finalized` repeat after a halt: `finalized_repeats = 1` removes all `Status`
  here, and the delay drops to about 70 ms. The first option also fixes the delay.

**Status.** Fixed: messages for slots that start within the skew are kept (book) or buffered
(≤ 64 per sender) and replayed at the open. The reproducer passes (0 `Status`) and is no longer
ignored. `finalized_repeats` stays 0.

### R-5 (medium, dos): CPU fan-out per inbound message

**Evidence.**

1. `RangeFinalized` (`runtime.rs:536-551`) calls `handle_message` and the instance's `settle()`
   on **every** instance whose slot the range covers. It does so even when the book did not change
   and the instance already holds that sender's `Finalized` (the gadget ignores the duplicate
   after the work is done).
   - The message is unsigned and about 20 bytes, so it costs the attacker nothing. A Byzantine
     validator can repeat it at line rate.
   - Instances are not bounded by B: materialized instances add up to W = 1024 during a laggard's
     catch-up.
2. Every `receive` runs `settle()` twice. Each run walks all instances (`drain_instances`, the
   `max_coda` scan) and, when the book is dirty, rebuilds `excluded()` from all instance keys:
   O(#instances) per message.
3. `DeclineBook::evaluate` (`book.rs:510-531`) rebuilds the non-empty tally for every
   unmaterialized slot in the tally on every evaluation. Each inserted message triggers one
   evaluation. During a long stall or catch-up (`horizon − cap` large), f Byzantine senders can
   each hold `finalized_per_sender` = 2W = 2048 entries that never reach `weak`. That makes each
   evaluation O(f · 2W · k), and the memory f · 2048 metablocks.

**Fix.**

- Skip the fan-out when the book already holds the sender's run (check `admits` first, as the
  signed kinds do) or when the instance already holds the sender's `Finalized`.
- Keep the tally incremental (per slot: a count per meta-block, updated on insert).
- Cap materialized instances (materialize the lowest slots first, the rest on demand).
- Bound the non-empty tally to `[cap, cap + W)` instead of 2W per sender.

**Status.** Fixed: the fan-out checks the book and the instance first, `settle` drains only
touched instances, and the non-empty tally is incremental and limited to `[cap, cap + W)`.

### R-6 (medium, dos/memory): a stuck cap keeps every later slot in memory

**Evidence.**

- `record_final` (`runtime.rs:650-658`) inserts every finalized slot at or above `log_next` into
  `pending`, and `append_log` releases only the gapless prefix.
- A validator whose cap is stuck for good keeps finalizing later slots through the gadget from
  its peers' `Finalized`, and keeps every one of them. Ways to be stuck for good: FS-1, FS-2, FS-3
  (behind by more than the peers' retention), R-2.
- The node's `PqFinalizationCollector::done` does the same.

**Reproducer.** `review.rs::a_stuck_validator_keeps_bounded_state`. A laggard is cut off beyond the
peers' retention (W = retention = 12, FS-3) and the run is measured at three end points. Slots
held beyond its log end: **67 / 117 / 167 at slots 100 / 150 / 200**, linear, forever. With
`τ` = 100 ms that is 864 k meta-blocks a day.

**Fix.** Do not finalize, or forget, slots beyond `log_next + W` (they can be learned again when
the log gets there), or stop the gadget beyond `cap + W`. Report a stuck cap loudly. It needs
state sync, and FS-3 says that is out of scope.

**Status.** Fixed: the book decides nothing beyond `cap + W`; the reproducer holds 0 and is no
longer ignored. A cap behind by more than the retention is logged once.

### R-3 (low, latent safety): `repeat_finalized` defaults an unknown slot to empty

**Evidence.** `runtime.rs:972-983`: when a repeated slot's meta-block is in neither `pending` nor
`retained`, the `_ =>` arm adds it to the `RangeFinalized(empty)` that goes out. A non-empty slot
appended and then trimmed by `finalized_retention` before its repeat would be announced as empty.
A correct validator would then contradict its own `Finalized(x)`, and with f Byzantine
validators that is f + 1 empty `Finalized`. With the validated configurations (retention ≥ W, a
laggard's backlog ≤ retention) and the default `finalized_repeats = 0`, the log cannot outrun the
retention between two repeats. No reachable trigger was found: the attempted swarm reproducer stayed
clean, and the configuration that would trigger it, retention below the lag, hits FS-3 first.

**Fix.** Treat "not found" as "do not repeat". Never default to empty.

**Status.** Fixed: a slot that is not retained is skipped.

### R-7 (low, protocol): the boot guard trusts the wall clock

**Evidence.**

- `monad-pq-node/src/clock.rs`: the clock is anchored to `SystemTime` at process start and
  monotonic from there on.
- After a restart, `boot = clock.now()` and the guard keeps passive the slots with
  `start(s) ≤ boot + skew` (`runtime.rs:299`).
- If the system clock was stepped back during the old incarnation (NTP step, VM resume), the old
  incarnation ran ahead of the new anchor. Slots it opened and voted in can then have
  `start(s) > boot + skew` once the restart is faster than the step minus the skew. The new
  incarnation votes in them again, possibly differently: a correct validator equivocates, and
  `ConflictingVotes` evidence follows.

**Fix.** Persist a high-water mark: the highest slot opened or declined, written ahead (FS-1's
item 4). Make `first_active` the larger of the time-based guard and that mark plus one.

**Status.** Open (= I-7).

### R-8 (low, conformance): halted slots stop all retransmission

The spec (lean-spec §5, "When a slot's broadcasts may end") requires every broadcast, `Finalized`
after halting included, to stay alive until every correct validator has completed the slot. The
laggard gadget depends on it.

The implementation instead does this:

- It drops the instance at halt (`runtime.rs:640`, `slot/mod.rs:1031`).
- It retransmits ranges only while some covered slot is unhalted (`runtime.rs:895-935`).
- It replaces the rest with `Status` serving from the retained log, which only starts once the
  laggard's cap deadline is `status_lag` = 2Δ past.

This keeps eventual liveness. By induction on the lowest slot not halted at every
correct validator: anyone who halted it has `log_next` above it, so serves it, and `f + 1`
served `Finalized` plus the own one reach `strong`. But the premise the Λ bounds rest on
(N-delivery within Δ) does not hold, and R-4 is the result. Design §10's deviation table should
list it.

The router's comment at `monad-pq-node/src/router.rs:182-183` ("after halt only Finalized stays
alive, in the network's repeater") is stale: nothing repeats it.

**Status.** Documented in design §10; the router comment is corrected.

### R-9 (info, conformance): a halt arriving exactly at `D_s`

`receive` (`runtime.rs:1061-1070`) steps the gate (in `settle`) before it handles the inbound
message. A message at exactly `D_s` that halts `s − B` therefore makes the gate decline `s`, then
open it late at the same instant. Its vote is then ⊥ instead of carrying the chunks it holds.

Lean allows both orders (F-C2-1). Design §2.1's intent ("open first") and the classic L-instant
ordering (deliveries before time-triggered rules) prefer handling the message first. With ns
timestamps this is rare.

**Status.** Fixed: `receive` handles the message before stepping the gate.

### R-10 (info): `B` assumes the 5Δ Coda timer

`ScheduleConfig::default_concurrency` (`runtime.rs:167-178`) uses `ℓ_fb = (9k + 5)Δ`, which is
derived for a 5Δ view timer. `QuantumConfig::coda_timeout_deltas` may be larger (validated ≥ 5),
and then `B` is too small for `Δ + Λ ≤ B·τ`. Scale the 9k term by the configured timeout.

**Status.** Fixed: Λ uses ((T + 4)k + 5)Δ with T = `coda_timeout_deltas`.

### R-11 (info, test gap): the restart cap

- The swarm harness restarts a node from its gate cap (`tests/common/node.rs:107-110`).
- The node restarts from its ledger's contiguous prefix (`monad-pq-node/src/lib.rs:117-130`).
  That prefix can lie above the gate cap: slots finalized and appended but not halted.
- After a restart those slots count as halted, and the node never sends anything for them again.
  `retained_from = cap`, so it cannot serve them either, although the ledger has them.
- So no swarm scenario exercises the node's actual restart semantics.

This is harmless while other validators retain those slots. Under a correlated restart (FS-1) it
makes recovery harder: the lowest-cap node can be served by no one.

**Status.** Fixed: the swarm harness restarts from the log's end, as the node does.

### R-12 (info, dos): no negative signature cache

`on_schedule_message` verifies a range whenever `admits` or an instance `wants_range_*`
(`runtime.rs:484-534`). An invalid range is never kept, so the same bad frame is verified again
each time it arrives. The per-slot path (`slot/mod.rs:605-608`, conflict check) behaves the same.

This is not amplification: one verification per message, the same as per-slot. But it is free
for the attacker. A per-sender budget or a cache of failed `(sender, digest)` would bound it.

**Status.** Fixed (= I-8) with the cache of failed checks of the shared commit `pq: skip
verifying own looped-back votes; remember failed signature checks` (`RejectedChecks`: 256 per slot
instance, 4 096 in the runtime for range votes and the per-slot votes of declined slots). An
earlier separate negative cache of the fixed-schedule runtime is removed in its favour.

## 2. Checked and found sound

**Own equivocation (item 1).** Every path by which a correct node signs a slot's vote or path
vote:

- At the decline: the `voting` set is the declined slots minus the halted ones (`runtime.rs:771`).
- Book rule 1: signed in the same `settle` iteration as it is decided, before the next gate
  step.
- Late open: `own_votes().contains` leads to `not_participating` with the `DeclineSeed`, so
  `sent_vote = true`, and `path_vote` is set from the covering signed range.
- Materialize: excluded from the book from then on; seeded likewise.
- Restart: passive covers `start(s) ≤ boot + skew`, which includes every slot opened or declined
  before the crash, modulo R-7.
- Same-instant re-entrancy: injections only queue outputs.

No path signs two different votes or path votes. None finalizes two outcomes: `materialize`
requires `!own_finalized`, a seeded instance never calls `finalize`, and the book excludes slots
with instances. The swarm monitor checks exactly this across book, instances and incarnations;
the sweep never tripped it.

**Counting (item 2).**

- Per sender and kind, the book keeps one `KeptRanges` and counts its union, so overlapping
  ranges, a range plus a per-slot message, or eviction and re-insertion count once.
- Instances keep one vote, one path vote and one `Finalized` per sender (first kept).
- Empty versus non-empty `Finalized` of one Byzantine sender count once per meta-block (FS-8).
- Thresholds: `weak = f + 1`, `strong = ⌈(n + f + 1)/2⌉`. They agree between the book and the
  instance, and are right for n ≠ 3f + 1: two strong sets meet in ≥ weak, and n − f ≥ strong.
  The sweep also ran n = 5, 6, 8, 9.
- Range signatures cover `(kind domain, from, to, signer)`, and a range never passes for a
  per-slot message.
- Eviction affects only the sender's own ranges. The `MAX_INTERVALS` limit also caps how far a
  Byzantine sender can fragment honest `P[me]` / `F[me]`, which bounds the retransmission count.
  Checked by analysis: a Byzantine sender's alternating singleton ⊥ votes are kept at most
  8 at a time.

**Non-empty from f + 1 unsigned `Finalized` (item 3).** Under authenticated channels this is
sound. A correct node sends `Finalized(x)` only after finalizing `x`, by any of these paths: an
instance's `finalize`, `RangeFinalized` of `own_finalized`, serving from the retained log, or
repeats (modulo R-3). So `weak` matching includes at least one correct finalizer. Without
authenticated channels, see R-1.

**Liveness (item 4).**

- Retransmission re-delivers what a late opener needs. Unhalted senders keep their per-slot
  messages and Coda alive. If any correct validator halted, the late opener needs only
  `Finalized`, which `Status` serving provides from the halted validator's log. The induction in
  R-8 shows there is always a server.
- Coda with late joiners: every correct validator can open the lowest unhalted slot, since its
  cap is at least that slot.
- Evicted ranges come back with the next retransmission once the cap moves, and the lowest runs
  are kept.
- Within the budget and without skew, the sweep found no stall (section 3).
- The open liveness issues are R-2, R-4 and FS-1/2/3.

**DoS (item 5).**

- Materialization needs `weak` matching (a correct finalizer), so Byzantine validators cannot
  force it.
- Range verification is one ML-DSA verification per admitted or useful message, never per
  covered slot, and fan-out into instances reuses the verified range.
- `Status` serving is rate-limited per peer.
- Wakes are deduplicated and cancelled at halt.
- The remaining issues are R-5 and R-6.

**Ledger (item 6).**

- `Appended` is gapless and in order (monitor); its meta-block is the first `Final` of the slot.
- No duplicate after a restart: the log starts at the restart cap, and the harness re-appends
  are checked for agreement.
- Head-of-line blocking is as FS-19 says.

**Gate (item 7).**

- Opening is eager: `settle` re-steps after every cap advance.
- A slot opens only with all smaller ones open and `s < cap + B`, and opens before it declines
  within a step.
- Decline happens exactly at `D_s` on the local clock, for every unopened slot, far ahead of the
  gate too.
- A declined slot has no fallback step: `try_accept`, `try_adopt`, Coda start and speculation
  all require `Participating`. Coda messages are buffered but `settle` is a no-op until `start`.
- A declined node sends only the all-⊥ vote (range), the all-fast-⊥ path vote and `Finalized`.

The gate proptest, the monitor and the sweep agree. Deviation: R-9.

## 3. The adversarial sweep

`tests/review_sweep.rs::adversarial_sweep`, run with `SWEEP_SEEDS=a..b` on 16 processes. Each seed
draws:

- **Size.** n ∈ {4, 7, 10} (with `SWEEP_ODD_N`, also {5, 6, 8, 9}), k = min(n, 4) lanes,
  B ∈ {1..4}.
- **Byzantine validators.** Up to f, each in a random mode:
  - noisy: forwards its own messages to random subsets, plus noise;
  - noise-only;
  - equivocator: its own messages to half the validators, mutated ones to the other half.
  The noise is well-formed messages under the Byzantine validator's own key, for slots around
  the current one, and covers every message type:
  - per-slot votes and path votes with random ⊥ / root / foreign-root entries (fast and
    fallback);
  - random `Finalized`;
  - Coda Prepare, Vote1, Vote2 and Echo, with random views and values;
  - `RangeVote`, `RangePathVote` and `RangeFinalized` over random ranges (1 to 40 slots);
  - `Status` with a random cap.
- **Restarts.** Of correct validators, crash and boot before GST. Usually Byzantine plus
  restarted ≤ f; in about 20 % of seeds up to f restarts on top of the Byzantine validators
  (safety only).
- **Network before GST** (GST ∈ [1.2 s, 6 s]):
  - 0-3 partitions of random sides, up to 4 s long;
  - 0-4 directed link cuts;
  - loss of 0 / 10 / 30 / 60 %.
- **Clocks.** In half the seeds, per-node clock offsets in ±25 ms (pairwise within
  `clock_skew`).
- **Run length.** Until GST + Λ + 2.5 s.

Checks:

- every correct node's monitor (all of design §9 except timing);
- `assert_safety`: agreement across nodes and incarnations, one `Final` and one halt per slot,
  halt matches `Final`, gapless log;
- liveness when Byzantine plus restarted ≤ f: every slot with `D_s ≤ end − Λ` is in every
  correct log.

Result: **152 000 runs, no safety violation, no monitor violation, no liveness failure within the
budget.** The runs, at about 25 minutes on 16 cores:

| seeds | runs | variant |
|---|---|---|
| 0..16 000 | 16 000 | no clock offsets, GST ≤ 4 s |
| 100 000..116 000 | 16 000 | offsets |
| 200 000..296 000 | 96 000 | offsets |
| 400 000..424 000 | 24 000 | `SWEEP_ODD_N` |

Liveness was checked in roughly 80 % of the runs (those within the budget). Outside the budget,
seed 7 stalls for good. That is R-2: one restart plus one Byzantine validator, n = 4. The sweep
counts it as expected.

The sweep cannot reach these: R-1 needs a spoofing network; R-4 needs offsets near the full
tolerance, and the sweep keeps pairwise offsets at 50 ms or less, but places each node within
±25 ms; R-5 and R-6 are about cost, not correctness.

Rerun one seed with `SWEEP_SEED=<seed>` (verbose: the case and per-node summaries).

The table above is the review's run on the reviewed version. On the code of this stack (with the
fixes of the status column and the shared retransmission backoff on by default) the sweep was run
again for seeds 0..5 000 (clock offsets in half of them, as drawn; without `SWEEP_ODD_N`): **5 000 runs, no safety, monitor or
liveness anomaly** (8 processes, about 35 s each). The test prints its counts (`SWEEP runs=…
anomalies=…`, visible with `--nocapture`) and does not fail on an anomaly; read the output.

## 4. Overall judgement

The per-slot rules the fixed schedule adds are implemented faithfully, and the review found no safety
violation under the stated assumptions (authenticated channels, no backward clock step):

- gate, decline and passive modes;
- the book's three rules;
- the seeding at a late open or a materialization;
- range counting.

The monitor's invariants held in every one of the sweep's runs, and every own-equivocation path the
review could construct is closed. Liveness holds within the budget and without skew, including mixed
slots, Coda with late joiners, long stalls and catch-up beyond B.

The weak points are at the edges the protocol leaves to the implementation:

- **Authentication.** `Finalized` is unsigned and now the only catch-up path, and the UDP
  source check does not stop spoofing (R-1).
- **Persistence.** One restart plus f silent validators is fatal (R-2), and the boot guard
  trusts the wall clock (R-7).
- **Timing under skew.** Slots beyond the horizon are dropped and halted slots stop
  retransmitting (R-4, R-8).
- **Resource bounds once the cap is stuck** (R-5, R-6).

R-1 and R-2 should be fixed before anything runs outside a trusted testbed. R-4 is cheap to fix
(`finalized_repeats = 1`, or a wider horizon for `Finalized`).
