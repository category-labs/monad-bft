# Quantum Cadence: issues in the paper and in the prototype

This report lists the issues of the Quantum Cadence **paper** (part A) and of the **prototype** on
`mcp-dev-pq-claude` @ 849dc59f3 (part B). I-4 and I-10 also affect the fixed-schedule prototype;
issues of that prototype alone are out of scope.

Sources: a code survey of the prototype; the baseline evaluation on a global WAN
(`docs/pq-eval-baseline.md`: the suite in `monad-pq-node/tests/eval` on the prototype with the
fixes listed in part B; every eval number quoted here is from that evaluation, on a
network of ten public-internet regions with Δ = 200 ms, unless it says the 8-host `mcp_test`
table or "earlier LAN run": a few figures are from the suite's first run on the unfixed
prototype, on a LAN (n = 8, Δ = 50 ms, 10 ms one-way) and on the `mcp_test` matrix (Δ = 150 ms),
whose "anomaly" numbers they cite; that run's report is not in the repository); a Lean formalization of the protocol; the paper (`quantum-cadence` repository @ 4e799f2).
Every lead was checked against the baseline code or the paper text before it was listed here.
Several were corrected in the process; see "Leads that did not hold" at the end.

**Eval scenarios** (n = 8 to 190; see the evaluation for the network model): S1 steady state; S3
0.1 %, 1 % or 10 % message loss; S4 a stall of K slots (no quorum), then a heal; S5 f nodes cut
off for K slots, then a heal; S6 silent proposers or mute validators; S7 equivocation; S8 a
restart and a late join.

**Columns.**
- **Severity.** Critical: safety under the stated assumptions, or loss of liveness that one faulty
  validator can cause. High: safety under a realistic weakening of the assumptions, or permanent
  loss of liveness within or just past the fault budget. Medium: degraded liveness, a resource
  bound that can be broken, or a missing guarantee. Low: cost, a corner case, or a latent defect.
  Info: an observation.
- **Class.** safety / liveness / dos / performance / conformance / doc.
- **Verified.**
  - *reproduced*: a test or measurement on the baseline shows it.
  - *code-read*: the code or paper text was read and the argument checked; no run.
  - *not verified*: taken over from a source, not re-checked.

## Commits

The test infrastructure and the fixes are commits on `mcp-dev-pq-claude`, on top of the prototype
(849dc59f3; 88fd09a94 before its rebase onto mcp-dev): first the support commits (test and
simulation infrastructure, no change to the runtime), then this report and one commit per fix.
Commits are named by
subject below. Each has one topic; at each of them `cargo test -p monad-pq-chorus -p monad-pq-da
-p monad-pq-node` is green and clippy (the `CHECKS.sh` lint set) is clean for the pq crates.

| kind | commit | what | regression test |
|---|---|---|---|
| fix | `pq-doc: the source-address check does not stop spoofing; drop stale paths` | I-14: spoofing claim, stale paths | none (docs and comments only) |
| fix | `pq: skip verifying own looped-back votes; remember failed signature checks` | I-8: own looped-back votes unverified; failed checks remembered | `slot::tests::own_looped_back_votes_are_not_verified`, `…a_resent_invalid_vote_is_verified_once` (fail on the baseline) |
| fix | `pq: back off the retransmission of a slot without progress` | I-4: backoff of slots without progress, limit 2Δ | `slot::tests::a_slot_without_progress_backs_off_its_retransmissions` and 5 more |
| fix | `pq: a peer cap advance needs f + 1 validators and a plausible cap` | I-1: `CapGuard`, f + 1 announcements and a plausible cap | `scenarios::byzantine_cap::one_byzantine_cap_advance_skips_no_slot`, `…one_byzantine_cap_advance_far_ahead_stalls_no_one` (fail on the baseline), `cap_guard::tests` (3) |
| support | `pq-test: per-node clock offsets in the chorus swarm harness` | per-node clock offsets in the chorus swarm harness | `tests/skew.rs` |
| support | `pq-test: a randomized adversarial sweep of the chorus swarm` | randomized adversarial sweep of the baseline runtime; finds I-15 | `tests/sweep.rs`: `adversarial_sweep` (`#[ignore]`), `adversarial_sweep_smoke` (3 seeds, by default) |
| support | `pq-test: spoofed injections and forged-sender reproducers` | spoofing injection; I-3 reproducers, `#[ignore]` | `tests/spoofing.rs`: `forged_strong_finalized_breaks_agreement`, `forged_weak_finalized_with_made_up_roots_breaks_agreement`, `forged_cap_advance_skips_slots` (fail), `without_forgery_every_node_finalizes_every_slot` (control) |
| support | `pq-test: reproducer for one restart beside f silent validators` | I-6 reproducer, `#[ignore]` | `scenarios::reproducers::a_restart_beside_f_silent_validators_keeps_the_chain_moving` (fails) |

## Summary

| id | sev | class | issue | verified | commit |
|---|---|---|---|---|---|
| P-1 | high | liveness | No absolute bound on Coda latency after GST (T-bounded); every "constant" bound depends on it | code-read | – |
| P-2 | high | conformance | The Conductor (§6) is an outline: ACS, FinalizedUpTo, catch-up, payload retrieval, ledger totality are unspecified | code-read | – |
| P-3 | medium | safety | Finalized and Coda rest on authenticated channels; the paper does not say how to obtain them post-quantum | code-read | – |
| P-4 | medium | liveness / dos | A slot's broadcasts never end, Finalized included; no condition says when they may | code-read | – |
| P-5 | medium | liveness | Data retrieval after a gadget finalization is outside the protocol and has no time bound | code-read | – |
| P-6 | medium | conformance | Same-instant ordering of deliveries and time-triggered rules is not specified; two proofs need one order | code-read | – |
| P-7 | low | liveness | Lemma 3 (proposal inclusion) needs Δ > 0, which is never assumed | code-read | – |
| P-8 | low | doc | "Decides within two message delays, whatever the faulty validators do" needs that no correct validator stops before VOTE-2 | code-read | – |
| P-9 | low | conformance | "The first clean set obtained" is ambiguous at one instant and not persistent | code-read | – |
| P-10 | low | doc | Clock model: §3 synchronized clocks vs Coda's arbitrary pre-GST drift; start time "D − Δ" vs Conductor-chosen | code-read | – |
| P-11 | info | doc | Halting bound in two forms (prose max(T,H,GST)+2Δ vs Lemma 5 max(T,GST)+Δ) | code-read | – |
| P-12 | info | conformance | Thresholds and proofs assume n = 3f + 1 with equal weight | code-read | – |
| P-13 | high | liveness | Round-robin Coda leaders: up to f faulty leaders in a row, so the Coda bound and everything built on it grow linearly with f (87 s at n = 190, Δ = 150 ms) | code-read | – |
| I-1 | **critical** | liveness / dos | One Byzantine validator's `CapAdvance` makes every correct node skip any number of slots, or stall for good | reproduced | cap guard commit |
| I-2 | medium | liveness / conformance | A `CapAdvance` jump leaves permanent ledger gaps, including live slots, although the peers still hold what is missing | reproduced (eval) | – |
| I-3 | high | safety | Unsigned Finalized, Coda and CapAdvance; the source-address check does not stop spoofing | reproduced | spoofing commit, docs commit |
| I-4 | medium | dos / performance | Overdue slots retransmit every Δ without backoff or bound (17 MB/s per node with ML-DSA in a stall) | reproduced | backoff commit |
| I-5 | medium | performance | The Finalized repeater is 79 % of steady-state messages | reproduced (eval) | – (options below) |
| I-6 | high | liveness | No vote persistence: one restart beside f silent validators stops the chain for good | reproduced | reproducer commit |
| I-7 | low | safety | The boot guard trusts the wall clock across restarts | code-read | – |
| I-8 | low | dos / performance | No negative cache for bad signatures; own looped-back votes are verified | reproduced | signature commit |
| I-9 | low | conformance / doc | A committed lane DA never resolves reaches the ledger 50 slots late, as an empty payload that reads back as a decode error | code-read | – |
| I-10 | low | liveness (latent) | A slot whose proposer schedule fails is inert and stalls the cap | code-read | – |
| I-11 | low | liveness (latent) | Classic `CadenceRuntime`: `SlotOutput::Fault` never reaches the conductor | code-read | – |
| I-12 | low | performance | A restarted or late node reopens window 0 and votes ⊥ in 100 past slots | reproduced (eval) | – |
| I-13 | info | performance | With ML-DSA a vote is two fragments, which doubles effective loss | reproduced (eval) | – |
| I-14 | low | doc | Wrong spoofing claim in the transport docs; stale paths in `docs/pq-cadence.md` | code-read | docs commit |
| I-15 | **critical** | liveness | Permanent halt of every correct node after GST, with no Byzantine validator: one-shot `CapAdvance` and jumped nodes that never repeat Finalized | reproduced (sweep) | sweep commit (no fix) |
| I-16 | medium | performance | The proposal planner's chaining gate (y = 5 slots) withholds proposals whenever a slot takes more than 310 ms to finalize; under f mute validators most proposals are lost at n = 190 | reproduced (eval) | – |
| N-1 | info | performance / doc | A globally distributed network needs Δ ≈ 200 ms; the deployment uses 150 ms | code-read | – |

---

## Part A: issues in the paper

Paper paths are relative to the `quantum-cadence` repository. "Alg." line numbers are lines of
`algorithms/quantum-chorus.tex`.

### P-1 (high, liveness): no absolute bound on Coda latency after GST

**Description.**
- Coda's termination proof bounds the decision only relative to the first post-GST view V\*:
  "every correct validator decides by time τ(V\*) + 5Δ" (`appendix/b-coda-proofs.tex:344`).
- Nothing bounds τ(V\*) − GST. The proof argues only that V\* exists.
- The clock model allows "arbitrary drift of the local clocks before GST"
  (`sections/5-coda.tex:64–65`). Nothing says clocks are monotone, or that a view timer started
  before GST expires by some time after GST. A timer armed before GST can therefore fire
  arbitrarily late.
- The Lean model calls the missing premise (T-bounded): a view timer entered before GST has
  expired by GST + 5Δ.

**Consequence.**
- Every "constant" timing claim that goes through Coda has no constant: halting, slot totality,
  and the Conductor's "Totality would then hold within a constant time"
  (`sections/6-conductor.tex:37`).
- The eventual forms of these claims still hold.

**Fix.** Add (T-bounded) as a premise: clocks are monotone, and a timer started before GST
expires by GST + its duration. Alternatively, derive it from a drift bound before GST. An
implementation must honour it: no timer may be extended or postponed across a clock resync.

Even with (T-bounded), the bound after GST is not small: with round-robin leaders it grows
linearly with f (P-13).

### P-2 (high, conformance): the Conductor is an outline, not a specification

**What §6 promises.**
- A signature-free ACS per window, after Ben-Or, Kelmer and Rabin, ending with the slot halting
  rule (`sections/6-conductor.tex:21–24`).
- Completion at halting (`:30`).
- A cumulative `FinalizedUpTo` message (`:33–37`): it is replaced every Δ, names a point of a
  single chain together with hashes, fetches the chain at f + 1 senders and halts at 2f + 1.
- "Totality … within a constant time, whatever a validator's lag" (`:37`).
- The Conductor's retransmission obligations: "we leave these changes to a later version"
  (`:17`).

**What is not specified.**
- How the ACS output maps to a deadline.
- How a validator that halts via the gadget gets the reliable-broadcast values.
- How `FinalizedUpTo` is authenticated: it is unsigned, like Finalized.
- How "hashes that fit a single chain" are checked before fetching.
- The fetch protocol and its retention.
- How a laggard obtains payloads, and catch-up beyond retention.
- Late joiners.
- The no-gap ledger property. It is implicit in "a single chain that lists the finalized
  meta-blocks in slot order" (`:34`), but never stated.
- The constant-time totality claim also needs P-1 and a bounded fetch.

**Prototype.** The prototype implements none of it. It uses the classic
`CadenceConductor<NopAcs>`: fixed natural deadlines, no agreement, and an unsigned `CapAdvance`
jump (D5, D13). I-1 and I-2 are the price of that substitute.

**Fix.** Specify the Conductor before it is implemented. As a minimum:
- FinalizedUpTo's authentication;
- the catch-up fetch, its retention, and the payloads it serves;
- when per-slot broadcasts may end (P-4);
- the ledger's gap-freedom as a stated property.

### P-3 (medium, safety): Finalized and Coda rest on authenticated channels; no PQ realisation

**What the paper says.**
- Channels are "point-to-point authenticated" (`sections/3-model.tex:6`).
- Signatures are needed "only for accountability" (`:33`).
- Finalized carries no signature (Alg. lines 107, 110–113; `appendix/a-slot-proofs.tex`).
- Coda "uses no cryptography beyond the authentication of channels"
  (`sections/5-coda.tex:66`).
- The remark that authenticated channels themselves need cryptography is commented out
  (`sections/3-model.tex:34–35`).

**Consequences.**
- Coda's "computationally unbounded adversary" guarantee holds only if channel authentication
  is information-theoretic, or at least post-quantum. The paper does not say which.
- Without authentication, f + 1 forged Finalized(x) make a correct validator finalize any x
  (Alg. 110–111). That breaks agreement.
- In the prototype this is I-3.

**Fix.** State the channel assumption and its intended realisation (for example PQ key exchange
plus a MAC per frame), and its cost. Alternatively, sign Finalized and Coda messages. Signing has
costs; see I-3.

### P-4 (medium, liveness/dos): a slot's broadcasts never end

**Description.**
- Alg. 1 "never abandons a broadcast … also not when the validator halts"
  (`sections/4-quantum-chorus.tex:26`).
- "In this version, these broadcasts never end" (`:184`).
- Ending them is left to the Conductor (`sections/6-conductor.tex:17`, "a later version").
- Coda's last two views keep broadcasting after a decision.
- The laggard's halting gadget depends on Finalized staying alive. Nothing says how long is
  enough: the natural point is when every correct validator has completed the slot.

**Consequence.** Memory and bandwidth grow with the number of slots. Any implementation must
deviate. The prototype stops everything except Finalized at halt (D6), and repeats Finalized for
`certificate_retention` slots. The paper's liveness argument for laggards does not cover that
deviation. The prototype's own argument (doc §7) needs `retention ≥ lag_threshold` plus the
`CapAdvance` jump (I-2).

**Fix.** State a termination condition, for example "until 2f + 1 FinalizedUpTo cover the slot",
and prove the laggard case under it.

### P-5 (medium, liveness): data retrieval after a gadget finalization is unbounded

How a validator gets the chunks of a meta-block it finalized through the gadget "lies outside the
protocol" (`sections/4-quantum-chorus.tex:220`). The paper assumes only a retrieval mechanism
that delivers "eventually" (`:221`), and the follow-up to Lemma 4 relies on it. There is no time
bound and no retention bound.

In the prototype, DA serves 50 slots (`completed_slot_retention`). A node further behind never
gets payloads: see I-2 and I-9.

### P-6 (medium, conformance): same-instant ordering is unspecified

**What the paper says.** The only conventions are "Every rule fires as soon as its condition
holds, and a handler runs to completion" (`sections/4-quantum-chorus.tex:24`) and "Local
computation is instantaneous" (`sections/3-model.tex:27`). Neither orders a message delivery
against a time-triggered rule at the same instant.

**Proofs that depend on the order.**
- Lemma 3: the chunk is delivered "during [D − Δ, D]" (`appendix/a-slot-proofs.tex:126`), but
  Alg. line 65 votes when time reaches D. A chunk at exactly D must be handled first.
- The ⌊f/2⌋ accountability case: votes "by time D + Δ" against the path-vote rule at D + Δ.

**Fix.** State that deliveries are handled before time-triggered rules at the same instant (Lean
(L-instant)). The prototype has no such rule; ns timestamps make it rare.

### P-7 (low, liveness): Lemma 3 needs Δ > 0

The paper never assumes Δ > 0. At Δ = 0 the start time D − Δ is D, and Lemma 3 rests entirely on
the ordering gap of P-6 (Alg. 61 "time has not passed D" vs Alg. 65). The Lean model needs the
premise. **Fix:** add 0 < Δ to the model.

### P-8 (low, doc): "two message delays whatever the faulty validators do"

`sections/4-quantum-chorus.tex:294` and `sections/5-coda.tex:19` claim the leaderless first view
decides within two message delays. That needs no correct validator to stop (halt) before sending
VOTE-2, and validators may stop. The accountability proof handles that case; the claims do not
mention it. **Fix:** qualify the claims.

### P-9 (low, conformance): "the first clean set obtained"

Alg. line 39 says "return the first set S obtained", and `sections/4-quantum-chorus.tex:116`
says "reads the first one it obtains". At one instant there is no first, and arrival order is
not among the persistent variables, so after a crash "first" is undefined. No proof depends on
the choice. **Fix:** say "any clean set". The prototype fixes a deterministic one (D19).

### P-10 (low, doc): the clock model and the start time

- §3 says "validators have synchronized clocks" (`sections/3-model.tex:28`), with no precision
  and nothing about clocks before GST.
- Coda instead allows arbitrary drift before GST (`sections/5-coda.tex:64–65`). This
  inconsistency is the root of P-1.
- Alg. line 52 labels Step 1 "at time D − Δ", while §3 has the Conductor determine the start
  time.

**Fix:** one clock model, used in all sections.

### P-11 (info, doc): two forms of the halting bound

- The prose (`sections/4-quantum-chorus.tex:183`) says max(T, H, GST) + 2Δ, with T = the last
  start.
- Lemma 5 (`appendix/a-slot-proofs.tex`) says max(T, GST) + Δ, with T = all finalized.

The first follows from the claim on halting plus Lemma 5, so they do not contradict each other.
H itself is unbounded (P-1), so calling the bound "constant" is misleading.

### P-12 (info, conformance): n = 3f + 1, equal weight

The thresholds f + 1 and 2f + 1 and the Coda proofs ("As n = 3f + 1",
`appendix/b-coda-proofs.tex`) assume exactly n = 3f + 1 and equal weight. Stake is not modelled.
The prototype generalizes to `strong = ⌈(n + f + 1)/2⌉` with equal stake (D8). The generalization
is not covered by the paper's proofs.

### P-13 (high, liveness): round-robin Coda leaders make every Coda bound grow with f

**Description.**
- Every Coda view V ≥ 2 has a leader that "rotates round-robin among the validators"
  (`sections/5-coda.tex:86`, Alg. `algorithms/coda.tex:64`). The termination proof uses only that
  the rotation eventually reaches a correct leader (`appendix/b-coda-proofs.tex:347`).
- The prototype makes the rotation concrete: the leader of view V in slot s is validator
  (s + V) mod n over the sorted validators (`monad-pq-chorus/src/coda/mod.rs`,
  `Coda::leader`; `docs/pq-cadence.md` D9). The offset by slot only moves the start.
- So up to f consecutive views can have Byzantine (or crashed) leaders, in every slot whose
  offset lines them up. A correct leader is reached only within k = f + 1 views after GST.
- The Lean model states the decision bound with the rotation window k as a premise
  ((L-rotation) at k, with (T-bounded) from P-1; `Coda.bounded_decision`): every correct
  validator decides within (9k + 5)Δ of the last start after GST. With k = f + 1:

  | n | f | k | (9k + 5)Δ at Δ = 150 ms | at Δ = 200 ms |
  |---|---|---|---|---|
  | 8 | 2 | 3 | 4.8 s | 6.4 s |
  | 32 | 10 | 11 | 15.6 s | 20.8 s |
  | 190 | 63 | 64 | 87 s | 116 s |

**Consequence.**
- The slot decision bound after GST, and every bound derived from it (halting, totality, the
  timeliness grace period), grows linearly with n.
- Anything sized for the worst case (how far ahead slots may be opened, how long Finalized
  certificates and payloads must be served, alarm and retention budgets) must cover this bound,
  or be justified by a smaller, expected window.
- The paper's Conductor (§6) builds its window agreement from one binary agreement per validator
  and suggests Coda for them (`sections/6-conductor.tex:21–23`). Those instances pay the same
  bound again, before a window opens.

**Measured.** The silent-leader scenario of the evaluation suite (S6 `coda-mute-leader`: one
Byzantine proposer that talks to f others only, the other f − 1 faulty validators mute) on the
global WAN at Δ = 200 ms: views 2 and up occur when the next leaders (`validators[(slot + view)
mod n]`) are faulty, and each costs a 5Δ = 1 s view timeout. n = 8: up to view 4, decided 4.0 s
after the deadline. n = 32: up to view 6 to 9 depending on the seed, 7.7 to 10.6 s. n = 190: the
faulty validators did not lead consecutive views of the slots run, so views stayed ≤ 2 (2.2 s);
the worst case (f faulty leaders in a row) was not exercised.

**Options.**
- A rotation with a small expected window: a leader order drawn per slot from shared randomness,
  so f faulty leaders in a row become unlikely, or a behaviour-based order that moves validators
  whose views timed out to the back. Either needs a source of randomness or of agreed reputation
  that does not rely on threshold signatures (which are not post-quantum).
- State the bound with the window k that the rotation guarantees, and size the protocol's
  look-ahead and retention for it or for a stated expected case.

---

## Part B: issues in the prototype (`mcp-dev-pq-claude`)

### I-1 (critical, liveness/dos): one Byzantine `CapAdvance` makes every correct node skip slots

**Evidence (code).**
- `CadenceConductor::handle_cap_advance` (`monad-mcp-cadence/src/conductor/cadence.rs`)
  jumps on a single peer cap at least `lag_threshold` above the local one.
- `handle_cap_advance_msg` (`:524–537`) checks only that the sender is a validator.
- Nothing bounds the cap against the clock. `jump_to` closes every slot below it without
  finalizing.
- `open_window_after_jump` (`:598–620`) opens the windows at the new cap, one window per
  iteration.

**Consequences.**
- A validator, using its own id (no spoofing needed), can make every correct node skip any
  number of slots, past and future.
- A cap far ahead opens windows whose deadlines lie in the future. Every correct node then sits
  idle until then.
- A cap near `u64::MAX` (decoding accepts `Slot::MAX_CAP`) makes the conductor iterate through
  about 2^64 / `slots_per_window` windows.
- D13 documents "unsigned CapAdvance trusted" as a deviation. It does not say that this puts
  liveness in the hands of any single validator.

**Reproduced.** `monad-pq-node/tests/scenarios/byzantine_cap.rs` (added by the fix, `pq: a peer cap advance needs f + 1 validators and a plausible cap`):
`one_byzantine_cap_advance_skips_no_slot` (+30) and `one_byzantine_cap_advance_far_ahead_stalls_no_one`
(+10^6). n = 8; validator 7 inflates every cap it announces.

| run | baseline | with the fix |
|---|---|---|
| +30 slots | every correct node skips slots 1..30 (`node 0 skipped Slot(1); last Slot(124)`) | no slot skipped |
| +10^6 slots | every correct node stalls at slot 0 (`last Slot(0)`) | no slot skipped |

**Fix (`pq: a peer cap advance needs f + 1 validators and a plausible cap`).** The router passes a peer `CapAdvance` to
the conductor only through a `CapGuard` (`monad-pq-node/src/cap_guard.rs`). The classic crate is
unchanged.
- The forwarded cap is the weak-th (f + 1) highest of the latest caps the validators announced,
  so at least one correct validator completed every slot below it.
- A cap is dropped when no slot below it could have completed by now: a deadline beyond
  now + two windows + lead + 2Δ, the boot guard's lookahead.

The legitimate jump is unchanged: `cap_jump.rs` passes, and every node of a majority announces
its cap. Remaining risk: with forged source addresses (I-3), f + 1 announcements can still be
forged, but only up to the plausible horizon.

Tests: `cap_guard::tests` (3) and the 2 scenarios. All pq tests are green and clippy is clean.

### I-2 (medium, liveness/conformance): `CapAdvance` jumps leave permanent ledger gaps

**Evidence (measured).** The earlier LAN run (anomaly 1) showed these gaps; the table is from
that run (n = 8, seed 1). On the global WAN the same gaps appear: K − 1 or K − 2 slots per
cut-off node in S5 at n = 32, 29 / 99 slots after a restart / late join (`docs/pq-eval-baseline.md`,
S5 and S8).

| run | gap at the affected nodes | what it means |
|---|---|---|
| S5, f cut off, K = 50 | `[51, 102)` | the heal is at slot 100, so the jump also closes slots 100 and 101, which were live |
| S5, K = 300 | `[51, 351)` | |
| S5, K = 2000 | `[51, 2051)` | |
| S8 restart | the down time `[101, 131)` | |
| S8 late join | `[0, 102)` | |

This happens although the majority still repeats Finalized for the last 50 slots
(`certificate_retention`) and DA still serves 50 slots. The jump wins the race. The gap is
phase-dependent: with the heal 50 ms off the 100 ms grid, S5 K = 50 leaves 4 gap slots, not 51.

**Why it is listed although D5/D13 document it.** The documented deviation is "skips slots
without finalizing". The measured consequence is worse:
- the jump also closes slots that are live and about to finalize;
- a node loses even slots its peers can still serve;
- every restart loses exactly its down time.

Agreement holds, but every node with a gap has an incomplete ledger.

**Not fixed. It needs a design decision.**
- Option 1: jump only to `peer cap − certificate_retention`, so that the retained Finalized and
  DA's chunks fill the last 50 slots. That needs a consistent rule for lags between
  `lag_threshold` and the retention. A naive clamp leaves nodes with a lag in
  `[retention, retention + lag_threshold)` stuck for good.
- Option 2: never close slots whose deadline is within Δ of now.
- Either way, a real fix is the paper's FinalizedUpTo plus a fetch (P-2).

A plain late `init` in the `tests/scenarios` harness did not reproduce the late-join gap: the
joiner finalized every slot. The eval's S8 does reproduce it. I did not investigate the
difference.

### I-3 (high, safety): unauthenticated Finalized / Coda / CapAdvance, and spoofing

**Evidence.**
- `PqMessage::Finalized(Metablock)` carries no signature (`monad-pq-chorus/src/message.rs`).
- The gadget counts it per transport sender: `on_finalized`, `try_gadget`,
  `monad-pq-chorus/src/slot/mod.rs`. weak matching ones finalize, strong ones halt.
- Coda messages and `CapAdvance` are unsigned as well.
- The transport drops a frame whose UDP source is not the claimed id's configured address
  (`monad-pq-node/src/transport.rs`). UDP has no handshake, so a forged source address passes
  that check. The attacker can be off-path, since the attack needs no reply. Only BCP 38 ingress
  filtering narrows that to on-path attackers.
- The comment, `deploy/README.md`, D12 and R3 claimed the check "stops off-path spoofing". That
  claim is wrong, and `pq-doc: the source-address check does not stop spoofing; drop stale paths` corrects it.

**Impact, given forged source addresses:**
- strong forged `Finalized(x′)` sent to a correct node before it finalizes make it finalize and
  halt x′ while the others finalize x. That is an agreement violation.
- weak (f + 1) forged ones finalize x′.
- one forged `CapAdvance` makes a node skip slots. With the I-1 guard this needs f + 1 forged
  announcements and stays below the plausible horizon.

**Reproducer.** `pq-test: spoofed injections and forged-sender reproducers` adds a spoofing injection to the chorus swarm harness and
the `#[ignore]`d reproducers `monad-pq-chorus/tests/spoofing.rs`:
`forged_strong_finalized_breaks_agreement`, `forged_weak_finalized_with_made_up_roots_breaks_agreement`
and `forged_cap_advance_skips_slots`; see B.2 for status. The wrong doc claim is fixed by
the docs commit (I-14).

**Options (owner decision), with costs.** Measured counts are eval S1 at n = 190 with ML-DSA-44
on the global WAN.

1. **Authenticated channels** (wireauth, or PQ key exchange with a MAC per frame).
   - Covers Finalized, Coda, CapAdvance, DA requests and any future unsigned message at once.
   - Cost: a handshake per peer pair, and about 16–32 B plus a symmetric MAC per frame.
     Negligible against the 1.28 MB each node sends per slot in S1 with ML-DSA.
   - Recommended. It matches the paper's model.
2. **Sign Finalized with ML-DSA-44.**
   - Cost per slot and node: +1 sign (2.0 → 3.0) and up to +(n − 1) verifications, one per
     sender, since the gadget keeps the first (339 → up to 528, +56 %; signature CPU 18.9 →
     29.3 ms per slot).
   - Bytes: a Finalized grows by 2 420 B and no longer fits one 1 463-byte frame
     (`MAX_PAYLOAD_LEN`, `monad-pq-node/src/wire.rs`). The classic network repeater keeps one
     frame per slot, and the router refuses to repeat a fragmented certificate
     (`PqNodeRouter::send_cadence`, `monad-pq-node/src/router.rs`). Post-halt repetition
     would therefore stop, and laggards would have only `CapAdvance` left.
   - Fixing that needs a change in `monad-mcp-node`'s repeater, or a pq-side post-halt
     repeater. With today's repeater cadence (about 1 260 Finalized sent per node and slot at
     n = 190, I-5), ML-DSA Finalized would add about 3.0 MB per node and slot (≈ 240 Mbit/s).
   - It still leaves Coda and CapAdvance forgeable, so it does not close the class.
   - **Not implemented:** it does not fit a contained change, and it does not fix the issue.
3. **Stub signatures for Finalized:** no security. Not worth an option.

### I-4 (medium, dos/performance): retransmission of overdue slots without backoff or bound

**Evidence.**
- `slot/retransmit.rs`, `QuantumChorus::on_retransmit` (`slot/mod.rs`): every open slot
  re-sends its alive set every `retransmit_interval` (Δ) until it halts.
- During a stall that means every overdue window slot (up to 120 open).
- Eval S4, earlier LAN run (anomaly 2): K = 300 vs K = 50 is 6 930 extra vote messages/s per node, and
  **17 MB/s per node with ML-DSA-44**. Votes are 2 306 / 4 628 messages per slot over the run,
  against 56 in steady state.

**Fix (`pq: back off the retransmission of a slot without progress`).**
- A slot keeps the Δ interval for three firings without progress, then doubles the gap up to
  `retransmit_backoff_limit` (new `QuantumConfig` field; node config
  `[quantum] retransmit_backoff_limit`). The default is 2 × the interval. Setting it equal to
  the interval turns the backoff off.
- Progress resets the gap and re-arms a backed-off chain at Δ. Progress is a new peer Vote,
  PathVote or Finalized, or a new own broadcast.
- Slots that start after GST never back off. For a slot stalled before GST, the delivery bound
  grows by at most the limit until its first new message. Documented as D27 in `docs/pq-cadence.md`
  by the fix.

Eval before → after (seed 1, the earlier LAN run of the suite on the unfixed prototype, and with
this fix alone; "WAN" is the 8-host `mcp_test` matrix):

| run | unfixed | backoff, limit 2Δ (default) | backoff, limit 4Δ |
|---|---|---|---|
| S4 K = 300 ML-DSA, KB/slot over the run | 6 017 | 3 326 (the stall's excess −51 %) | 1 989 (−76 %) |
| S4 K = 300 stub, KB/slot | 455 | 395 | 365 |
| S4 K = 50 / 300 recovery, heal on the 100 ms slot grid | 70 / 130 ms | 70 / 130 ms | 170 / 230 ms |
| S4 K = 50 / 300 recovery, heal 50 ms off the grid | 70 / 130 ms | **120 / 180 ms** | not measured |
| S4 on `mcp_test` (Δ = 150 ms, limit 300 ms), K = 50 / 300 recovery | 531 / 914 ms | **640 / 1 078 ms** | not measured |
| S1–S3, S5–S8 (paths, latency, gaps, resume) | – | identical | identical |

The off-grid and WAN rows were measured with all fixes applied (the other
two do not touch retransmission timing).

**Trade-off.** The backoff makes recovery after a heal slower by up to `limit − interval`
(Δ at the default). A heal is not observable: the first message across it is the next firing of
a backed-off chain, and every overdue slot's chain fires in phase at the backed-off gap. When the
heal coincides with a firing (on the slot grid in the eval) nothing changes; 50 ms off the grid
recovery is 50 ms later on the LAN, and on `mcp_test` 109–164 ms later. Re-firing at once on progress
(instead of re-arming at Δ) was tried and changed no recovery figure, because the delay is the wait
for that first firing, which no local rule can see; the limit is the knob (equal to the interval:
no backoff, no delay). The 4Δ limit saves more but delays even on-grid recovery by 2Δ, so 2Δ is
the default.

Tests (`monad-pq-chorus/src/slot/tests.rs`, added by the fix):
- `slot::tests::a_slot_without_progress_backs_off_its_retransmissions`: 12 sends in 2 s instead
  of 20.
- `…a_new_peer_message_brings_retransmission_back_to_delta`.
- `…the_base_interval_as_backoff_limit_keeps_retransmitting_every_delta`: the old behaviour.
- `retransmit::tests` (3).

### I-5 (medium, performance): the Finalized repeater dominates steady-state traffic

**Evidence.** In S1 of the earlier LAN run, Finalized is 79 % of the messages (1 347 per slot,
where n(n − 1) = 56 would deliver each once) and 41 % of the bytes. The repeater resends every
certificate every 4Δ for `certificate_retention` = 50 slots, about 25 times. On `mcp_test` it was
11×. It grows as n²: 86 % of all messages at n = 32. On the global WAN the repeater is 0.6 / 2.7 /
13.2 Mbit/s of 3.6 / 7.1 / 23.3 Mbit/s sent per node at n = 8 / 32 / 190 with stub signatures
(57 % at n = 190; `docs/pq-eval-baseline.md`, S1).

A LAN run of the baseline with retention 20 and a 1 000 ms interval measured 1 701 → 520
msgs/slot; at 1–30 % loss, paths, latency tails and non-empty slots were within seed noise. On
the global WAN that setting ("tuned") brings the repeater from 13.2 to 6.8 Mbit/s at n = 190.

**Not changed.** No default is clearly better without trade-offs.
- Retention below 50 makes I-2 worse: with the heal off the grid, the repeater fills most of
  the S5 K = 50 gap.
- An interval above 4Δ triggers the config's own "slows catch-up" warning.

**What would be clearly better** is not repeating to peers whose announced cap already passed
the slot. Every node announces its cap every slot (`CapAdvance`), so the information is there.
It needs a per-recipient repeater, which means a change in `monad-mcp-node`. Alternatively,
status-driven retransmission: a node re-sends only what a peer's announced status shows it lacks.

### I-6 (high, liveness): no vote persistence; one restart beside f silent validators stops the chain

**Evidence.**
- A restarted node abstains (boot guard, D10; `router.rs` `guard_on_open` / `is_guarded`) from
  every slot whose deadline is before boot + 2 windows + lead + 2Δ. That is about 20 s with
  100-slot windows.
- With f validators silent, only n − f − 1 vote in those slots, which is below `strong`.
- The first such slot never finalizes. The cap stays, no window opens past it, and nobody is
  ahead to send a `CapAdvance`.
- D10 states only "more than f restarts within its span … halt". The actual limit is sharper:
  silent or Byzantine validators count too, and the halt is permanent even after the guard ends.

**Reproduced.** `pq-test: reproducer for one restart beside f silent validators`,
`tests/scenarios/reproducers.rs::a_restart_beside_f_silent_validators_keeps_the_chain_moving`
(`#[ignore = "no vote persistence: …"]`). n = 8; node 0 is guarded through slot 40, and nodes 6 and 7 are mute.
It fails with `node 0 skipped Slot(0); last Some(Slot(99))`: slots 40–99 of the open window
finalize, then nothing does, for good.

**Minimal design (not implemented; it needs IO in the node loop, so it is not small).**
Write-ahead, synced before the message is handed to the network:
1. the own signed Vote and PathVote per slot;
2. the own Coda votes and lock per view;
3. a high-water mark H, the highest deadline of a window opened, written when a window opens.
   That is one sync per window, since votes only happen in open windows.

On restart:
- re-open the slots in `[cap, H]` seeded with the persisted messages, and re-send those instead
  of abstaining;
- set the guard to max(the time-based guard, H) only for slots with nothing persisted.

Cost: about 2 syncs per slot in steady state, which can be batched per runtime input. Item 3
alone also fixes I-7.

### I-7 (low, safety): the boot guard trusts the wall clock

**Evidence.**
- `monad-pq-node/src/lib.rs:86`: `until = clock.now() + boot_guard_span`.
- The clock is anchored to `SystemTime` at process start (`clock.rs:29`).
- Suppose the system clock stepped back by σ between the old incarnation's last action and the
  restart, and σ exceeds the down time. Then the slots with deadlines in
  `(boot′ + span, crash + span]` were voted in by the old incarnation but are not guarded. The
  new incarnation can vote differently in them: a correct validator equivocates, and
  `ConflictingVotes` evidence follows.

**Fix.** Item 3 of I-6: persist H and guard `max(clock, H)`. Or refuse to start when the wall
clock is below the marker's last recorded time.

### I-8 (low, dos/performance): re-verification of bad signatures; self-verification

**Evidence.** `on_vote` / `on_path_vote` (`slot/mod.rs`):
- an invalid message is verified again every time it is resent;
- so is a conflicting one;
- the own looped-back Vote and PathVote are verified too, 2 of 2n verifications per node and
  slot.

**Fix (`pq: skip verifying own looped-back votes; remember failed signature checks`).**
- A message from the own id that equals the one this validator signed is accepted without
  verification. Anything else under the own id is still verified, and forgeries are rejected.
- Failed checks are remembered per slot by a keyed digest of (sender, message). The key is
  random per instance, so nobody can aim a collision at a valid message. At most 256 are kept.

Result: 2 fewer verifications per node and slot (2n → 2(n − 1) in steady state; 1 % at
n = 190) and one verification, not one per resend, of a bad signature.

Tests (`monad-pq-chorus/src/slot/tests.rs`, added by the fix; fail on the baseline slot code,
pass after):
- `own_looped_back_votes_are_not_verified` (1 → 0);
- `a_resent_invalid_vote_is_verified_once` (10 → 1);
- `a_forged_own_vote_is_still_verified_and_rejected`.

### I-9 (low, conformance/doc): DA-unresolved committed lanes in the ledger

**The lead** (earlier LAN run, anomaly 8: "a slot … whose committed lanes DA never resolves does not appear
in the ledger at all") **does not hold as stated.**

`PqFinalizationCollector::give_up_below` (`monad-pq-node/src/finalization.rs`) releases a
finalized slot once the cap is `completed_slot_retention` (50) slots past it, with the missing
lanes listed in `unresolved` and a `warn!`. The cap advances on every completion
(`ConductorOutput::CloseSlots`), so this does happen. The eval suite reports such records as
`payloadless` (header-only).

**What remains.**
- The slot reaches the ledger about 5 s late, and out of order.
- `pq_new_block` (`monad-pq-node/src/ledger.rs`) stores the lane with its pid and an **empty payload, which
  reads back as `decode_error`**. That is indistinguishable from a proposer's undecodable
  payload, so a local DA failure looks like proposer misbehaviour.

**Not fixed** (low). Suggested fix: carry `unresolved` in `PqProof` (bump its version), or add a
`missing` flag to the ledger lane. The eval suite already counts such
records (`payloadless`).

### I-10 (low, latent liveness): an inert slot stalls the cap

`QuantumChorus::context_at` (`slot/mod.rs`) makes a slot inert (no proposers, no lanes) when
the epoch handle's `proposers_at(slot)` fails. The slot never completes, so the cap stalls. The
election's errors (`ScheduleError`: `InvalidConfig`, `NotEnoughValidators`, `DuplicateValidator`,
`BeforeAnchor`; `EpochHandle::proposers_at` reports them as `SlotOutOfBound`) are deterministic
in the configuration and the slot. With the single static epoch of the prototype they either hit
every slot of every node or none, and the first case is a misconfiguration.

**Not fixed.** Making an inert slot follow the gadget would not help when all nodes are inert.
Suggested fix: check `proposers_at` for the genesis slot at config validation, and revisit when
epochs exist.

### I-11 (low, latent liveness, classic crate): `Fault` never reaches the conductor

`monad-mcp-cadence/src/runtime.rs`, the `SlotOutput::Fault` arm: completes and closes the slot
but never calls `conductor.handle_slot_finalization`, so the cap never passes the slot. The pq
slot never emits `Fault` (doc §3.1). This is a latent defect of the classic crate.

**Not fixed.** Whether a faulted slot may count as completed is a semantic decision for the
classic runtime's owner: the conductor would advance past a slot that never finalized.

### I-12 (low, performance): restart and late join reopen window 0

`CadenceConductor::genesis` on every boot (`node.rs`). A restarted or late node opens window 0
(100 past slots, `opened_late` = 100), votes ⊥ in each (deadline timers already due), and then
jumps (`closed_uncompleted` 131 / 102 in S8 of the earlier LAN run, anomaly 5). This is harmless (the boot guard
drops the restart's votes) but wasteful.

**Fix (not done):** start the conductor at the window of `now`. That needs a classic-crate
constructor, or a jump-at-boot in the pq node.

### I-13 (info, performance): ML-DSA doubles effective loss

A Vote or PathVote is two fragments, and a lost fragment loses the message. At 10 % loss:
- 24.5 % of slots finalize through the gadget with ML-DSA, against 5.7 % with stub signatures;
- vote and path-vote traffic rises 26–43 %.

R2 documents the mechanism but not this size. Option: FEC across fragments, or Δ/2
retransmission (D26).

### I-14 (low, doc): wrong comments and stale references

- **Transport.** The transport doc, `deploy/README.md`, D12 and R3 said the source check stops
  off-path spoofing. It does not (I-3).
- **Stale paths.** `docs/pq-cadence.md` cited a local copy of the paper and two task notes, none
  of which exists in the repository.
- Fixed by `pq-doc: the source-address check does not stop spoofing; drop stale paths` (comments and docs only), together with a new open question O4
  (restart recovery).
- **Classic-crate doc (not changed).** `SlotOutput::ScheduleTimer` says "last one wins", but
  `Timers::schedule` never dedupes. The pq slot guards against this (D17).

### I-15 (critical, liveness): every correct node can halt for good after GST, with no Byzantine validator

**Found by the sweep (B.2)**, `pq-test: a randomized adversarial sweep of the chorus swarm`:
`monad-pq-chorus/tests/sweep.rs::adversarial_sweep` (`#[ignore]`d; `SWEEP_SEED=1853` reruns one
halting seed). No fix. 79 of 50 000 seeds end with every correct node stopped long after
GST. In 2 of them (1853 with n = 4, 37448 with n = 7) there is no Byzantine validator at all: only
pre-GST loss (60 %) and partitions. I re-ran seed 1853: n = 4, GST 5.3 s, run to 8.3 s, and the
caps freeze at 30 / 7 / 30 / 23 from about 3.4 s on.

**Mechanism** (seeds 1853, 7974, 20015 traced):
1. **Unmet quorum at the head.** Nodes 0 and 2 have cap 30. Slot 30 needs `strong` = 3 voters,
   but nodes 1 and 3 have not opened window 3: their caps are below its sync boundary.
2. **Node 3 can never halt slot 23.** It is 7 slots behind, which is below `lag_threshold`, so it
   gets no jump. It cannot halt slot 23 because the strong Finalized quorum needs node 2.
   - Node 2 jumped from 15 to 25 by a `CapAdvance` before GST. A node that jumps never finalizes
     the skipped slots.
   - So node 2 never sends or repeats Finalized for them (D6 keeps only Finalized it sent).
3. **Node 1 is never sent a cap to jump on.** It is 23 slots behind (≥ the threshold), but
   `CapAdvance` is sent **once per cap advance** and never retransmitted
   (`CadenceConductor::announce_cap`, `conductor/cadence.rs`). All copies were lost before
   GST, and no cap advances after GST, so nobody ever announces again.

Nothing in the baseline recovers from this.

**Relation to the documented deviations.** The paper keeps every broadcast alive (P-4). The
prototype drops that rule in two ways:
- the `CapAdvance` jump: a jumped node is "done" with slots it never finalized;
- the unrepeated, one-shot `CapAdvance`.

Neither D6 nor D13 mentions that together they can halt the system without any fault.

**Caveat.** The sweep runs the chorus swarm harness. Its `Repeater` (`tests/common/repeater.rs`)
mirrors `monad-mcp-node`'s network repeater with retention 20, and its `lag_threshold` is 10.
I did not reproduce the halt at the node level.

**Suggested fix (not done; touches the catch-up design, I-2).**
- Re-announce the own cap periodically while it does not move, for example every repeater
  interval. The pq router could do this, or the classic conductor.
- Let a jumped node relay Finalized for slots it skipped once it learns them, or adopt the
  paper's FinalizedUpTo (P-2).

The first part alone would rescue node 1 in seed 1853 (a jump past 30). Whether it rescues node
3 (below the threshold) depends on node 0 still repeating Finalized for 23 (retention 20 past cap
30, so yes).

### I-16 (medium, performance): the chaining gate withholds proposals when finalization is slow

**Evidence (code).** The proposal planner (`FixedLeadPlanner::chained` / `drop_late`,
`monad-mcp-proposing/src/planner/fixed_lead.rs`) seals the lane of slot r only once r < cap + y, i.e. once
slot r − y is in the local contiguous completed prefix, with the observation cutoff y = 5
(`OBSERVATION_CUTOFF`, `monad-mcp-node/src/config.rs`). A seal not released by
D_r − `withhold_before_deadline` (L − 10 ms) is dropped. So a proposal is withheld whenever slot
r − 5 has not finalized at this node within

  yτ − (L − 10 ms) = 500 − 190 = **310 ms after its deadline** (τ = 100 ms, L = Δ = 200 ms).

The gate is a deployment constant in slots; nothing scales it with Δ, L or the network.

**Measured (eval, global WAN).** In steady state finalization is far inside the budget (S1 p99
101 to 118 ms after the deadline at n = 64 to 190) and nothing is withheld. It is not when a
slot needs every correct vote:
- **f mute validators** (S6 `mute`): with n = 3f + 1 (n = 16, 64, 100, 190) the fast path needs
  all 2f + 1 correct votes, so a slot finalizes when the farthest correct validator's votes have
  crossed the network: p50 316 ms, p99 388 ms at n = 190. Of 374 lanes of correct proposers 298
  were lost (withheld), 76 committed. Loss depends on where the proposer sits (the gate is local):
  proposers in Los Angeles, central in RTT to everyone, lost none of 35.
- At n = 32 (n = 3f + 2, one vote of slack) the loss depends on the seed, because p50 sits at
  the 300 ms edge: 0, 183 and 505 lanes lost for seeds 1 to 3.
- n = 64, S6 `mute`: 178 of 228 lanes lost. Unlimited uplinks: the same (it is propagation, not
  bandwidth). Synchronized clocks: 143. Δ = 250 ms (L = Δ): all lost. L = 300 ms: all lost,
  because a larger L shrinks the budget.
- **After a heal** (S4, S5): the first slots after a heal finalize through Coda view 2 or later
  and hold the prefix, so the proposals of the next slots are withheld (the "lost in the first
  200 slots after the heal" column of the evaluation).
- **Mute Coda leader** (S6 `coda-mute-leader`): each faulty leader holds the prefix by a 5Δ view
  timeout, so the next proposals are withheld.

Consensus is not affected: every slot still finalizes, and on time. The cost is throughput:
withheld lanes are empty. Whether their transactions are re-proposed later depends on the
mempool, which the suite does not model.

**Not fixed. Options:**
- Size y from the network: y ≥ ⌈(L − 10 ms + 2 δ_max + margin) / τ⌉, i.e. a vote and a path vote
  across the longest one-way delay δ_max ≈ 190 ms. y = 6 at Δ = 200 ms; y = 7 with margin. A
  larger y lets a proposer see older state only, which is what the cutoff trades against.
- Gate on something earlier than local finalization of slot r − y (e.g. the own path vote),
  which needs a new argument for what the cutoff protects.
- Lower L: the budget is yτ − L + 10 ms, but L also bounds DA dissemination before the deadline.

---

## Insights

### N-1 (info, performance/doc): a globally distributed network needs Δ ≈ 200 ms

- The deployment (`mcp_test`, 8 hosts, 4 in Europe, 3 in North America, 1 in Singapore) runs
  with Δ = 150 ms. Its longest one-way delay is 119 ms (Singapore to Virginia), so 150 ms holds.
- A validator set spread over the ten regions of `RegionTable::public_internet()` (Europe, North
  America, Singapore, Tokyo, Sydney, São Paulo) has a longest one-way delay of about 190 ms:
  187.5 ms SGP–SAO, plus last miles and jitter. SYD–SAO (165 ms) and SYD–AMS (145 ms) are also
  close to or above 150 ms.
- With Δ = 150 ms, those pairs are asynchronous by design. The protocol stays safe, and a slot
  still finalizes if 2f + 1 votes arrive in time, but the timing claims no longer cover the edge
  validators. Δ = 200 ms covers every pair with a few ms to spare.
- Δ also scales the Coda view timeouts (5Δ) and the bound of P-13, so a larger Δ costs latency
  on the fallback path. The evaluation suite uses Δ = 200 ms on the global network and 150 ms on
  the `mcp_test` matrix.

---

## B.2 Test infrastructure and the baseline sweep

| support commit | what |
|---|---|
| `pq-test: per-node clock offsets in the chorus swarm harness` | per-node clock offsets in the chorus swarm harness (`Scenario::clock_offsets`) |
| `pq-test: a randomized adversarial sweep of the chorus swarm` | `monad-pq-chorus/tests/sweep.rs`: randomized adversarial sweep of the baseline runtime |
| `pq-test: spoofed injections and forged-sender reproducers` | spoofing injection in the swarm harness; I-3 reproducers (`#[ignore]`) |
| `pq-test: reproducer for one restart beside f silent validators` | I-6 reproducer `a_restart_beside_f_silent_validators_keeps_the_chain_moving` (`#[ignore]`) |

**Clock offsets** (`tests/skew.rs`).
- Every node finalizes every slot on the fast path with offsets within ±Δ/2, at n = 4 and n = 7.
- One node off by −40, −25 or +40 ms keeps up. So does a node at ±1 000 ms: its first slots go
  through the gadget, then it is back on the fast path.
- No permanent lag was found.
- Oddity (info, not pinned): a single node at exactly −25 ms finalizes every slot through the
  gadget instead of the fast path, while −24, −26 and −30 ms are all fast. It leaves no gap.

**Spoofing reproducers** (`tests/spoofing.rs`, `#[ignore = "no authenticated channel: …"]`). Each
fails on the baseline as stated:
- (a) `forged_strong_finalized_breaks_agreement`, n = 4: forged `Finalized(⊥⊥⊥⊥)` claimed from 0, 1 and 2 make node 3 finalize and halt it
  through the gadget. Result: `nodes 0 and 3 disagree on slot Slot(5)`.
- (b) `forged_weak_finalized_with_made_up_roots_breaks_agreement`, n = 7: f + 1 forged Finalized with made-up roots finalize them at node 3. It never halts
  the slot, because the forged senders took the real validators' seats in its tally.
- (c) `forged_cap_advance_skips_slots`: one forged `CapAdvance{cap: 15}` "from" validator 0: `node 3 skipped slots [5, ..., 14]`.

**Adversarial sweep** (`tests/sweep.rs`).
- **Setup per seed.** n ∈ {4, 7, 10}, k = min(n, 4), up to f Byzantine validators.
  - Modes: noisy, noise-only and equivocator. They send well-formed Vote, PathVote, Finalized and
    Coda messages under their own keys.
  - Before GST: random partitions, directed cuts, and loss of 0 / 10 / 30 / 60 %.
  - GST ∈ [1.2 s, 6 s]; clock offsets within ±Δ/2 in half the seeds; run until GST + 3 s.
- **Checks.** Safety is asserted. Liveness is reported for slots with deadline ≤ end − 1.5 s, and
  each seed is classified: live; gaps (slots skipped by a jump only); stuck (some correct node
  stopped); halted (every correct node stopped).
- **Running it.** `SWEEP_SEEDS=a..b cargo test --release -p monad-pq-chorus --test sweep --
  --ignored`; `SWEEP_SEED=s` reruns one seed verbosely.

| variant | seeds | wall | unsafe | live | gaps only | stuck (of which all halted) |
|---|---|---|---|---|---|---|
| without CapAdvance noise | 0..50 000 | 432 s (8 processes) | **0** | 42 464 | 7 457 | 79 (79) |
| Byzantine `CapAdvance` noise (`SWEEP_CAP_ADVANCE=1`, caps ≤ current + 2 000) | 0..5 000 | 13 s | **0** | 1 329 | 1 765 | 1 906 (94) |

- **Safety.** No agreement violation, double finalization or halt mismatch in 55 000 runs.
- **Liveness without CapAdvance noise.** 15 % of the seeds leave jump gaps (I-2). 79 halt for
  good: I-15, 2 of them without any Byzantine validator.
- **Liveness with CapAdvance noise.** One Byzantine validator makes correct nodes jump hundreds of
  slots (I-1), and liveness collapses. The sweep exercises the classic runtime directly, so the
  router's `CapGuard` (I-1 fix) is not in this path.


---

## Leads that did not hold, or hold only in part

- **"Consensus-final slots silently missing from the ledger"** (earlier LAN run, anomaly 8). They are
  released 50 slots later, with a warning and lanes marked; see I-9 for what remains.
- **Head-of-line blocking behind a DA-unresolved slot.** The baseline collector releases slots out
  of order, so it does not apply to the baseline.
- **Inert slot.** Latent, as in I-10. It cannot be reached with a validated single-epoch
  configuration.
- **Paper lead "Lemma 3 at Δ = 0: decline at D".** The paper has no decline rule. The premise is
  still needed, via the ordering gap (P-6, P-7).
- **Paper lead "a proposer must always be able to propose".** Not a paper issue: Alg. 1
  always encodes "the proposal", and an empty proposal is implicit.

## What was not fixed, and why

| issue | reason |
|---|---|
| I-15 | Same catch-up design as I-2; the cap re-announcement is small but belongs with it (and in the classic conductor or the router). |
| I-2 jump gaps | Needs a catch-up design. A naive clamp of the jump target leaves some lags stuck for good. |
| I-3 | Owner decision between authenticated channels and signing. Signing Finalized alone does not fit the classic repeater's one-frame certificates and leaves Coda and CapAdvance forgeable. |
| I-5 repeater default | Every cheaper legal setting trades against I-2. The clean fix needs a per-recipient repeater in `monad-mcp-node`. |
| I-6 / I-7 persistence | Needs durable IO in the node loop. The minimal design is above. |
| I-9 | Ledger format change (`PqProof` version). Low value until DA retention matters. |
| I-10, I-11 | Latent: unreachable in the pq configuration, or in the classic crate with an open semantic question. |
| I-12, I-13 | Cost only; each needs a classic-crate constructor or a wire-format change. |
