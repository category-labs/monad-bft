# Fixed schedule: findings

Findings from implementing the fixed slot schedule (`docs/pq-fixed-schedule.md`) in the
component architecture: from an independent review of the Cadence changes (§1), from the tests
written for it (§2), from the integration into the node (§3), and from the evaluation (§5). §4
maps every finding of the prototype on the earlier PQ stack to its status here.

Ids:

- **PF-n**: a finding of this implementation (review, tests and evaluation); **PF-Nn**: a finding
  of the node integration. Defined in this document.
- **FS-n**, **R-n**: findings of the prototype and of its review. §4 restates each in one line.
- **F-…**, **P-…**: findings and paper deviations of the component architecture, defined in
  `docs/pq-node-api/findings.md`.

Severity: **medium** means a missing guarantee or degraded liveness under a fault that needs no
Byzantine majority; **low** means cost, a corner case or a bounded denial of service; **note**
means recorded behaviour. One safety issue is open: PF-N4, the base's unauthenticated `Finalized`
with a larger reach through ranges; it needs forged sender ids. No other open finding loses
agreement or loses liveness for good within the fault budget.

Thresholds: a *quorum* is stake above ⌊2T/3⌋, a *small quorum* stake above ⌊T/3⌋.

## 1. Review findings

| id | severity | finding | status | test |
|---|---|---|---|---|
| PF-1 | medium (safety across a torn write) | On a chain cert, `Forget{below: cap}` was written before the conductor value that holds the new agreed cap. The file store keeps every intact record of an interrupted append, so a power loss could leave the `Forget` without the cap. The restarted validator then had neither the records of the slots below the cap nor the cap, opened those slots again past their deadline and sent an all-⊥ range vote over slots in which it had voted for roots. Reproduced. It needs a power loss that tears one small append; a process kill does not. | Fixed: the conductor value is written before `Forget`. Recovery already drops the records below the agreed cap, so every prefix of the writes of a call is safe. | `tests::a_restart_from_every_prefix_of_a_call_sends_no_conflicting_message` (a restart from every proper prefix of the writes of every call, chain certs among them) |
| PF-2 | medium (liveness) | A range was dropped when the book did not admit it, before it reached the instances it covers. The book keeps 8 runs per sender, so the ninth run of a sender above the cap never reached an open slot. An own all-⊥ message cast after the deadline exists only in range form, so such a slot lacked that sender's message until the cap passed the lower runs. Many runs per sender are normal when empty and non-empty slots alternate. Reproduced (n = 4, B = 40). No deadlock: the slot at the cap is always in the lowest run. | Fixed: a range is delivered to every instance it covers that lacks the sender's message of that kind (`QuantumChorus::lacks`), independently of the book; the signature is checked once if the book or an instance wants it, and not at all otherwise. | `runtime::tests::a_range_the_book_does_not_admit_still_reaches_an_open_instance` |
| PF-3 | low (configuration) | The default gate width took `k = f + 1` with `f` counted in validators. Coda's leader rotates by index, so under unequal stake more than `f` consecutive leaders can be faulty while holding less than a third of the stake (one validator with 70 % of the stake and nine with the rest: `k = 10`, not 4). The default `B` was then below the bound that keeps slots from being declined after GST. Liveness bound only. | Fixed: `k` is one plus the largest number of validators whose stake together is at most ⌊(T − 1)/3⌋, the most stake that can be faulty while the others are a quorum (`CadenceConfig::views_to_a_correct_leader`). The node computes the default from the stakes of its validator set and warns when a configured `concurrency` is below it. | `cadence::tests::equal_stakes_give_f_plus_one_views`, `cadence::tests::a_heavy_validator_leaves_more_faulty_leaders_than_the_count` |
| PF-4 | low (denial of service) | The cache of failed signature checks stopped inserting at 4 096 entries and was never evicted, so after 4 096 distinct bad messages every further one cost a verification again. Related: a forged `RangeVote` in the name of a validator that votes for roots always adds something to the book and is verified once. | Fixed: first-in-first-out eviction, in the runtime (4 096 entries) and in each slot instance (256 entries, which had the same defect). The cost of one verification per distinct forged range remains; it is the cost of an unauthenticated sender id (F-sender-auth). | `rejected::tests::the_oldest_failure_is_forgotten_when_full`, `runtime::tests::the_failed_range_checks_forget_the_oldest`, `slot::chorus::tests::past_the_bound_the_oldest_failed_check_is_made_again_and_still_fails` |
| PF-5 | low (denial of service) | The early buffer (messages for slots that start within the clock skew and are not open yet) kept 64 messages per claimed sender, of any kind and size and without regard to duplicates. A sender with a forged id could fill a validator's seats and displace its real early votes until the next repeat. | Fixed: the buffer keeps votes and path votes with a root only, one seat per sender, slot and kind with the first message kept, at most 64 per sender; Coda messages are not kept. There is no bound in bytes: each kept message is bounded by the codec (design §12.1). A message with a forged sender id that comes first still takes the seat until the opening, where the instance rejects it and the sender's repeats bring the real one (F-sender-auth). | `runtime::tests::a_later_spoof_does_not_evict_a_real_early_vote`, `runtime::tests::the_early_messages_of_a_sender_are_bounded`, `scenarios::early_messages_wait_for_the_opening_bounded_and_unsent` |
| PF-6 | low (liveness of one validator) | An instance rebuilt from its record at recovery started in declined mode and participated only when the gate opened its slot again. With a clock that is behind after the restart the slot stayed in declined mode, dropped Coda messages and positive votes, while its recovered Coda timers kept firing. No conflicting message. | Fixed: at recovery the gate opens again every slot up to the highest one whose record shows participation (an own vote with a root, a path vote that is not all-fast-⊥, an adopted metablock or Coda's state), whatever the clock, as far as the cap admits and below the first unknown slot (`Runtime::participated`, `Gate::reopen`). A slot the validator had only declined resumes Coda only when the gate opens it (PF-15). | `tests::a_restart_with_a_clock_behind_reopens_the_slots_it_took_part_in` |
| PF-7 | note | The book counted one sender in the tally of empty and in the tally of non-empty `Finalized` of a slot (FS-8 of the prototype). Safe, since each threshold still needs a correct sender, but not "the first message is kept". | Fixed (found again by the tests, PF-12). | `scenarios::a_byzantine_range_and_finalized_for_a_declined_slot_count_the_first` |
| PF-8 | note | A forged `RangeFinalized` reaches further than a forged `Finalized`: see PF-N4. | Open, within F-cadence-unsigned. | PF-N4 |
| PF-9 | note | Repeater details. (a) A run that grows at its start, or two runs that merge, get a repeat key other than that of the entry they contain; that entry, a subset, repeated until the agreed cap passed it. (b) A range that grows every τ is replaced before its first repeat, so a slot is covered by a succession of ranges, where the specification asks for one message alive through the window. (c) A keyed send scans the pending entries. | (a) Fixed: a keyed send also removes the entries of its kind and recipients whose key starts later and that are filed at or below its slot, that is the ranges inside it. Left over: the rule compares recipients, which matters only with validator sets that change. (b) is stated as a deviation in the design (§7) and argued sound: no supersession removes a slot from coverage, and the back-off of other entries is not disturbed. (c) kept; the number of pending entries is bounded by the open slots. | `monad-pq-net`, `repeater::tests::a_keyed_message_replaces_its_predecessor_in_any_slot`, `a_keyed_message_replaces_the_ranges_inside_it`, `a_keyed_message_leaves_the_others_alone`, `a_replacement_is_progress_of_its_slot_only`; monitor check "every slot sent in a range is covered by a live repeat" |
| PF-10 | note (cost) | Recovery replayed the commits and completions of book-decided slots by walking the own `Finalized` runs from their start, which for a long-lived run is far below the agreed cap. | Fixed: the replay clips the own runs at the agreed cap before it walks them. After a stall of K slots one call still emits K commits and K `Completed`; that follows from the dense log (F-cs-dense). | `scenarios::a_restart_with_book_halted_slots_replays_them`; `runtime::tests::a_restart_replays_nothing_below_the_agreed_cap` checks the outputs of a restart with a run of 2^40 slots below the cap. That test was meant to fail on the earlier code by not ending; it does not tell the two apart in an optimized build, so the cost bound rests on the code (the clip), not on a test. |
| PF-11 | note (compatibility) | The persisted conductor value changed its format; a store written by the windowed conductor failed to decode and was reported as corrupt. | Fixed: the earlier value (the agreed cap alone) decodes as one with empty own ranges; a value cut inside the own ranges does not decode. | `persist::tests::the_value_of_the_agreed_cap_alone_decodes` |

The review also checked, and found sound: one own message per slot and kind across the book,
the instance, a late opening, materialization and a restart (apart from PF-1); the thresholds
equal those of the slot instances; the guard table of the declined mode matches the
specification; the gate opens before it declines, declines nothing early, cannot deadlock and
is eager after a jump; the order drain, book, gate within a settle is benign; every declined
slot commits before it completes; the configuration errors are enforced on every path that
builds a node.

## 2. Findings from the tests

Found by the Cadence scenarios and the randomized sweep under the invariant monitor.

| id | severity | finding | status | test |
|---|---|---|---|---|
| PF-12 | low | The book counted a sender's empty and its non-empty `Finalized` for one declined slot (= PF-7). | Fixed: one tally per sender and slot, the first message decides. | `scenarios::a_byzantine_range_and_finalized_for_a_declined_slot_count_the_first` |
| PF-13 | low | A range that arrived after a sender's early-buffered vote for a root replaced that vote at the opening, against "the first message is kept". | Fixed: the early buffer, the book and the instance agree on the first message of a sender per slot and kind. | `scenarios::a_byzantine_vote_kept_early_and_a_range_count_the_first` |
| PF-14 | medium (specification rule across a torn write) | After a crash between the write of a slot record and the conductor value, recovery sent the record's all-⊥ vote per slot after the slot's deadline; the rule asks for the range form. | Fixed: at recovery, an all-⊥ message of a record whose slot is past its deadline joins the own range of its kind. | `scenarios::a_crash_between_the_slot_record_and_the_conductor_write` |
| PF-15 | medium (specification rule across a torn write) | After a torn crash in a slot that had been opened late with Coda started, the restarted gate declined the slot, yet the rebuilt instance resumed Coda: Coda in a slot that is only declined. | Fixed: the Coda state of a recovered slot is kept and resumed only when the gate opens the slot again. | `slot::chorus::tests::a_recovered_slot_resumes_coda_only_when_opened_again` |
| PF-16 | medium (liveness) | A slot the epoch handle does not know was "opened" by the gate without an instance and without `Opened`, counted against `B` and never halted, so the gate stalled `B` slots later. | Fixed: such a slot is neither opened nor declined; the gate holds a limit at the first unknown slot, ranges are clipped there, and the gate resumes when an epoch handle that covers the slot arrives (design §3.2). With the static epoch component the case does not occur in a node. | `scenarios::a_slot_out_of_bound_is_neither_opened_nor_declined` |
| PF-17 | medium (liveness, base) | With rival roots on one lane, a voter of a rival root keeps its single DA pin on its own vote's root and never pulls the root the others path-vote fast; the slot stalls. This is F-pin of the base (one pin per lane), not of the fixed schedule; the sweep with rival roots finds it in about 4 % of seeds (11 of the first 300). | Open, with F-pin. | `sweep::adversarial_sweep_with_rival_roots` and `a_voter_pinned_to_a_rival_root_accepts_a_fast_entry` (both ignored) |

Sweep counts. On the code with every fix of this document: 6 000 seeds of the Cadence sweep
without a violation, and 600 runs of the node sweep without a failure. Before the fixes PF-1 to
PF-11 and PF-16, on the code that already held PF-12 to PF-15: 12 000 seeds of the Cadence
sweep without a violation; the node sweep, seeds 0 to 6 000, without a failure of the fixed
schedule (seeds 1298, 2086 and 5318 hit F-cs-unchained-restart). The longer runs were not
repeated on the final code.

## 3. Findings from the node integration

| id | severity | finding | evidence | status |
|---|---|---|---|---|
| PF-N1 | note | Materialized slots are instances that the gate did not open. A probe that counts open instances can therefore read `B + 1` and more; the bound `B` holds for the slots the gate opened and has not halted, which is what the monitor checks. Materialized instances are bounded by the book window. | Full stall of 300 slots, n = 4, B = 56: at most 56 slots opened and unhalted, 239 slots declined at every validator and empty, 242 halted unopened. | By design; stated in design §3.1 and §12. |
| PF-N2 | note | Every backlog of a cut-off minority is filled by Chain Sync, also a short one. The majority's repeats end at its own `CapAgreed`, which comes within a repeat interval of the slots (F-repeat-minority); after the heal nothing of the missed slots is repeated to the minority, and the first chain cert lets it jump. The halting gadget on repeated `Finalized` (design §8, mechanism 1) serves only slots the majority has not yet agreed on. | n = 8, 2 validators cut off for 50, 300 and 2 000 slots: no payload missing, the backlog arrives with `CommitPath::ChainSync` in all three (`catchup.rs`, `a_minority_cut_off_for_50_slots_misses_no_payload`, `…_300_…`, `…_2000_…`; the last is ignored by default for its run time). | By design. Chain Sync is load-bearing for every partition. |
| PF-N3 | medium (liveness of proposals, configuration) | Clock offsets beyond the configured skew cost more than the lanes of the proposer that is off. A proposer ahead by more than the skew delivers chunks for slots its receivers have not opened; DA drops them, the receivers vote ⊥ on the lane, the slot leaves the fast path and other lanes of the slot are lost with it. | n = 4, `clock_skew` 0, one proposer 0.8Δ ahead: 22 of 45 lanes lost. Beyond the configured skew about 74 % of the slots go through Coda (`skew.rs`, `the_fast_path_ends_where_the_configured_clock_skew_does`). Within the skew nothing is lost (`a_proposer_whose_clock_runs_ahead_keeps_its_lanes`). | Mitigated by the default skew of 2Δ; a lead below `L + clock_skew` is warned about. The skew bound is an operational premise. |
| PF-N4 | safety under forged sender ids (base gap, amplified) | `RangeFinalized` is unsigned like `Finalized`, and the sender id of a datagram is not authenticated. Forged `RangeFinalized` in the name of a small quorum finalize the empty outcome at the target for every declined slot of the range up to the book window, every open instance in it, and every slot up to the horizon when it opens. The per-slot form needs one datagram per slot and sender. Authentic faulty validators below a small quorum of stake reach no threshold. | `spoofing.rs`: `range_finalized_forged_from_f_senders_changes_nothing` passes; `…_from_f_plus_one_senders_forks_the_target_today` shows the fork; `…_from_f_plus_one_senders_changes_nothing` states the goal and is ignored. | Open, within F-cadence-unsigned and F-sender-auth. Needs authenticated sessions, as the base does. |
| PF-N5 | low (cost) | A validator that joins late starts at slot 0 with the schedule. Until its first chain cert it opens up to `B` slots late and declines every other past slot, which makes it sign and broadcast one range over all past slots. The jump then drops all of it. | `catchup.rs`, `a_late_validator_catches_up_by_chain_sync` and `eight_validators_late_one`; in Cadence `scenarios::a_late_joiner_and_a_cut_off_minority_jump_with_a_chain_cert`, which asserts that the joiner sends its range before the jump, sends no range lying below the agreed cap after it, and has no range in repeat at the end. The monitor checks in every run that no range lying wholly below the agreed cap is sent. | Kept. Harmless to the others: the range is one message, and slots below their agreed cap are dropped on receipt. A node could wait for its first chain cert before stepping the gate; not done. |
| PF-N6 | note (test gap) | The node scenario for a validator slightly behind (`skew.rs`, `a_validator_slightly_behind_keeps_up`) passes, but it is not shown that it exercises the early buffer rather than the repeater. The buffer itself is tested in Cadence (PF-5). There is no node scenario of transaction forwarding during a stall: the harness cannot inject transactions. Forwarding by the schedule is unit-tested in Proposing. | — | Open (tests). |
| PF-N7 | resolved | The base's F-repeat-overload (after a long stall the repeats of a full window of open slots exceed a narrow uplink and the validators never return to the slot clock) does not occur on the fixed schedule: the backlog is a constant number of range messages, and at most the slots open when the stall began carry per-slot messages. | `wan.rs`, `a_long_stall_with_large_votes_recovers_on_a_narrow_uplink` (n = 4, ML-DSA-44-sized votes, 300-slot stall, 16 Mbit/s uplinks): passes on seeds 7 to 11, back on the slot clock 4 to 6 slots after the heal. Not measured here at n = 190. | Resolved at the size tested. |

Also measured in the node scenarios: after a full stall the first slot whose start lies after
the heal is decided on the fast path, with the heal on and off the slot grid (`stall.rs`); a
restart beside f silent validators keeps the chain moving; a restart during a stall votes for
no root in a declined slot.

## 4. The prototype's findings and their status here

Status values: **closed** (the cause is gone in this architecture), **n/a** (the mechanism it
is about does not exist here), **carried, fixed** (the same fix is in this implementation),
**carried** (same behaviour, by design or accepted), **open**.

| id | finding of the prototype, in one line | status here |
|---|---|---|
| FS-1 | f + 1 validators restarting together stall the cap for good, since a restarted validator is passive in the slots it may have voted in | closed: own votes and ranges are persisted before they are sent, no slot is passive (`scenarios::f_plus_one_simultaneous_restarts_do_not_stall`) |
| FS-2 | a slot whose proposer schedule fails gets an inert instance and stalls the cap | carried, changed: a slot the epoch handle does not know is neither opened nor declined and the gate waits (PF-16) |
| FS-3 | a validator behind by more than the retention of `Finalized` cannot catch up | n/a: no `Status` serving. Chain Sync reaches 3 000 slots, State Sync beyond (F-cs-jump) |
| FS-4 | after a heal the `Finalized` for a laggard came only through `Status` serving, several Δ late | n/a: repeats and Chain Sync (PF-N2) |
| FS-5 | a slot finalized empty from ranges has no certificate attached | n/a: `Commit` carries no certificate in this API; certificates are local (F-cert-local) |
| FS-6 | a slot opened after its deadline ran its timers from the opening time | carried, fixed: the instance's timers are set from `D_s` |
| FS-7 | DA events for a slot without an instance are dropped; a materialized slot pulls again | carried: DA drops everything for a slot that is not `Opened`; a materialized slot gets its payloads by pulls |
| FS-8 | a sender counts in the empty and the non-empty `Finalized` tally of one slot | fixed (PF-7, PF-12) |
| FS-9 | accountability evidence is off for slots opened late | n/a: this stack has no accountability rounds |
| FS-10 | during a stall every deadline signs and broadcasts one grown `RangeVote` | carried: inherent in a punctual decline |
| FS-11 | `Status` beacons in steady state | n/a |
| FS-12 | `Status` can be abused to trigger serving | n/a |
| FS-13 | under heavy loss with a bare quorum Coda takes seconds per slot; safe | carried: the sweeps cover it |
| FS-14 | own ranges kept one signature per declined slot | closed: no signature is kept; a range is signed when it is sent |
| FS-15 | the own `Finalized` runs are retransmitted too | carried: `RangeFinalized` is repeated by the Network repeater like every Cadence message |
| FS-16 | a validator passive after a restart had no forwarding horizon and pooled transactions | closed: no passive mode; Proposing computes the forwarding target from the schedule |
| FS-17 | what a stall costs in traffic: constant in B and in its length | carried; the narrow-uplink scenario passes (PF-N7). The measurement at production size belongs to the evaluation |
| FS-18 | `B·τ < lead + Δ` makes every slot after a fault empty | carried, fixed and stricter: the node refuses to start |
| FS-19 | the ledger is released in slot order, so one unresolved slot holds back the later ones | carried: Chain Sync's log is dense (F-cs-dense) |
| FS-20 | a non-empty slot the validator was passive in is learned late and its payloads pulled | carried in another form: a materialized slot gets its payloads by pulls after `Opened`; a slot passed by a chain cert through Chain Sync |
| FS-21 | a laggard catches up one serving window per interval | n/a |
| FS-22 | the evaluation harness miscounted skipped slots after a restart | n/a: this stack has its own evaluation suite |
| FS-23 | payloads of a backlog deeper than the DA retention were lost | closed for the depths tested: Chain Sync pulls proposals within its retention (4 000 slots); cut-off backlogs of 50, 300 and 2 000 slots miss no payload (PF-N2) |
| FS-24 | a probe counted more Coda instances than B | carried as a note: PF-N1 |
| FS-25 | with lead = L a proposer whose clock is ahead loses its lanes | carried, fixed: default lead `max(Δ, L + clock_skew)`, default skew now 2Δ (`skew.rs`, `a_proposer_whose_clock_runs_ahead_keeps_its_lanes`); beyond the skew see PF-N3 |
| R-1 | unauthenticated `Finalized` and `RangeFinalized` decide slots; ranges and `Status` amplify | open: PF-N4. The `Status` reflection is gone |
| R-2 | one restart beside f silent validators stalls the cap | closed, as FS-1 (`scenarios::one_restart_beside_f_silent_validators_keeps_the_cap_moving`) |
| R-3 | repeating `Finalized` for a slot no longer retained defaulted to empty | n/a: no serving |
| R-4 | a validator slightly behind dropped messages for slots it had not opened and lived on `Status` | carried, fixed: the early buffer (PF-5); node test gap PF-N6 |
| R-5 | per-message CPU fan-out of ranges over instances | carried, fixed: only touched instances are drained; a range goes to the instances that lack the sender's message (PF-2) |
| R-6 | a stuck cap keeps state for every later slot | carried, fixed: the book window (`scenarios::a_validator_stuck_behind_keeps_bounded_state`) |
| R-7 | the boot guard trusts the wall clock | closed: no boot guard; what was voted is read from the store |
| R-8 | halted slots stop the prototype's own retransmission | n/a: the repeater repeats until `CapAgreed`, halted slots included (P-repeat-alive) |
| R-9 | a halt arriving exactly at `D_s` declined the slot and then opened it late | carried, fixed: a message is handled before the gate steps (`scenarios::a_halt_arriving_at_the_deadline_opens_the_slot_rather_than_declining_it`) |
| R-10 | `B` assumed the 5Δ Coda view timer | carried: the timeout is a constant (5Δ) in this stack and the formula for `B` uses the same constant |
| R-11 | the test harness restarted a validator from the gate's cap | n/a: the harness restarts from the store |
| R-12 | no cache of failed signature checks | carried, fixed: per instance (256) and in the runtime (4 096), first in first out (PF-4) |

The prototype's recommendation for R-1 stands: an authenticated session per peer closes the
forged-sender cases at a few percent of traffic; signed `Finalized` would in addition make a
halted slot transferable, at the cost of one more signature and n more verifications per slot.

## 5. Findings from the evaluation

Found by the evaluation suite on the global WAN (`docs/pq-eval-fixed-schedule.md`); traced on S4
(a full stall of K = 300 slots, then a heal) at n = 32 with stub signatures. Records:
`docs/pq-eval-data/fixed-schedule/post-heal/`.

| id | severity | finding | evidence | status |
|---|---|---|---|---|
| PF-18 | low (cost, one-off per heal) | A slot of the backlog that the gate opened during the stall (up to `B` per node) starts Coda in the same handler call in which it finalizes on the fast path. At the heal the other half's votes arrive; in one call the node casts its path vote (fast ⊥ on every lane), fast-finalizes the empty metablock, finds clean sets and, since the time is past D + 2Δ, starts Coda. The node's own fast finalization does not stop the slot's progress; only a quorum of `Finalized` halts the slot. Each fresh Coda message is then repeated until the agreed cap passes the slot (F-cadence-abandon). This is broader than the design's open item on slots opened late (design §15): it applies to every slot that is open during the stall and decided fast after it. | Over 233 backlog slots and 32 nodes: 7 456 Coda starts, of which 7 312 in the same call as the node's own fast finalization, 16 in a later call, and 128 in the 4 slots that had proposals when the stall began (the real Coda slots); 14 183 fresh Coda messages, among them 7 488 `coda-vote1`, 6 502 `coda-vote2` and 192 `coda-echo` (the three sum to 14 182; the remaining one is of another kind, not identified),, repeated for about 1.6 s, which gives 916 484 `coda-vote1` and 793 228 `coda-vote2` sends from the heal to caught up. The windowed conductor's records of the same run send 446 276 and 191 580 in its heal-to-caught-up phase (2.06 s); its source there was not traced. The burst scales with the slots open during the stall, at most `B` (232 at n = 32, 1 186 at n = 190); the memory peak of the n = 190 stub run (15.0 GB against 8.7) coincides with it (inferred). | Open. Options, design changes, none implemented: (1) after the node's own fast finalization, start Coda only when another validator's Coda message for the slot arrives, or after a delay; plain abstention is not live with silent Byzantine validators when fewer than f + 1 correct validators finalized fast; (2) repeat Coda messages only until the slot halts, not until the agreed cap passes it (touches F-cadence-abandon). |
| PF-19 | note (base, liveness of lanes) | After a fault, about 30 slots at n = 32 go through Coda and as many are empty, well after the backlog. This is F-seal-coda-loop of the base (`docs/pq-node-api/findings.md`): a loop of period 6 slots between the proposer's chaining gate and Coda, entered after a first Coda slot. It is not caused by the fixed schedule and not changed by it. | Fixed schedule / windowed conductor, seeds 1, 2, 3: Coda path entries 1 056 / 1 056, 3 360 / 3 328, 256 / 128; last empty slot 539 / 539, 944 / 949, 384 / 370. With a seal withheld below 150 ms of lead, seed 1 has no Coda slot after the backlog. | Open, with F-seal-coda-loop. |
