# Conductor: specification of the code

This describes what the code does. It was read from the code of 2026-12-25 and corrected for the changes since.
It takes nothing from design documents.
Coda (the agreement protocol) and Quantum Chorus (the slot consensus) have specifications of their own; only the interface to them is given here.

File names without a folder are in `monad-pq-cadence/src/`.
Test names without a file are in the test module of `conductor.rs`.
"Long runs" means `conductor/long_runs.rs`.

## 1. Purpose and boundary

Time is divided into numbered slots, starting at slot 0.
Slots are grouped into windows of equal length, starting at window 0.
Every slot has a deadline, an absolute time at which a started slot votes at the latest. It votes earlier once it has a proposal from every proposer (`slot/chorus.rs:312-324`). A slot that starts after its deadline votes when its timer fires (COND-20).

The Conductor runs inside each validator and decides three things:

- the deadline of every slot, by agreeing with the other validators on the first deadline of each window;
- when this validator starts the slots of a window;
- when this validator stops slots because the chain has moved past them.

These terms are used throughout:

- **Open window**: this process has started the window. Window 0 is always open. The flag is not persisted.
- **Open slot**: a slot of an open window that was given to the slot consensus.
- **Complete slot**: a slot whose own consensus halted here, or a slot below an agreed cap.
- **Closed slot**: a slot below the agreed cap. Its instance, timers and stored record are removed. A halted slot also loses its instance, but it is called complete here, not closed.
- **Cap**: a slot number that stands for "every slot strictly below this one".
- **Completion cap**: the lowest slot that is not complete at this validator (`completion.cap`).
- **Agreed cap**: the highest cap received in `CapAgreed` (`agreed_cap`). It is never above the completion cap.
- **Finalized window**: this validator knows the window's first deadline. **Halted window**: in addition, a quorum announced a first deadline, and the agreement has stopped here.
- **Weak quorum**: validators with more than floor(T/3) of the total stake T. **Strong quorum**: validators with more than floor(2T/3). With four validators of equal stake these are two and three validators (`monad-pq-coda/src/quorum.rs:47-54`, `monad-mcp-common/src/stub.rs:198-205`).

What the Conductor takes and gives:

| Neighbour | Taken from it | Given to it |
|---|---|---|
| Slot consensus | "slot s halted" | the slots to start, each with its deadline; the cap below which to stop |
| Coda, one instance per window from window 1 on | messages to broadcast, a decided time, a timer | an input time, messages of peers, the current time |
| Chain Sync, through the node's router | `CapAgreed` with a cap | the lifecycle events |
| Network | window messages with the sender's node id | window messages to broadcast, with the event that ends their repeats |
| Store | the persisted records, at start | records to write |
| Other components | the validator table of a slot, from the epoch handle | the lifecycle events `Opened` and `Halted` |

Chain Sync emits `CapAgreed` for the highest cap that the latest chain votes of more than two-thirds of the stake reach, if that cap is above the last one it emitted (`monad-pq-sync/src/chain_sync/mod.rs:506-516`; CS-12 in `chain-sync.md`).
The router gives every lifecycle event, of Cadence or of Chain Sync, to Network, Cadence, Data Availability, Proposing, Chain Sync, State Sync, Epoch and the node's recorder, in this order (`monad-pq-node/src/router.rs:265-284`). So the network takes `CapAgreed` before Cadence does.
Cadence acts on `CapAgreed` only, and does not check its cap. It ignores the other events, its own included (`cadence.rs:193-197`).

## 2. Parameters and thresholds

| Meaning | Symbol here | Name in the code | Default |
|---|---|---|---|
| Slots per window | W | `slots_per_window` | 100 |
| Slots of a window that must be complete before the next window may start | p | `sync_boundary_slots` | 80 |
| Time between the deadlines of neighbouring slots | I | `slot_interval`, whole milliseconds | 100 ms |
| Assumed longest message delay, also given to Coda and to the slots | Delta | `delta`, whole milliseconds | 150 ms |
| Deadline of slot 0 | G | `genesis_deadline`, Unix time in milliseconds | none, required |
| Windows past the completion cap's window whose messages are accepted | | `WINDOWS_AHEAD`, a constant | 2 |

The first four are in the `[cadence]` table of the node's configuration file; G is at the top level (`monad-mcp-node/src/config.rs:62-67, 256-283`).
The field `lag_threshold` of that table is not used (`monad-pq-node/src/config.rs:170-178`).

Checks:

- W and p are non-zero by type.
- `ConductorConfig::new` rejects p >= W, so p is at most W - 1 and W is at least 2 (`conductor.rs:66-81`; test `a_sync_boundary_on_the_last_slot_is_rejected` in the long runs).
- The check runs when the node is built (`monad-pq-node/src/node.rs:200-202`), not in `Config::validate`.
- The code does not check that I or Delta is positive, that G is in the future, or any relation between W, p, I and Delta.

Formulas (`conductor.rs:83-118`):

- first slot of window v: `v * W`, saturating at the largest 64-bit number;
- last slot of window v: `first(v + 1) - 1`;
- window of slot s: `floor(s / W)`;
- sync boundary slot of window v: `first(v) + p - 1`, the last of its first p slots;
- deadline of slot s in window v, where D(v) is the first deadline of v: `D(v) + (s - first(v)) * I`;
- D(0) = G;
- input of a validator to the agreement on D(v): `max(now + Delta, D(v - 1) + W * I)`.

If a sum does not fit, the result is `NEVER`, the largest 128-bit nanosecond value (`conductor.rs:49, 108-111, 481`).
This also happens when the product of I in nanoseconds and the slot count exceeds 64 bits, which is about 584 years (`monad-mcp-common/src/lib.rs:353-356`).
Test: `an_input_past_the_representable_range_is_clamped`.
Section 9 says what the binary does with a timer that far ahead.

`ConductorConfig::deadline_of(s) = G + s * I` is the "natural" deadline, as if no window was ever late (`conductor.rs:116-118`).
Inside Cadence only `Conductor::deadline_of` is used, which starts from the agreed D(v) (`conductor.rs:276-281`).

## 3. Messages

There is one wire message, `CadenceWireMsg::Window { slot, message }`, where `slot` is the first slot of the window (`message.rs:94-97`).
`message` is one of (`message.rs:63-67`):

- `Coda(CodaMessage { step, view, value })`, a message of the window's Coda instance, whose value is a time;
- `Finalized(deadline)`, "I know the first deadline of this window, and it is this".

Encoding is RLP, a list format (`message.rs:232-331`, `monad-pq-coda/src/message.rs:114-205`):

- the outer message is the list `[5, slot, message]`;
- `Coda` is `[1, [step, view, value]]`, with steps PROPOSAL 1, VOTE-1 2, VOTE-2 3, CANDIDATE 4, SAFE 5;
- `Finalized` is `[2, deadline]`;
- times are integers in nanoseconds since the Unix epoch, up to 128 bits;
- a slot equal to the largest 64-bit number, an unknown tag, or trailing bytes make the message invalid.

**Sender and recipients.** A validator of the window sends to all validators in the table of the window's first slot (`conductor.rs:490-500`).
The network turns this set into node ids with its own current epoch handle, once, when the message is sent (`monad-pq-net/src/network.rs:108-114, 145-151`). Repeats go to the same node ids.
It leaves out the sender itself and hands it a copy, which rule COND-11 ignores.

**Signature.** Window messages are not signed; `signature_valid` returns true for them (`message.rs:146-157`).
The sender is the node id that the transport reports.

**Repeats.** A window message for window v is sent with `SlotStage::CapAgreed(last slot of window v + 1)` (`conductor.rs:493-498`).
The network repeats it until it gets `CapAgreed` with a cap above that slot (`monad-pq-net/src/repeater.rs:159-165`). The halt of the agreement on v does not end it.
The first repeat comes 2 Delta after the send. Each later gap is twice the one before, up to 8 Delta, and gets an offset of at most an eighth of the gap (`monad-pq-node/src/config.rs:183-187`, `repeater.rs:29-30, 59-78`). Nothing sets a gap back, also not a message of a peer.
Test: `a_window_is_kept_until_the_cap_passes_the_next_one`.

The repeater sends a message for a slot below the highest cap that it was told once and does not keep it (`repeater.rs:118-121`). This cannot happen to a window message: the last slot of v + 1 is never below the agreed cap while v is live.

**When a message is accepted or dropped**: rules COND-8 to COND-12.

The Conductor has no message that announces a cap or a completed slot.

## 4. State

| State | Where | Persisted | Bound |
|---|---|---|---|
| Completion cap | `CompletionTracker::cap` | no, rebuilt from the agreed cap and the halted slot records | one number |
| Complete slots at or above the completion cap | `CompletionTracker::completed` | through the `halted` flag of the slot records | slots of open windows. Right after a restart also halted records of windows that are not open |
| Agreed cap | `Conductor::agreed_cap` | yes, key `Conductor` | one number |
| Live windows: validator table, agreement, open flag | `Conductor::windows` | the agreement only, key `Windows` | see below |
| Records of slots whose window is not open yet | `Runtime::unopened` | they are the stored slot records | the records found at start |
| Instances of started slots | `SlotManager::slots` | the records of the slot consensus | started slots that are neither halted nor closed |
| Cap of the slot manager, equal to the agreed cap after each call | `SlotManager::cap` | no, set from the agreed cap at start | one number |
| Slots that halted in this process, at or above that cap | `SlotManager::closed_slots` | no | not bounded without `CapAgreed` |
| Timers of slots | `Runtime::timers` | no | not bounded by the Conductor |
| Highest executed cap | `Runtime::exec_cap` | no | one number |

Live windows are numbered from `lowest` to `window(completion cap) + 2`, where `lowest = max(1, window(agreed cap) - 1)` (`conductor.rs:388-397`).
At most `window(completion cap) - window(agreed cap) + 4` windows are therefore live.
The number is not bounded if slots keep completing and no `CapAgreed` comes.

A window's agreement (`window.rs:35-54`) is either:

- **running**: a Coda instance, the first `Finalized` value of each validator including its own, and the deadline once it is known; or
- **halted**: the deadline and Coda's persistent record. The received messages are dropped.

Window 0 has no agreement and no entry among the live windows.

## 5. Rules

"Now" is always the time that the caller passes in.
Every rule runs to its end inside the call that triggers it.

### Start and window 0

**COND-1.** When Cadence starts, then window 0 is open at once with first deadline G. All its slots that are not complete are started, whatever the clock says. No agreement runs for it.
Code: `Conductor::recover`, `conductor.rs:264`; `is_open`, 399-402; `first_deadline`, 428-431.
Test: `on_time_every_window_has_its_natural_deadline`.

**COND-2.** Cadence starts at the driver's call to `recovered`, or at the first input other than a new epoch handle or a lifecycle event other than `CapAgreed`, or at the first `handle_due`.
Code: `cadence.rs:95-101, 179-218, 241-244`.
The node calls `recovered` before anything else (`node.rs:305-325`).

### Input to the agreement on the next window

**COND-3.** When, after any event of COND-21, all of the following hold for a window v >= 1, then this validator gives its input to the agreement on v:

- v is at least `window(agreed cap)` and at most `window(completion cap) + 1`;
- the completion cap is above the sync boundary slot of v - 1, so every slot up to and including that boundary is complete;
- D(v - 1) is known here (finalized is enough, halted is not needed);
- no input to v was given before, also not before a restart.

Window v - 1 does not have to be open here.
Windows are tried in ascending order, so an input that decides a window at once can enable the next input in the same call.
Code: `Conductor::advance`, `conductor.rs:452-469`; `input_for`, 472-483; `has_input`, `window.rs:113-115`.
Tests: `an_input_waits_for_the_deadline_before_it`, `a_timer_that_decides_a_window_gives_the_next_input`, `a_completion_out_of_order_does_not_pass_the_sync_boundary`, `the_input_is_given_once_across_a_restart` (`window.rs`).

**COND-4.** When an input is given, then its value is `max(now + Delta, D(v - 1) + W * I)`, with `now` read in that call. It is not changed later.
Code: `conductor.rs:477-482`.
Tests: `a_stall_delays_the_next_window_and_the_ones_after_it`, `different_inputs_agree_within_their_range`.

**COND-5.** When the input is given while Coda is still in its first view (view 0), then Coda broadcasts it as VOTE-1 of that view and starts its timer. In a later view the input is only recorded as given, and no vote is sent for it. For a halted agreement nothing happens.
Code: `window.rs:126-134`; `monad-pq-coda/src/coda.rs:159-169`.

**COND-6.** When a window is wholly below the agreed cap (`v < window(agreed cap)`), then this validator gives no input to it any more. If the agreement is still live, it goes on without that input.
Code: `conductor.rs:454-458`.

### The agreement on a window

**COND-7.** When this validator first needs the agreement on window v, for an accepted message or for its own input, then it creates the instance with the validator table of the first slot of v. The instance takes part from then on, even without an input. Within one process it keeps this table if the epoch handle changes later; after a restart see COND-36.
If the first slot of v is outside the epoch handle, nothing is created.
Code: `Conductor::agreement`, `conductor.rs:436-450`; `agreement_at`, 131-146.

**COND-8.** When a window message arrives whose `slot` is not the first slot of a window, or names a window outside `lowest ..= window(completion cap) + 2`, then it is dropped without an answer. Window 0 is always outside this range.
Code: `conductor.rs:331-335`, `accepts`, 393-397.
Test: `hostile_messages_leave_no_trace`.

**COND-9.** When the sender is not in the window's validator table, or the table is not available, then the message is dropped.
Code: `conductor.rs:336-346`.
Test: `hostile_messages_leave_no_trace`.

**COND-10.** When the agreement on the window has halted, then the message is ignored. No answer is sent; peers get this validator's messages from its repeats.
Code: `window.rs:143-145`.
Test: `f_plus_one_finalize_and_a_quorum_halts` (`window.rs`).

**COND-11.** When the message carries this validator's own index, then it is ignored. The own `Finalized` is counted when it is sent.
Code: `window.rs:146-149, 227-231`.

**COND-12.** Otherwise a `Coda` message is given to the Coda instance, and a `Finalized` is counted. Only the first `Finalized` of each validator counts for a window, whatever its value.
Code: `window.rs:150-155`; `halting.rs:38-40`; `monad-pq-coda/src/quorum.rs:118-125`.
Tests: `a_sender_is_counted_once_by_its_index` (the same value repeated), `the_first_vote_of_a_validator_wins` (`monad-pq-coda/src/quorum.rs`; a second, different value, tested on the vote pool alone).

**COND-13.** When Coda decides a time, or when a weak quorum announced the same time in `Finalized`, and this validator does not know the deadline yet, then that time becomes D(v) here. The record is written and `Finalized(D(v))` is broadcast.
If both happen in one call, the decision of Coda is taken. The first value stays; a later different one is ignored.
Code: `Running::collect`, `window.rs:200-215`; `finalize`, 218-225.
Tests: `f_plus_one_finalize_and_a_quorum_halts`, `a_decision_finalizes_without_opening_the_window` (`window.rs`).

**COND-14.** When this validator knows D(v) and some time has a strong quorum of `Finalized`, its own included, then the agreement halts: Coda and its timer stop, the received messages are dropped, and the record is written.
The code does not compare the time that has the quorum with the own D(v).
Code: `WindowAgreement::advance`, `window.rs:177-188`.
Tests: `f_plus_one_finalize_and_a_quorum_halts`, `a_halted_instance_has_no_timer_and_repeats_its_messages_after_a_restart` (`window.rs`).

### Slot deadlines and opening a window

**COND-15.** When D(v) is known, then the deadline of the k-th slot of v, counted from 0, is `D(v) + k * I`. A late D(v) moves all slots of v, and through COND-4 also every later window. Nothing brings the schedule back to the natural deadlines.
Code: `conductor.rs:276-281, 519-522`.
Test: `a_stall_delays_the_next_window_and_the_ones_after_it`.

**COND-16.** When the agreement on v has halted, v is not open, and one of these holds, then v opens:

- the completion cap is above the last slot of v - 1; or
- v - 1 is open here and the completion cap is above the sync boundary slot of v - 1.

Knowing D(v) without the halt does not open the window. The clock plays no part: the window opens as soon as the condition holds, before or after D(v).
Code: `may_open`, `conductor.rs:406-413`; `open_halted`, 416-426.
Tests: `a_restart_keeps_a_halted_window_closed_until_the_sync_boundary`, `a_window_waits_for_the_halt_before_it_after_a_cert_past_the_sync_boundary`, `a_cert_past_the_last_slot_of_a_window_opens_the_next_one_at_once`.

**COND-17.** When several windows can open, then they are tried once in ascending order, and a window that opens counts for the next one in the same pass.
Code: `conductor.rs:415-426`.
Tests: `one_call_opens_two_halted_windows_in_their_order`, `a_window_learned_before_its_predecessor_opens_after_it`, `slots_open_in_their_order` (long runs).

**COND-18.** When a window opens, then all its slots at or above the completion cap that are not complete are started together, in slot order. If none is left, the window is marked open and no slot is started. A window opens at most once in a process.
Code: `open_window`, `conductor.rs:509-527`.
Test: `a_jump_to_the_end_of_a_window_still_learns_its_deadline`.

**COND-19.** When a slot is started, then its instance is created with its deadline, its deadline timer is set, and `Opened { slot, deadline }` is emitted.
The slot is skipped, without `Opened`, if it is below the agreed cap, has halted in this process, already has an instance, or lies outside the epoch handle.
Code: `Runtime::open_slots`, `runtime.rs:207-239`; `SlotManager::open`, `slot_manager.rs:55-69`.

**COND-20.** When a window opens after some of its deadlines have passed, then the deadlines are not changed. The timers of those slots are already due and fire in the next `handle_due`, or in the same one if the window opened inside it.
Code: `runtime.rs:152-168, 223-225`.
No direct test. `a_late_window_keeps_its_deadline_across_a_restart` (`runtime.rs`) shows that a restart keeps the deadlines of a late window, but no deadline has passed there when the window opens.

### Order of evaluation

**COND-21.** COND-3 and COND-16 are evaluated after: the start; an accepted window message, also one that changed nothing; a `handle_due`; the completion of a slot at or above the completion cap in an open window; and a `CapAgreed` that raises the agreed cap. There is no timer for them.
In each evaluation the order is:

1. collect the outputs of all agreements, by ascending window;
2. open windows (COND-16 to COND-18);
3. for each window in ascending order, give an input if COND-3 allows it, then repeat steps 1 and 2.

Code: `advance`, `conductor.rs:452-469`; `drain_agreements`, 485-506.

**COND-22.** After each input, Cadence first takes all outputs of the slots, lowest slot first, and then one output of the Conductor. It repeats this until neither has an output. A pending write of the windows comes before every other output of the Conductor.
The start differs: Cadence first takes all outputs of the Conductor and starts the slots of all windows that open, in one ascending pass. Only then does it handle the write of the windows and the window messages, and after that the loop above runs. The `Opened` events of that pass therefore come before the write of the windows. Outside Cadence this order is not visible, because records are handed over before outputs (section 8).
Code: `Runtime::step`, `runtime.rs:183-203`; `Conductor::poll`, `conductor.rs:369-375`; `Runtime::start`, `runtime.rs:84-101`.

### Back-pressure and completion

**COND-23.** A validator never has more than 2W - p slots that are open and not complete. With the defaults this is 120.
This follows from COND-16. When v is open and the slots up to the boundary of v - 1 are complete, at most W - p slots of v - 1 and W slots of v are left. Window v + 1 cannot open before the completion cap passes the boundary of v.
There is no other limit and no counter; the bound does not depend on the clock.
Code: `conductor.rs:404-413`.
Test: `a_validator_that_completes_nothing_opens_no_more_than_the_paper_allows` (long runs). Both conductor simulations also assert the bound (`conductor.rs:1013-1014`; `World::check_open` in the long runs).

**COND-24.** When a slot halts, then its instance is dropped once its outputs are taken, `Halted { slot }` is emitted, and the slot counts as complete. The completion cap then moves up over every complete slot without a gap.
Committing a metablock does not complete a slot; only the halt does. The repeats of the own Vote, PathVote and Coda messages of the slot end at the halt. Those of its `Finalized` go on.
Code: `runtime.rs:263-267`; `conductor.rs:178-197, 292-302`.
Tests: `a_completion_out_of_order_does_not_pass_the_sync_boundary` (only the move of the completion cap), `completion_waits_for_a_quorum_of_finalized` (`tests.rs`; a commit without the halt emits no `Halted`).

**COND-25.** When a completion is reported for a slot below the completion cap, then it is ignored. When its window is not open, it is ignored with a warning.
Code: `conductor.rs:293-299`.
Test: `a_completion_out_of_order_does_not_pass_the_sync_boundary` (only the window that is not open).

### Messages of slots

**COND-26.** When a message or a Data Availability event names a slot that has not started, has halted, or is closed, then it is dropped and not kept for later. The validator relies on the repeats of its peers.
Code: `runtime.rs:117-133`; `slot_manager.rs:71-76`.

### Agreed caps

**COND-27.** When `CapAgreed` has a cap C at or below the agreed cap, then it changes nothing.
Code: `conductor.rs:307-309`.
Test: `an_agreed_cap_closes_once_and_a_huge_one_opens_nothing`.

**COND-28.** When C is above the agreed cap, then, in this order:

1. The agreed cap becomes C.
2. If C is above the completion cap, the completion cap becomes C and then moves up over slots that were already complete.
3. Windows below `max(1, window(C) - 1)` are dropped, whether or not their agreement finished.
4. COND-21 is evaluated.

This also happens when C is at or below the completion cap: slots are closed, but the completion cap stays.
Cadence does not check C: it relies on Chain Sync.
The write of the agreed cap comes before every other record and output that `CapAgreed` causes.
Code: `handle_cap_agreed`, `conductor.rs:306-321`; `jump_to`, 184-191; `cadence.rs:193-195`; `runtime.rs:136-142`.
Tests: `an_agreed_cap_closes_once_and_a_huge_one_opens_nothing`, `a_completion_out_of_order_does_not_pass_the_sync_boundary`, `a_window_is_kept_until_the_cap_passes_the_next_one`.

**COND-29.** When the agreed cap becomes C, then every slot below C is closed: its instance, its timers and any waiting record are removed, and the store is told to forget the slot records below C. Cadence does not emit `CapAgreed`.
For each slot below C that was started and had not halted, `Halted { slot }` is emitted, in slot order. Such a slot does not count as complete through this event. The completion cap moved past it already (COND-28).
From then on a closed slot emits nothing else. `Commit` comes only if it was emitted before. A slot below C that has not started does not emit `Opened` any more.
These `Halted` events come before any `Opened` of the same call.
Code: `runtime.rs:274-285`; `slot_manager.rs:87-96`.
Tests: `an_agreed_cap_closes_slots_and_forgets_their_records`, `an_agreed_cap_jumps_a_lagging_node` (`tests.rs`), `a_cap_halts_the_open_slots_below_it_that_had_not_halted` (`runtime.rs`).

**COND-30.** When `CapAgreed` passes windows whose agreement did not finish here, then, with a = window(C):

- windows from 1 to a - 2 are dropped and never decided here;
- if a >= 2, window a - 1 stays live, or is created later by a message. This validator gives it no input any more, but it can still learn D(a - 1) from peers;
- if a >= 1, window a stays live or can be created. If this validator gave it no input yet, it does so once it knows D(a - 1), because all of a - 1 is complete.

Tests: `a_jump_to_the_end_of_a_window_still_learns_its_deadline`, `a_jump_to_any_slot_rejoins_the_others`, `a_cert_passes_windows_at_any_point_of_an_agreement` (long runs).

### A validator that is behind

**COND-31.** When `CapAgreed` with cap C moves a validator that is behind, and the window of C is not open here yet, then the validator starts no slot at or above C until that window has halted here. It learns the deadline from the repeated messages of its peers: `Finalized`, or Coda messages that let its own Coda instance decide. It then starts only the slots at or above its completion cap.
If the window of C is already open, its slots at or above C have started already and go on.
A window whose predecessor is not open here opens only when the whole predecessor is complete.
No rule skips windows on the evidence of window messages alone. Only `CapAgreed` lets a validator pass slots that it did not complete.
Code: COND-16, COND-18, COND-28.
Tests: `a_record_of_the_cap_alone_opens_its_window_once_its_deadline_is_known`, `a_validator_that_missed_windows_catches_up` (long runs), `an_agreed_cap_jumps_a_lagging_node` (`tests.rs`).

**COND-32.** When a state certificate for slot s arrives, then `ExecAgreed { cap: s + 1 }` is emitted if that cap is higher than the last one of this process. The cap is not stored, and the signers are not counted again. The Conductor's caps, windows and slots do not change.
Code: `cadence.rs:198-202`; `runtime.rs:145-150`.
Test: `a_state_cert_is_passed_through_as_exec_agreed` (`tests.rs`).

### Time

**COND-33.** The Conductor uses the time for two things only: the term `now + Delta` of the input, and the timers of its Coda instances. No window message is accepted or dropped because of the clock, and no window opens because of it.
The runtime around it uses the time for the timers of slots, and passes `now` to the slot with every slot message, Data Availability event and timer. There it does decide. For example, a header or own chunks that arrive after the deadline do not count for the vote, and a message at or after the deadline can trigger the vote before the timer does. The specification of Quantum Chorus has the rules.
Code: `conductor.rs:481`; `runtime.rs:120, 130, 160-165`; `slot/chorus.rs:162, 318, 341, 345, 377`; `slot/availability.rs:39-52`.
The binary reads the system clock once at its start and then adds the elapsed monotonic time (`monad-pq-node/src/clock.rs:28-41`). Later corrections of the system clock have no effect until a restart. The code does not measure or correct the offset between validators.

**COND-34.** When a timer's time is equal to `now` or earlier, then it is due. `handle_due(now)` runs in this order:

1. each running window agreement whose Coda timer is due, by ascending window, once each;
2. COND-21, and the resulting outputs;
3. each due slot timer, by time and then by the order in which it was set, with all resulting outputs handled before the next timer.

Code: `conductor.rs:360-367`; `runtime.rs:152-168`; `timers.rs:48-62`.
Tests: `fires_by_due_time_then_arming_order` (`timers.rs`), `the_timer_of_an_agreement_reaches_the_driver` (`runtime.rs`).

**COND-35.** When a message and a timer fall on the same instant, their order is not specified by the code. The driver decides. The binary waits for either one without a fixed priority (`monad-pq-node/src/async_node.rs:70-82`). The Conductor's own simulations deliver messages first.

### Restart and epochs

**COND-36.** When Cadence starts from stored records, then:

1. Slot records below the agreed cap are discarded.
2. The completion cap is rebuilt from the agreed cap and the halted slot records. Here a halted slot counts even if its window is not open.
3. Windows below `lowest` are skipped. Windows outside the epoch handle are skipped with a warning.
4. Every other stored window is restored. A halted one stays halted, with the same deadline. A running one continues Coda from its record. The validator table is not in the record; it is taken from the handle that Cadence has at the start.
5. All own Coda messages in the record are broadcast again, and `Finalized` if the deadline is known. No second input is given.
6. Window 0 is opened, and COND-21 is evaluated. Windows other than 0 open only if COND-16 holds.

Code: `cadence.rs:103-124`; `conductor.rs:224-267`; `window.rs:66-92`.
Tests: `recovery_opens_the_windows_above_the_trimmed_ones`, `recovery_opens_the_halted_windows_only_with_their_agreed_deadline`, `a_crash_at_any_call_keeps_the_deadlines_and_the_votes`, `a_restart_with_every_validator_down_resumes_an_agreement`.

**COND-37.** When a stored slot record belongs to a window that is not open, then the record waits, and the slot is started from it once the window opens. Records of complete slots are started too, so that their `Finalized`, `Commit` and `Halted` are repeated; no deadline timer is set for them. A waiting record below a later agreed cap is dropped.
Code: `runtime.rs:57-59, 193-238, 276`.
Tests in `runtime.rs`: `a_record_waits_for_its_window_and_the_slot_resumes_from_it`, `a_record_waits_until_its_halted_window_may_open`, `the_records_of_a_complete_window_are_replayed_too`, `a_waiting_record_below_a_later_cap_is_dropped`.

**COND-38.** When a new epoch handle arrives, then it is used for agreements and slots created later. Live agreements and slots keep their table until the process ends. COND-21 is not evaluated.
A handle that arrives before the start is stored, does not start Cadence, and is used at the start, also for the restored windows and slots.
Code: `conductor.rs:271-273`; `runtime.rs:107-110`; `cadence.rs:181-187, 103-124`.
The node's Epoch component sends one handle, the one the node was built with, and never another (`monad-pq-epoch/src/lib.rs:53-59`).

**COND-39.** When this validator is not in the validator table of a window whose agreement it must create or restore, or of a slot that it must start, then the process panics. For a window, one accepted message of a validator is enough, up to two windows past the window of the completion cap.
The binary cannot reach this today: building the node fails if the node is not in the table of slot 0 (`monad-pq-node/src/node.rs:193-198`), and one table holds for all slots (`monad-mcp-epoch/src/handle.rs:36-56`).
Code: `conductor.rs:136-139`; `slot/context.rs:57-59`.

**COND-40.** When a stored record is given to Cadence after its start, then the process panics. When a record's value does not match its key, then it is skipped with a warning.
Code: `cadence.rs:225-239`.

### Pseudocode

```
evaluate(now):                                          # COND-21
    collect_and_open()
    for v in max(1, window(agreed_cap)) ..= window(completion_cap) + 1:
        if completion_cap > boundary(v - 1) and D(v - 1) is known:
            a = agreement(v), created if missing        # skip v if outside the epoch
            if a has no input:
                a.start(now, max(now + Delta, D(v - 1) + W * I))
                collect_and_open()

collect_and_open():
    for each live window v, ascending:
        queue its broadcasts; note whether its record changed
    for each live window v, ascending:
        ready = completion_cap > last(v - 1)
                or (is_open(v - 1) and completion_cap > boundary(v - 1))
        if ready and v has halted and not is_open(v):
            mark v open
            start each slot s of v with s >= completion_cap that is not complete,
                with deadline D(v) + (s - first(v)) * I

on window message (slot, m) from node n:
    v = slot / W
    drop unless slot = first(v)
            and max(1, window(agreed_cap) - 1) <= v <= window(completion_cap) + 2
            and n is a validator of window v
    agreement(v).handle(m); evaluate(now)

agreement.handle(m):
    ignore if halted, or if m is from this validator
    give a Coda message to Coda; count the first Finalized of each validator
    if D is unknown and Coda decided x, else a weak quorum announced x:
        D = x; persist; count and broadcast Finalized(x)
    if D is known and some time has a strong quorum of Finalized:
        halt; persist

on slot s halted:
    ignore if s < completion_cap or window(s) is not open
    mark s complete; advance completion_cap over complete slots; evaluate(now)

on CapAgreed with cap C:
    ignore if C <= agreed_cap
    agreed_cap = C; close all slots below C
    if C > completion_cap: completion_cap = C, then advance over complete slots
    drop windows below max(1, window(C) - 1); evaluate(now)
```

## 6. Timers

| Timer | Set by | Changed by | Stopped by |
|---|---|---|---|
| Coda timer of a window, one per running agreement | the own input in view 0, or Coda entering a later view | Coda; the durations are in its specification | expiry, the halt of the agreement (COND-14), or the drop of the window (COND-28) |
| Deadline of a slot | the start of the slot, if it is not complete | nothing | firing, or a cap above the slot (COND-29) |
| Other timers of a slot | the slot consensus | nothing; a slot can set more | firing, or a cap above the slot |

- The Conductor has no timer for opening a window or for giving an input.
- A halt does not remove the timers of its slot. They still fire and do nothing (`runtime.rs:160`).
- The start time of a running Coda timer is persisted, so a restart does not extend it.
- `next_due` is the earliest of all these timers (`runtime.rs:170-173`).
- The repeats of messages use a timer of the network component.

## 7. Guarantees and bounds

"Correct" means a validator that follows this code. "Faulty share" means that faulty validators hold at most floor(T/3) of the stake.

| Guarantee | Assumption | Where it is used or tested |
|---|---|---|
| At most 2W - p slots are open and not complete | none about other validators | COND-23 |
| Correct validators have the same D(v) | faulty share, and authenticated senders | asserted in both conductor simulations |
| D(v) lies between the smallest and the largest input of correct validators | as above | `byzantine_validators_do_not_move_the_deadline_out_of_the_range`; `World::learn` in the long runs |
| D(v) >= D(v - 1) + W * I | as above; every correct input satisfies it | `Sim::check`; `World::learn` |
| One input per window, also across restarts | the store keeps what was written | `the_input_is_given_once_across_a_restart`; `a_crash_anywhere_in_later_windows_keeps_inputs_deadlines_and_votes` (`tests.rs`) |
| Slots start in ascending order in a process | none | `slots_open_in_their_order` (long runs) |
| Within 2 Delta after the first correct validator opened a window, every correct one that accepts its messages has it open | a good network, in the simulation's model of slot completion | `World::check_totality` (long runs) |
| No input that COND-3 allows and no opening that COND-16 allows is left undone after a call | none | `World::check_nothing_waits` (long runs) |
| D(v) can still be learned until the agreed cap passes window v + 1 | validators that know D(v) keep repeating it | `conductor.rs:386-391`; `a_jump_to_the_end_of_a_window_still_learns_its_deadline` |
| At most four windows are live when nothing is complete above the agreed cap | none | `World::check_memory` (long runs) |

The simulations also check that, after a disturbance, windows follow each other at exactly W * I again. They do so for the default W, p, I and Delta, and for parameters derived from estimated agreement times (`the_deployed_windows_return_to_the_schedule`, `thousands_of_windows_with_troubles_return_to_the_schedule`).
The node does not check that its own parameters satisfy such a relation.

## 8. Persistence and recovery

| Key | Content | Written when |
|---|---|---|
| `Conductor` | the agreed cap | `CapAgreed` raises it |
| `Windows` | for each live window: its number, Coda's record, D(v) if known, whether it halted | any of these changes, or a window is dropped; always the whole list |
| `Slot(s)` | the record of the slot consensus, with a `halted` flag | by the slot consensus |

Coda's record is described in its specification. It contains the own messages, whether the input was given, and the first votes behind an own CANDIDATE or VOTE-2.
The stored formats are RLP lists (`persist.rs:209-322`).

**Order.** All records of a call are handed over before any output of that call is released (`cadence.rs:167-169, 220-223`). The node then syncs its stores to disk before anything leaves the node (`monad-pq-node/src/node.rs:356-363`). Components inside the node can see an output before that sync.
A new input, vote, deadline or halt of a window is therefore on disk before the message that reveals it is sent.

**Agreed cap.** The commands come in this order: the agreed cap, the list of windows if one was dropped or changed, and the removal of slot records below the cap (`runtime.rs:136-142, 274-289`). A crash after the first leaves old windows in the store; they are skipped at start (COND-36).
Tests: `an_agreed_cap_is_written_before_the_windows_it_drops` (`runtime.rs`), `a_crash_at_any_call_between_agreed_caps_rejoins`.

**Window and slots.** The halt of a window is handed over before the records of its slots (asserted in the tests of `runtime.rs`).

**Removal.** `Forget` removes slot records only. The keys `Conductor` and `Windows` sort after every slot (`persist.rs:31-36`).

**Not restored after a restart:**

- the `Finalized` messages and most Coda messages received from peers. They come back through repeats;
- which windows were open. COND-16 decides again;
- `CapAgreed` for the restored cap. Cadence emits none, and Chain Sync emits `CapAgreed` again only once the latest votes of the other validators reach a cap;
- the last `ExecAgreed` cap;
- messages that had arrived for windows without a record.

Without a store, or with an empty one, the validator starts at window 0 with agreed cap 0.
Without `[pq].persist_dir` the binary runs only if `[pq].ephemeral = true` is set (`monad-pq-node/src/config.rs:100-112`).

## 9. Known limits and defects

Ids refer to `docs/pq-node-api/findings.md`. Each entry was checked against the code.
Below, f is the largest number of validators that is not a weak quorum, with equal stakes.

| Id | Limit or defect |
|---|---|
| F-cadence-unsigned | Window messages are unsigned. Whoever can send as a weak quorum of validators sets D(v) at the receiver. Tests in `monad-pq-node/tests/scenarios/spoofing.rs` show that forging up to f of them has no effect. |
| F-transport-auth | The sender comes from the transport session, but the session key of a node is derived from its public node number (`monad-pq-net/src/transport/sessions.rs:302`). Anyone can compute it, so the sender is not really authenticated yet. |
| F-cap-not-replayed | After a restart nobody emits `CapAgreed` for the restored cap. Components that start empty learn a cap when Chain Sync emits `CapAgreed` again, after the votes of the others arrive. A restarted proposer can stay silent until then. Ignored test: `a_restarted_proposer_knows_the_certified_cap`. |
| F-ledger-meta | The node records the natural deadline, not the agreed one, for a slot that has no `Opened` in this process, or whose entry was evicted because more than 4096 slots were waiting to be recorded (`monad-pq-node/src/ledger_sink.rs:105-110, 136-138`). After a late window, validators can record different deadlines for the same slot. |
| F-instant-order | The order of a message and a timer at the same instant is not fixed (COND-35). |
| F-skew | Deadlines are absolute times read on each validator's own clock. The code has no check of clock offsets. |
| F-cs-vote-limit | Chain Sync keeps the last `recent_votes` (32) prefixes of each validator. A validator whose log end moved more than 32 times since a prefix that it shares with another holder has pushed that prefix out, and a validator behind that hears both agrees no prefix. At W = 100 and p = 60 that is 140 moves. The configuration does not check `recent_votes` against W and p. |
| F-repeat-overload | After a long stall the repeats of up to 2W - p open slots can exceed a narrow uplink and delay the next window. The Vote and PathVote of a slot stop repeating at its halt, and the slowest repeat comes every 8 Delta. The test `a_long_stall_of_a_full_window_recovers_on_a_narrow_uplink` passes, with 4 validators. |
| F-repeat-after-cut | The repeat gap doubles up to 8 Delta and nothing sets it back. A window message lost in a cut can arrive up to 9 Delta and one hop after the cut ends. |
| F-repeat-minority | Each halt ends the repeats of the Vote, PathVote and Coda messages of its slot, and `CapAgreed` ends those of `Finalized`. After the cap, a validator that missed the slots can pass them only through Chain Sync. |
| F-cs-repeat, F-cs-vote-lost | Chain Sync sends again only the latest vote of each validator. When the correct validators stop at two caps, a validator behind agrees no prefix and cannot pull. With one validator of four silent, `CapAgreed` then needs the validator behind, and no cap moves. The restart of the validator at the higher cap shows the same stop, not traced. Ignored tests: `the_chain_goes_on_if_the_validator_at_the_lower_cap_restarts`, `the_chain_goes_on_if_the_validator_at_the_higher_cap_restarts`. |
| F-epoch-recipients | The recipients of slot messages come from the current epoch handle, not from the one the slot started with. |
| F-start | Without a call to `recovered`, Cadence has no timer until an input arrives. |

These ids mark deliberate choices that the rules above already describe. They are not defects:

| Id | Choice | Described in |
|---|---|---|
| F-conductor-cap | The deadlines are agreed, and only `CapAgreed` makes a validator jump. `lag_threshold` is unused (also F-config-unused). | sections 1, 2 and 5 |
| F-cert-local, F-statecert | Cadence does not check `CapAgreed`, and does not count the signers of a state certificate again. A state certificate only becomes `ExecAgreed`. | section 1, COND-28, COND-32 |
| F-lifecycle-origin | `Halted` means the halt of the slot, or a cap past a started slot that had not halted. `CapAgreed` comes from Chain Sync. | COND-24, COND-29 |
| F-persist-gate, F-persist-log | Outputs wait for the records of their call, and leave the node after a sync to disk. | section 8 |
| F-repeat, F-repeat-backoff | Window messages repeat until `CapAgreed` passes the next window, not until the halt of the agreement. Their gap grows from 2 Delta to 8 Delta and nothing sets it back. | section 3 |
| F-recover-replay | A restart emits `Opened`, `Commit` and `Halted` again for slots above the agreed cap. | COND-37 |

Limits found in the code that have no finding id:

- **Few correct inputs.** An agreement can decide after at most f correct validators gave an input, because a validator votes in later views without one. Ignored test: `a_decision_takes_more_than_f_correct_inputs` (long runs).
- **Epoch changes.** None of this can happen while the epoch is static. The process panics if this node is not a validator of a window or slot (COND-39). A new handle does not trigger COND-21. At start, stored windows outside the handle are skipped and are lost at the next write. A slot outside the handle is skipped although its window counts as open. The code marks the first three with `todo` (`conductor.rs:136, 269-270`; also `runtime.rs:105-106`).
- **Unbounded windows.** Without `CapAgreed` the list of live windows, which is rewritten whole, grows with each completed window.
- **Very late timers.** For a time that is more than 64 bits of nanoseconds after the start of the process, such as `NEVER`, the binary's `Clock::instant_of` returns the present instant (`monad-pq-node/src/clock.rs:44-49`). If that is the earliest timer, the wait ends at once, `handle_due` does nothing, and the loop repeats without a pause.
- **Unchecked parameters.** See section 2.
