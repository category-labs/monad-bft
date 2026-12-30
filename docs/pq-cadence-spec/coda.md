# Coda, as implemented

This document says what the code does, and nothing else. It was read from the code of 2026-12-25 and corrected for the changes since. Where the code leaves something open, the text says "not specified by the code".

File names are shortened as follows.

| Short name | File |
|---|---|
| `coda.rs`, `message.rs`, `quorum.rs`, `rule.rs` | `monad-pq-coda/src/` |
| `fallback.rs`, `chorus.rs`, `context.rs` | `monad-pq-cadence/src/slot/` |
| `window.rs`, `conductor.rs`, `halting.rs`, `persist.rs`, `runtime.rs`, `slot_manager.rs`, `cadence.rs`, `wire: message.rs` | `monad-pq-cadence/src/` |
| `repeater.rs`, `network.rs` | `monad-pq-net/src/` |

Tests are given by name. Without a file they are in `monad-pq-coda/src/tests.rs`.

## 1. Purpose and boundary

Coda is a Byzantine agreement protocol without signatures. One **instance** lets the validators of one table agree on one value. It works in numbered rounds called **views**. View 0 is the **dummy view**: it has no leader, and every validator votes for its own input. Every later view has one leader.

A **correct** validator follows this document. A **faulty** one may do anything.

Terms of the surrounding system, as this document uses them:

- **Slot**: one numbered position in the chain, with a **deadline**. A **lane** is the place of one proposer in it.
- **Entry**: what a lane contributes, a proposal id or `Excluded`. A **metablock** has one entry for each lane, and the validators decide one metablock per slot.
- **Quantum Chorus** (the consensus of a slot): it can finalize a slot by its own votes, which is the **fast path**, and otherwise with Coda. To **adopt** is to fix the entries that it gives to Coda as inputs.
- **Conductor**: the part that decides when slots open. It groups a fixed number of consecutive slots into a **window**. Agreeing on the first deadline of a window fixes the deadlines of all its slots. The **sync boundary slot** is the last of the first p slots of a window, that is its first slot + p − 1. The configured p is at least 1 and below the number of slots in a window; the defaults are 80 and 100 (`conductor.rs:72`, `conductor.rs:103`, `monad-mcp-node/src/config.rs:278`).
- **Chain certificate** and **cap**: the certificate names a slot, the cap, and every slot below it was finalized by some correct validator. **Chain Sync** fetches finalized slots from other validators.
- **Epoch**: a range of slots with one validator table.
- **RLP** (recursive length prefix): the byte encoding of messages and records.

The instance (`Coda`, `coda.rs:107`) does no input or output of its own. The caller passes in the time, authenticated messages and one input. It then takes three kinds of output from a queue (`CodaOutput`, `coda.rs:54`):

- `Broadcast(message)`: send this to all validators of the table. A copy that comes back to the sender is ignored.
- `Decide(value)`: the decision, at most once per process.
- `PersistChanged`: the record changed, and must be written before the other outputs of the same call are released.

A `Rule` (`rule.rs:33`) sets the type of the values and says which values the votes of a view support. There are two, `Exact` and `InRange`, one for each use.

| | Fallback of a slot | First deadline of a window |
|---|---|---|
| Who agrees | The validators of the slot | The validators at the first slot of the window |
| Instances | One for each lane | One for each window from window 1 on; window 0 has a configured deadline |
| Rule | `Exact`: decides an input, or EMPTY when the inputs differ | `InRange`: decides a value within the range of the correct inputs |
| Input | `Entry`: a proposal id, or `Excluded` | `Timestamp`, in nanoseconds |
| Value in messages | The input, or EMPTY | The input type; there is no EMPTY |
| CANDIDATE values counted per sender and view | 4 | n, the number of validators |
| SAFE values counted per sender and view | 4 | 2n |
| Created | When the slot opens | On the first accepted message for the window, or on the own input |
| Input given | At the slot deadline + 2Δ or later, when Quantum Chorus adopts a metablock | When the Conductor may give it: see CODA-59 |
| Decision used as | One entry of the metablock; EMPTY becomes `Excluded` | The first deadline of the window |
| Stopped by | The halt of the slot, or a chain certificate above the slot | The halt of the window agreement, or a chain certificate two windows on |
| Wire message | `CadenceWireMsg::Coda`, all lanes together | `CadenceWireMsg::Window`, one Coda message each |

Δ (`delta`) is the configured bound on message delay.

## 2. Parameters and thresholds

| Name | Value | Code |
|---|---|---|
| Δ | `CodaConfig::delta`, set by the caller; the node's default is 150 ms, marked "todo" there | `coda.rs:42`, `monad-mcp-node/src/config.rs:276` |
| Timer of the dummy view | 2Δ | `DUMMY_TIMEOUT`, `coda.rs:33` |
| Timer of a numbered view | 5Δ | `VIEW_TIMEOUT`, `coda.rs:34`. The node's configuration reads it too |
| The same while the leader is silent | 2Δ | `SILENT_LEADER_TIMEOUT`, `coda.rs:35` |
| Future views kept per sender | 2 | `lowest_kept`, `coda.rs:339` |
| CANDIDATE and SAFE values per sender and view | 4 and 4 (`Exact`); n and 2n (`InRange`) | `rule.rs:103`, `rule.rs:133` |

**Thresholds** count stake, not validators. T is the total stake of the table.

- A set of validators is **strong** if its stake > floor(2T/3) (`is_strong`, `quorum.rs:47`).
- A set is **weak** if its stake > floor(T/3) (`is_weak`, `quorum.rs:52`).

Both comparisons are strict, so exactly one third is not weak and exactly two thirds is not strong. With four validators of stake 1, weak means two of them and strong means three. With T = 10, weak means at least 4 and strong at least 7. Every strong set is also weak. Tests: `thresholds_count_stake_not_heads`, `thresholds_of_equal_stakes_are_2f_plus_1_and_f_plus_1` (`quorum.rs`), `stake_counts_and_not_heads`.

**Leader.** The leader of view v ≥ 1 is the validator with index (v − 1) mod n in the table. Stake plays no part. View 0 has no leader (`CodaConfig::leader`, `coda.rs:47`).

## 3. Messages

Every message is a step, a view and a value (`CodaMessage`, `message.rs:47`).

| Step | Tag | Sent by | Meaning of `view` | Statement |
|---|---|---|---|---|
| PROPOSAL | 1 | The leader of the view | The view it is for | The value the leader entered the view with |
| VOTE-1 | 2 | Every validator | The view it is for | In view 0 the own input; later a proposed value, or the entry value |
| VOTE-2 | 3 | Every validator | The view it is for | VOTE-1 of the view gives this value strong support |
| CANDIDATE | 4 | Every validator | The **next** view, v + 1 | VOTE-1 of view v lets this value go on to view v + 1 |
| SAFE | 5 | Every validator | The view it prepares | This value may be used in this view |

The **source view** of a message is the view it is stored and discarded with. For CANDIDATE that is `view − 1`, and for every other step it is `view` (`source_view`, `message.rs:56`).

**Recipients.** Every message goes to all validators of the table. The network removes the sender from the recipients and hands it a copy, which the callers ignore.

**Signatures.** No Coda message is signed (`signature_valid`, `wire: message.rs:147`). The sender identity comes from the transport.

**Encoding.** RLP, where lists have an exact length and trailing bytes are rejected (`message.rs:138-205`, `wire: message.rs:208-332`).

- Coda message: `[tag, view, value]`; an unknown tag is rejected.
- Value of `Exact`: a list of zero or one entry. EMPTY is `c0`. `Excluded` is the empty string inside the list, `c1 80`. A proposal id is a 32-byte string inside the list.
- Value of `InRange`: the timestamp as one integer, nanoseconds in a `u128`.
- Slot message: `[4, slot, [[lane, message], ...]]`. Lane is one integer below 5; a larger one makes the whole wire message undecodable. Cadence sets no limit on the length of the list.
- Window message: `[5, first slot of the window, [1, message]]`. The halting message of the window is `[5, slot, [2, deadline]]`.

**Repetition.** Coda sends each message once. The caller attaches a repeat rule, and the network repeats the message (`monad-pq-net/src/repeater.rs`).

- A slot message repeats until this validator halts the slot, or until a cap above the slot (`SlotStage::Halted`, `broadcast`, `chorus.rs:542`).
- A window message repeats until the cap is above the last slot of the next window (`SlotStage::CapAgreed`, `drain_agreements`, `conductor.rs:485`). The halt of the window agreement does not end it.
- Leaving a view or deciding withdraws nothing: messages of old views keep repeating. The halt of the slot ends the repeats of all its Coda messages.
- By default the first repeat comes 2Δ after the send. Each later gap is twice the one before, up to 8Δ, plus an offset of at most an eighth of the gap. Nothing sets a gap back (`RepeaterConfig::new`, `repeater.rs:45`; `due`, `repeater.rs:67`).
- A wire message above 512 KiB never leaves the validator: the transport drops it, and the network does not repeat it (`fits`, `monad-pq-net/src/wire.rs:87`; `deliver`, `network.rs:81`). Cadence does not split the message that bundles the lanes of a slot. Test: `the_longest_message_crosses_and_a_longer_one_is_dropped_at_the_sender` (`monad-pq-net/src/transport/tests.rs`).

## 4. State

**Volatile**, lost in a crash (`Coda`, `coda.rs:107`; `ViewState`, `coda.rs:65`). For the current view and each stored higher view:

- the set of senders with a message in it;
- the first PROPOSAL of its leader;
- the first VOTE-1 and the first VOTE-2 of each sender;
- the values each sender named in CANDIDATE and in SAFE, up to the limits of section 2.

Besides these there is a queue of messages that are counted but whose rules have not run yet, and the output queue.

**Persisted**: the record (`CodaPersist`, `message.rs:73`).

| Field | Content |
|---|---|
| `started` | The input was given |
| `view` | The current view |
| `timer_start` | When the timer of the current view began; none in view 0 before the input |
| `expired` | The timer of the current view has fired |
| `entry_value` | The value whose strong SAFE led into the current view; none in view 0 |
| `sent` | The own messages of the current view and of the kept future views, in sending order |
| `counted` | The first VOTE-1 of the other validators in the current view, as of the last own VOTE-2 or CANDIDATE |
| `decided` | The decision |

**Bounds.** A sender occupies at most the current view and two future ones, so an instance stores at most 1 + 2n views. `counted` has at most n − 1 entries. `sent` covers at most three source views. Nothing in the code caps the number of own SAFE and CANDIDATE values in `sent`; tests assert n and 2n for a window (`check_votes`, `monad-pq-cadence/src/conductor/long_runs.rs`).

## 5. Rules

"Send" always means CODA-6. "Now" is the time the caller passed in.

### 5.1 Creation, input and sending

- **CODA-1, creation.** When an instance is created without a record, then it is in view 0 with an empty record, no timer and no output, and it counts and answers messages at once, before it has an input. `new`, `coda.rs:121`. Test: `a_node_takes_part_before_its_start`.
- **CODA-2, input in view 0.** When the input is given, none was given before and the current view is 0, then set `started`, start the timer at now, and send VOTE-1 for the input in view 0. It is sent even if this validator already sent VOTE-2 or CANDIDATE there. `start`, `coda.rs:159`. Test: `the_input_is_voted_for_once`.
- **CODA-3, late input.** When the input is given and the current view is above 0, then only set `started`. There is no vote, and the timer does not change. `start`, `coda.rs:164`. Test: `a_start_after_the_dummy_view_sends_nothing`.
- **CODA-4, second input.** When an input was given before, also before a restart, then ignore the new one, whatever its value. `start`, `coda.rs:160`. Test: `the_input_is_voted_for_once`.
- **CODA-5, record first.** When a call changes the record, then `PersistChanged` is queued once in that call, before every new message and decision of the call. `change`, `coda.rs:299`. Tests: every test through `Probe::call`.
- **CODA-6, sending.** When a rule sends a message, then the message is added to `sent`, queued as `Broadcast`, and counted as this validator's own message at once. `send`, `coda.rs:396`. Test: `matching_second_votes_decide_once`.
- **CODA-7, no second copy.** When the same step, view and value are already in `sent`, then nothing is sent. `send`, `coda.rs:399`. Test: `a_first_vote_that_is_not_followed_counts_for_both`.
- **CODA-8, no message in a skipped view.** When the source view of a message is skipped (CODA-17), then nothing is sent. `send`, `coda.rs:398`. Test: `a_view_below_both_own_future_views_is_skipped_for_good`.
- **CODA-9, votes behind a statement.** When a VOTE-2 or CANDIDATE is about to be sent, then `counted` is first replaced by all VOTE-1 of other validators counted in the current view, whatever value they name. `record_first_votes`, `coda.rs:414`. Test: `a_vote_behind_a_candidate_survives_a_restart`.

### 5.2 Receiving

The checks run in the order of the rules CODA-10 to CODA-14. The first that applies drops the message.

- **CODA-10, own message.** When the sender is this validator, then drop the message: it was counted when it was sent. `handle_message`, `coda.rs:180`. Test: `own_messages_are_not_counted_twice`.
- **CODA-11, malformed.** When one of these holds, then drop the message without storing anything. `is_well_formed`, `coda.rs:327`. Tests: `malformed_messages_of_the_dummy_view_are_ignored`, `only_the_leader_proposes_and_only_once`.
  - It is a PROPOSAL, CANDIDATE or SAFE with view 0.
  - It is a VOTE-1 for EMPTY in view 0 (`Exact` only). VOTE-2 for EMPTY in view 0 is well formed, and so is EMPTY everywhere above view 0.
  - It is a PROPOSAL from a validator that does not lead its view.
- **CODA-12, old view.** When the source view is below the current view, then drop the message. An old view therefore never decides. A CANDIDATE for the current view has an old source view and is dropped too. `handle_message`, `coda.rs:185`. Test: `an_entry_discards_every_lower_view`.
- **CODA-13, skipped view.** When the source view is skipped (CODA-17), then drop the message, whoever sent it. `handle_message`, `coda.rs:185`. Test: `a_view_below_both_own_future_views_is_skipped_for_good`.
- **CODA-14, low future view.** When the source view is above the current view, and the sender already has messages in two or more future views that are all higher, then drop the message. `is_discarded`, `coda.rs:348`. Test: `the_two_highest_future_views_of_a_sender_are_kept`.
- **CODA-15, store.** Otherwise the message is stored under its source view, and the rules run. Messages of the current view and of higher views are stored alike; the distance does not matter. `store`, `coda.rs:354`.
- **CODA-16, eviction of a sender.** When another validator then has messages in more than two future views, then all its messages in the lower ones are removed, and future views without any sender are dropped. The current view is never touched. The removal also forgets that the sender spoke there. If the validator later enters such a view, CODA-14 no longer applies to it, and the sender starts afresh under CODA-18 to CODA-20: it may send another PROPOSAL, VOTE-1 or VOTE-2, and its value limits count from zero. This fresh start is shown by argument and a review probe; no test in the repository covers it for a whole instance, only for the two vote pools. `store`, `coda.rs:368`; `ViewState::remove`, `coda.rs:95`. Tests: `an_eviction_takes_every_message_of_the_sender`, `a_sender_that_names_ever_higher_views_takes_no_more_memory`; in `quorum.rs`: `a_removed_voter_may_vote_again`, `removal_from_a_multi_pool_takes_every_value_and_leaves_no_bucket`.
- **CODA-17, skipped views.** When this validator itself has sent messages in two or more future views, then every view between the current view and the lower of its two highest is **skipped**. Those views are removed with the messages of all validators, the own messages of them leave `sent`, and none of them is entered later. `store`, `coda.rs:363`. Tests: `a_new_future_view_discards_the_lowest_own_one_and_its_vote`, `a_view_below_both_own_future_views_is_skipped_for_good`.
- **CODA-18, PROPOSAL.** When a view has no PROPOSAL yet, then the first one of its leader counts. A later one is ignored, also if the first gets no vote, unless the first was evicted (CODA-16). `ViewState::add`, `coda.rs:83`. Test: `only_the_leader_proposes_and_only_once`.
- **CODA-19, votes.** When a sender has no VOTE-1 in the view, then its first one counts, and every later one is ignored, whatever its value, unless the first was evicted from a future view (CODA-16). The same holds separately for VOTE-2. A vote counted in the current view is never evicted. `VotePool::add`, `quorum.rs:118`. Test: `the_first_message_of_a_sender_wins`.
- **CODA-20, CANDIDATE and SAFE.** When a sender names a value it did not name before in this step and source view, and it is below the limit of section 2, then the value counts for that sender. Repeats and values past the limit are ignored. An eviction resets the count (CODA-16). The limit also applies to the counting of own messages, which would still be sent; section 7 says why a correct validator does not reach it. `MultiPool::add`, `quorum.rs:177`. Tests: `a_sender_names_at_most_four_values_of_exact`, `a_sender_names_at_most_n_and_2n_values_of_a_range`.

### 5.3 The steps of a view

- **CODA-21, relay SAFE.** When SAFE for (view, value) has weak support, in the current view or any stored higher one, then send SAFE for the same view and value. It waits for no timer. `relay_safe`, `coda.rs:550`. Test: `the_relay_does_not_wait_and_reaches_any_view`.
- **CODA-22, vote for a proposal.** When a stored view (current or higher) has a PROPOSAL, SAFE for the proposed value in that view has weak support, and this validator has sent no VOTE-1 in that view, then send VOTE-1 for the proposed value. The PROPOSAL and the SAFE may come in either order, and the view need not be entered. `vote_for_proposal`, `coda.rs:479`. Tests: `a_proposal_and_its_safe_messages_come_in_any_order`, `a_proposal_without_safe_messages_gets_no_vote`.
- **CODA-23, enter a view.** When SAFE for one value has strong support in a view above the current one, then enter that view. `enter`, `coda.rs:454`. Tests: `a_view_takes_2f_plus_1_matching_safe`, `an_entry_discards_every_lower_view`. To enter means:
  - set `view`, set `entry_value` to that value, start the timer at now, and clear `expired` and `counted`;
  - remove all state of lower views, and all own messages with a lower source view from `sent`.
- **CODA-24, jump.** When the entered view is more than one above the current one, then the views between are passed over. A validator never returns to a lower view. `enter`, `coda.rs:459`. Test: `a_node_skips_to_the_newest_view_and_never_goes_back`.
- **CODA-25, propose.** When this validator leads the view it enters, then send PROPOSAL for the entry value. This is the only place a PROPOSAL is sent. `enter`, `coda.rs:471`. Test: `the_leader_proposes_and_votes_at_the_entry`.
- **CODA-26, waiting votes.** When a view is entered, then apply CODA-27, CODA-28 and CODA-31 to the votes that were stored for it. `enter`, `coda.rs:474`. Tests: `the_votes_of_a_future_view_wait_for_its_entry`, `an_entry_decides_on_the_second_votes_that_wait`.
- **CODA-27, VOTE-2.** When the VOTE-1 of the current view give a value strong support (CODA-29, CODA-30), and this validator has sent no VOTE-2 in the view, then send VOTE-2 for that value. The own VOTE-1 may name another value, or be missing. No timer matters. `use_first_votes`, `coda.rs:509`. Test: `a_first_vote_that_is_not_followed_counts_for_both`.
- **CODA-28, CANDIDATE.** When the VOTE-1 of the current view v make a value a candidate (CODA-29, CODA-30), then send CANDIDATE for view v + 1 and that value. Several values may qualify, at once or as votes arrive, and each is sent once. No timer matters. `use_first_votes`, `coda.rs:519`. Tests: `different_inputs_support_empty`, `the_range_rule_suggests_the_middle`.
- **CODA-29, support under `Exact`.** The support of a value other than EMPTY is the set of validators whose VOTE-1 names it. The support of EMPTY is every VOTE-1 voter outside the largest group, where a group is the voters for one value other than EMPTY and the largest is the one with the most stake. Votes for EMPTY therefore always count for EMPTY. Strong support permits VOTE-2, weak support permits CANDIDATE. `exact_support`, `rule.rs:78`; `outside_largest_group`, `rule.rs:65`. Tests in `rule.rs`: `empty_has_the_votes_outside_the_largest_group`, `exact_support_at_the_thresholds`, `exact_support_weighs_stake`.
- **CODA-30, support under `InRange`.** VOTE-2 needs a strong set of VOTE-1 for exactly one value. A value is a candidate if some VOTE-1 names it, the voters at or below it are weak support, and the voters at or above it are weak support. `InRange`, `rule.rs:120`. Tests in `rule.rs`: `a_range_candidate_has_f_plus_1_votes_on_both_sides`, `range_candidates_weigh_stake`.
- **CODA-31, decide.** When the VOTE-2 of the current view for one value are a strong set, and nothing is decided yet, then record the decision and output `Decide`. VOTE-2 of different views do not add up. A later strong set changes nothing. `decide`, `coda.rs:527`. Tests: `matching_second_votes_decide_once`, `second_votes_of_different_views_do_not_add_up`.
- **CODA-32, expiry.** When the caller reports a due timer (CODA-37), then set `expired`. If this validator has sent no VOTE-1 in the view and has an entry value, it sends VOTE-1 for the entry value. This cannot happen in view 0, which has no entry value. Then CODA-33 is applied to every CANDIDATE value. `expire`, `coda.rs:493`. Tests: `one_first_vote_per_view`, `the_silence_of_the_leader_lets_safe_out_early`.
- **CODA-33, SAFE for the next view.** When the timer of the current view v has expired and the CANDIDATE for (v + 1, value) are a strong set, then send SAFE for view v + 1 and that value. The two conditions may come true in either order, and several values may qualify. `send_safe`, `coda.rs:539`. Test: `safe_takes_the_expiry_and_2f_plus_1_candidates_in_either_order`.
- **CODA-34, after the decision.** When the instance has decided, then all rules go on unchanged: it votes, enters views and keeps its timer. Coda has no halting rule; the caller stops it (CODA-57, CODA-62). Test: `matching_second_votes_decide_once`.
- **CODA-35, last view.** When the current view is the largest `u64`, then no CANDIDATE and no SAFE for a next view is sent. The view can still vote and decide. `use_first_votes`, `coda.rs:519`; `send_safe`, `coda.rs:543`. Test: `the_last_view_overflows_nothing`.

### 5.4 Timers

- **CODA-36, length.** While the timer runs, its due time is `timer_start` plus the length below, and it is computed again on each question. `next_due`, `coda.rs:194`. Tests: `only_a_safe_of_the_leader_breaks_its_silence`, `the_timer_runs_on_after_the_first_vote`, `a_safe_of_the_leader_for_another_view_is_silence`.
  - View 0: 2Δ, only once the input was given.
  - Numbered view, this validator has sent no VOTE-1 in it, and no SAFE of the leader for this view is counted: 2Δ. No other message of the leader counts here, not even its PROPOSAL.
  - Numbered view otherwise: 5Δ.
- **CODA-37, firing.** When the caller calls `handle_due` and the due time is at or before now, then the timer expires (CODA-32). Receiving a message never fires it, even past the due time. One call fires at most one timer. `handle_due`, `coda.rs:209`.
- **CODA-38, the exact instant.** When messages and the due time fall on the same instant, then the order of the calls decides. A SAFE of the leader handled first at entry + 2Δ still moves the due time to entry + 5Δ. A caller that handles the timer first loses that. Tests: `messages_of_the_instant_of_the_timer_go_first`, `only_a_safe_of_the_leader_breaks_its_silence`. The order in the node is not specified by the code (section 9, F-instant-order).
- **CODA-39, after the expiry.** When the timer has expired, then the view has no timer any more. The validator stays in the view until CODA-23 takes it higher. `next_due`, `coda.rs:196`. Test: `the_timer_runs_on_after_the_first_vote`.
- **CODA-40, overflow.** When the due time is not representable, then there is no timer. `next_due`, `coda.rs:206`.

### 5.5 Restart

- **CODA-41, rebuild.** When an instance is rebuilt from a record, then it takes over the whole record, counts the recorded votes of others as VOTE-1 of the current view, and counts its own recorded messages. A recorded vote of an index outside the table is skipped. `recover`, `coda.rs:126`. Tests: `a_recorded_vote_counts_though_its_sender_is_silent`, `a_recorded_vote_of_an_unknown_validator_is_ignored`.
- **CODA-42, replay.** When it is rebuilt, then it outputs `Broadcast` for every message in `sent`, in order, and then `Decide` if it had decided. `recover`, `coda.rs:135`. Test: `a_restart_repeats_no_statement`.
- **CODA-43, rules after the replay.** After the replay the rules run once over what was restored. Anything new is queued after the replay, preceded by `PersistChanged`. A record that a handler wrote gives nothing new here. Each call applies its rules to the end, the restored state has all own messages of the kept views but fewer messages of others than before the crash, and fewer messages never enable a new rule. The test builds its record by hand. `recover`, `coda.rs:140`. Test: `what_the_fallback_sends_while_it_recovers_is_stored_first` (`chorus/tests.rs`).
- **CODA-44, fixed votes.** When a sender whose vote is in `counted` says something else after the restart, then the recorded vote stands. Everything else that was received is lost and may arrive changed: every VOTE-1 that is not in `counted`, and every PROPOSAL, VOTE-2, CANDIDATE and SAFE of others. Tests: `votes_that_change_over_a_restart_contradict_no_second_vote`, `votes_that_change_over_a_restart_contradict_no_candidate`.
- **CODA-45, timer after a restart.** The timer keeps its original start and its expiry. If it ran out while the validator was down, it fires at the next `handle_due`. `recover` itself fires nothing. Tests: `a_restart_keeps_the_view_and_the_start_of_the_timer`, `a_restart_keeps_the_expiry`.
- **CODA-46, forgotten leader.** When the validator restarts in a numbered view before its own VOTE-1, then the leader's SAFE and PROPOSAL are forgotten, and the length falls from 5Δ to 2Δ, counted from the original start, until a repeat of the SAFE arrives. If the restart comes at entry + 2Δ or later, the timer is due at the first `handle_due`. A validator that leads the view is not affected, because its own SAFE and VOTE-1 are in its record. Section 9 has the consequence. `next_due`, `coda.rs:194`. Test: `a_restart_keeps_the_view_and_the_start_of_the_timer`.

### 5.6 Order and ties

**Within one call**, newly counted messages are handled first in, first out (`apply_rules`, `coda.rs:433`). Own messages sent by a rule join the end of that queue. A message that was not counted triggers nothing. The loop ends when the queue is empty.

| Message taken from the queue | Rules, in order | In which views |
|---|---|---|
| PROPOSAL | CODA-22 | Current and higher |
| SAFE | CODA-21, CODA-22, CODA-23 (with CODA-25, CODA-27, CODA-28, CODA-31) | Current and higher |
| VOTE-1 | CODA-27, then CODA-28 | Current only |
| VOTE-2 | CODA-31 | Current only |
| CANDIDATE | CODA-33 | Current only (by source view) |

The view is compared when the message is taken from the queue. If an earlier message in the queue led to a higher view, a later one of a lower view has no effect. The same holds if an own message sent meanwhile made its view a skipped one (CODA-17), because the state of that view is gone.

At an expiry the order is: VOTE-1, then SAFE for each qualifying CANDIDATE value, then the queue. Test for completeness: `a_call_leaves_no_rule_to_apply`.

**Ties.**

- Two values with strong SAFE for the same view: the one whose message is handled first is the entry value. The other is not proposed and not used at the expiry. Test: `the_leader_proposes_and_votes_at_the_entry`.
- Two largest groups of equal stake under `Exact`: the code takes the one whose first vote came last. This changes nothing, because only the stake outside the group is compared.
- Several CANDIDATE values at once: values in the order in which their first vote arrived, EMPTY last.
- Several SAFE values at an expiry: in the order in which the value was first named in a CANDIDATE.
- Two values cannot both have strong VOTE-1 or VOTE-2 support in one view, since each voter counts once.

### 5.7 Use in a slot

- **CODA-47, creation.** When a slot opens, then Quantum Chorus creates one instance for each lane, also for a lane without a proposer. Coda messages for a slot that is not open are dropped. `Fallback::new`, `fallback.rs:41`; `receive`, `runtime.rs:112`.
- **CODA-48, input.** When Quantum Chorus adopts a metablock, at the slot deadline + 2Δ or later and at most once for each slot, then every lane gets its entry as input in the same call. This also happens after the slot is finalized, but not after it halted. `adopt`, `chorus.rs:376`; `Fallback::start`, `fallback.rs:57`. Test: `the_adopted_entries_start_every_lane_in_the_same_message` (`chorus/tests.rs`).
- **CODA-49, sending.** When a call of the slot made lanes send, then their messages go out as one `Coda` message, ordered by lane and then by sending order. `collect_fallback`, `chorus.rs:387`; `drain`, `fallback.rs:87`.
- **CODA-50, receiving.** When a `Coda` message arrives, then its lane messages are handled in list order. A lane message is dropped if the lane is outside the slot, or if it names a proposal id on a lane without a proposer; the rest of the wire message still counts. Messages from nodes outside the validator table are dropped. `record_message`, `chorus.rs:204`; `may_name`, `context.rs:98`.
- **CODA-51, decision.** When every lane has decided, then the slot is finalized with these entries on the path `Coda`, unless it is finalized already. EMPTY and `Excluded` both exclude the lane. One undecided lane holds back all. The slot reads `decided()` and ignores the `Decide` output. `decision`, `fallback.rs:107`; `apply_rules`, `chorus.rs:300`. Test: `the_fallback_finalizes_once_every_lane_decided_and_empty_excludes` (`chorus/tests.rs`).
- **CODA-52, timer.** After each call the slot schedules a wake for the earliest due time over its lanes, if that time changed and there is one. An earlier wake is not cancelled. A Coda wake fires every lane that is due and then runs the rules of the slot, so an outdated wake fires no lane but still runs those rules. No other call of the slot fires a lane. After the halt a wake does nothing. `schedule_coda`, `chorus.rs:580`; `handle_timer`, `chorus.rs:148`; `handle_due`, `fallback.rs:79`.
- **CODA-53, without Coda.** The slot can also finalize on its fast path, or on a weak set of matching `Finalized` messages, without any decision of Coda. The instances then go on until the halt. `apply_rules`, `chorus.rs:291`.
- **CODA-54, restart.** When a slot that had not halted is resumed with a Coda record, then all lanes are rebuilt and their messages are sent again. A halted slot rebuilds no lane and sends no Coda message: it sends only its `Finalized` again. A record is resumed only when the Conductor has opened the window of its slot; until then it waits, sends nothing, and messages for the slot are dropped. Records below the recovered cap are dropped at the start, and a later chain certificate drops the waiting ones below it. `resume`, `chorus.rs:115`; `resume_open`, `chorus.rs:460`; `Fallback::recover`, `fallback.rs:48`; `open_slots`, `runtime.rs:207`; `start`, `cadence.rs:103`.
- **CODA-55, table.** An instance keeps the validator table of the time it was created. `coda_config`, `context.rs:113`.
- **CODA-56, late entry.** When other validators bring a lane above view 0 before this one adopts, then CODA-3 applies: no VOTE-1 in view 0. Test: `an_adoption_after_the_dummy_view_gives_no_vote_there` (`chorus/tests.rs`).
- **CODA-57, stop.** When a strong set sent `Finalized` for the metablock this validator finalized, then the slot halts: its instances handle nothing more and are dropped. Their messages stop repeating at the halt, because they repeat until `Halted` of the slot. A chain certificate above the slot drops them too. `halt`, `chorus.rs:423`; `drop_closed` and `advance_cap`, `slot_manager.rs:87-109`.

### 5.8 Use for the first deadline of a window

- **CODA-58, creation and reach.** When a message for a window arrives, then it is accepted only for windows from max(w(agreed cap) − 1, 1) to w(completed cap) + 2, where w(slot) is the window of a slot. The agreed cap comes from the latest chain certificate, and the completed cap is the lowest slot this validator has not completed. A chain certificate with a higher cap moves the completed cap up to it, past slots that were not completed here (`conductor.rs:312`). A message is also dropped if its slot field is not the first slot of a window, or if the sender is not in the validator table of that slot. The first accepted message creates the instance. `handle_message`, `conductor.rs:324`; `window_from`, `conductor.rs:98`; `accepts`, `conductor.rs:393`; `agreement`, `conductor.rs:436`. Test: `hostile_messages_leave_no_trace` (`conductor.rs`).
- **CODA-59, input.** When this validator knows the first deadline of window v − 1 and its completed cap is past the sync boundary slot of window v − 1, then it gives window v the input max(now + Δ, first deadline of v − 1 + slots per window × slot interval). Both terms are clamped to the largest timestamp. Only windows from max(w(agreed cap), 1) to w(completed cap) + 1 get an input, in ascending order, and this is tried after each event of the Conductor. The input is given once, also across restarts. `input_for`, `conductor.rs:472`; `advance`, `conductor.rs:452`; `start`, `window.rs:126`. Tests: `the_input_is_given_once_across_a_restart` (`window.rs`), `an_input_waits_for_the_deadline_before_it` (`conductor.rs`).
- **CODA-60, values.** Every timestamp is a well-formed vote, also 0 and the largest one. Only the range rule keeps them out of the decision. `is_input`, `rule.rs:128`.
- **CODA-61, finalize.** When the instance decides, or a weak set of validators sent `Finalized` with the same deadline, then that deadline is final for this validator, and it broadcasts `Finalized(deadline)`. Only the first `Finalized` of each validator counts, the own one included. The first final value stays. If both are possible in one call, the decision goes first. `collect` and `finalize`, `window.rs:200-225`. Test: `f_plus_one_finalize_and_a_quorum_halts` (`window.rs`).
- **CODA-62, stop.** When a strong set sent `Finalized` with one deadline and this validator has finalized, then the agreement halts: the instance and its timer are dropped, only its record stays, and messages and inputs are ignored. The code does not check that the deadline of the strong set is the own final one; the slot does make that check (CODA-57). `advance`, `window.rs:177`; `may_halt`, `halting.rs`. Test: `a_halted_instance_has_no_timer_and_repeats_its_messages_after_a_restart` (`window.rs`).
- **CODA-63, removal.** When a chain certificate moves the lowest window of CODA-58 above this window, then the agreement and its record are removed. `handle_chain_cert`, `conductor.rs:306`. Test: `a_window_is_kept_until_the_cap_passes_the_next_one` (`conductor.rs`).
- **CODA-64, restart.** When a halted agreement is recovered, then every message of its Coda record is broadcast again and `Finalized` after them, without rebuilding the instance. One that has not halted rebuilds the instance; if it had finalized, it broadcasts `Finalized` first and the Coda messages after it. `recover`, `window.rs:66`.
- **CODA-65, timer.** The Conductor's due time is the earliest over its windows. When the runtime handles a due time, windows go before slots. `next_due` and `handle_due`, `conductor.rs:353-367`; `handle_due`, `runtime.rs:152`.
- **CODA-66, not in the table.** When an instance is to be created, for a window or for a slot, and this validator is not in the validator table of that slot, then the process panics. For a window, one accepted message is enough to get there. Today's node cannot get there: it refuses to start if it is not in the table of slot 0, an epoch handle has one table for all its slots, and the epoch component only passes on that first handle (`monad-mcp-epoch/src/handle.rs:50`, `monad-pq-epoch/src/lib.rs:53`). `agreement_at`, `conductor.rs:131`; `ChorusContext::at`, `context.rs:50`; `monad-pq-node/src/node.rs:192`. No test.
- **CODA-67, outside the epoch.** When the epoch has no validator table for the first slot of a window, then messages and the input for that window are dropped if no agreement for it exists yet. An agreement that exists keeps its table and goes on. A persisted agreement of such a window is skipped at recovery with a warning, and the next write of the windows record deletes it. Today's node does not get there in practice, because its one epoch handle covers every slot below the largest cap (`EpochHandle::new`, `monad-mcp-epoch/src/handle.rs:38`). `handle_message`, `conductor.rs:336`; `agreement`, `conductor.rs:436`; `recover`, `conductor.rs:252`; `record`, `conductor.rs:377`. No test.

### 5.9 Pseudocode

`strong(S)` and `weak(S)` are the thresholds of section 2. `X[v][x]` is the set of senders counted for step X, source view v and value x.

```text
create:            view = 0; started = expired = false; timer_start = entry = decided = none
                   sent = counted = []

recover(record, now):
  take over all fields of the record; all other state is empty
  for (from, x) in record.counted: if from is in the table: store(from, (VOTE1, view, x))
  for m in record.sent: store(me, m); output Broadcast(m)
  if decided is not none: output Decide(decided)
  run(now)

start(now, input):
  if started: return
  started = true
  if view == 0: timer_start = now; send(VOTE1, 0, input)
  run(now)

receive(now, from, m):                       # from is authenticated
  s = source_view(m)
  if from == me or malformed(from, m): return
  if s < view or skipped(me, s) or skipped(from, s): return
  store(from, m); run(now)

due():                                       # none if a sum below is not representable
  if timer_start is none or expired: return none
  if view == 0:                                            return timer_start + 2Δ
  if no own VOTE1 in view and SAFE[view] has none of leader(view): return timer_start + 2Δ
  return timer_start + 5Δ

tick(now):
  if due() is none or due() > now: return
  expired = true
  if no own VOTE1 in view and entry is not none: send(VOTE1, view, entry)
  for x with strong(CANDIDATE[view][x]): send(SAFE, view + 1, x)
  run(now)

run(now):
  while queue is not empty:
    m = queue.pop_front(); s = source_view(m); x = m.value
    PROPOSAL:                 vote(s)
    SAFE:                     if weak(SAFE[s][x]): send(SAFE, s, x)
                              vote(s)
                              if s > view and strong(SAFE[s][x]): enter(s, x, now)
    VOTE1     if s == view:   use_votes()
    VOTE2     if s == view:   decide()
    CANDIDATE if s == view:   if expired and strong(CANDIDATE[view][x]): send(SAFE, view + 1, x)

vote(s):                                     # s is a stored view, current or higher
  p = proposal[s]
  if p exists and weak(SAFE[s][p]) and no own VOTE1 in s: send(VOTE1, s, p)

enter(s, x, now):
  view = s; entry = x; timer_start = now; expired = false; counted = []
  drop stored views below s, and own messages with source view below s from sent
  if leader(s) == me: send(PROPOSAL, s, x)
  use_votes(); decide()

use_votes():
  (support, candidates) = Rule(VOTE1[view])  # both are computed before anything is sent
  for x in support: if no own VOTE2 in view: send(VOTE2, view, x)
  for x in candidates: send(CANDIDATE, view + 1, x)

decide():
  if decided is none and strong(VOTE2[view][x]) for some x: decided = x; output Decide(x)

send(step, v, x):
  m = (step, v, x)
  if skipped(me, source_view(m)) or m in sent: return
  if step is VOTE2 or CANDIDATE: counted = all VOTE1 of others in view
  sent.append(m); output Broadcast(m); store(me, m)

store(from, m):
  if m is new for its sender and within the limits: count it; queue.push_back(m)
  if from has messages in at least two future views:
    low = the second highest of them
    if from == me: drop every view above view and below low, for all senders and in sent
    else:          drop the messages of from in views above view and below low,
                   then every view other than the current one that has no sender left

skipped(p, s):     s > view, and p has messages in at least two future views,
                   and s is below the second highest of them
```

When `view` is the largest `u64`, the lines that name `view + 1` do nothing. A record change outputs `PersistChanged` once per call, before the first new message.

## 6. Timers

An instance has one timer, and it belongs to the current view.

| Event | Effect |
|---|---|
| Input given in view 0 | Starts at now, length 2Δ |
| Input given in a later view | None |
| A view is entered | The old timer ends; the new one starts at now, length 2Δ or 5Δ by CODA-36 |
| First SAFE of the leader for the current view, whatever value it names | The length becomes 5Δ, counted from the same start |
| Own VOTE-1 in the current numbered view | The length becomes 5Δ, counted from the same start |
| SAFE of the leader, or own VOTE-1, before the entry | The view starts with 5Δ, if that message is still stored at the entry |
| Expiry | Ends the timer for this view |
| Decision, VOTE-2, CANDIDATE | None: the timer runs on |
| Restart | Same start and same expiry; the length may fall back to 2Δ (CODA-46) |
| Halt of the slot or of the window agreement | Ends it with the instance |

The clock is the local one. Coda compares no times of different validators.

## 7. Guarantees and bounds

These come from tests, which are random or enumerated runs. The code contains no proof. Common assumptions, unless noted: the faulty validators hold less than one third of the stake, senders are authenticated, messages are repeated until they arrive, and the store survives a crash.

| Guarantee | Further assumption | Test |
|---|---|---|
| No two correct validators decide different values, and no view could still complete another value | None | `exact_agrees_terminates_and_is_valid`, `in_range_agrees_terminates_and_stays_in_the_range` |
| `Exact`: the decision is the input of a correct validator, or EMPTY; it is not EMPTY if all correct inputs are equal | None | The first of these |
| `InRange`: the decision lies between the smallest and the largest input of the correct validators | None | The second of these; `byzantine_validators_do_not_move_the_deadline_out_of_the_range` (`conductor.rs`) |
| Every correct validator decides, within 100Δ after the network becomes stable | Afterwards messages take at most Δ; repeats every 3Δ in these tests; 4 to 13 validators | The same two; `validators_left_behind_catch_up`, `restarts_under_changing_votes_do_not_stall` |
| The same within 10Δ, under one attack only: the faulty validators send CANDIDATE, SAFE and, as leader, PROPOSAL to a near group, always with the value of a correct one, and never vote. Under random attacks only 100Δ is tested. | 3f + 1 validators of equal stake with f from 1 to 4; all inputs given at time 0; the same messages go to every validator of the near group, though a faulty leader sends a PROPOSAL for each CANDIDATE value it hears; no crash; the network is unstable for at most 2Δ; delays up to Δ | `votes_from_afar_decide`, `votes_from_afar_decide_with_changing_groups` |
| With equal correct inputs and a common start, the decision comes in view 0 after two message delays | The network is stable from the start | `equal_inputs_decide_after_two_message_delays` |
| An offline leader ends the wait for a proposal 2Δ after the entry | As above | `an_offline_leader_costs_two_delta` |
| A correct validator sends at most one PROPOSAL, VOTE-1 and VOTE-2 per view, and never VOTE-2 and CANDIDATE for different values from the same source view, also across restarts | The store survives | `check_sending_rules` in every network run; `a_crash_anywhere_inside_coda_sends_no_conflicting_message` (`monad-pq-cadence/src/tests.rs`) |
| A correct validator names no view more than one above the highest view a correct validator entered | None | Assertion in `Network::release` |
| Memory does not grow with the views a faulty sender names | None | `a_sender_that_names_ever_higher_views_takes_no_more_memory` |
| After each call no rule is left that could still act | None | `a_call_leaves_no_rule_to_apply` |

The following properties come from the rules by argument, not from a check in the code. T is the total stake and F the faulty stake.

- **If a validator sends both VOTE-2 and CANDIDATE from one view, they name the same value.** The votes behind each statement are recorded and stay fixed over a restart (CODA-9, CODA-44). The two may be sent at different times, but support only grows as votes are added, so both have their support in the last set of first votes. There, strong support for one value excludes weak support for another:
  - `Exact`, VOTE-2 for an ordinary value: less than T/3 is left outside its group, for other values and for EMPTY.
  - `Exact`, VOTE-2 for EMPTY: more than 2T/3 is outside the largest group. The largest group is then below T/3, and so is every other one.
  - `InRange`: CANDIDATE needs weak support on both sides of its value. For any value other than the strong one, one of the two sides excludes all voters of the strong value, so less than T/3 is left there.

  `send` has only a `debug_assert` for this (`coda.rs:402`), which release builds leave out.
- **A correct validator stays within the 4 values of `Exact`** while F < T/3. In CANDIDATE it names at most two values and EMPTY, since each value needs VOTE-1 of more than T/3. For SAFE, a relayed value goes back to a correct validator that had a strong set of CANDIDATE for it, because weak support contains a correct validator. Each such value therefore has CANDIDATE from correct validators with a stake above 2T/3 − F. All correct validators together support at most 2(T − F), counting two values each. Four values would need 4(2T/3 − F) < 2(T − F), which means F > T/3. So there are at most three values, and EMPTY.
- **A correct validator stays within n and 2n values of `InRange`** while F < T/3. Each CANDIDATE value is one of at most n first votes. For SAFE the same count applies with n values per correct validator: k values need k(2T/3 − F) < n(T − F), which gives k < 2n.

## 8. Persistence and recovery

**What is written.** The record of section 4, whole, whenever a call changed it. For a slot, all lanes are written together inside the slot's record (`SlotPersist.coda`, `persist.rs:79`). For windows, all live windows are written together under one key (`WindowsPersist`, `persist.rs:63`), each with its Coda record, its deadline and whether it halted. Received messages are not written, except the votes in `counted`.

**Encoding.** `[started, view, timer_start, expired, entry_value, sent, counted, decided]` in RLP. The optional fields are lists of zero or one item, and a counted vote is `[validator index, value]` (`message.rs:207-285`). There is no version field. An index of 300 or more does not decode.

**When.** Before any new message or decision of the same call leaves the validator.

1. The slot puts its record in front of the outputs of the call (`save`, `chorus.rs:566`). The Conductor hands out the windows record before its other outputs (`poll`, `conductor.rs:369`).
2. Cadence holds back all outputs of a call until its records are taken (`collect`, `cadence.rs:126`; `poll_persists`, `cadence.rs:219`).
3. The node appends the records to the store after each call, and syncs the store once before it releases its own outputs (`monad-pq-node/src/node.rs:143`, `node.rs:350`; `monad-pq-node/src/persist.rs:222`). A failed write or sync stops the process.

**What a restart does.** CODA-41 to CODA-46, CODA-54 and CODA-64. A crash before the write loses the whole call, and nothing of it was sent. A crash after the write repeats the recorded messages. Own messages of views that were left or skipped are no longer in the record, so they are not repeated after a restart, although the network repeated them before it.

**When records are deleted.** A slot record goes when a chain certificate passes the slot (`handle_conductor_output`, `runtime.rs:274`). A window record goes by CODA-63.

## 9. Known limits and defects

Every row was checked against the code. The identifiers are from `docs/pq-node-api/findings.md`.

| Id | Limit | Where |
|---|---|---|
| F-instant-order | The network node picks between a received message and a due timer in no fixed order, so CODA-38 can go either way. A leader's SAFE that arrives exactly at entry + 2Δ may come too late. The finding itself is about votes in Quantum Chorus; the same loop drives Coda. | `tokio::select!`, `monad-pq-node/src/async_node.rs:70` |
| F-coda-repeat-interval, F-repeat-after-cut | By default the first repeat of a lost message comes 2Δ after its send. That is as long as the 2Δ timers, so one lost message can cost a view. Later gaps grow to 8Δ, and up to 9Δ with the offset, so a message lost in a long cut comes again late. The configuration warns only when the first gap is above the 5Δ view timeout. | `monad-pq-node/src/config.rs:159-170`, `monad-pq-net/src/repeater.rs:29-30` |
| F-coda-leader-count | Leaders rotate by index, not by stake. Many light faulty validators can lead most views, which costs time. | `coda.rs:47` |
| F-coda-view-hidden | A commit through Coda does not say which view decided. | `chorus.rs:300` |
| F-cadence-unsigned, F-spoofing | Coda, `Finalized` and window messages are unsigned. Whoever can speak as a weak set of validators can make a validator finalize a well-formed metablock or a window deadline of its choice, and can steer Coda. | `wire: message.rs:155`, `window.rs:211` |
| F-transport-auth | The transport authenticates a session, but the key of a node is derived from its public id, so today anyone can compute it. | `monad-pq-net/src/transport/sessions.rs:301` |
| P-persist-received | Received messages are lost in a restart, except `counted`. Recovery needs the peers' repeats, and those end when the peer halts the slot. | `persist.rs:20`, CODA-44 |
| F-repeat, F-repeat-overload | Every Coda message of every slot that has not halted repeats, also those of views that were left, and every message of every live window. No code bounds this traffic. The finding measured a slow recovery on a slow uplink. The scenario of a full window on a 12 Mbit/s uplink passes. | `repeater.rs:148-165`, section 3 |
| F-repeat-minority | When the other validators halt a slot, its Coda messages stop repeating, and a chain certificate ends the repeats of `Finalized`. A validator that was cut off cannot finish the instance. It finalizes from `Finalized` before the certificate, and needs Chain Sync after it. | `repeater.rs:148-165` |
| F-epoch-recipients | A slot message goes to as many validators as the current epoch table has, while the instance keeps the table of its creation. They differ after an epoch change. | `runtime.rs:246`, `context.rs:113` |
| F-persist-key | The record changed shape and has no version field, so a store from before the rewrite must not be reused. | `message.rs:244` |
| No id | One correct input and the f faulty validators can be enough for a decision, for every n = 3f + 1 of equal stake, in a window and in a lane of a slot. Validators answer before they have an input (CODA-1). Equal VOTE-1 of these f + 1 in view 0 make everyone send CANDIDATE. The timer of view 0 runs only where there is an input, so the first SAFE come from that one validator and the faulty ones. That is weak support, so the others relay SAFE and enter view 1, where they vote without an input. The decision is still the input of a correct validator, and agreement is not affected. The general claim is shown by argument and a review probe; no test in the repository. The ignored test `a_decision_takes_more_than_f_correct_inputs` states the opposite, and covers only a window with n = 4. | CODA-21, CODA-28, CODA-32, CODA-33; `monad-pq-cadence/src/conductor/long_runs.rs:1932` |
| No id | One restart can end a view early for everybody. The restarted validator falls back to the 2Δ timer (CODA-46), and once it hears a strong set of CANDIDATE again it sends SAFE for the next view. If the f faulty validators echo that SAFE, it has weak support, so all others relay it and enter the next view before their own timers fire. This costs at most time; it does not affect safety. Shown by argument and a review probe; no test in the repository. | CODA-21, CODA-33, CODA-46 |

The other findings about Coda name no open defect. These describe behaviour that is specified above:

- F-coda-timer: CODA-36 to CODA-39. F-coda-echo-cap: CODA-20. F-coda-future-dos: CODA-12, CODA-14 and CODA-16.
- F-coda-persist and P-coda-decided-value: section 4. F-persist-gate: section 8. F-coda-recover and F-coda-decide-lost: CODA-41 to CODA-43.
- F-coda-stake, P-coda-quorum and P-coda-leader: section 2. P-coda-first-wins: CODA-18 and CODA-19. P-coda-entry-choice: CODA-23 and CODA-24.
- P-coda-before-start: CODA-1. P-coda-self and P-self-direct: CODA-6 and CODA-10. P-repeat-alive: section 3.

For F-coda-timer, F-coda-echo-cap, F-coda-future-dos and F-coda-persist the findings file has two entries. Only the short one under "UPDATED 2026-12-23" matches the code.
