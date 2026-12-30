# Quantum Chorus: specification of the code

This describes what the code does. It was read from the code of 2026-12-25 and corrected for the changes since.
It takes nothing from design documents.
Coda (the agreement protocol of the fallback) and the Conductor (deadlines and windows of slots) have specifications of their own; only the interface to them is given here.

File names without a folder are in `monad-pq-cadence/src/`.
Test names without a file are in `slot/chorus/tests.rs`; "sim" means the simulation tests in `tests.rs`.

## 1. Purpose and boundary

Time is divided into numbered slots.
A slot has one to five lanes, and each lane has at most one proposer, a validator that may publish a proposal for it.
Quantum Chorus runs once per slot in each validator and decides one **metablock**: for each lane either one proposal or "excluded".

Terms used throughout:

- **D**: the deadline of the slot, an absolute time given by the Conductor. **Delta**: the configured longest message delay.
- **Root** or **pid**: the 32-byte id of a proposal. **Excluded**: no proposal on the lane. An **entry** is a root or Excluded (`Entry`).
- **Vacant lane**: a lane without a proposer.
- **Weak** and **strong** set of validators: more than one third and more than two thirds of the stake (exact formulas in section 2).
- **Vote**: the first-round message, one entry per lane. **PathVote**: the second-round message, one *path entry* per lane. A path entry is `Fast(entry)` or `Fallback(entry)`.
- **DA**: Data Availability, the component that spreads, collects and decodes proposals. DA **resolves** a root when it reports that the root decodes to a valid proposal or that its encoding is invalid.
- **Candidate**: a root that a weak set of Votes names on a lane.
- **Finalized slot**: this node knows the metablock and has given it out (`Commit`). **Halted slot**: in addition, a strong set announced the same metablock, and the instance stops. The two are separate.
- **Cap**: a slot number that stands for "every slot strictly below this one".

| Neighbour | Taken from it | Given to it |
|---|---|---|
| Conductor (`runtime.rs`) | the slots to open with their deadlines; the cap below which to stop | "slot s halted" |
| DA (`monad-mcp-da`), through the router | for a proposal of a lane: signed header received, own chunks received, resolved (valid or invalid) | `Pin`: get this proposal, these validators may have it; `Halt`: from now on get only this proposal of the lane, or none |
| Network | messages with the node id of the sender | messages for all validators of the slot. Vote, PathVote and Coda repeat until the slot halts here, Finalized until the cap passes the slot |
| Coda, one instance per lane | messages to broadcast, a decision, a timer, a record to store | an input entry, messages of peers, the current time |
| Store | the slot's record, at start | the slot's record, on each change |
| Proposing | nothing directly | from each `Commit`: for each lane whether a proposal was included, and the path, but no pids (`monad-pq-node/src/router.rs:249-253`) |
| Chain Sync | `CapAgreed`, through the router (CHORUS-4) | from each `Commit`: the metablock, without the path (`monad-pq-node/src/router.rs:254-256`) |
| The node's recorder | nothing | each `Commit` with metablock and path, and each `SpeculativeCommit`, which no other component gets (`monad-pq-node/src/router.rs:243-248`, `257-259`) |

There are four lifecycle events (`monad-pq-api/src/lifecycle.rs:21-30`). Cadence, the component around Chorus and the Conductor, sends out `Opened` and `Halted`. Chain Sync sends out `CapAgreed`, and State Sync `ExecAgreed`. The router gives every event to every reader, Cadence included (`monad-pq-node/src/router.rs:265-282`).
`Opened` and `Halted` mean that a slot was opened or has halted here. A cap that closes an open slot that has not halted also sends `Halted` for it (CHORUS-4).
`CapAgreed` means that the latest chain votes of validators with more than two-thirds of the stake reach a cap: their logs of block entries end at or above it (CS-12 in `chain-sync.md`).
`ExecAgreed` means that the latest state votes of validators with more than two-thirds of the stake reach a cap: they executed every slot below it. Cadence ignores it (COND-32 in `conductor.md`).

What DA does with its inputs (in this list, paths are in `monad-mcp-da/src/` unless they are written in full):

- DA reports a signed header once per proposal that it keeps, and before the other two events of that proposal. It has checked the proposer's signature; Chorus does not check it again. It keeps the first two proposals of a lane and every pinned one (`proposer_rc/mod.rs:42`, `199-239`).
- "Own chunks received" (`ObligationFulfilled`) covers only the chunks that the proposer owes this node directly. A configured share of them may be missing, to tolerate packet loss. A node to which nothing is owed gets the event together with the header. A valid decode also causes it, just before `Resolved` (`instance_rc/obligation_tracker.rs:28-64`, `assignment.rs:95`, `instance_rc/mod.rs:193-203`, `proposer_rc/mod.rs:284-298`).
- Without any pin, DA pulls signed headers while the lane keeps no proposal. Once the chunks of one proposal came from validators with more than one third of the stake, DA asks up to three of these senders for the signed header, and again after 2 Delta. This has no lower time limit, so a header that the proposer did not deliver can still arrive before D and make the proposal a vote target (`proposer_rc/mod.rs:150-153`, `328-333`, `proposer_rc/unverified.rs:118-149`).
- After a `Pin`, DA pulls the missing header and chunks from the named holders and from the proposer, which DA adds itself. It pulls no earlier than D + Delta and in rounds 2 Delta apart. A round asks every holder for the missing chunks that this holder owns, and the next three holders in turn also for the header and this node's own chunks. A holder that was not asked yet, whether from the first pin or a later one, is asked for all of this at once: when the pin arrives, or, for a pin before D + Delta, at the first DA pass or pin of the lane from then on. So the first pull goes to all holders of the first pin, not only to three. Pins add up; none removes an earlier one (DA's own `runtime.rs:48-56`, `slot_rc.rs:100-109`, `proposer_rc/mod.rs:97`, `302-319`, `proposer_rc/recovery.rs:28`, `78-108`, `144-159`).
- After `Halt` DA drops the lane's other pins but keeps and serves what it holds (`proposer_rc/mod.rs:323-325`).
- DA ignores `Halted` and `ExecAgreed`. It drops a slot once `CapAgreed` is more than 10 slots above it (`KEEP_AFTER_CAP`), so that peers just behind can still pull its chunks. After that Chain Sync serves the proposal (F-da-keep; DA's own `runtime.rs:145-190`, `monad-pq-da/src/lib.rs:47-49, 128-135`, `monad-pq-api/src/lifecycle.rs:50-62`).
- A decoded proposal longer than 400 KiB (`MAX_PROPOSAL_LEN`) is reported as invalid, to Chorus and to Chain Sync alike (F-proposal-size; `monad-pq-da/src/lib.rs:43-45, 150-154, 182-189`).

From Coda two terms are used: a **view** is one numbered attempt to agree, starting with view 0; **EMPTY** is a decision for no input at all.

## 2. Parameters and thresholds

| Meaning | Name in the code | Value |
|---|---|---|
| Longest message delay | `ChorusConfig::delta` | default 150 ms (`monad-mcp-node/src/config.rs:276`) |
| Lanes per slot | `ProposerSet::num_lanes` | 1 to 5 (`MAX_PROPOSER_SET_SIZE`, `monad-mcp-common/src/lib.rs:283`; schedule check in `monad-mcp-epoch/src/election/schedule.rs:151-160`) |
| Validators | `MAX_VALIDATORS` | at most 300 (`monad-mcp-common/src/lib.rs:286`) |
| Headers, and separately own-chunk reports, kept per lane for the vote | `MAX_TRACKED` | 8 (`slot/availability.rs:25`) |
| Failed signature checks remembered per sender id | `MAX_FORGERIES` | 8 (`slot/chorus.rs:50`) |
| Time from a send to the first repeat | `[pq].repeater_first_gap_ms` | default 2 Delta (`monad-pq-net/src/repeater.rs:29`, `monad-pq-node/src/config.rs:199-203`) |
| Longest gap between two repeats, without the offset | `[pq].repeater_max_gap_ms` | default 8 Delta (`monad-pq-net/src/repeater.rs:30`) |

All thresholds weigh stake, never the number of validators.
T is the total stake of the slot's validators, an integer.

| Name | Condition on the stake of a set | Code |
|---|---|---|
| strong | stake > floor(2T/3) | `Quorums::is_strong` (`monad-pq-coda/src/quorum.rs:47`), `supermajority_threshold` (`monad-mcp-common/src/stub.rs:199`) |
| weak | stake > floor(T/3) | `Quorums::is_weak` (`quorum.rs:52`), `honest_threshold` (`stub.rs:204`) |

Both comparisons are strict, so exactly two thirds is not strong and exactly one third is not weak.
With equal stakes, strong and weak need 3 and 2 of 4 validators, 4 and 2 of 5, 5 and 3 of 7, 6 and 3 of 8.
The node counts its own messages with its own stake.
At most one value can have a strong set in a round of one lane, and at most two values a weak one, because each validator counts once.
Test: `thresholds_weigh_stake`.

Times are compared on the local clock:

| Time | Comparison | Used for |
|---|---|---|
| D | DA event counts for the vote if now <= D; the vote is due if now >= D | CHORUS-14, CHORUS-18 |
| D + Delta | now >= D + Delta | second round, CHORUS-20 |
| D + 2 Delta | now >= D + 2 Delta | giving up on a root, adoption, wide pins (CHORUS-23, 30, 39) |

## 3. Messages

All are variants of `CadenceWireMsg` (`message.rs:70-98`).
The fifth variant, `Window`, belongs to the Conductor.

| Message | Fields | Signed | Meaning |
|---|---|---|---|
| `Vote` (tag 1) | slot, one entry per lane, signature | yes | which proposals this node had in time |
| `PathVote` (tag 2) | slot, one path entry per lane, signature | yes | how this node saw the first round |
| `Finalized` (tag 3) | slot, metablock | no | this node finalized the metablock |
| `Coda` (tag 4) | slot, list of (lane, Coda message) | no | everything the sender's Coda instances produced in one step, over all lanes |

**Sender and recipients.** Every validator of the slot sends each kind, to all validators of the slot (`slot/chorus.rs:542`).
The Network leaves the sender out of the wire recipients and hands the sender a copy, which Chorus drops (`monad-pq-net/src/network.rs:58-79`, CHORUS-7).
Vote, PathVote and Finalized have one content each per node and slot. The number of Coda messages is not fixed.

**No chunks.** No message carries proposal data. A node learns whether a root decodes only from its own DA.

**Encoding.** A message is an RLP list `[tag, slot, fields...]` (RLP is Ethereum's list encoding; `message.rs:269-332`).
An entry is the 32-byte pid, or the empty string for Excluded (`monad-pq-api/src/codec.rs:35-59`).
A path entry is the list `[0, entry]` for Fast and `[1, entry]` for Fallback (`message.rs:168-206`).
A Coda item is `[lane, Coda message]`; its value is Coda's EMPTY or an entry.
Decoding fails in these cases, and the whole message is then lost, also if only one item of a `Coda` message is bad:

- a field that is missing or has the wrong form, or bytes left over at the end of a list;
- an unknown message tag, path entry tag (other than 0 or 1, `message.rs:200-204`) or Coda step tag (other than 1 to 5, `monad-pq-coda/src/message.rs:125-134`);
- no lanes, more than five lanes, or a lane number of 5 or more (`monad-mcp-common/src/containers/lanes.rs:42-47`, `83-101`);
- a signature that its own type calls malformed (`monad-mcp-common/src/stub.rs:401-417`).

The decoder does not bound the number of items in a `Coda` message.
Tests in `message.rs`: `messages_round_trip_and_fit_a_datagram`, `path_entries_round_trip`, `an_unknown_tag_does_not_decode`.

**Signature.** One signature with the sender's vote key covers the whole vector.
The signed bytes are a prefix followed by the RLP list `[slot, entries]` (`message.rs:112-144`).
The prefix is `\x0dpq-chorus-v1\n` for a Vote and `\x0dpq-chorus-p1\n` for a PathVote, where `\x0d` is one byte.
So a signature is bound to the kind, the slot, the order of the lanes and the Fast or Fallback flag. It does not name an epoch or a chain.
Test: `a_signature_binds_slot_kind_and_entries` (`message.rs`).
The signature type in the code is a stand-in without security: the public key, a non-cryptographic digest of the bytes and a flag (`monad-mcp-common/src/stub.rs:386-500`).
Finalized and Coda rely on the transport for the identity of the sender, which this build does not protect (F-cadence-unsigned in section 9).

**Validity.** These checks need the slot's instance (`slot/context.rs:98-111`):

- A vector is *well formed* if it has exactly one entry per lane of the slot and names a root only on a lane with a proposer.
- A Coda item is allowed if its lane exists and it names a root only on a lane with a proposer; EMPTY is treated as Excluded here.
- A receiver does not check that a `Fast` entry of a peer is backed by a strong set of Votes. It checks something weaker before it uses the entry (CHORUS-26).

**Repeats.** Each message names the stage of its slot until which it is repeated (`SlotStage`, `slot/chorus.rs:542-553`).
Vote, PathVote and `Coda` repeat until this node emits `Halted` for the slot. Once a correct node halts, the others can finalize from its `Finalized` (CHORUS-33).
`Finalized` repeats until `CapAgreed` with a cap above the slot. A cap above the slot also ends the repeats of the other kinds.
Finalizing does not end any repeat.
The first repeat comes 2 Delta after the send. Each later gap is twice the one before, up to 8 Delta. Each gap gets an offset of at most one eighth of it, computed from the slot and the number of repeats.
Nothing sets a gap back: neither a new own message nor a message of a peer. A message equal to a kept one, with the same recipients, is not kept twice. A message for a slot below the highest cap that the network was told is sent once and not kept (`monad-pq-net/src/repeater.rs:59-78`, `114-136`, `148-185`).
A message whose encoding is longer than 512 KiB is not repeated, because the transport drops it (`monad-pq-net/src/network.rs:85-96`, `monad-pq-net/src/wire.rs:77-93`).

## 4. State

One instance per open slot (`QuantumChorus`, `slot/chorus.rs:63-84`).
n is the number of validators, L the number of lanes.

| State | Content | Kept in the store | Bound |
|---|---|---|---|
| `context` | slot, Delta, own index and key, validators with stake, proposers; fixed when the slot opens | no | n, L |
| `deadline` | D | no (the Conductor gives it again) | |
| `record.vote` | own Vote | yes | L entries |
| `record.path_vote` | own PathVote | yes | L entries |
| `record.adopted` | the entries given to Coda | yes | L entries |
| `record.finalized` | metablock and path (Fast, Coda or HaltingGadget) | yes | L entries |
| `record.halted` | flag | yes | |
| `record.coda` | one Coda record per lane | yes | see the Coda specification |
| `votes`, `path_votes` | the first valid vector of each validator, counted per lane | no | n vectors each |
| `halting` | the first `Finalized` of each validator, the own one included | no | n metablocks |
| `availability`, per lane | up to 8 headers and 8 own-chunk reports that were in time, the vote target, the verdict of each resolved root | no | Chorus sets no bound on verdicts. With this DA there are at most six per lane: DA resolves only proposals that it keeps, two without a pin and the pinned ones, and Chorus pins at most four roots of a lane (own Vote, two candidates, finalized) |
| `fallback` | one Coda instance per lane, vacant lanes included | through `record.coda` | see the Coda specification |
| `speculated` | flag | no | |
| `pins` | the pins sent, with all holders named so far | no | one per pinned root |
| `forgeries` | digests of vectors that failed the signature check | no | 8 per sender id |
| `coda_wake` | the last scheduled Coda wake | no | |

The runtime also holds the closed slots and the cap (`slot_manager.rs:27-33`), the wakes, and the stored records whose slots have not opened yet (`runtime.rs:54-62`).

## 5. Rules

CHORUS-46 and CHORUS-47 were added after the first version and stand where they belong by subject; the other numbers did not change.

### 5.1 Opening and routing

**CHORUS-1. Open a slot.** When the Conductor opens a slot that has no stored record, and the slot is not below the cap, not halted and not open, then an instance is created with an empty record. The validators and proposers are those of the epoch known at that moment. It schedules wakes at D + Delta and D + 2 Delta, the runtime schedules one at D, and `Opened` is sent out with the deadline. No other rule runs at the opening. If the slot is outside the range of the epoch handle, or the handle's election returns an error for it, it is not opened and a warning is logged; CHORUS-47 says what this means for a stored record. (`runtime.rs:197` `open_slots`; `slot_manager.rs:55` `open`; `slot/chorus.rs:103` `new`)

**CHORUS-2. Only validators run a slot.** When a slot is opened on a node that is not a validator of the slot, then the program panics. (`slot/context.rs:57-59`; no test was found)

**CHORUS-3. No instance, no effect.** When a message or DA event arrives for a slot that is not open, is halted, or is below the cap, then it is dropped and not stored for later. Messages come back through the peers' repeats. Chorus does not ask DA for a lost event. (`runtime.rs:115-131`; `slot_manager.rs:71`; the test `window_messages_go_to_the_conductor_and_the_others_to_their_slot` in `runtime.rs` pins the routing to an open slot; no test was found that pins the drop itself)

**CHORUS-4. A cap closes slots.** When `CapAgreed` of Chain Sync raises the agreed cap, then all instances, wakes and waiting records below the cap are dropped and the stored records below the cap are deleted. Cadence does not send `CapAgreed` out again: the other readers get it from Chain Sync. A slot closed this way without having finalized gives no `Commit`. For each open slot below the cap that had not halted, `Halted` is sent out. Such a slot sends DA no `Halt` command. (`cadence.rs:193-195`; `runtime.rs:134`, `264-275`; `slot_manager.rs:87-96`; test `a_cap_halts_the_open_slots_below_it_that_had_not_halted` in `runtime.rs`; sim `an_agreed_cap_closes_slots_and_forgets_their_records`, `an_agreed_cap_jumps_a_lagging_node`)

**CHORUS-5. Epoch change.** When a new epoch handle arrives, then slots opened later use it, and open slots keep their validators and proposers. The recipients of a message are still computed from the newest handle, also for open slots. (`cadence.rs:181-187`; `runtime.rs:105`, `236-242`)

**CHORUS-46. No recipients, no message.** When a slot's instance sends a message and the slot is outside the range of the newest epoch handle, then the runtime drops the message without a log line. The instance does not learn of it: the message stays counted and recorded as sent. The Network does the same for a slot outside the range of its own handle, with a debug log line. (`runtime.rs:236-240`; `monad-pq-net/src/network.rs:64-68`; no test was found)

### 5.2 Receiving messages

The checks run in the order of these rules.

**CHORUS-6. Strangers.** When the sender is not a validator of the slot, then the message is dropped. (`slot/chorus.rs:136`; test `strangers_own_echoes_and_malformed_vectors_are_dropped`)

**CHORUS-7. Own copies, halted slot, wrong slot.** When the instance has halted, the sender is this node, or the slot number differs, then the message is dropped. An own message is counted when it is created, not when its copy comes back. (`slot/chorus.rs:140`; same test)

**CHORUS-8. The first valid Vote and PathVote of a sender count.** When a Vote arrives and no Vote of the sender has been counted, and it is well formed and its signature is valid, then it is counted on every lane. The same holds separately for PathVote. When one was counted already, any further one is dropped before its shape and signature are checked, whether equal or different. A conflicting pair is not recorded or reported. A malformed or badly signed vector does not use up the sender's place. (`slot/chorus.rs:182-199`; tests `a_repeated_forgery_is_verified_once_and_silences_nobody`, and `a_round_counts_the_first_vector_of_a_validator` in `slot/rounds.rs`)

**CHORUS-9. Remember failed signatures.** When a signature check fails, then the BLAKE3 hash of the encoded message, signature included, is remembered under the sender's id. When the same bytes come again under that id, they are dropped without a check. With eight hashes stored, the oldest is replaced. (`slot/chorus.rs:221`; same test)

**CHORUS-10. The first Finalized of a sender counts.** When a `Finalized` arrives that is well formed, and none of the sender has been counted, then it is counted for exactly its metablock. (`slot/chorus.rs:200-203`; `halting.rs:38`; test `the_halting_gadget_finalizes_on_a_third_and_halts_on_two`)

**CHORUS-11. Coda messages.** When a `Coda` message arrives, then each allowed item is handed to the Coda instance of its lane, in the order of the message, and the others are skipped one by one. This happens from the opening of the slot on, before the node has an input for Coda. (`slot/chorus.rs:204-215`; tests `a_lane_without_a_proposer_is_excluded_and_nobody_may_name_a_root_on_it` for skipped items, `an_adoption_after_the_dummy_view_gives_no_vote_there` for items before the input)

**CHORUS-12. No lateness rule.** When a message is accepted, then it counts whatever the time is. No first-round or second-round message is too early or too late while the instance runs. Only DA events have a time limit (CHORUS-14). (`slot/chorus.rs:175-219`)

**CHORUS-13. When the pass runs.** When a Vote, PathVote or Finalized was counted, a `Coda` message arrived (even if every item was skipped), a DA event arrived for a lane with a proposer, or a wake fired, then all rules of 5.4 to 5.9 are tried once in the order given in 5.10. A dropped message does not start a pass. (`slot/chorus.rs:131-164`, `282` `advance`)

### 5.3 DA events

**CHORUS-14. What counts for the vote.** When DA reports a header or own chunks at now <= D, then the root is added to the lane's list of headers or of own chunks. A valid `Resolved` at now <= D also counts as own chunks. After D none of these counts. Each list holds eight roots; later ones are ignored. (`slot/availability.rs:39-57`; tests `a_vote_target_needs_its_header_and_its_chunks_in_time`, `a_flood_of_proposals_is_bounded_but_every_verdict_is_kept` in that file)

**CHORUS-15. Verdicts.** When DA resolves a root, at any time, then the first verdict for that root is kept for the life of the instance. From then on a valid root stands for itself and an invalid root stands for Excluded; this is called the *checked* value below. Verdicts are not capped. (`slot/availability.rs:48-55`, `76` `checked`; tests `a_check_reads_the_first_verdict_however_late` in that file, and `decoded_junk_does_not_hide_the_root_of_the_quorum` for the missing cap)

**CHORUS-16. Other lanes.** When a DA event names a vacant lane or one that does not exist, then it is ignored. (`slot/chorus.rs:159`; test `a_da_event_for_a_lane_out_of_range_is_ignored`)

### 5.4 The Vote

**CHORUS-17. What a proposal needs.** When both the header and the own chunks of a root are on the lane's lists, and the lane has no vote target yet, then that root becomes the target and stays it. If a proposer sends several proposals, the first complete one wins. Decoding is not required, and a verdict "invalid" does not remove the target, even before the vote. (`slot/availability.rs:58-68`; test `the_first_complete_proposal_stays_the_target` in that file)

**CHORUS-18. Vote at the deadline.** When now >= D and this node has no Vote in its record, then it creates, records, counts and sends one Vote: the target on each lane that has one, and Excluded on the others. (`slot/chorus.rs:312`; test `the_vote_is_cast_once_at_the_deadline_which_still_counts`)

**CHORUS-19. Vote early.** When now < D, every lane with a proposer has a target and there is at least one such lane, then the Vote is sent at once, with Excluded on vacant lanes. A slot with only vacant lanes votes at D. (`slot/chorus.rs:328` `has_every_proposal`; tests `a_node_votes_early_with_a_proposal_of_every_proposer`, `a_lane_without_a_proposer_is_excluded_and_nobody_may_name_a_root_on_it`)

Consequences at the deadline:

- A DA event handled at exactly D counts, and the same pass casts the Vote. The first thing at instant D that starts a pass casts it, so proposals handled later in that instant miss it.
- A slot opened or restarted after D without a recorded Vote votes Excluded on every lane, because no DA event counts any more.

### 5.5 The PathVote

**CHORUS-20. When it is due.** When this node has no PathVote in its record, and either (a) now >= D + Delta and the validators whose Votes were counted, whatever these name, are strong, or (b) on every lane a strong set of Votes names the same entry, then the PathVote is due. Case (b) has no time condition: it can happen before D, and before this node has sent its own Vote. Without a strong set of Votes the PathVote waits without limit, also after D + 2 Delta. (`slot/chorus.rs:336-344`; test `a_path_vote_waits_for_the_round_or_for_matching_votes`)

**CHORUS-21. Fast entry.** When the PathVote is due and a strong set of Votes names the same entry on a lane, then the path entry is `Fast` with it. The entry may be Excluded. DA's verdict is not needed and not read. (`slot/rounds.rs:83-86`; test `a_path_entry_is_fast_on_a_quorum_and_waits_for_a_candidate` in that file)

**CHORUS-22. Fallback entry.** When the PathVote is due and no entry has a strong set, then the lane's candidates decide.
If at least one candidate is resolved as valid, the entry is `Fallback` with the one whose Votes have the most stake; a tie goes to the lowest pid, compared as bytes. Another candidate that is still unresolved is not waited for.
If there is no candidate, or all are resolved as invalid, the entry is `Fallback(Excluded)`.
(`slot/rounds.rs:87-97`, `177` `preferred`; test `a_decoded_candidate_goes_before_its_rival` in that file)

**CHORUS-23. Wait for data, up to D + 2 Delta.** When the PathVote is due but a lane has no valid candidate and at least one unresolved one, then the whole PathVote waits, for all lanes. When now >= D + 2 Delta, each such lane gets `Fallback(Excluded)` and the PathVote is sent. (`slot/chorus.rs:345-349`; test `an_unresolved_candidate_holds_the_path_vote_until_two_delta`; sim `an_undecodable_f_plus_one_root_falls_back_to_bottom_after_the_bound`)

**CHORUS-24. Once.** When the PathVote is complete, then it is recorded, counted and sent once and never changed. At exactly D + Delta it leaves with the first event that finds a strong set, so Votes handled later in the same instant do not influence it. (`slot/chorus.rs:350-353`; test `a_restart_repeats_every_message_and_makes_no_other`)

### 5.6 Speculative commit and fast path

**CHORUS-25. Speculate.** When the own PathVote is `Fast` on every lane, DA has resolved every root in it, the slot is not finalized, and this process has not speculated on the slot, then `SpeculativeCommit` is given out with the checked values. It has no effect inside Chorus and can differ from the later `Commit` (P-fallback-wait, section 9). (`slot/chorus.rs:357`; tests `speculation_and_the_fast_path_wait_for_da`, `nothing_is_speculated_after_finalizing`)

**CHORUS-26. Accepted path entries.** When a rule below says that a received path entry is *accepted*, it means this. A `Fallback` entry is always accepted. A `Fast` entry is accepted if a weak set of Votes names its value and, for a root, DA has resolved it. `Fast(Excluded)` therefore needs a weak set of Votes for Excluded. The test is repeated on every pass, so an entry can become accepted later. (`slot/rounds.rs:118` `accepts`; test `a_fast_entry_is_accepted_with_support_and_a_verdict` in that file)

**CHORUS-27. Finalize on the fast path.** When on every lane a strong set of PathVotes has the same `Fast` value, and each value that is a root is named by a weak set of Votes and resolved by DA, then the slot is finalized with the checked values and path `Fast`. An invalid root becomes Excluded. For `Fast(Excluded)` no Votes are needed here, unlike in CHORUS-26. One lane that fails holds back the whole slot. There is no time condition, so this can happen before D. (`slot/chorus.rs:295`; `slot/rounds.rs:102` `fast_value`; test `the_fast_path_needs_path_votes_support_and_a_verdict` in `slot/rounds.rs`; sim `fast_path_commits_every_lane_after_speculating`, `an_invalid_encoding_is_excluded`)

### 5.7 Adoption and the fallback

A *clean set* of a lane is a strong set of validators whose accepted path entries contain at most one distinct `Fast` value; the others are `Fallback`.
This definition is the one that a test enumerates (`adoptable_by_enumeration`, `slot/rounds.rs:377`).
The code itself does not build clean sets one by one. It computes directly what they allow.

**CHORUS-28. Adoptable entries.** For one lane, let F be the validators with a `Fallback` entry.
(a) When the accepted voters of one `Fast` value together with F are strong, then the checked value is adoptable.
(b) When F alone is strong, then every value that a weak set names in `Fallback` entries is adoptable, and Excluded is too, which matters only if no root is. DA's verdict is not needed in case (b).
(`slot/rounds.rs:137-159` `adopt`; tests `adoption_agrees_with_an_enumeration_of_all_clean_sets`, `conflicting_fast_entries_make_no_clean_set`, `an_unsupported_fast_root_is_not_adopted` in that file)

**CHORUS-29. Which one is adopted.** When several entries are adoptable, then any root goes before Excluded. Among roots the one with the most stake of accepted entries naming it, Fast or Fallback, is taken, and a tie goes to the lowest pid. (`slot/rounds.rs:161-185`; tests in that file: `a_clean_set_that_adopts_a_root_is_preferred`, and `adoption_does_not_depend_on_the_order_of_arrival`, which checks the ranking by stake and pid for one fixed order of arrival and tries no other orders; sim `a_false_claim_of_exclusion_does_not_exclude_a_lane`)

**CHORUS-30. Adopt and start Coda.** When now >= D + 2 Delta, nothing has been adopted and every lane has an adoptable entry, then the entries are recorded and given to the Coda instances, all lanes in one step. All PathVotes accepted by then are used. Lanes are not started one by one. The own Vote and PathVote are not required, and a slot that is finalized but not halted adopts too. If the instance of a lane has already left its first view, the input gives no vote there. (`slot/chorus.rs:376` `adopt`; `slot/fallback.rs:57`; tests `adoption_reads_everything_accepted_by_then`, `the_adopted_entries_start_every_lane_in_the_same_message`, `an_adoption_after_the_dummy_view_gives_no_vote_there`)

**CHORUS-31. Coda output.** When the Coda instances produced messages in a pass, then all of them go out in one `Coda` message, in lane order. When a Coda record changed, the new records of all lanes go into the slot's record. (`slot/chorus.rs:387` `collect_fallback`; `slot/fallback.rs:87`)

**CHORUS-32. Finalize through Coda.** When every lane's Coda instance has decided, then the slot is finalized with the decided entries and path `Coda`. EMPTY becomes Excluded. DA's verdict is not needed, and the node need not have adopted. (`slot/chorus.rs:300`; `slot/fallback.rs:107` `decision`; test `the_fallback_finalizes_once_every_lane_decided_and_empty_excludes`; sim `a_lane_that_decides_empty_is_excluded`)

### 5.8 Finalizing and halting

**CHORUS-33. Finalize through the halting gadget.** When a weak set has sent `Finalized` with the same metablock, then this node finalizes it with path `HaltingGadget`. DA's verdict and own votes are not needed. If two metablocks had weak sets, the one whose first `Finalized` arrived earlier would be taken. (`slot/chorus.rs:303`; `halting.rs:43` `finalizable`; test `the_halting_gadget_finalizes_on_a_third_and_halts_on_two`; sim `a_node_missing_the_votes_finalizes_through_the_halting_gadget`)

**CHORUS-34. Finalize once, and echo.** When the slot is finalized for the first time, then in this order: metablock and path are recorded, the own `Finalized` is counted, `Finalized` is sent, every root of the metablock is pinned, and `Commit` is given out with metablock and path. Later results of the same or another path are ignored, without a comparison. A node that finalized through any path sends `Finalized`, so finalizing through the gadget is also the echo. After Coda or the gadget, a `Commit` can name a root that this node's DA has not resolved. (`slot/chorus.rs:401-421` `finalize`, `announce`; test `the_finalized_root_is_pinned_before_the_commit_and_gains_holders`)

**CHORUS-35. Finalized is not stopped.** When the slot is finalized but not halted, then all other rules continue: the node still votes, sends its PathVote, adopts and takes part in Coda. Only speculation ends. (test `the_fallback_finalizes_once_every_lane_decided_and_empty_excludes`)

**CHORUS-36. Halt.** When the slot is finalized and the validators that sent `Finalized` with exactly this node's metablock, itself included, are strong, then the slot halts. In this order: the halted flag is set in the record, unresolved roots of the metablock are pinned with all other validators as holders, DA gets `Halt` for each lane with the lane's root or none, and the runtime gets `Halt`. A strong set for another metablock than the own one never halts the slot. (`slot/chorus.rs:423-450` `halt`, `complete`; test `the_halting_gadget_finalizes_on_a_third_and_halts_on_two`; sim `completion_waits_for_a_quorum_of_finalized`)

**CHORUS-37. After the halt.** When the instance halted, then the runtime sends `Halted`, tells the Conductor and drops the instance once its outputs are drained. A node that halts before its Vote or PathVote never sends it. The repeats of its Vote, PathVote and `Coda` messages end with `Halted`. Its `Finalized` keeps repeating until the cap passes the slot. (`runtime.rs:253-257`; `slot_manager.rs:99-109`; test `the_halting_gadget_finalizes_on_a_third_and_halts_on_two` checks that nothing is sent after the halt, sim `completion_waits_for_a_quorum_of_finalized` checks when `Halted` is sent, test `each_kind_of_message_repeats_until_its_stage` checks the stage of each kind, and `a_message_until_the_cap_repeats_after_the_halt_and_stops_at_the_cap` in `monad-pq-net/src/network.rs` the repeats after the halt)

### 5.9 Pins

**CHORUS-38. What is pinned.** When a pass ends, then every unresolved root of these kinds is pinned: after the own Vote, the roots in that Vote and every candidate of any lane; after finalizing, the roots of the metablock. Before the own Vote only a finalized root is pinned. (`slot/chorus.rs:493` `pin_unresolved`; tests `pins_follow_the_voters_until_the_root_is_resolved`, `a_rival_that_reaches_a_third_after_the_path_vote_is_pinned`)

**CHORUS-39. Who is named as holder.** When a root is pinned, then its holders depend on where the pin is made. The *named holders* of a root are the validators that named it in a Vote or in a PathVote, Fast or Fallback, and, for a root of the finalized metablock, those that sent the same `Finalized`.

- At the end of a pass (CHORUS-38): the named holders; but all other validators when now >= D + 2 Delta and the own PathVote is out.
- At the moment of finalizing (CHORUS-34): the named holders, whatever the time is. If the root is unresolved, the end of the same pass can widen them.
- At the halt (CHORUS-36), for unresolved roots: all other validators, whatever the time is.

This node is never a holder. (`slot/chorus.rs:484`, `506-514`, `416-419`, `440-443`, `521` `named_by`; tests `path_voters_are_holders_before_anything_is_finalized`, `everyone_is_a_holder_from_two_delta_once_the_path_vote_is_out`)

**CHORUS-40. When a pin is sent.** When a root is pinned for the first time, then `Pin` goes to DA, even with no holders. Later it is sent again only if a holder is new, and it then lists all holders named so far. The pins made at the moment of finalizing (CHORUS-34) are sent also for resolved roots. (`slot/pins.rs:28`; test `a_pin_is_sent_again_only_with_new_holders` in that file)

### 5.10 Order of the rules

**CHORUS-41. One pass.** When a pass runs, then the rules are tried once, in this order: Vote; PathVote; speculation; fast path; adoption; Coda output; finalizing through Coda; finalizing through the halting gadget; pins; halt; Coda wake. So if several ways to finalize are open in the same pass, Fast goes before Coda and Coda before HaltingGadget. (`slot/chorus.rs:291-309` `apply_rules`)

**CHORUS-42. Record first.** When a call changed the record, then the new record is placed before all other outputs of that call. (`slot/chorus.rs:566` `save`)

**CHORUS-43. Order between events.** When several wakes are due, then they fire by due time, and for equal times in the order in which they were scheduled. Every rule sees the real current time, not the planned one. The Conductor's timer goes before all slot wakes. The order between a message and a wake of the same instant is not specified by the code: the node waits for both without a preference. (`runtime.rs:142-158`; `timers.rs:47-62`; `monad-pq-node/src/async_node.rs:70-82`)

### 5.11 Restart

**CHORUS-44. Rebuild.** Cadence starts when the driver calls `recovered`, or without that call at the first input other than an epoch handle or a lifecycle event other than `CapAgreed`, or at the first call for due timers. The node calls `recovered` before anything else. Handing Cadence a stored record after the start panics. When Cadence starts, then records below the stored cap are dropped, and each other record waits until its slot is opened again. Halted slots of open windows are opened as well. The recovered instance sends nothing until all slots opened in that step are announced with `Opened`; then each one resumes. (`cadence.rs:93-124`, `181-187`, `210-213`, `220-239`; `monad-pq-node/src/async_node.rs:66`; `runtime.rs:69-101`, `197-229`; tests `a_record_waits_for_its_window_and_the_slot_resumes_from_it`, `the_records_of_a_complete_window_are_replayed_too` in `runtime.rs`)

**CHORUS-47. A refused slot loses its waiting record.** When a slot with a waiting record is to be opened but refused for lack of an epoch (CHORUS-1), then the record has already been taken from the waiting ones and is dropped from memory. The slot does not run in this process: the Conductor offers the slots of a window once per process, so a later epoch handle does not open it. The slot also never completes here, so the completion cap stops at it until `CapAgreed` passes it. The record in the store stays, and the next start reads it again. Only the Conductor prevents a second opening. If the slot were offered again in the same process, the runtime would open it with an empty record, and the node could send a second, different Vote. (`runtime.rs:208-212`, with a todo at `103-104`; `conductor.rs:416-426`, `508-527`; no test was found)

**CHORUS-45. Resume.** When a slot that had not halted resumes, then in this order: the recorded Vote is counted and sent, the recorded PathVote is counted and sent, the Coda instances are rebuilt and their recorded messages sent, and for a finalized slot CHORUS-34 is repeated with the recorded path, `Commit` included. Then the wakes at D + Delta and D + 2 Delta are scheduled again and one pass runs.
When a halted slot resumes, then CHORUS-34 is repeated with the recorded path, `Commit` included, and the halt steps of CHORUS-36 follow. So it sends only its `Finalized` again: no Vote, no PathVote and no Coda message.
(`slot/chorus.rs:115` `resume`, `453` `resume_halted`, `460` `resume_open`; tests `a_restart_repeats_every_message_and_makes_no_other`, `a_restart_schedules_the_steps_again_until_the_halt`, `a_restart_replays_the_commit_and_the_halt`, `what_the_fallback_sends_while_it_recovers_is_stored_first`)

### 5.12 Equivocation, seen across the rules

A proposer that signs several proposals for a lane is not detected or reported by Chorus.
Each node votes for the first one that was complete at it (CHORUS-17).
Up to two of them can become candidates; both are pinned (CHORUS-38), the second round prefers a valid one (CHORUS-22), and at most one is finalized.
Tests: sim `an_equivocating_proposer_does_not_split_the_validators`, `an_equivocating_proposer_does_not_split_validators_of_unequal_stake`.

A validator that sends different Votes, PathVotes or Finalized to different nodes counts at each node with the first valid one that arrives there (CHORUS-8, CHORUS-10).
Test: sim `eight_validators_with_f_byzantine_agree_on_the_full_metablock`.

### 5.13 Pseudocode

```
on Vote / PathVote / Finalized m from v:
    drop unless v is another validator, m.slot is this slot, not halted
    drop if v already counted for this kind, or m is malformed
    if m is a Vote or PathVote:
        drop if the hash of m is among the failed ones remembered for v
        if its signature is bad: remember the hash (at most 8 per v); drop
    count m; pass(now)
on Coda bundle m from v:
    drop unless v is another validator, m.slot is this slot, not halted
    hand each allowed item to its lane's Coda; pass(now)
on DA event for lane j:
    drop if halted, or j has no proposer
    note header / own chunks if now <= D; note the first verdict always; pass(now)
on wake:
    drop if halted
    if it is the Coda wake: let due Coda timers expire
    pass(now)

pass(now):
    (if the record changed, it is output before everything else of this pass)
    if no own Vote and (now >= D or (at least one target, and one on every
                                     lane with a proposer)):
        send Vote(target or Excluded, per lane)
    if no own PathVote and ((now >= D+Delta and strong(all voters))
                            or every lane has a strong matching entry):
        per lane, the first that applies:
                  Fast(x)        if strong Votes name x
                  Fallback(r)    if r is the preferred valid candidate
                  Fallback(Excl) if every candidate is invalid, or there is none,
                                 or now >= D+2Delta
                  otherwise wait
        send PathVote if no lane waits
    if own PathVote is all Fast and resolved, not finalized: SpeculativeCommit once
    if every lane has a fast value:             finalize(values, Fast)
    if now >= D+2Delta, not adopted, every lane adoptable: start Coda on every lane
    send the new Coda messages in one bundle
    if every lane's Coda decided:               finalize(decisions, Coda)
    if a weak set sent Finalized(x):            finalize(x, HaltingGadget)
    pin each unresolved root r of: the own Vote and all candidates, if there is an own Vote;
                                   the finalized metablock, if there is one
        holders: all others if now >= D+2Delta and there is an own PathVote,
                 otherwise named(r)
    if finalized and a strong set sent Finalized(own metablock):
        record halted
        pin the unresolved roots of the metablock, holders: all others
        send DA Halt(lane, its root or none) for each lane; halt
    if the earliest Coda timer changed: schedule a Coda wake for it

finalize(x, path):  first time only:
    record; count and send Finalized(x)
    pin every root r of x, resolved or not, holders: named(r)
    Commit(x, path)

named(r):  who named r in a Vote or PathVote, or sent the same Finalized as this node
```

## 6. Timers

A wake cannot be cancelled one by one. A wake that is no longer needed starts a pass that finds nothing to do.

| Wake | Set | Effect | Ends |
|---|---|---|---|
| D | when the slot opens, unless the Conductor already counts it as complete (`runtime.rs:213`) | a pass: the Vote | fires once; dropped when the cap passes the slot |
| D + Delta | when the slot opens, and at a resume that is not halted (`slot/chorus.rs:573`) | a pass: the PathVote | same |
| D + 2 Delta | same | a pass: giving up on roots, adoption, wide pins | same |
| Coda | at the end of a pass, when the earliest timer of all Coda instances changed (`slot/chorus.rs:580`) | the instances that are due expire (`slot/fallback.rs:79`), then a pass | replaced by a new wake; the old one stays and has no effect |

The first three only make sure that a pass runs; any other event at or after the same time has the same effect.
Coda's timers are different: they expire only through the Coda wake, never through a message (`slot/chorus.rs:152`).
Wakes for halted slots find no instance.
A wake whose time is past, after a late opening or a restart, fires at the next call for due timers.
The repeats of messages have a timer of their own in the Network (section 3).

## 7. Guarantees and bounds

B is the stake of faulty validators, T the total stake.
"Holds if" names the assumption. The tests check these properties in the runs they make; they are not proofs.
This build does not meet the condition that sender ids are authentic (F-cadence-unsigned in section 9).

| Guarantee | Holds if | Where it is tested or enforced |
|---|---|---|
| Two nodes that finalize a slot finalize the same metablock. | B <= floor(T/3), the sender ids are authentic, no correct node loses its store, and DA gives the same verdict for a root at every correct node | sim `check_invariants` in every run, `f_byzantine_validators_neither_split_nor_stall_nor_censor`, `an_attack_with_loss_and_a_restart_stays_safe_and_live` |
| Two strong sets share more than floor(T/3) of the stake; a weak set contains a correct validator. | B <= floor(T/3) | arithmetic of section 2 |
| A node sends at most one distinct Vote, PathVote and Finalized per slot, also across restarts. | the store keeps what it was given, and the Conductor offers a slot once per process (CHORUS-47) | `check_no_conflicting_messages` (sim), `a_restart_repeats_every_message_and_makes_no_other` |
| A message leaves only after the record that contains it was handed to the store. The exception is a Coda message of a view that the same call left; the record then no longer contains it. | the driver applies what `poll_persists` returns before it sends | CHORUS-42, section 8; `is_persisted` checks each message (sim) |
| A `Commit` comes before the `Halted` of its slot. A slot that halts without a cap above it has a `Commit` and a strong set of matching Finalized. | none | sim `check_invariants` |
| Once a weak set has announced a metablock to a node, that node finalizes. One finalized node alone is not enough for this, unless it holds a weak share of the stake itself. | messages arrive | CHORUS-33 |
| All correct nodes halt after all of them finalized. | correct stake > floor(2T/3), messages arrive | sim `completion_waits_for_a_quorum_of_finalized` |
| A slot finishes. | correct stake > floor(2T/3), messages arrive in the end, every root that correct nodes named resolves, Coda finishes | sim runs with silent validators, loss and restarts; it fails without the condition on roots (F-da-replay) |
| A valid proposal that reached every correct node in time is included, with faulty validators present, if its proposer signed no other proposal for the lane. | every delay is strictly below Delta (a delay of exactly Delta can fail, F-instant-order), "in time" means before the pass that casts the node's Vote, and correct stake > floor(2T/3) | sim `f_byzantine_validators_neither_split_nor_stall_nor_censor`; `a_proposal_that_takes_less_than_delta_is_included` (`monad-pq-node/tests/scenarios/findings.rs`) |
| Silence of just under one third of the stake does not end the fast path. | the rest is correct and on time | sim `a_silent_validator_with_just_under_a_third_of_the_stake_keeps_the_fast_path` |
| The outcome does not depend on the order in which a given set of second-round entries arrived. | same set of messages at adoption | by the ranking in `slot/rounds.rs:177-185`; no test was found that permutes arrivals (CHORUS-29) |

Note on the bounds: if T is divisible by three, B = T/3 still satisfies B <= floor(T/3), but the correct stake is then exactly 2T/3, which is not strong.
Progress therefore needs B strictly below T/3 in that case.

Times that follow from the rules:

- The Vote leaves no later than the first pass at or after D.
- The PathVote leaves no later than the first pass at or after D + 2 Delta in which the Votes are strong. There is no upper limit without them.
- Coda gets its input no earlier than D + 2 Delta.
- The fast path has no lower time limit.

The slot rules are also compared step by step with a second implementation written as a model, over random runs: `chorus_refines_the_reference` in `slot/chorus/diff_tests.rs`.

## 8. Persistence and recovery

**The record.** One record per slot, `SlotPersist` (`persist.rs:69-80`), under the key `Slot(slot)`.
It holds the Vote, the PathVote, the adopted entries, the finalized metablock with its path, the halted flag and one Coda record per lane.
It is written whole on every change.
It is an RLP list of six items, where a missing value is the empty list; the paths are 0 Fast, 1 Coda, 2 HaltingGadget, 3 ChainSync (`persist.rs:114-207`). Chorus never writes path 3.
Test: `records_round_trip` in `persist.rs`.

**When it is written.** In every pass that made the Vote or PathVote, adopted, changed a Coda record, finalized or halted, and at a resume that changed any of these.

**Before what.** Within a call the record comes first (CHORUS-42).
Cadence then holds back every output of the call, for all slots, until the driver takes the write commands with `poll_persists`. A call without writes releases its outputs at once (`cadence.rs:126-170`, `215-218`).
The node applies the commands to its store before it reads the outputs (`monad-pq-node/src/node.rs:122-149`).
When data reaches the disk is up to the store; Cadence does not wait for a confirmation.

**When it is deleted.** When `CapAgreed` raises the cap above the slot (CHORUS-4). A halted slot keeps its record until then.

**After a restart:**

| Restored | Not restored |
|---|---|
| own Vote and PathVote, with the same entries, signed again. A halted slot sends only its `Finalized` again | Votes, PathVotes and Finalized of other validators; repeats bring them back until the sender halts, and `Finalized` until the cap |
| adopted entries; Coda's messages, view, timer and decision | Coda messages of others, except the counted first votes that Coda keeps in its own record |
| finalized metablock and path, halted flag | DA events and verdicts; Chorus does not ask for them |
| | pins; they are made again from the record and from new messages |
| | the memory of failed signatures |
| | whether the slot was speculated on; `SpeculativeCommit` can be given out again |

`Commit`, `Halted` and `Opened` are given out again, so a consumer can see each of them more than once.
Cadence gives out no `CapAgreed`. After a restart Chain Sync gives out `CapAgreed` again once the latest votes of the other validators reach a cap.
Because verdicts are lost, a restarted node that is not finalized can finish through the fast path only after its DA resolves the roots again. Finalizing through Coda or the halting gadget needs no verdict.
Tests: sim `a_crash_between_vote_and_path_vote_sends_no_second_vote`, `a_crash_inside_coda_recovers_its_votes`, `a_restart_reopens_from_the_agreed_cap_and_replays_halted_slots`.

## 9. Known limits and defects

The ids are those of `docs/pq-node-api/findings.md`. Each entry was compared with the code.

**Defects that are open**

| Id | What the code does, and what goes wrong | Evidence |
|---|---|---|
| F-da-replay | DA stores nothing and repeats no event after a restart. If the chunks that made a root decodable are lost with it, the root never resolves, and a slot whose `Fast` entries name it can stall for good. | ignored tests: sim `a_restarted_voter_does_not_stall_a_slot_whose_proposer_withholds`; `a_restart_of_all_validators_around_a_deadline_recovers` (`monad-pq-node/tests/scenarios/restart.rs`) |
| F-da-header-lost | DA uses chunks only with the signed header, which it does not relay. If the only correct holder of the header crashes, the others have chunks that they cannot use, and the slot does not finish. | ignored test `a_crash_does_not_lose_the_only_signed_header` (`scenarios/campaign.rs`) |
| F-instant-order | Messages and wakes of one instant have no fixed order (CHORUS-43). A proposal that takes exactly Delta can miss the Vote, and at D + Delta the PathVote leaves with the first strong set. | ignored test `a_proposal_that_takes_delta_is_included` (`scenarios/findings.rs`) |
| F-epoch-recipients | The recipients of a slot's message are computed from the newest epoch handle, not from the slot's own validators. This is wrong for slots that are open across a change of validators. | `runtime.rs:236-242` |
| F-repeat-overload | Vote, PathVote and Coda of every slot that has not halted repeat, and Finalized of every slot above the cap. After a long stall this can exceed a narrow uplink and delay the recovery. A stall of a full window on a 12 Mbit/s uplink with 4 validators recovers. More validators were not measured again. | test `a_long_stall_of_a_full_window_recovers_on_a_narrow_uplink` (`scenarios/wan.rs`), which passes |
| F-repeat-after-cut | The gap between repeats doubles up to 8 Delta, and nothing sets it back. A message lost in a network cut can therefore arrive up to 9 Delta and one hop after the cut. The first slots after a cut can then miss proposals that the reliable links of the paper would include. | ignored test `the_first_timely_slot_includes_the_proposals_of_the_paper` (`scenarios/findings.rs`) |

**Limits that follow from the design of the code**

| Id | Limit | Evidence |
|---|---|---|
| P-fallback-wait | At D + 2 Delta a node gives up on an unresolved root and names Excluded. So a root can be excluded, and a speculative commit reversed, although nobody is faulty. | CHORUS-23; ignored test `a_speculation_holds_if_nobody_is_faulty` |
| P-no-chunks | Votes carry no chunks, so a Vote does not help its receiver to decode; DA has to pull the data. | section 3 |
| P-speculate-wait | Speculation waits for DA's verdict on every root. | CHORUS-25 |
| P-persist-received | Received messages are not stored; recovery depends on the peers' repeats. | section 8 |
| F-cadence-unsigned | `Finalized` and `Coda` have no signature. Whoever can forge the sender ids of a weak set makes a node finalize a false metablock. That is possible today: the transport gives a message the id of its session, but the secret key of a session is computed from the node's number alone, so anyone can compute the key of every node (F-transport-auth). | `monad-pq-net/src/transport/sessions.rs:299-305`; ignored test `finalized_forged_from_f_plus_one_senders_changes_nothing` (`scenarios/spoofing.rs`) |
| F-da-cap | Chorus ignores the ninth and later header, and the ninth and later own-chunk report, of a lane, and sets no limit on verdicts. With this DA neither matters: it reports at most two proposals of a lane that are not pinned, and before the own Vote only a finalized root is pinned, so eight cannot be reached before the Vote. The bound on verdicts is in section 4. | CHORUS-14, CHORUS-15; `monad-mcp-da/src/proposer_rc/mod.rs:42`, `211` |
| F-dedup-first | A second, conflicting vector of a validator is dropped unread, so equivocation leaves no evidence. More than eight different forgeries under one id cause repeated checks. | CHORUS-8, CHORUS-9 |
| F-recover-replay | `Commit` and `Halted` can be given out more than once. | CHORUS-45 |
| F-cap-not-replayed | After a restart nobody sends `CapAgreed` for the cap that Cadence recovered. Chain Sync sends `CapAgreed` again only once the latest votes of the other validators reach a cap. | `cadence.rs:103-124`; ignored scenario `findings::a_restarted_proposer_knows_the_certified_cap` |
| F-halted-without-pathvote | A node that restarts late can halt a slot without ever sending its PathVote. | CHORUS-37 |
| F-early-commit | With all proposals early, a slot commits before its deadline. | CHORUS-19, 20, 27 |

**Findings that only name a choice, with the rule that describes it:** P-tie (CHORUS-22 and 29), P-self-direct (CHORUS-7), F-speculative-unused (CHORUS-25: only the recorder gets `SpeculativeCommit`), F-coda-view-hidden (CHORUS-32: `Commit` does not say in which view Coda decided), F-lifecycle-origin (CHORUS-37), F-pin (CHORUS-38 to 40), F-persist-gate and F-persist-key (section 8).

**Limits without a finding id**

- The signature type is a stand-in (section 3). Its bytes are the same for the same key and content, and `resume` signs again instead of storing the signature. With a randomised scheme the repeated messages would differ in their bytes.
- A slot that a cap closes before it halted leaves its pins active in DA until DA drops the slot (CHORUS-4, section 1).
- A slot opened or restarted after D cannot support any proposal with its Vote (CHORUS-18). This node's DA has none at that moment either: it drops messages for a slot that is not open and stores nothing across a restart (`monad-mcp-da/src/runtime.rs:94-98`, `119-135`). What DA gets afterwards comes too late for the Vote.
- A slot that is refused at its opening is lost for this process, with its record (CHORUS-47), and messages of a slot outside the newest epoch handle are lost without a trace in the instance (CHORUS-46). Neither happens with the present epoch code. The node has one epoch that never ends, its handle covers every slot below the highest possible cap (`monad-mcp-epoch/src/handle.rs:38-44`, `manager.rs:26-47` in the same folder), and the election starts at the first epoch and reports a bad configuration when it is built (`monad-mcp-epoch/src/election/schedule.rs:436-485`, `526-611`).
- D + Delta and D + 2 Delta are computed without an overflow check (`slot/chorus.rs:263`).
