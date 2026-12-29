# Chain Sync: specification of the code

This describes what the code does, read from the working copy of 2026-12-25.
On 2026-12-29 one rule was withdrawn from the code (CS-14). Line numbers of `mod.rs` above 580 are therefore one too high here.
It takes nothing from design documents.
The Conductor, Quantum Chorus (the slot consensus) and Coda have specifications of their own, and State Sync is outside this one; only the interfaces to them are given here.

File references without a folder, such as `mod.rs:465`, are in `monad-pq-sync/src/chain_sync/`. `quorum.rs` is `monad-pq-sync/src/quorum.rs`.
Test names without a file are in `monad-pq-sync/src/chain_sync/tests.rs`. "Scenario" means a test in `monad-pq-node/tests/scenarios/`. "(probe)" marks a claim that was shown by a throwaway test in a review of this text; no test in the repository covers it.

## 1. Purpose and boundary

Every slot ends with one **metablock**: a list with one entry per lane, where a lane is the position of one proposer in the slot. An entry is either the id of an included proposal or "excluded".
Chain Sync runs inside each validator and does four things:

- it links the metablocks of all slots, from slot 0 on, into one hash chain, and votes for the hash of its chain;
- it counts the votes of all validators and reports a certificate when a strong quorum voted for the same hash;
- it fetches from other validators the metablocks and proposals that this validator misses;
- it hands the committed blocks to execution in slot order.

These terms are used throughout:

- **Cap**: a slot number that stands for "every slot strictly below this one". A vote for cap c is about slots 0 to c - 1.
- **Agreed cap**: the highest cap that Cadence took from a chain certificate. It reaches Chain Sync as `CapAgreed`.
- **Weak quorum**: validators with more than floor(T/3) of the total stake T. **Strong quorum**: validators with more than floor(2T/3) (`quorum.rs:86-93`, `monad-mcp-common/src/stub.rs:198-205`). With four validators of equal stake these are two and three validators.
- **Accepted metablock**: one that this validator treats as final, because Cadence committed it or because it was pulled and matched the votes of a weak quorum.
- **Chained slot**: a slot with an accepted metablock and a known chain hash.
- **Chain tip** (`meta_tip`): the lowest slot that is not chained. Every slot below it is chained, or was skipped by an anchor. The own chain tip is also a cap.
- **Emit tip** (`next_emit`): the slot whose block is handed out next. It is not above the chain tip, with one rare exception: after a downward anchor, a partial new chain and a restart, the store has chained records above a gap, and an anchor on one of those moves only the emit tip (probe).
- **Certified cap** (`latest_cert`): the highest cap for which this process formed a certificate, 0 at start.
- **Pull**: the state kept while this validator fetches metablocks. **Responder**: the one validator that is asked at a time. **Span**: the slots from the chain tip to the voted cap at the moment the responder was chosen.
- **Anchor**: a slot and its chain hash from State Sync, from which the chain continues.
- **Frozen log**: the state after a restart from a store whose first record is above slot 0 and has no chain hash (`anchored == false`, CS-45).

| Neighbour | Taken from it | Given to it |
|---|---|---|
| Cadence | `Commit(slot, metablock)`; the lifecycle events, of which only `CapAgreed` is used | `ChainCert { vote, signers }` |
| Data Availability (DA) | `Resolved(scope, header, bytes or None)`: the content of one proposal, or that it is invalid | nothing |
| Network | messages with the sender's node id | messages to send |
| State Sync | `Anchor { slot, chain_hash, certified }` | nothing directly. It learns the chain hash from executed blocks |
| Translation, then the Ledger | nothing | `BlockEntry { slot, entries, proposals, chain_hash }` |
| Epoch | a handle with the validator table of each slot | nothing |
| Store | the records, at start | records to write |

The router (`monad-pq-node/src/router.rs`) connects them:

- A `Commit` of Cadence goes to Proposing first, then to Chain Sync (285-296).
- A `ChainCert` goes to Cadence (356-358). Cadence emits `CapAgreed` if the cap is new (COND-29 in `conductor.md`).
- Every `BlockEntry` goes to Translation. If the slot is above the last one the router settled, it is also recorded, and Proposing is told that the slot is final if no `Commit` was seen for it (121-141, 359-367). The router keeps this last slot in memory only and never lowers it. Within one process a block at or below it is therefore neither recorded nor settled, even if it differs from the first one after a downward anchor (CS-38, CS-39). After a restart the blocks that leave again (CS-44) are recorded again, and settled again if no `Commit` was seen in the new process.

**Who serves what.** Chain Sync serves metablocks and proposals. State Sync serves only execution state.
State Sync takes over when a weak quorum voted for a state more than `live_to_statesync` (3000) slots above the local execution. It applies a state that a strong quorum voted and that is at most `statesync_to_live` (2000) slots behind, and then sends the anchor (`monad-pq-sync/src/state_sync.rs:409-423`).
State Sync also sends an anchor with `certified: false` for the first state the Ledger reports after boot, unless State Sync applied a state before (`monad-pq-sync/src/state_sync.rs:180-192`). A Ledger with a stored state reports it at start. An empty one reports nothing until it executes slot 0, so every fresh node gets an anchor for slot 0 then.

## 2. Parameters and thresholds

| Meaning | Name in `ChainSyncConfig` | Default | Set in `[pq.chain_sync]` |
|---|---|---|---|
| Distance between chain tip and voted cap that is tolerated before a pull starts without a certificate | `lag_threshold` | 4 slots | yes |
| Most slots in one request, and most metablocks in one response | `metablock_batch` | 6 | yes |
| How far above the chain tip metablocks are pulled | `max_catch_up` | 3000 slots | yes |
| Time between two rounds of requests without an answer | `pull_retry` | 200 ms | yes |
| Time without progress after which a responder is replaced | `responder_timeout` | 1000 ms | no |
| Time DA gets for the proposals of a chained slot, and the period of the requests after that | `proposal_timeout` | 500 ms | yes |
| Slots from the emit tip on whose proposals are requested and accepted | `proposal_window` | 64 | yes |
| Time after the last vote after which votes are sent again | `vote_refresh` | 1000 ms | yes |
| Emitted slots that are kept in memory and in the store | `retention` | 4000 | yes |
| Caps below the certified cap whose votes are kept | `vote_window` | 64 | no |
| Most votes kept per validator | `max_votes_per_validator` | 512 | no |
| Most ranges asked for in one round; twice as many stay open | `MAX_OUTSTANDING`, a constant (`mod.rs:177`) | 4 | no |

Code: `mod.rs:58-114`, `monad-pq-node/src/config.rs:226-238, 330-342`. An unknown key in the section is an error. `[cadence].lag_threshold` is a different, unused parameter.

**Checks at the start of the binary** (`Config::validate`, `monad-pq-node/src/config.rs:99-177`; test `the_sync_thresholds_are_checked` there). Tests that build a node directly skip them.

- `retention` and `metablock_batch` must be positive.
- min(`retention`, `max_catch_up`) must be at least `statesync_to_live` + `vote_window`, which is 2064.
- `retention` must be above `live_to_statesync`.
- If min(`retention`, `max_catch_up`) is below `live_to_statesync`, there is only a warning.

Not checked: whether a time is zero, whether `proposal_window` is zero (no proposal would ever be requested), and whether `max_votes_per_validator` is large enough for the Conductor's window parameters (section 9, F-cs-vote-limit).
A limit of 0 votes counts as 1 (`quorum.rs:124`), and a retention of 0 counts as 1 (`mod.rs:1205`).

Formulas:

- **Reach** = min(chain tip + `max_catch_up`, emit tip + `retention`). No voted cap above it is aimed at, and no slot at or above it is taken from a peer (`mod.rs:314-324`).
- **Vote floor** = cap - `vote_window`, at least 0, and at most the end of the running span (CS-10).
- **Tenure of a responder** = `responder_timeout` * ceil(span / `metablock_batch`), at least one `responder_timeout`.

## 3. Messages

All messages are RLP lists whose first item is a tag (`monad-pq-api/src/codec.rs:95-213`). The transport adds the kind byte 5 for Chain Sync (`monad-pq-net/src/wire.rs:46`).

| Message | Encoding | Recipients | Sent when |
|---|---|---|---|
| `ChainVote { cap, chain_hash }` | `[1, [cap, [hash]]]` | all validators of slot cap - 1 | CS-5, CS-6 |
| `ProposalReq { scope, pid }` | `[2, [slot, lane], pid]` | all other validators of the slot | CS-29 |
| `ProposalResp { scope, header, bytes }` | `[3, [slot, lane], signed header, option]` | the node that asked | CS-27 |
| `MetablockReq { slots }` | `[4, start, end]`, end not included | the responder | CS-21 |
| `MetablockResp { metablocks }` | `[5, [[slot, metablock], ...]]` | the node that asked | CS-26 |

- Hashes and proposal ids are 32 bytes. A chain hash is encoded as a list with one item, a proposal id and a root as plain byte strings. For example, a vote for cap 9 starts with the bytes `e5 01 e3 09 e1 a0`, followed by the hash.
- The option is an empty list for "invalid proposal" and a list of one byte string otherwise, so an empty proposal differs from an invalid one.
- A metablock is a list of 1 to 5 entries: the proposal id, or the empty string for an excluded lane.
- A signed header is `[[scheme, [slot, lane], length, root], signature]`. The signature is a byte string over the proposal id. The proposal id is blake3(tag P || seed || root), and the seed is blake3(tag S || scheme, 1 byte || slot, 8 bytes || lane, 1 byte || length, 3 bytes), with numbers in little-endian order. The signature is not part of the id. The tags are the constants `PROPOSAL_TAG` and `SEED_TAG` (`monad-mcp-common/src/stub.rs:514-515, 610-756`).
- Decoding fails for an unknown tag, extra bytes, a request with start above end, slots that do not increase, a lane of 5 or more, slot 2^64 - 1, a metablock with no or more than 5 entries, an option with several items, an unknown scheme, and a proposal length of 0 or of 2^24 and more. The network drops such a message with a debug log line (`monad-pq-net/src/network.rs:120-136`). Tests: `chain_sync_messages_roundtrip`, `malformed_messages_are_rejected` (`codec.rs`).
- A request with start equal to end decodes, and gets no answer.
- The transport splits messages of up to 512 KiB and drops longer ones (`monad-pq-net/src/wire.rs:77`).

**Signatures.** No message of Chain Sync is signed. The only signature is that of the proposer in the header inside a `ProposalResp`.
The sender is the node id that the transport reports (see F-transport-auth in section 9).

**Own copy.** The network takes this validator off the recipients and loops the vote back (`monad-pq-net/src/network.rs:59-80`). The looped vote is ignored, because the own vote was counted when it was cast.

**Repeats.** Only a newly cast vote is repeated. It carries `CapAdvanced(cap - 1)`, and the network files it under slot cap - 1.
It is dropped when this validator's Cadence emits `CapAgreed` with that cap or a higher one (`monad-pq-net/src/repeater.rs:159-179, 214-222`). If the agreed cap is already that high, the vote is sent once.
By default the first four gaps are 2 Delta and later ones 4 Delta. A new own message under the same slot brings the gap of that slot back to 2 Delta. The first Cadence message of a validator for a slot does so for every slot on which that validator was not heard yet (`monad-pq-net/src/repeater.rs:192-203`). A received message of Chain Sync does not.
Requests, responses and refreshed votes are sent once; Chain Sync itself asks again.

## 4. State

| State | Content | Bound | Stored |
|---|---|---|---|
| `accepted` | accepted metablocks, and whether each came from a pull | `retention` slots below the emit tip. Above it, everything that is accepted | yes |
| `hashes` | the chain hash of each kept chained slot | as `accepted` | yes |
| `emitted` | the proposals of each emitted slot, with their headers | `retention` slots | yes |
| `meta_tip`, `tip_hash`, `next_emit` | the two tips and the hash at the chain tip | | derived from the records |
| `anchored` | false while the log is frozen | | derived from the records |
| `pulled` | pulled metablocks not yet matched with votes | slots from the chain tip up to the reach | no |
| `pull` | the running pull: responder, turns, span, open requests, caught responders | one; at most 8 open ranges | no |
| `resolved` | known proposals of slots from the emit tip on | none in this component | only once emitted |
| `answers` | per lane, which validators answered "invalid" or failed a check | one entry per validator and lane, in the proposal window | no |
| `proposal_due` | the next request time of slots that are not emitted: chained ones, all accepted ones after a restart, and those kept by CS-38 and CS-39 | | no |
| `votes` | one vote per validator and cap | `max_votes_per_validator` each, and the vote floor | no |
| `own_votes`, `latest_vote`, `last_vote_at` | the own votes, the one with the highest cap, the time of the last one | the vote floor for `own_votes` | no |
| `latest_cert` | the certified cap | | no |

Commits of Cadence are kept at any distance above the tips, so `accepted` has no upper bound of its own. Test: `cadence_commits_are_kept_past_the_reach`.
The struct is at `mod.rs:211-250`.

## 5. Rules

### Chain and commits

**CS-1.** When slot s is chained, then its chain hash is R(s) = keccak256(R(s - 1) || keccak256(RLP(metablock of s))), with R(-1) = 32 zero bytes. A vote for cap c carries R(c - 1).
Code: `hash.rs:20-27`. Test: `the_metablock_hash_is_pinned`, for the inner hash only. No test has a fixed value for R.

**CS-2.** When Cadence commits a metablock for slot s:

- if s already has an accepted metablock, nothing changes. If the two differ, an error is logged and the first one stays;
- otherwise, if s is below the chain tip, it is ignored;
- otherwise it is accepted, however far above the tip it is. If a different metablock was pulled for s, all pulled metablocks are dropped, but the responder is not blamed.

Code: `mod.rs:465-491` (`commit`). Test: `cadence_commits_are_kept_past_the_reach`. The two cases with a different metablock have no unit test.

**CS-3.** When the slot at the chain tip has an accepted metablock and the log is not frozen, then the slot is chained, its proposal timer is set (CS-29), and the chain tip moves up by one. This repeats until a slot is missing. Pulled metablocks below the new tip are dropped.
Code: `mod.rs:872-886` (`chain_accepted`). Test: `entries_are_emitted_in_slot_order_whatever_the_input_order`.

### Own votes

**CS-4.** When a call has moved the chain as far as it can, the chain tip c is above 0, the log is not frozen, and there is no own vote for cap c, then this validator casts a vote for cap c with its own chain hash (CS-5).
The vote does not wait for proposals. If the tip moved by several slots in one call, only the last cap gets a vote.
If an own vote with another hash exists for cap c, then an error is logged on each call and nothing is sent. Such a vote can be an echo, or a vote that was cast before an anchor with another hash (CS-39).
Own votes below the vote floor are forgotten (CS-10). A validator whose tip is below the floor therefore casts the same vote again after each certificate and each `CapAgreed`.
Code: `mod.rs:659-679` (`vote_tip`). Test: `a_vote_follows_the_metablock_tip`.

**CS-5.** When a vote for cap c is cast, and this node is a validator of slot c - 1, then, in this order:

1. it is noted as own vote, and as the latest vote if its cap is the highest so far;
2. the refresh timer starts again from now;
3. it is sent to all validators of slot c - 1, with repeats (section 3);
4. it is counted as a vote of this validator, which can form a certificate (CS-9).

A node that is not a validator of slot c - 1 does nothing. The message is always queued before the certificate that it completes.
Code: `mod.rs:589-611` (`cast`).

**CS-6.** When `vote_refresh` has passed since the last vote was cast or refreshed, then up to two votes are sent once more, without repeats: the own vote for the certified cap, if there is one and it is not the latest vote, and then the latest vote.
The latest vote is the one with the highest cap, also if it was an echo.
The own vote for the certified cap can come from CS-4, CS-12 or CS-13. A validator that was anchored above the certified cap usually has no vote there to send again.
Code: `mod.rs:1322-1347`. Test: `a_refresh_sends_the_vote_at_the_certified_cap_and_the_latest`.

### Counting

**CS-7.** When a `ChainVote` arrives, then it is dropped without a log line if its cap is 0, there is no validator table for slot cap - 1, or the sender is not a validator of that slot. Otherwise it is counted (CS-8). Unless CS-8 drops it, the certificate is checked first (CS-9), and then the echo (CS-11). These checks also run, without the new vote, if the new vote was removed at once by the limit of CS-8.
A vote is accepted for any cap, however high.
Code: `mod.rs:548-565` (`on_vote`).

**CS-8.** When a validator's vote is counted, then:

- a cap below the vote floor is dropped;
- the first vote per validator and cap stands. A later one is dropped, whether its hash is the same or not;
- if the validator now has more than `max_votes_per_validator` votes, its votes with the lowest caps are removed. This can be the new vote. A removed cap can be voted again, with any hash.

A validator can only push out its own votes.
Votes for a cap are weighed with the validator table of slot cap - 1. Two exceptions are in CS-15.
Code: `quorum.rs:130-167` (`insert`). Tests: `a_validator_votes_once_per_cap_within_its_bound` (`quorum.rs`), `a_vote_per_open_slot_does_not_evict_the_one_at_the_certified_cap`, `certs_and_echoes_weigh_stake_not_count`.

**CS-9.** When a counted vote gives its cap and hash a strong quorum, and the cap is above the certified cap, then the certified cap becomes this cap, `ChainCert` is emitted with the vote and its voters, and old votes are removed (CS-10).
The certificate does not need an own vote, and it is not compared with the own chain: it also forms for a cap above the chain tip, and for a hash that differs from the own one. The difference is only logged if this vote then goes through CS-13.
A certificate is a local count without signatures. It is never sent.
**A certificate does not show that a strong quorum holds the chain.** Validators above their own tip echo a weak quorum unchecked (CS-12), and these echoes count. Example with four validators of equal stake: one correct validator holds slots 0 to 5 and votes for cap 6, and one faulty validator votes the same. The two other validators hold nothing, echo, and certify cap 6 (probe). Cadence then closes the slots, and the two must pull them from the one holder.
Code: `mod.rs:613-621` (`check_cert`). Tests: `a_chain_cert_forms_once_at_quorum`; `votes_at_the_span_cap_outlive_pruning_during_a_pull` has a validator that certifies caps far above its tip with its own echoes.

**CS-10.** When a certificate forms or `CapAgreed` arrives, with cap c, then all votes below the vote floor are removed, own votes included. The floor is c - `vote_window`, or the end of the running span if that is lower. The floor for the votes of others never moves down. The latest vote stays.
No other lifecycle event is used.
Code: `mod.rs:339-345, 623-633`, `quorum.rs:246-256`. Test: `votes_at_the_span_cap_outlive_pruning_during_a_pull`, for the end of the span only. No unit test of Chain Sync sends `CapAgreed`.

### Echo

**CS-11.** When a counted vote gives its cap c and hash h a weak quorum, own vote included, then this validator considers an echo: a vote of its own for (c, h), cast as in CS-5. There is no echo if this node is not a validator of slot c - 1, or if it already has an own vote for c with any hash. Otherwise exactly one of CS-12, CS-13 and CS-14 applies.
CS-9 ran before, so a vote that completed a strong quorum has already raised the certified cap.
An echo is also cast by a frozen log.
Code: `mod.rs:562-564, 568-571` (`echo`).

**CS-12 (cap above the own chain tip).** When c is above the chain tip, then the echo is cast. The hash cannot be checked, since the own chain does not reach that far.
Code: `mod.rs:572, 586`. Test: `f_plus_one_votes_are_echoed_unless_they_contradict_our_chain`.

**CS-13 (known hash).** When c is at or below the chain tip and R(c - 1) is still kept, then the echo is cast if h is equal to it. If not, an error is logged and there is no echo.
Code: `mod.rs:575-579`. Tests: `f_plus_one_votes_are_echoed_unless_they_contradict_our_chain`, `below_the_tip_only_a_hash_of_our_chain_is_echoed`.

**CS-14 (unknown hash at or below the tip).** When c is at or below the chain tip and R(c - 1) is not kept, then there is no echo.
The hash is unknown for slots below an anchor, for slots removed by retention (CS-34) or by a skipped emission (CS-37), and in a frozen log.
A certificate for a cap below an anchor can therefore lack its last vote (F-cs-echo-anchor, section 9). An uncommitted version of 2026-12-25 echoed here if c was above the certified cap; it was withdrawn.
Code: `mod.rs:580-582`. Test: `below_the_tip_only_a_hash_of_our_chain_is_echoed`.

### Pulling metablocks

**CS-15.** At the end of every call the **target** is computed: the highest cap, not above the reach, where one hash has the votes of a weak quorum. The own vote counts. If two hashes at one cap have a weak quorum, the one that is lower in byte order is used, here and in CS-24.
All caps are weighed here with the validator table of the slot at the chain tip, not with that of slot cap - 1. The function `out_of_reach` does the same; only tests call it.
Voted caps above the reach are not pulled. If no lower cap qualifies, nothing is pulled until State Sync takes over.
Code: `mod.rs:940-948`, `quorum.rs:193-213`. Tests: `a_laggard_catches_up_with_validators_at_two_caps`, `a_node_behind_by_more_than_retention_is_stranded`.

**CS-16.** When there is a target, then a pull starts, or goes on, if one of these holds:

- the target is more than `lag_threshold` slots above the chain tip;
- the target is above the chain tip, and the certified cap is above the chain tip;
- the target is above the chain tip, and a pull is already running.

The first request leaves in the same call. A frozen log also pulls, although it can never accept what it gets.
Code: `mod.rs:949-981` (`check_pull`). Tests: `a_lagging_node_pulls_metablocks_and_proposals_from_peers`, `a_certificate_above_the_tip_is_pulled_at_any_lag`; scenario `a_slot_that_a_certificate_closed_is_pulled` (`findings.rs`).

**CS-17.** When none of these holds, for example because the chain tip has reached the target, then the pull ends. Its pulled metablocks, the open requests, the order of the responders and the list of caught responders are all forgotten. An anchor that resets the log (CS-38, CS-39) ends the pull too.
Code: `mod.rs:957-962, 413-414`. Test: `an_ended_pull_leaves_nothing_to_the_next`.

**CS-18.** When a pull runs and its request time has come, then the next request time becomes now + `pull_retry` and a round of requests is prepared. The request time is checked at the end of every call, not only when the timer fires.
**Candidates** are the validators that have any vote, for any hash, at the target's cap or above, without this validator and without the caught ones. If all of them are caught, the list of caught responders is emptied and all are candidates again. Without candidates nothing is sent.
Code: `mod.rs:979-1019` (`request_metablocks`).

**CS-19.** In such a round the current responder stays if all of these hold. Otherwise it is replaced (CS-20).

- It is still a candidate.
- Its last progress (CS-23), or its selection, is less than `responder_timeout` ago.
- The chain tip is below the end of its span.
- Its tenure (section 2) has not passed since its selection.
- It keeps up. It does not if at least `responder_timeout` has passed since its selection and there are now more slots between the first missing slot and the target than there were slots from the chain tip to the target at its selection.

These limits have no timers. They are read only when a round is prepared, so with the defaults a silent responder is replaced in the round 1000 ms after its selection.
Before the check, the end of the span moves to the target if it is below the vote floor. This cannot happen in operation, because the floor stays at or below the end of the span while a pull runs (CS-10); the unit test forces it. Votes at the end of the span that are pushed out by the limit of CS-8 do not move the floor, so the span then stays as it is (probe).
Code: `mod.rs:1020-1039`. Tests: `a_trickling_responder_is_replaced_at_its_span_deadline`, `a_responder_repeating_itself_is_replaced_after_the_timeout`. No unit test was found for the last condition.

**CS-20.** When a responder is chosen, then it is the candidate whose last turn in this pull is longest ago. Candidates without a turn come first, and ties go to the lowest validator index. The same validator is chosen again if it is the only candidate.
Its span reaches from the chain tip to the target. The open requests are forgotten, and if it replaces a responder that was not blamed, all pulled metablocks are dropped.
Code: `mod.rs:1040-1064`. Tests: `colluders_cannot_keep_the_only_holder_from_being_asked`, `a_voter_that_was_away_keeps_its_place`; scenario `a_new_voter_does_not_give_a_silent_responder_another_turn` (`campaign.rs`).

**CS-21.** Then up to 4 ranges are formed: starting at the first slot from the chain tip on that is neither accepted nor pulled, each of at most `metablock_batch` slots, ending at the end of the span or at the target, whichever is lower. Only the start of a range is moved past known slots; a range can contain some.
If the last round was followed by progress, only ranges that are not open yet are requested. Otherwise all of them are requested, also those that are still open.
Each range is one `MetablockReq` to the responder. An open range without a missing slot is closed. At most 8 ranges stay open, and the oldest are dropped first.
Code: `mod.rs:1065-1124`. Test: `a_reply_after_a_retry_is_still_heard`.

**CS-22.** When a `MetablockResp` arrives, then it is dropped if there is no pull, the sender is not the current responder, or none of its slots lies in an open range. Otherwise:

- each open range that contains at least one of the slots is closed, even if other slots of it are missing in the response;
- slots outside the open ranges, below the chain tip, or at or above the reach are skipped;
- a slot with an accepted metablock is compared. If they differ, the responder is blamed (CS-25) and the whole response is dropped;
- the others are kept as pulled, not accepted, even if they are more than `metablock_batch`. A new version of a pulled slot replaces the old one.

Code: `mod.rs:810-850` (`on_metablocks`). Test: `only_the_outstanding_responder_is_heard_within_its_range`.

**CS-23.** When a response brought at least one slot that was not pulled before, then this is progress: the responder's time without progress starts again, and the next round is prepared in the same call.
Code: `mod.rs:845-856`. Test: `a_responder_repeating_itself_is_replaced_after_the_timeout`.

**CS-24.** When there are pulled metablocks and the log is not frozen, then the chain hash is computed from the chain tip on through accepted and pulled metablocks, up to the first missing slot. At every cap where a hash has a weak quorum the two hashes are compared, not only at the target.
All pulled metablocks below the highest cap that matched are accepted, marked as pulled, and chained (CS-3). Those above it wait for further slots or votes.
At the first cap that does not match, the walk ends and the responder is blamed (CS-25). What matched before stays accepted.
A strong quorum is not needed.
Code: `mod.rs:890-938` (`accept_pulled`). Tests: `pulled_batches_wait_for_a_voted_cap`, `a_pulled_chain_that_misses_the_votes_is_dropped`.

**CS-25.** When a responder is blamed, then all pulled metablocks and open requests are dropped, and it is not asked again in this pull, unless every candidate was caught (CS-18).
After a mismatch with the votes, another responder is asked in the same call if the response had brought progress. After a conflict with an accepted metablock, the request time does not change, so this can take up to `pull_retry`.
Code: `mod.rs:861-869` (`blame_responder`). Test: `one_liar_among_the_voters_is_skipped_for_the_whole_span`.

### Serving others

**CS-26.** When a `MetablockReq` arrives, then the answer has the first `metablock_batch` accepted metablocks in the range. Gaps are skipped. Commits of Cadence that are not chained yet are included; pulled metablocks that are not accepted are not. If there are none, nothing is sent.
Chain Sync serves any sender, validator or not, and has no limit on the rate. In the binary, the transport only passes on messages of nodes in the peer table, which is the configured validator list (`monad-pq-net/src/transport/sessions.rs:156-159`, `monad-pq-net/src/transport/mod.rs:174-190`, `monad-pq-node/src/config.rs:280-289`). See F-transport-auth for how little that protects today.
Code: `mod.rs:786-806` (`serve_metablocks`). Test: `only_held_data_is_served`.

**CS-27.** When a `ProposalReq` arrives, then the answer has the header and the content of that proposal id at that slot and lane, if it is known: from an emitted slot that is still kept, or from a resolution of a slot that is not emitted yet. "Invalid" is answered only for a proposal that is known to be invalid. If the id is unknown, nothing is sent.
Senders are treated as in CS-26.
Code: `mod.rs:683-708` (`serve_proposal`). Test: `only_held_data_is_served`.

### Proposals

**CS-28.** When DA resolves a proposal, then its header and content are kept if the slot is not below the emit tip, whether or not a metablock for the slot is known. The first resolution per proposal id stands. One lane can have several ids.
Code: `mod.rs:504-523` (`resolve`).

**CS-29.** When `proposal_timeout` has passed since a slot was chained, and the slot is below the emit tip + `proposal_window`, then a `ProposalReq` for each included lane without a resolution is sent to all other validators of the slot. This repeats every `proposal_timeout` until the slot is emitted.
A slot further up waits. If its time has passed when the window reaches it, it is due at once.
Code: `mod.rs:1127-1150, 1249-1263, 1311-1321`. Test: `a_lagging_node_pulls_metablocks_and_proposals_from_peers`.

**CS-30.** When a `ProposalResp` arrives, then it is used only if the slot is at or above the emit tip and below the emit tip + `proposal_window`, the accepted metablock of the slot includes this id in this lane, the id has no resolution yet, the sender is a validator of the slot, and no earlier answer of this sender for the lane failed a check. The code does not require that this validator asked.
Code: `mod.rs:712-740` (`on_proposal`).

**CS-31.** When the response has content, then the header must name this slot and lane and carry a valid signature of the lane's proposer, the length must match, and encoding the content again must give the same proposal id. One such response is enough. The encoding is repeated with a placeholder key derived from the proposer's node id; only the ids are compared, so the new signature does not matter. If a check fails, later answers of this sender for this lane are ignored.
For the simulation-only "hollow" schemes the encoding cannot be repeated. There a weak quorum must send the same content.
Code: `mod.rs:742-769`, `monad-pq-da/src/lib.rs:233-276`. Tests: `one_response_matching_its_header_resolves_a_proposal`, `a_response_not_matching_its_header_is_dropped_and_another_heard`.

**CS-32.** When the response says "invalid", then the header is checked in the same way. The proposal counts as invalid once a weak quorum has said so.
Code: `mod.rs:771-783`. Tests: `an_invalid_proposal_needs_f_plus_one_matching_responses`, `a_none_under_a_forged_header_does_not_count`.

### Delivery and retention

**CS-33.** When the slot at the emit tip is chained and every included lane has a resolution, then `BlockEntry` is emitted and the emit tip moves up by one. This repeats until a proposal is missing.
The entry has the metablock, one proposal per lane, and the chain hash. The proposal is `None` both for an excluded lane and for an invalid proposal; the metablock tells them apart.
New blocks leave in slot order without gaps, except where an anchor moves the tips.
A block can leave again: as it was, after CS-36 and CS-44; and for a slot above a downward anchor (CS-38, CS-39), once it is chained anew. After CS-38 its content or chain hash can then differ, and after CS-39 its chain hash, if the anchor carries another hash. The second emission after a downward anchor was shown by a probe. Section 1 says what the router does with such blocks.
Code: `mod.rs:1153-1199` (`emit_ready`). Test: `entries_are_emitted_in_slot_order_whatever_the_input_order`.

**CS-34.** When the emit tip moves, then slots more than `retention` below it are removed from memory and from the store. While the emission waits for a proposal, nothing is removed.
Code: `mod.rs:1201-1216` (`prune_log`). Test: `retention_bounds_the_log_and_its_store`.

### Anchors

**CS-35.** When an anchor for slot a with hash h arrives, and the log is not frozen, then h is compared with the own chain. If R(a) is kept, the two must be equal. Otherwise, if R(a + 1) is kept, it is computed from h and must be equal. If neither is kept, the result is "unknown". Exactly one of CS-36 to CS-39 follows. For a frozen log nothing is compared and CS-39 applies.
The field `certified` changes only the text of a log line.
Code: `mod.rs:349-386`.

**CS-36 (on the own chain, not above the emission).** When h matches and a + 1 is below the emit tip, then the kept blocks from a + 1 on are emitted again, and nothing else changes. If a + 1 is the emit tip, nothing happens.
Code: `mod.rs:367-368, 430-441`. Test: `a_stale_anchor_reemits_the_entries_after_it`.

**CS-37 (on the own chain, above the emission).** When h matches and a + 1 is above the emit tip, then the emit tip becomes a + 1. Everything below is removed, from the store too. The chain tip and the pull stay. The blocks that were skipped are never emitted.
Code: `mod.rs:370, 445-463`. Test: `an_anchor_on_our_chain_fast_forwards_a_stuck_emission`.

**CS-38 (off the own chain).** When h does not match, then an error is logged and the log starts anew. Both tips become a + 1 and the hash at the tip becomes h. All accepted metablocks, hashes and emitted slots, the pulled metablocks and the pull are dropped, and the whole store is cleared. Own votes from cap a + 1 on are withdrawn, also from the count, so these caps can be voted again with another hash.
In the same call CS-4 votes for cap a + 1 with hash h. At that moment the validator holds no metablock, and its store is empty.
Proposals that were resolved for slots from a + 1 on stay, and so do the proposal timers of these slots. A slot that is chained later keeps its old timer, so its proposals can be requested before `proposal_timeout` has passed.
All this also happens for an anchor that is not certified, that is, when the validator's own Ledger disagrees with its log.
Code: `mod.rs:371-425, 880-882`. Test: `an_anchor_off_our_chain_resets_the_log`, including the vote. The kept proposals and timers were shown by a probe.

**CS-39 (unknown hash, or frozen log).** When the log is not frozen, the result is "unknown", and a + 1 is the emit tip, then nothing happens. The hash is not checked in this case.
When the result is "unknown" for any other a, or the log is frozen, both tips become a + 1, the hash at the tip becomes h, and the log is no longer frozen. Accepted metablocks from a + 1 on stay and are chained next. Hashes, emitted slots, pulled metablocks and the pull are dropped. Records below a + 1 are removed from the store. Resolved proposals and timers from a + 1 on stay, as in CS-38.
Own votes stay as well, unlike in CS-38. If there is none for the cap at the chain tip, CS-4 votes in the same call, for cap a + 1 with hash h if nothing was chained on top. No metablock below a + 1 is held or stored then (probe). If there is an own vote for that cap with another hash, for example an echo, the validator cannot vote for the hash of its new chain (probe).
This rule can also move the tips down, if the anchor is below everything that is kept.
Code: `mod.rs:383-425`. Tests: `an_anchor_resets_the_log_which_then_emits_from_the_slot_after_it`, `a_stale_anchor_below_the_retained_log_restarts_there`, `the_log_resumes_after_an_anchor`. No unit test was found for "unknown" with a + 1 at the emit tip.

After every anchor the counted votes of others, the vote floor and the certified cap stay as they were.

### Order, time, epoch and restart

**CS-40.** When a new epoch handle arrives, then all collected answers for proposals are dropped. If its validators or stakes differ from those of the old handle, all counted votes are dropped as well and the own votes are counted again, without a check for a certificate. The votes of others come back only when they are sent again. A running pull then usually ends, because there is no target.
Only the tables of the first slot of the two handles are compared. Without a handle nothing is voted, counted or pulled.
Code: `mod.rs:635-656`, `quorum.rs:32-46`. Tests: `a_swapped_table_does_not_reweigh_stored_votes`, `an_epoch_update_restarts_the_count_of_invalid_answers`.

**CS-41.** Every input is handled in this order: the input itself, with certificate and echo for a vote; CS-3 and CS-24 in turn until nothing more is accepted; the vote for the tip (CS-4); the proposal timers of newly chained slots; the emission (CS-33) and CS-34; the pull (CS-15 to CS-21); the records to write. Outputs leave in the order in which they were made.
Code: `mod.rs:1233-1245, 1272-1290` (`progress`, `handle`).

**CS-42.** When a timer fires, then the due proposal requests go first, in slot order, then the refresh of the votes (CS-6), and then the steps of CS-41 after the input.
A time that is equal to `now` counts as passed. A responder whose last progress is exactly `responder_timeout` ago is replaced.
If a message and a timer fall on the same instant, their order is not specified by the code. The driver decides (`monad-pq-node/src/async_node.rs:70-82`; the same as COND-35).
Code: `mod.rs:1296-1349` (`next_due`, `handle_due`).

**CS-43.** The time is used only for the timers of section 6 and for the limits in CS-19. No message is accepted or dropped because of the clock, and no message carries a time.

**CS-44.** When the validator restarts with stored records, then:

- the chain tip is the first slot, counted from the first record, without a chain hash. The emit tip is the first slot, counted in the same way, without stored proposals. The stored hashes are not computed again;
- all stored blocks are emitted again, in slot order, also those above a gap;
- the proposals of all accepted slots from the emit tip on are due for a request at once;
- the vote for the chain tip is cast when the epoch handle arrives, which in the node is the first input.

With an empty store the validator starts at slot 0.
Code: `mod.rs:1355-1413` (`recover`, `recovered`), `monad-pq-node/src/node.rs:300-321`. Test: `the_log_resumes_after_a_restart`.

**CS-45.** When the first stored record is not slot 0 and has no chain hash, then the log is **frozen**: nothing is chained, accepted from a pull, voted for the tip or emitted until an anchor arrives. Votes are still counted, echoed and certified, and stored metablocks are still served.
Metablocks are still requested. If the responders are silent, that is every `pull_retry`. If they answer, the whole span is fetched, kept without effect, and fetched again about every `responder_timeout`, when the responder is replaced for lack of progress (probe).
Proposals of the stored slots are also still requested, every `proposal_timeout`, within the proposal window (CS-44; probe).
Code: `mod.rs:1388-1393, 1408-1411`. Test: `an_unanchored_log_neither_chains_nor_votes`; scenario `a_crash_right_after_the_anchor_resumes_from_the_kept_stores` (`statesync.rs`).

### Pseudocode

```text
handle(now, input):
    apply(input)                      # CS-2, 7..14, 22, 23, 26..28, 30..32, 35..40
    progress(now)

handle_due(now):
    for slot in proposal_due, slot < next_emit + proposal_window, due <= now:
        request_missing_proposals(slot); proposal_due[slot] = now + proposal_timeout
    if latest_vote exists and last_vote_at + vote_refresh <= now:
        send own_votes[latest_cert] if present and latest_cert != latest_vote.cap
        send latest_vote; last_vote_at = now
    progress(now)

progress(now):
    repeat: chain_accepted() until accept_pulled() accepts nothing
    vote_tip(); arm new proposal timers; emit_ready(); check_pull(now); write records

on_vote(sender, cap, hash):
    if cap == 0 or sender not in table(cap - 1) or not count(sender, cap, hash): return
    if strong(cap, hash) and cap > latest_cert: latest_cert = cap; emit ChainCert; prune(cap)
    if weak(cap, hash) and I am a validator and no own vote at cap:
        if cap > meta_tip:                       cast(cap, hash)          # CS-12
        else if R(cap - 1) is kept:              cast if equal, else log  # CS-13

check_pull(now):
    target = highest (cap, hash) with a weak quorum, cap <= reach
    if not (target.cap > meta_tip + lag_threshold
            or target.cap > meta_tip and (latest_cert > meta_tip or pull runs)):
        forget pulled and pull; return
    if pull.next_due > now: return
    pull.next_due = now + pull_retry
    candidates = voters at or above target.cap, without me and without caught
                 (if none is left: empty caught, take all)
    if the responder may not stay (CS-19): choose the one asked longest ago, new span
    send up to 4 missing ranges: after progress only new ones, else all
```

## 6. Timers

| Timer | Starts | Starts again | Stops |
|---|---|---|---|
| Proposal request, one per slot | the slot is chained: now + `proposal_timeout`. After a restart: now | each time it fires | the slot is emitted, or an anchor at the slot or above it removes it (CS-37 to CS-39). Timers of slots above the anchor stay |
| Pull round | a pull starts: now | each round: now + `pull_retry`. Progress: now | the pull ends |
| Vote refresh | the first own vote: now + `vote_refresh` | each new own vote, echoes included, and each refresh | there is no latest vote (after CS-38) |

The proposal timers of slots at or above the emit tip + `proposal_window` do not wake the component.
Not timers, but times that are read when a round of the pull is prepared: the last progress, the selection, and the end of the tenure of the responder.
The repeats of votes are run by the network (section 3).

## 7. Guarantees and bounds

"Correct" means a validator that follows this code. The **usual assumptions** are: faulty validators hold at most floor(T/3) of the stake; senders are authenticated; the slot consensus gives all correct validators the same metablock for a slot; every anchor carries the hash of that same chain; a restarted validator gets its stored records back unchanged (the stored hashes are not computed again, CS-44); all correct validators use the same validator table for a slot (F-tally-epoch); and the hash function has no collisions. Today the second one does not hold (F-transport-auth).

Under the usual assumptions, all votes of correct validators for one cap carry the same hash. A weak quorum contains a correct vote, so an echo needs an earlier correct vote, and the first correct vote for a hash comes from an own chain. This includes unchecked echoes and votes after a restart. A restart, CS-38, or CS-10, which forgets own votes below the floor, lets a validator vote twice for a cap, but with a different hash only if one of the assumptions has already failed. The limit of CS-8 removes a vote only from the count, not from the memory of own votes.

**What a certificate shows.** Under these assumptions the hash is the right one, and at least one correct validator had it at its own chain tip. It does not show that a strong quorum, or even a second correct validator, holds the metablocks (CS-9). The first one may not hold them either, if its tip came from an anchor (CS-39).

| Guarantee | Assumption | Where it is used or tested |
|---|---|---|
| A pulled metablock is accepted only if a weak quorum voted for the chain through it. It is then the right one | none for the first sentence; the usual assumptions for the second | CS-24 |
| All correct validators emit the same block for a slot | the usual assumptions, and Data Availability gives all of them the same result for one proposal id (the same content, or "invalid"), which Chain Sync does not check | `assert_blocks_agree` in the scenarios |
| Two certificates for one cap have the same hash | the usual assumptions | not asserted here |
| At most one hash is voted per cap, as long as the own vote is remembered | none. CS-38 is the exception | CS-4, CS-11 |
| `ChainCert` caps strictly rise in a process | none | `a_chain_cert_forms_once_at_quorum` |
| A lying responder cannot get a wrong metablock accepted, and costs at most one turn per pull while another candidate is left | a weak quorum of votes that is right | `one_liar_among_the_voters_is_skipped_for_the_whole_span` |
| Any lag below 3000 slots can be pulled | peers kept `retention` slots, and the emit tip is not stuck | `the_sync_thresholds_are_checked`, `a_node_behind_by_more_than_retention_is_stranded`; scenario `a_late_validator_catches_up_by_chain_sync` |
| The vote at the certified cap is not pushed out by votes for open slots | `max_votes_per_validator` >= 2W - p + 1, with W and p from `conductor.md` | `a_vote_per_open_slot_does_not_evict_the_one_at_the_certified_cap` |
| The records in the store match the log in memory | the store applies the commands in order, and there was no downward anchor under CS-39. After one, records above it still have the old hashes and proposals that memory has dropped, until they are written again (probe) | `retention_bounds_the_log_and_its_store`, `the_log_resumes_after_an_anchor` |

## 8. Persistence and recovery

The key is the slot. The value is `LogRecord` (`mod.rs:119-129`), the RLP list `[metablock, via_sync, [chain hash], proposals]`.
Missing fields at the end are left out. A missing chain hash before present proposals would be the empty string; this component never writes that. A lane of `proposals` is the empty list if excluded, otherwise `[signed header, content]`, with the empty list as content of an invalid proposal.
Decoding fails if the proposals do not fit the metablock or the encoding is not the canonical one (`record.rs`; tests `log_records_round_trip`, `malformed_log_records_are_rejected`).

**When.** A record is written when the metablock is accepted, again when the slot is chained, and again when it is emitted. Several of these in one call give one write.
In one call the removals come before the writes (`mod.rs:1218-1231`).

**Order with outputs.** The node hands the records of a call to the store before it takes an output of that call, and it syncs the stores to disk before anything leaves the node (`monad-pq-node/src/node.rs:352-359`). Components inside the node can see an output before that sync.
A vote of CS-4 therefore leaves only after the slots that this validator committed or pulled below the cap are on disk. Slots up to an anchor are not: right after CS-38 or CS-39 the validator votes for cap a + 1 with the hash of the anchor, certified or not, with nothing on disk behind it. The anchor is not stored either. An echo has nothing behind it in any case (CS-12, CS-14).
No vote is stored.

**File.** The binary uses `<persist_dir>/chain_sync.log`. A damaged end that was never synced is dropped; any other damage stops the start (`monad-pq-node/src/persist.rs:80-150`).

**Not restored after a restart:**

- all votes, own ones and echoes included, the latest vote, the vote floor and the certified cap. A restarted validator can therefore vote for a cap again. Section 7 says when the hash can differ;
- pulled metablocks that were not accepted, and the whole pull;
- resolutions of slots that were not emitted, and the answers of others. DA or a new request must bring them again;
- the anchor itself. After an anchor the chain can resume only once a slot above it is chained and stored. With only later commits in the store, the log is frozen (CS-45). With nothing stored, it starts at slot 0. In both cases the first state that the Ledger reports sends an anchor;
- older chained records above a downward anchor (CS-39) stay in the store until they are written again. A restart before that resumes from them.

## 9. Known limits and defects

Ids refer to `docs/pq-node-api/findings.md`. Each entry was checked against the code.

| Id | Limit or defect |
|---|---|
| F-cs-unchained-restart | A validator that crashes before it chained slot 0, with a later commit already stored, comes back with a frozen log, and its empty Ledger sends no anchor. It waits until State Sync takes over. Ignored scenario: `a_validator_crashing_before_its_first_chained_slot_catches_up` (`restart.rs`). |
| F-cs-anchor-lost | The same frozen state, for any store whose first record is above slot 0 and not chained. With an empty Ledger only a lag of more than 3000 slots ends it. |
| F-cs-vote-lost | Votes are not stored. If the validator that voted at the certified cap restarts, a validator that is behind can lack a weak quorum at any single cap, and the chain can stop. Ignored scenario: `the_chain_goes_on_if_the_validator_at_the_higher_cap_restarts` (`findings.rs`). |
| F-cs-echo-anchor | A validator does not echo a cap below its anchor (CS-14), so a certificate can lack its last vote. Shown on Chain Sync alone; that a whole chain stops on it was reasoned, never run. Ignored test: `validators_around_an_anchor_certify_past_it`. |
| F-cs-echo-forged | Votes are unsigned and CS-12 echoes without a check. Whoever can send as a weak quorum of validators makes the correct validators vote for a false hash. Their echoes complete a certificate at every validator, every Cadence takes the forged cap as agreed and closes all slots below it, and no chain can be pulled that matches the hash. The chain stops at every validator, and no rule here brings it back. Safety holds in the test. Scenario, pinned as it is today: `chain_votes_forged_from_f_plus_one_senders_stop_the_chain_today` (`spoofing.rs`). |
| F-transport-auth, F-sender-auth | The transport drops messages of nodes outside the peer table (CS-26). But the session key of a node is derived from its public node number, so anyone can compute it, and the sender is not really authenticated yet (`monad-pq-net/src/transport/sessions.rs:300-306`). |
| F-cs-serial-pull | One responder is asked at a time, and each silent one costs `responder_timeout`. Validators that only echoed are candidates too, although they may hold nothing. Ignored scenario: `a_pull_does_not_wait_for_every_silent_voter` (`findings.rs`). |
| F-cs-repeated-progress | Fixed for a responder that repeats the same slots. One that sends one new slot just under every `responder_timeout` still keeps its turn until the end of its tenure. |
| F-cs-reach | Slots that all peers have removed, or that are above the reach, cannot be pulled. State Sync must take over. With other settings there can be a gap between the two, which is only warned about. |
| F-cs-vote-limit | The default was raised to 512, so the defect is gone for the default window parameters. The configuration does not check it against 2W - p + 1. |
| F-tally-epoch | The target of a pull is weighed with one validator table for all caps (CS-15), and a changed table drops the counted votes (CS-40). Neither matters while the epoch is static. |
| F-cs-frame | A `ProposalResp` longer than the transport's 512 KiB is dropped, so such a proposal cannot be pulled. The finding still describes an older, lower limit. |
| F-cap-not-replayed | Cadence does not send `CapAgreed` again after a restart. The vote floor then stays at 0 until the next certificate. |
| F-repeat-minority | A certificate ends the repeats of votes and slot messages, so a validator that was cut off depends on the refresh of CS-6 and on pulls. |
| F-da-replay | Resolutions of DA are not stored. Accepted slots that were not emitted before a crash depend on requests to peers. |
| F-instant-order | The order of a message and a timer at the same instant is not fixed (CS-42). |

These ids mark deliberate choices or fixed defects that the rules above already describe:

| Id | Choice or fix | Described in |
|---|---|---|
| F-cs-vote-point | Votes follow the chain tip, not the emitted blocks. | CS-4 |
| P-cs-f1 | A weak quorum is enough to accept pulled metablocks. | CS-24 |
| F-cs-lag-trigger, F-cs-short-lag, F-cs-anchor | When a pull starts, and which cap it aims at. | CS-15, CS-16 |
| F-cs-same-responder, F-cs-stale-pull | The order of the responders, and what an ended pull forgets. | CS-20, CS-17 |
| F-cs-repeat | Votes are sent again after their repeats ended. | CS-6 |
| F-cs-echo-above | Echoes without a check. | CS-12 |
| F-cert-local | A certificate is a local count. | CS-9 |
| F-cs-proposal-check, F-cs-none | How a pulled proposal is checked. | CS-31, CS-32 |
| F-cs-dense, F-cs-jump | No slot is skipped, except by an anchor. | CS-33, CS-35 to CS-39 |
| F-cs-path, F-cs-settle | How others learn that a slot came from a pull. | section 1 |
| F-cs-lifecycle, F-cs-persist, F-cs-recover-order, F-epoch-static | `CapAgreed` only; the records; recovery before the first input; one epoch. | CS-10, section 8, CS-44, CS-40 |

Limits found in the code that have no finding id:

- **A certificate against the own chain.** If a strong quorum votes for a hash that differs from the own one, the certificate is emitted and the own chain is kept (CS-9; probe). If the own vote for that cap is still remembered, not even a log line is written. Cadence still takes the cap. Only an anchor can correct the chain. Under the usual assumptions of section 7 this cannot happen.
- **Serving without limits.** Any node that the transport lets through (CS-26) gets metablocks and proposals as often as it asks. A small request can cause an answer of up to 512 KiB.
- **Many copies of a proposal.** A `ProposalReq` goes to all other validators, and each one that has the proposal answers with all of it. This repeats every `proposal_timeout` for up to `proposal_window` slots.
- **Repeated votes far behind.** A validator whose tip is below the vote floor (section 2) casts its vote for the tip again after each certificate and each `CapAgreed` (CS-4). Each time the refresh timer starts again (probe).
- **Frozen logs keep asking.** A frozen log requests metablocks that it cannot accept, and proposals that it cannot emit, until an anchor arrives (CS-45).
- **An echo at a very high cap.** It becomes the latest vote and stays it until an own vote has a higher cap or CS-38 withdraws it. Until then the refresh sends the vote for the own tip only if the tip is the certified cap (probe).
- **A Ledger that disagrees.** The first state of the own Ledger after boot clears the whole log if its hash does not match, without any vote of others (CS-38).
