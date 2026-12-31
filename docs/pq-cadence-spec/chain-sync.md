# Chain Sync: specification of the code

This describes what the code does. It was read from the code of 2026-12-25 and corrected for the changes since.
It takes nothing from design documents.
The Conductor, Quantum Chorus (the slot consensus) and Coda have specifications of their own, and State Sync is outside this one. Only the interfaces to them are given here.

File references without a folder, such as `mod.rs:426`, `log.rs`, `votes.rs` or `record.rs`, are in `monad-pq-sync/src/chain_sync/`. `quorum.rs`, `recent_votes.rs`, `refresher.rs` and `asking.rs` are in `monad-pq-sync/src/`, and `codec.rs` is `monad-pq-api/src/codec.rs`.
Test names without a file are in `monad-pq-sync/src/chain_sync/tests.rs`. "Scenario" means a test in `monad-pq-node/tests/scenarios/`.

## 1. Purpose and boundary

Every slot ends with one **metablock**: a list with one entry per lane, where a lane is the position of one proposer in the slot. An entry is either the id of an included proposal or "excluded".
Chain Sync runs inside each validator and does five things:

- it keeps a **log** of block entries: for each slot in order, the metablock, the bytes of each included proposal, and the chain hash;
- it votes for the end of its log, and from the recent votes of all validators it derives the agreed head, `CapAgreed` and the holders of each slot. It stores none of them;
- it fetches from holders the metablocks and proposals that this validator misses;
- it hands each block entry to the Ledger, in slot order;
- it serves its log to others.

These terms are used throughout:

- **Cap**: a slot number that stands for "every slot strictly below this one".
- **Chain prefix** (`ChainPrefix { cap, hash }`): the chain below a cap. Its hash is R(cap - 1) (CS-1).
- **Log**: the block entries that this validator holds, one per slot without a gap, from its floor up to its log end.
- **Floor** (`held_from`): the first slot of the log. The prefix at the floor is known even when the log is empty.
- **Log end**: the prefix through the last entry of the log, or the floor prefix if the log is empty.
- **Pending slot**: a slot at or above the log end with a final metablock, from Cadence or pulled, whose block entry is not in the log yet.
- **Next**: the first slot after the log end and after the pending slots that follow it without a gap.
- **Vote**: `ChainVote { prefix, held_from }`, the log end and the floor of a validator. The **latest vote** of a validator is its highest prefix among its recent votes, with the floor that came with that prefix.
- **Weak quorum**: validators with more than floor(T/3) of the total stake T. **Strong quorum**: validators with more than floor(2T/3) (`quorum.rs:68-76`). With four validators of equal stake these are two and three validators.
- **Agreed prefix**: a prefix that a weak quorum has among its recent votes, or the prefix of a cert. **Agreed head**: the highest agreed prefix.
- **Holder** of a slot range: a validator whose latest vote has a floor at or below the start of the range and a cap at or above its end. **Non-holder** of a slot: a validator whose latest vote does not hold that slot. A validator without a vote is neither.
- **Overdue slot**: a slot that Cadence never opened here, or whose deadline passed `pull_after` ago.
- **Pull**: the fetch of the metablocks from a start to an agreed target. **Ask**: one request to one holder.
- **Restart**: the log becomes empty at the agreed head (CS-24).

| Neighbour | Taken from it | Given to it |
|---|---|---|
| Cadence | `Commit(slot, metablock)`, and the lifecycle event `Opened`, the deadline of a slot. `Halted` is ignored | nothing directly |
| Every reader of lifecycle events, Cadence included | nothing. Chain Sync gets its own `CapAgreed` back and ignores it | `CapAgreed { cap }` |
| Data Availability (DA) | `Resolved(scope, header, bytes)`, for valid proposals only | nothing |
| Network | messages with the sender's node id | messages to send |
| State Sync | the lifecycle event `ExecAgreed`, the bound of the trim | `BlockFloor(slot)`: no block entry below this slot is held or will be fetched |
| Ledger | nothing | `BlockEntry { slot, entries, proposals, chain_hash }` |
| Epoch | a handle with the validator table of each slot | nothing |
| Store | the records, at start | records to write |

The input `Cert(ChainCert { prefix })` exists, but no component of the node sends it (F-cert-local).

The router (`monad-pq-node/src/router.rs`) connects them:

- A `Commit` of Cadence goes to Proposing first, then to Chain Sync (249-260). The router notes the slot as committed (140-142).
- `CapAgreed` goes to every reader of lifecycle events, in this order: Network, Cadence, DA, Proposing, Chain Sync itself, Epoch and the node's recorder (265-282, 344). `ExecAgreed` of State Sync reaches Chain Sync the same way. Cadence then closes the slots below the cap (COND-29 in `conductor.md`).
- `BlockFloor` goes to State Sync. The router forgets the committed slots below the floor (151, 346-348).
- Every `BlockEntry` goes to the Ledger and to the recorder. Proposing is told that the slot is final, with the path `ChainSync`, if no `Commit` was noted for it. The router then forgets the committed slots up to the entry's slot (114-130, 149, 349-355). After a restart the stored entries leave again (CS-32), and are recorded and settled again.
- DA's `Resolved` reaches Chain Sync only for a valid proposal (291-301). Test: `only_a_valid_resolved_proposal_reaches_chain_sync` (`router.rs`).

**Who serves what.** Chain Sync serves metablocks and proposals from its log. State Sync serves only execution state.
DA keeps the chunks of a slot until `CapAgreed` is more than 10 slots above it. After that only Chain Sync serves the proposal (F-da-keep, `monad-pq-da/src/lib.rs:47-49`).
State Sync votes for the last executed state of the Ledger, and keeps the recent state votes of each validator as Chain Sync keeps chain votes. Its `ExecAgreed` has the highest cap that the latest state votes of a strong quorum reach (`monad-pq-sync/src/state_sync/mod.rs:246-257`).
State Sync downloads a state while the executed cap of the Ledger is below the floor of Chain Sync. It waits until the agreed state, one that a weak quorum voted exactly or a cert, has a cap at or above the floor. Then it asks one random voter of that state at a time, and gives the state to the Ledger. A node serves only the states among its own recent votes (`monad-pq-sync/src/state_sync/mod.rs:151-244`, F-ss-floor, F-ss-serve).
The Ledger keeps every block entry at or above its executed cap. It takes a state only if the state is ahead of that cap, then drops the kept entries below the new cap and executes the kept entries above it (`monad-pq-ledger/src/lib.rs:57-95`).

## 2. Parameters and thresholds

| Meaning | Name in `ChainSyncConfig` | Default | Key in `[pq.chain_sync]` |
|---|---|---|---|
| Block entries kept below the log end for serving, unless `ExecAgreed` is lower | `keep` | 4000 | `keep` |
| Time between two sends of the same vote | `vote_refresh` | 2 Delta | `vote_refresh_ms` |
| Highest prefixes kept for each validator | `recent_votes` | 32 | `recent_votes` |
| Time after the deadline of a slot from which it is overdue | `pull_after` | 10 Delta | `pull_after_ms` |
| Time that an ask waits for its answer | `request_timeout` | 10 Delta | `request_timeout_ms` |
| Most proposal asks open at once | `max_proposal_requests` | 16 | `max_proposal_requests` |

Delta is `[cadence].delta`, 150 ms by default, so the defaults are 300 ms and 1.5 s.
Code: `monad-pq-api/src/chain_sync.rs:124-151`, `monad-pq-node/src/config.rs:206-219, 307-317`. An unknown key in the section is an error. `[cadence].lag_threshold` is a different, unused parameter. Only `keep` and the refresh interval come from the design. The others are guesses for a simulation to tune (F-cs-defaults).

**Checks at the start of the binary** (`Config::validate`, `monad-pq-node/src/config.rs:122-140`; test `the_chain_sync_bounds_are_checked` there). A zero `keep`, `recent_votes`, `max_proposal_requests` or duration is refused. A `[proposal].max_payload_bytes` above 400 KiB is refused too (`config.rs:158-166`; test `a_payload_limit_above_the_largest_valid_proposal_is_refused`). Tests that build a node directly skip the checks.
The node limits its own proposals to 400 KiB (`monad-pq-node/src/node.rs:206-211`), and DA treats a larger proposal as invalid (F-proposal-size).
Not checked: whether `recent_votes` is large enough for the Conductor's window parameters (F-cs-vote-limit).

Formulas:

- **Overdue**: slot s is overdue at time t if no deadline of s is known, or t >= deadline(s) + `pull_after` (`mod.rs:153-158`).
- **Bound of the trim** = min(log end cap - `keep`, the cap of the last `ExecAgreed`), at least 0 (`mod.rs:483-495`).
- **Reach of slot s** = the highest cap among the latest votes of the holders of s (`votes.rs:126-135`).

## 3. Messages

All messages are RLP lists whose first item is a tag (`codec.rs:94-180`). The transport adds the kind byte 5 for Chain Sync (`monad-pq-net/src/wire.rs:46`).

| Message | Encoding | Recipients | Sent when |
|---|---|---|---|
| `Vote(ChainVote { prefix, held_from })` | `[1, [[cap, [hash]], held_from]]` | all other validators of the table at the log end | CS-7, CS-8 |
| `ProposalReq { scope, pid }` | `[2, [slot, lane], pid]` | one holder of the slot | CS-22 |
| `ProposalResp { scope, header, bytes }` | `[3, [slot, lane], signed header, bytes]` | the node that asked | CS-26 |
| `MetablockReq { slots }` | `[4, start, end]`, end not included | one holder of the range | CS-17 |
| `MetablockResp { prior, metablocks }` | `[5, [cap, [hash]], [metablock, ...]]` | the node that asked | CS-25 |

- Hashes and proposal ids are 32 bytes. A chain hash is encoded as a list with one item, a proposal id as a plain byte string.
- `prior` is the prefix of the sender at the start of the requested range.
- A metablock is a list of 1 to 5 entries: the proposal id, or the empty string for an excluded lane.
- `bytes` is the proposal itself. An empty proposal is the empty string. There is no message for an invalid proposal.
- A signed header is `[[scheme, [slot, lane], length, root], signature]`. The signature is a byte string over the proposal id. The proposal id is blake3(tag P || seed || root), and the seed is blake3(tag S || scheme, 1 byte || slot, 8 bytes || lane, 1 byte || length, 3 bytes), with numbers in little-endian order. The signature is not part of the id. The tags are the constants `PROPOSAL_TAG` and `SEED_TAG` (`monad-mcp-common/src/stub.rs:514-515, 610-756`).
- Decoding fails for an unknown tag, extra bytes, a request with start above end, a response without its prior, a lane of 5 or more, slot 2^64 - 1, a metablock with no or more than 5 entries, an unknown scheme, and a proposal length of 0 or of 2^24 and more. The network drops such a message with a debug log line (`monad-pq-net/src/network.rs:116-128`). Tests: `chain_sync_messages_roundtrip`, `malformed_messages_are_rejected` (`codec.rs`).
- A request with start equal to end decodes, and gets no answer.
- The transport splits messages of up to 512 KiB and drops longer ones (`monad-pq-net/src/wire.rs:77`). A response with about 3000 full metablocks of 5 lanes still fits (codec test `a_metablock_response_of_3000_full_slots_fits_one_message`).

**Signatures.** No message of Chain Sync is signed. The only signature is that of the proposer in the header inside a `ProposalResp`.
The sender is the node id that the transport reports (see F-transport-auth in section 9).

**Own copy.** The vote goes to the other validators only, so the network loops nothing back (`mod.rs:689-696`).

**Repeats.** No message of Chain Sync is repeated by the network: each one goes out with the default delivery contract, which sends it once. The vote is sent again by the refresh of CS-8. Requests that get no answer are asked again of another holder (CS-17, CS-20, CS-22).

## 4. State

| State | Content | Bound | Stored |
|---|---|---|---|
| `log` | the prefix at the floor, and the entries from the floor up to the log end | `keep` entries below the log end, or fewer if `ExecAgreed` is lower | yes |
| `pending` | the final metablocks of slots at or above the log end, and whether each was pulled | none of its own | no |
| `proposals` | valid proposals of slots at or above the log end, with their headers. A lane can have several proposal ids | none of its own | only once in the log |
| `deadlines`, `overdue_at` | the deadlines of opened slots at or above the log end, and the times at which slots become overdue | | no |
| `votes` | the highest prefixes of each validator, the floor of its latest vote, and the highest cert | `recent_votes` prefixes for each validator | no |
| `exec_agreed` | the cap of the last `ExecAgreed` | | no |
| `cap_announced` | the cap of the last `CapAgreed` emitted | | no |
| `refresher` | the last vote sent, and when it was sent | | no |
| `metablock_pull` | start, target, the open ask and the holders that failed | one | no |
| `proposal_pulls` | for each lane: the open ask and the holders that failed | `max_proposal_requests` open asks | no |
| `rng` | the generator that chooses the holder to ask. The node gives it a stream of its own generator | | no |

Commits of Cadence are kept at any distance above the log end, so `pending` has no upper bound of its own.
The struct is at `mod.rs:69-95`.

## 5. Rules

### Chain prefixes and the log

**CS-1.** When a metablock for slot s extends the prefix (s, h), then the new prefix is (s + 1, keccak256(h || keccak256(RLP(metablock)))). The prefix of genesis is (0, 32 zero bytes), so R(s) is the hash of the prefix with cap s + 1.
Prefixes compare by cap first and then by the bytes of the hash.
Code: `monad-pq-api/src/chain_sync.rs:34-53`. Tests: `a_prefix_extends_by_the_hash_of_the_metablock`, `the_metablock_hash_is_pinned`, `a_chain_prefix_orders_by_its_cap_first` (`codec.rs`).

**CS-2.** When Chain Sync is built, then its log is empty at the start prefix that the node gives it, and its first output is `BlockFloor(start cap)`. The node gives it the prefix of genesis.
Entry i of the log is slot floor + i. Each entry has the metablock, the proposal with its header for exactly each included lane, and the prefix through the slot.
Code: `mod.rs:99-120`, `log.rs:41-135`, `monad-pq-node/src/node.rs:237`. Test: `a_node_starts_with_a_floor_at_its_start`.

### Inputs

**CS-3.** When Cadence commits a metablock for slot s:

- if s is at or above the log end and s is pending, nothing changes. If the two metablocks differ, an error is logged and the first one stays;
- otherwise, if s is at or above the log end, s becomes pending, however far above the log end it is;
- otherwise, if the log holds s and its metablock differs, an error is logged. The log does not change.

Code: `mod.rs:193-217`.

**CS-4.** When DA resolves a valid proposal for a slot at or above the log end, then its header and bytes are kept, whether or not the slot is pending. The first resolution per proposal id stands. If a pending slot needs this proposal id at this lane, then the ask for that lane ends. A resolution below the log end is dropped.
Code: `mod.rs:219-237`.

**CS-5.** When a lifecycle event arrives, then:

- `Opened` for a slot at or above the log end keeps the deadline of the slot, and sets a wake for the time at which the slot becomes overdue;
- `ExecAgreed` raises the cap that bounds the trim (CS-27);
- `Halted` and `CapAgreed` change nothing.

Code: `mod.rs:179-191`.

### Emission

**CS-6.** When the slot at the log end is pending and every included lane has a kept proposal with the proposal id of the metablock, then the entry is appended to the log, written to the store, and emitted as `BlockEntry`. This repeats until a slot is missing. Then the pending slots, kept proposals, proposal asks and deadlines below the new log end are forgotten.
A `BlockEntry` has the metablock, the bytes of exactly the included lanes, and the chain hash R(slot).
Entries leave in slot order without gaps, except where a restart moves the floor (CS-24).
Code: `mod.rs:426-480`, `log.rs:158-189`. Tests: `entries_are_emitted_in_slot_order_with_the_bytes_of_each_included_lane`, `pulled_metablocks_and_proposals_become_block_entries`.

### Own vote

**CS-7.** When a call ends, an epoch handle is known, and the vote (log end, floor) differs from the last vote sent, then the vote is sent to all other validators of the table at the log end, the refresh timer starts again, and the vote is recorded as this validator's own (CS-9). If the latest prefix of this validator changed, `CapAgreed` is checked (CS-12).
The vote therefore moves only when an entry is emitted, at a trim, or at a restart. It does not wait for anything else (F-cs-vote-point). A node that is not a validator sends its vote to all validators, and they drop it.
Code: `mod.rs:667-696`. Test: `the_own_vote_goes_to_the_other_validators_and_is_refreshed`.

**CS-8.** When `vote_refresh` has passed since the last send of the vote, then the same vote is sent again, once, and the refresh timer starts again. Only the latest vote is sent again (F-cs-repeat).
Code: `refresher.rs:43-59`, `mod.rs:682-687`. Test: `the_latest_position_is_sent_again_each_interval_after_the_last_send` (`refresher.rs`).

### Votes and what they show

**CS-9.** When a `Vote` arrives, then it is dropped without a log line if there is no epoch handle or the sender is not in the validator table at the log end. Otherwise its prefix is recorded among the recent votes of the sender (CS-10). If the prefix is then the latest of the sender, its floor is kept: it replaces the kept floor when the latest prefix changed, and otherwise only a higher floor replaces it. A vote below the latest prefix leaves the floor as it is. Then CS-21 runs. If the latest prefix of the sender changed, `CapAgreed` is checked (CS-12).
A vote is accepted for any cap, however high.
Code: `mod.rs:263-275`, `votes.rs:44-58`. Tests: `a_late_vote_does_not_lower_held_from`, `a_vote_that_arrives_after_a_higher_one_does_not_end_the_pull`.

**CS-10.** When a prefix of a validator is recorded, then:

- if it is one of the kept prefixes of that validator, nothing changes;
- otherwise it is added, and if more than `recent_votes` prefixes are kept, the lowest is dropped. That can be the new one.

The latest vote of a validator is its highest kept prefix, with the floor of CS-9. A vote that the network delivers after a higher one stays below it, and still counts toward an agreed prefix (CS-11).
Code: `recent_votes.rs:25-72`. Tests: `a_validator_keeps_its_highest_depth_votes_and_the_highest_is_the_latest`, `a_vote_that_arrives_after_a_higher_one_stays_below_it` (`recent_votes.rs`).

**CS-11.** A prefix is **agreed** when the validators that have it among their recent votes are a weak quorum, or when it is the prefix of the highest cert received. The **agreed head** is the highest agreed prefix.
Counts weigh the validators of the table at the log end. Hashes are compared exactly.
Code: `recent_votes.rs:96-127`, `votes.rs:64-71`. Tests: `the_agreed_point_is_the_highest_that_more_than_a_third_voted_exactly`, `stake_not_count_decides` (`recent_votes.rs`), `the_agreed_head_and_cap_agreed_come_from_recent_votes`.

**CS-12.** When `CapAgreed` is checked, then its cap is the highest cap c such that the validators whose latest vote has a cap of at least c are a strong quorum. The own vote counts. Hashes are not compared. If c is above the cap of the last `CapAgreed` of this process, `CapAgreed { cap: c }` is emitted.
It is checked when an epoch handle arrives, when the latest vote of a validator changes, and when the own vote changes.
Code: `recent_votes.rs:131-151`, `votes.rs:86-89`, `mod.rs:504-514`. Tests: `two_thirds_reach_the_point_of_their_lowest_latest_vote` (`recent_votes.rs`), `the_agreed_head_and_cap_agreed_come_from_recent_votes`.

**CS-13.** A validator **holds** the slots from a to b - 1 when its latest vote has a floor at or below a and a cap at or above b. A validator is a **non-holder** of slot s when it has a latest vote and that vote does not hold s. A validator behind s is therefore a non-holder.
Code: `votes.rs:92-148`.

**CS-14.** When a `Cert` arrives, then its prefix is kept if it is higher than the one kept. It counts as agreed (CS-11). No component of the node sends one.
Code: `mod.rs:725`, `votes.rs:60-62`.

### Pulling metablocks

**CS-15.** When the end of a call checks the pull and a pull runs whose target cap is at or below next, then the pull ends.
Code: `mod.rs:518-529`.

**CS-16.** When no pull runs and next is overdue, then the **target** is computed: the highest agreed prefix with a cap above next and at most the reach of next (section 2), or the cert if its cap lies in that interval. Without a holder of next there is no reach. If there is no target, no pull opens. Otherwise a pull opens from next to the target. It keeps its start and target until it ends.
A slot that Cadence never opened here is overdue at once, so it is pulled at any distance (F-cs-dense, F-cs-short-lag).
Code: `mod.rs:518-542`, `votes.rs:75-83`. Tests: `a_slot_is_pulled_only_once_it_is_overdue`, `a_pull_targets_the_highest_agreed_prefix_that_a_holder_reaches`, `a_cert_above_the_log_end_is_pulled_once_the_slot_is_overdue`; scenario `findings::a_slot_that_a_certificate_closed_is_pulled`.

**CS-17.** When a pull runs and no ask is open, then a holder of the slots from the start to the target cap is chosen at random among those that did not fail in this pull, and asked with `MetablockReq { start..target cap }`. Each ask names the same range. A next that moves does not change it. If no holder is left, the pull ends.
Code: `mod.rs:546-564`, `asking.rs:34-45`. Tests: `a_moving_next_does_not_send_a_second_request`, `colluders_cannot_keep_the_only_holder_from_being_asked`, `a_voter_that_was_away_keeps_its_place`; scenario `campaign::a_new_voter_does_not_give_a_silent_responder_another_turn`.

**CS-18.** When a pull ends, then its open ask and its failed holders are forgotten. A pull ends by CS-15, by CS-17 and at a restart (CS-24).
Code: `mod.rs:521-523, 554-558, 593`. Test: `an_ended_pull_leaves_nothing_to_the_next`.

**CS-19.** When a `MetablockResp { prior, metablocks }` arrives, from any sender, then it is accepted if both hold:

- `prior` is this validator's own prefix at its cap: from the log, or from the log end through pending slots without a gap;
- the prefix that results from `prior` and the metablocks (CS-1) is the target of the running pull, or an agreed prefix.

If it is accepted, then each metablock of a slot at or above next becomes pending and is marked as pulled. If it is not, then the sender fails, if it is the holder asked (CS-21). An accepted answer leaves the ask open. If the answer ended short of the target, the ask fails at its timeout.
Code: `mod.rs:310-349`. Tests: `a_metablock_response_with_a_wrong_prior_fails_its_sender`, `a_metablock_response_that_does_not_fold_to_the_head_fails_its_sender`, `a_late_answer_to_the_first_ask_of_a_pull_is_accepted_after_the_head_moved`, `a_holder_that_repeats_a_headless_answer_is_replaced_at_once`.

**CS-20.** When `request_timeout` has passed since an ask, metablock or proposal, and it is still open, then the holder asked fails.
Code: `asking.rs:73-85`, `mod.rs:773-783`. Test: `a_request_without_an_answer_fails_after_the_timeout`.

**CS-21.** When a holder fails, then it is not asked again in this pull or for this lane, and the ask is no longer open. A holder fails on a wrong answer (CS-19, CS-23), at the timeout (CS-20), and as soon as a recorded vote shows that its latest vote no longer holds what it was asked: the range of the pull, or the slot of the proposal.
Code: `asking.rs:56-71`, `mod.rs:279-289`. Tests: `a_metablock_request_fails_when_the_asked_validator_no_longer_holds_its_start`, `a_proposal_request_fails_when_the_asked_validator_no_longer_holds_its_slot`.

### Pulling proposals

**CS-22.** When a call ends, then the pending slots are visited in slot order. A slot qualifies if it was pulled or is overdue, and if it has a holder or is the log end. For each included lane of a qualifying slot that has no kept proposal with its id and no open ask, a holder of the slot is chosen at random among those that did not fail for that lane, and asked with `ProposalReq { scope, pid }`. At most `max_proposal_requests` asks are open at once. If no holder is left for a lane, its ask ends and its failed holders are forgotten.
Code: `mod.rs:600-665`. Tests: `a_slot_proposal_from_a_peer_is_pulled_once_overdue`, `pulled_metablocks_and_proposals_become_block_entries`.

**CS-23.** When a `ProposalResp { scope, header, bytes }` arrives, from any sender, then it is used only if a pending slot needs a proposal id at that lane that is not kept. It is accepted if the header hashes to that id and `check_proposal` matches: the header names this slot and lane and carries a valid signature of the lane's proposer, the bytes are at most 400 KiB (`MAX_PROPOSAL_LEN`), the header has the length of the bytes, and encoding the bytes again gives the same proposal id. The encoding is repeated with a placeholder key derived from the proposer's node id. Only the ids are compared, so the new signature does not matter. This holds for the simulation-only hollow schemes too.
If it is accepted, the proposal is kept and the ask of the lane ends (CS-4). If it is not, the sender fails, if it is the holder asked for that lane.
Code: `mod.rs:371-409`, `monad-pq-da/src/lib.rs:256-284`. Tests: `a_proposal_response_with_another_header_fails_its_sender`, `a_proposal_response_whose_bytes_do_not_re_encode_fails_its_sender`, `an_unasked_response_counts_only_if_it_is_valid_and_needed`; `a_hollow_header_matches_only_its_bytes`, `a_pulled_proposal_over_the_size_limit_does_not_match` (`monad-pq-da/src/tests.rs`).

### Restart

**CS-24.** A fetch of the log end **failed** in a call when one of these happened:

- no pull could open while next was the log end;
- a pull from the log end ended because no holder was left;
- an ask for a lane of the pending slot at the log end ended because no holder was left.

A slot without any holder ends its ask at once.
When a fetch of the log end failed, then the log restarts if all of these hold:

- the slot at the log end is overdue;
- there is an agreed head, and its cap is above the log end;
- the non-holders of the slot at the log end have at least two-thirds of the stake, that is, the others have at most a third.

At a restart the pull ends, the floor becomes the agreed head, every entry is dropped, the store keeps only a record of the floor, and `BlockFloor(head cap)` is emitted. Pending slots at or above the head stay, and are emitted at once if they are complete (CS-6). The slots from the log end up to the head are never emitted here. State Sync must cover them with a state (section 1).
Validators without a vote block a restart, and holders that answer prevent one. A holder that claims the log end and does not answer delays the restart by one `request_timeout`.
Code: `mod.rs:411-424, 567-596`, `log.rs:191-208`. Tests: `a_log_end_without_a_holder_restarts_the_log_at_once`, `a_holder_that_does_not_answer_delays_the_restart_by_one_request_timeout`, `a_holder_of_the_log_end_that_answers_prevents_a_restart`, `a_node_that_heard_part_of_the_stake_does_not_restart`, `holders_below_the_head_block_a_restart_and_are_pulled_from`, `a_head_that_no_holder_of_the_log_end_reaches_does_not_restart_the_log`, `a_pending_log_end_that_no_validator_holds_restarts_the_log`.

### Serving others

**CS-25.** When a `MetablockReq` arrives, then the answer has the prior at the start of the range and every metablock of the range, if the log holds all of them. Otherwise, and for an empty range, nothing is sent. Pending slots are not served.
Chain Sync serves any sender, validator or not, and has no limit on the rate. In the binary, the transport only passes on messages of nodes in the peer table, which is the configured validator list (`monad-pq-net/src/transport/sessions.rs:156-159`, `monad-pq-net/src/transport/mod.rs:174-190`). See F-transport-auth for how little that protects today.
Code: `mod.rs:291-306`, `log.rs:128-156`. Test: `a_holder_serves_only_what_its_log_holds`.

**CS-26.** When a `ProposalReq` arrives, then the answer has the header and the bytes of that proposal id, if the log holds it at that slot and lane. Otherwise nothing is sent. Senders are treated as in CS-25.
Code: `mod.rs:351-368`. Test: `a_holder_serves_only_what_its_log_holds`.

### Trim

**CS-27.** When a call ends and the bound of the trim (section 2) is above the floor, then the floor rises to it: the entries below are dropped, the store forgets the records below, and `BlockFloor(bound)` is emitted. If the log is then empty, the store keeps a record of the floor.
`ExecAgreed` follows the execution of more than two-thirds of the stake, not the own one. A slower Ledger can therefore end below the floor, and State Sync then gives it a state (F-ss-floor). Scenarios: `execution::a_slow_ledger_falls_behind_the_trim_and_jumps_ahead_on_a_state`, `execution::a_global_execution_stall_stops_the_trim`.
Code: `mod.rs:483-502`, `log.rs:193-208`. Test: `the_log_is_trimmed_below_keep_and_exec_agreed`.

### Order, time, epoch and restart

**CS-28.** Every input is handled in this order: the input itself, the emission (CS-6) and the trim (CS-27). With an epoch handle, then the pull of metablocks (CS-15 to CS-17), the asks for proposals (CS-22), the restart if a fetch of the log end failed (CS-24), the own vote (CS-7) and the refresh (CS-8) follow. Outputs leave in the order in which they were made.
Code: `mod.rs:411-424, 717-729`.

**CS-29.** When a timer fires, then the overdue times up to now are dropped, the asks past their timeout fail (CS-20), and then the steps of CS-28 after the input run.
A time that is equal to `now` counts as passed.
If a message and a timer fall on the same instant, their order is not specified by the code. The driver decides (`monad-pq-node/src/async_node.rs:70-82`; the same as COND-35).
Code: `mod.rs:759-783`.

**CS-30.** When a new epoch handle arrives, then it replaces the old one. Votes are kept by node id, and every count weighs them with the table at the log end, so a new table weighs all stored votes at once. A vote from a node outside that table is dropped when it arrives (F-cs-epoch). Without a handle nothing is voted, counted, pulled or asked. Emission and trim still run.
Code: `mod.rs:122-125, 255-261`.

**CS-31.** The time is used only for the overdue slots, the timeouts of asks and the refresh. No message is accepted or dropped because of the clock, and no message carries a time.

**CS-32.** When the validator restarts with stored records, then:

- the log is rebuilt from the lowest record. Its slot and hash are the floor. Then each record, the lowest included, is appended while its slot is the log end, its hash is the hash of the log end, and it holds an entry. Records after the first one that breaks this are ignored;
- `BlockFloor(floor)` and every rebuilt entry, as `BlockEntry`, leave again in slot order. The Ledger ignores the entries below its executed cap;
- the vote is cast when the epoch handle arrives, which in the node comes after every component recovered.

With an empty store the log starts at the start prefix (CS-2).
Code: `mod.rs:739-757`, `log.rs:90-109`, `monad-pq-node/src/node.rs:311-331`. Tests: `a_restart_recovers_the_stored_log_and_votes_its_end`, `the_store_holds_the_log_and_a_restart_leaves_the_floor_alone`, `the_recovered_log_ends_at_a_record_that_does_not_chain` (`log.rs`); scenarios `restart::a_crashed_validator_recovers_from_its_stores`, `restart::a_validator_crashing_before_its_first_chained_slot_catches_up`.

### Pseudocode

```text
handle(now, input):
    apply(input)                       # CS-3, 4, 5, 9, 14, 19, 23, 25, 26, 30
    progress(now)

handle_due(now):
    drop overdue times <= now; fail asks older than request_timeout
    progress(now)

progress(now):
    emit_ready()                       # CS-6
    trim()                             # CS-27
    if no epoch handle: return
    pull_failed = pull_metablocks(now) # CS-15 to CS-17
    ask_failed = request_proposals(now) # CS-22
    if pull_failed or ask_failed: restart_if_unheld(now)  # CS-24
    if (log end, floor) != last vote sent: send it to the others; record it
    if vote_refresh passed since the last send: send the last vote again

on_vote(sender, vote):
    if sender not in table(log end): return
    moved = record vote.prefix among the highest prefixes of sender
    if vote.prefix is the latest of sender:
        held_from[sender] = vote.held_from if moved, else max(held_from[sender], vote.held_from)
    fail every open ask whose holder no longer holds what it was asked
    if the latest prefix of sender changed: announce CapAgreed if it rose

pull_metablocks(now):
    if pull and next >= pull.target.cap: pull = none
    if no pull and overdue(next):
        target = highest agreed prefix in (next, reach(next)], or the cert there
        if none: return next == log end
        pull = (next, target)
    if pull and no open ask:
        holder = random holder of pull.start..pull.target.cap that did not fail
        if none: pull = none; return start == log end
        send MetablockReq(pull.start..pull.target.cap) to holder
    return false

on_metablocks(prior, metablocks):
    if my_prefix(prior.cap) == prior
       and fold(prior, metablocks) in {pull.target} or agreed:
        add each metablock at or above next as pending, pulled
    else: fail the sender if it is the holder asked
```

## 6. Timers

| Timer | Starts | Starts again | Stops |
|---|---|---|---|
| Overdue time, one per opened slot | `Opened` at or above the log end: deadline + `pull_after` | never | it fires |
| Ask of the metablock pull | an ask: now + `request_timeout` | each new ask | the holder fails, or the pull ends |
| Ask of a proposal, one per lane | an ask: now + `request_timeout` | each new ask | the proposal is kept, the holder fails, or the slot is emitted |
| Vote refresh | the first vote sent: now + `vote_refresh` | each new vote and each refresh | never |

A pull and the asks for proposals are also checked at the end of every call, not only when a timer fires.

## 7. Guarantees and bounds

"Correct" means a validator that follows this code. The **usual assumptions** are: faulty validators hold at most floor(T/3) of the stake; senders are authenticated; the slot consensus gives all correct validators the same metablock for a slot; DA gives all of them the same result for one proposal id; a restarted validator gets its stored records back unchanged; all correct validators weigh votes with the same validator table (F-cs-epoch); and the hash function has no collisions. Today the second one does not hold (F-transport-auth).

Under the usual assumptions, the log of a correct validator is a prefix of one chain. An entry has a metablock that Cadence committed, or a pulled one whose chain led to the target of a pull or to an agreed prefix. An agreed prefix contains the vote of a correct validator, which is a prefix of its own log. A cert is accepted as it is.

**What `CapAgreed` shows.** The latest votes of validators with more than two-thirds of the stake had a log end at or above the cap. Under the usual assumptions, correct validators with more than a third of the stake reached the cap. It does not show that they still hold the slots below it: their floors can be above them.

| Guarantee | Assumption | Where it is used or tested |
|---|---|---|
| A pulled metablock is accepted only if its chain leads from this validator's own prefix to the target or to an agreed prefix. It is then the right one | none for the first sentence; the usual assumptions for the second | CS-19 |
| A pulled proposal is the one that its metablock names | none | CS-23 |
| All correct validators emit the same block entry for a slot | the usual assumptions | `assert_blocks_agree` in the scenarios |
| `CapAgreed` caps strictly rise in a process | none | CS-12 |
| A holder that answers wrongly or not at all costs at most one ask per pull, and each holder is asked at most once in a pull | none | `colluders_cannot_keep_the_only_holder_from_being_asked`, `an_ended_pull_leaves_nothing_to_the_next` |
| The log restarts only at an agreed head, and only if no holder of the log end is left to ask and validators with at least two-thirds of the stake show that they do not hold it | none | CS-24 |
| Forged votes of f + 1 validators move no cap | the usual assumptions without the second one | scenario `spoofing::chain_votes_forged_from_f_plus_one_senders_change_nothing` |
| The records in the store match the log in memory | the store applies the commands in order | `the_store_holds_the_log_and_a_restart_leaves_the_floor_alone` |

## 8. Persistence and recovery

The key is the slot. The value is `LogRecord { prior, entry }` (`record.rs:26-39`): the hash of the log's prefix at the slot, and the metablock and proposals of the slot once the log holds it.
The RLP is `[prior]` for a floor without an entry and `[prior, metablock, lanes]` for an entry, where `prior` is a list with the 32-byte hash as its one item. A lane is `[signed header, bytes]` if included and the empty list if excluded.
Decoding fails if the proposals do not fit the metablock, by count or by proposal id, and for extra bytes (`record.rs:76-114`; test `a_stored_record_whose_proposals_do_not_fit_its_metablock_is_refused`).

**When.** A record is written when an entry is appended (CS-6). A raised floor writes `Forget { below: floor }`, and a record of the floor alone if the log is then empty (CS-24, CS-27).

**Order with outputs.** The node hands the records of a call to the store before it takes an output of that call, and it syncs the stores to disk before anything leaves the node (`monad-pq-node/src/node.rs:110-149, 362-369`). Components inside the node can see an output before that sync.
A vote therefore leaves only after the entries up to its log end, or the record of its floor, are on disk.
No vote is stored.

**File.** The binary uses `<persist_dir>/chain_sync.log`. A damaged end that was never synced is dropped. Any other damage stops the start (`monad-pq-node/src/persist.rs:80-150`).

**Not restored after a restart:**

- all votes and the cert. The validators send their votes again within `vote_refresh`;
- the cap of the last `CapAgreed`. So `CapAgreed` is emitted again for any cap above 0, and Cadence ignores a cap that is not above its own (COND-27 in `conductor.md`);
- the cap of the last `ExecAgreed`. Nothing is trimmed until the next `ExecAgreed`;
- pending slots and kept proposals. Cadence gives its commits above its agreed cap again. DA gives nothing again (F-da-replay), so the proposals of those slots are pulled;
- deadlines. Cadence emits `Opened` again for its open windows, and a slot without a known deadline is overdue at once;
- the pull and the asks;
- records above the first record that does not chain. They stay in the store until a new entry of their slot is written.

## 9. Known limits and defects

Ids refer to `docs/pq-node-api/findings.md`. Each entry was checked against the code.

| Id | Limit or defect |
|---|---|
| F-cs-repeat | Only the latest vote is sent again (CS-8). A validator that missed the votes of the moves sees one prefix of each validator. When the correct validators stop at two caps, for example when one alone emitted the last slot, no prefix is agreed. Such a laggard neither pulls nor restarts. With one validator of 4 silent, `CapAgreed` needs it, so the chain stops. Ignored tests: `a_laggard_catches_up_with_validators_at_two_caps`; scenarios `findings::a_validator_one_window_behind_two_caps_catches_up`, `findings::a_validator_windows_behind_two_caps_catches_up`, `findings::the_chain_goes_on_if_the_validator_at_the_lower_cap_restarts`, `findings::a_validator_past_the_state_sync_limit_behind_two_states_catches_up`. |
| F-cs-vote-lost | After the validator at the higher cap restarts, a validator behind agrees no prefix, and the chain stops. It looks like F-cs-repeat, but it is not traced. Ignored scenario: `findings::the_chain_goes_on_if_the_validator_at_the_higher_cap_restarts`. |
| F-cs-vote-limit | Each validator keeps the 32 highest prefixes of each other validator. A validator whose log end moved more than 32 times since a prefix that it shares with another holder has pushed that prefix out, and a laggard that hears both agrees no prefix. At W = 100 and p = 60 that is 140 moves. Ignored test: `a_vote_per_open_slot_does_not_evict_the_one_at_the_lower_cap`. With 142 recent votes it passes: `recent_votes_over_the_open_slots_keep_the_one_at_the_lower_cap`. The configuration does not check `recent_votes` against the window. |
| F-cs-serial-pull | One holder is asked at a time, and each silent one costs `request_timeout`, 1.5 s by default. Asks for proposals are the same for each lane. Ignored scenario: `findings::a_pull_does_not_wait_for_every_silent_voter`. |
| F-cs-range | One response carries the whole range of a pull. About 3000 full metablocks fit the 512 KiB of the transport. With the default `keep` of 4000, a node between about 3100 and 4000 slots behind, with full metablocks, gets no answer. Every holder it asks fails, and it restarts once validators with two-thirds of the stake show that they do not hold its log end. |
| F-cs-epoch | Every count uses the validator table at the log end (CS-30). A node far behind weighs the votes with an old table. Nothing changes while the epoch is static. |
| F-transport-auth, F-sender-auth | The transport drops messages of nodes outside the peer table (CS-25). But the session key of a node is derived from its public node number, so anyone can compute it, and the sender is not really authenticated yet (`monad-pq-net/src/transport/sessions.rs:300-306`). |
| F-cs-echo-forged | No vote is echoed, so f + 1 forged votes make an agreed head that no holder reaches, and no cap moves. A node that must pull while the forged prefix is among the recent votes waits until later votes of the forgers push it out. If its fetch of the log end fails meanwhile, and validators with two-thirds of the stake show that they do not hold the log end, it restarts at the forged head. |
| F-cs-settle | The router settles a slot that only Chain Sync emitted when its `BlockEntry` comes (section 1). By then `CapAgreed` has usually moved the mempool past the slot, so the settle has almost no effect. |
| F-cutoff-gate | `CapAgreed` follows the log ends, which wait for the proposals of a slot (CS-6). The planner of Proposing is silent while the cap is 5 slots behind, so a correct proposer can stay silent in a timely slot after a slow emission. |
| F-repeat-minority | A cap ends the repeats of `Finalized`, and each halt ends those of the other slot messages. A validator that was cut off depends on pulls. |
| F-da-replay | Resolutions of DA are not stored. Pending slots that were not emitted before a crash depend on asks to holders. |
| F-instant-order | The order of a message and a timer at the same instant is not fixed (CS-29). |

These ids mark deliberate choices that the rules above already describe:

| Id | Choice | Described in |
|---|---|---|
| F-cs-vote-point | The vote is the log end. | CS-7 |
| F-cs-dense, F-cs-short-lag, F-cs-lag-trigger | The log has no gap above its floor, and an overdue slot is pulled at any distance. | CS-6, CS-16 |
| F-cs-anchor, F-path-sync | A response carries its prior and must lead to the target or to an agreed prefix. | CS-19 |
| F-cs-same-responder, F-cs-stale-pull, F-cs-repeated-progress | A random holder that did not fail, the failures of one pull, and the check of each answer as a whole. | CS-17 to CS-21 |
| F-cs-proposal-check, F-cs-hollow, F-cs-none, F-cs-invalid | How a pulled proposal is checked. Only valid proposals reach Chain Sync. | CS-4, CS-23 |
| F-cs-frame, F-proposal-size | A proposal above 400 KiB is invalid, so every `ProposalResp` of a valid proposal fits the 512 KiB of the transport. | section 2, CS-23 |
| F-cs-jump | The restart at the agreed head replaces the anchor of State Sync. | CS-24 |
| F-ss-floor | The trim follows `ExecAgreed`, and a Ledger below the floor gets a state from State Sync. | section 1, CS-27 |
| F-cert-local | A cert is a stub that no component sends. | CS-14 |
| F-cs-path | How others learn that a slot came from a pull. | section 1 |
| F-cs-lifecycle, F-cs-persist, F-cs-recover-order, F-cs-defaults | `Opened` and `ExecAgreed` in, `CapAgreed` out; the records; recovery before the first epoch handle; the defaults. | CS-5, CS-12, section 8, CS-32, section 2 |

Limits found in the code that have no finding id:

- **A validator that lost its store.** It votes lower prefixes than before, and the others keep its higher vote as the latest (CS-10). Until its log end passes that vote, it counts toward `CapAgreed` and as a holder of slots that it no longer holds. An ask to it then fails only at its timeout (CS-20).
- **Serving without limits.** Any node that the transport lets through (CS-25) gets metablocks and proposals as often as it asks. A small request can cause an answer of up to 512 KiB.
- **An included proposal that is never valid.** Chain Sync takes only valid proposals (CS-4), so a committed lane whose proposal DA finds invalid stops the log at that slot. Only a faulty strong quorum can commit such a lane.
- **Pending slots without a bound.** Commits of Cadence and resolutions of DA are kept at any distance above the log end (CS-3, CS-4).
- **A stall of execution stops the trim.** When `ExecAgreed` stops, the bound of the trim stops too, and the log grows by one entry per slot (CS-27).
