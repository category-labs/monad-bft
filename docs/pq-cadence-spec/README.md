# Post-quantum Cadence: what the code does

Four specifications, read from the code of 2026-12-25 and corrected for the changes since.

| Component | Specification |
|---|---|
| Quantum Chorus (one slot) | [chorus.md](chorus.md), 47 rules |
| Coda (the agreement in the fallback and for deadlines) | [coda.md](coda.md), 67 rules |
| Conductor (windows and deadlines) | [conductor.md](conductor.md), 40 rules |
| Chain Sync (chain votes and catching up) | [chain-sync.md](chain-sync.md), 45 rules |

Data Availability, State Sync, Proposing and the network are not specified here. They appear only where one of the four depends on them.

No case is known in which two correct validators commit different blocks, as long as less than a third of the stake is faulty and sender ids can be trusted. The second condition does not hold today: transport keys are computed from public node numbers (F-transport-auth).
This comes from reading and from the tests, not from a proof.

## Known limits and open points

f is the largest number of faulty validators, Δ the longest message delay. "The paper" is the Quantum Cadence paper, "the sheet" the Coda sheet of 2026-12-22. The ids refer to `docs/pq-node-api/findings.md`.

| # | What the code does | Id | Consequence | Kind |
|---|---|---|---|---|
| 1 | Chain Sync repeats a chain vote once f+1 others cast it, without holding the blocks. A validator also votes right after a State Sync hand-over, holding none. | F-cs-echo-above, F-cs-echo-forged | A certificate can form while a single validator holds the blocks, or none that voted. With forged senders the chain stops. | Decision: what replaces it |
| 2 | A node gives up on missing proposal data at 2Δ after the deadline, whatever the votes say. | P-fallback-wait | A speculative commit can be reversed with nobody at fault. An earlier version waited until 3Δ and for f+1 votes against the proposal. Nothing uses speculative commits yet. | Decision: restore the earlier rule, together with Data Availability persistence |
| 3 | Votes carry no data chunks, unlike Algorithm 1 of the paper. | P-no-chunks | f+1 votes do not guarantee that the data can be recovered. | Decision |
| 4 | No evidence of misbehaviour is kept: signatures are discarded and a conflicting vote is dropped. Signed bytes name no chain or epoch. | | A validator that votes both ways cannot be shown to have done so. | Missing feature |
| 5 | Coda's messages of earlier views keep repeating until the slot halts, though the sheet asks to stop them. | F-coda-abandon | More traffic in a slot that is already in trouble. | To fix |
| 6 | After a restart Coda's view timer falls from 5Δ to 2Δ. | F-coda-restart-timer | One restart and f faulty validators can end a view early for everybody. Time only. | To fix |
| 7 | Transactions of a slot that only Chain Sync committed are not settled: the event comes after the mempool has already released the slot. | F-cs-settle | Transactions of an excluded proposal are lost from that mempool, those of an included one can be proposed twice. | To fix |
| 8 | Thresholds weigh stake, the paper and the sheet count validators. | F-coda-stake | None with equal stake and n = 3f+1. | The stake form needs a proof |
| 9 | One correct input and f faulty validators can decide. | F-coda-one-input | One validator that is ahead can fix the next window's deadline while others are behind. Not a safety problem. | Decision |
| 10 | Chain votes count only at exactly the same cap, and are not stored. | F-cs-vote-lost | A restart can stop the chain. It is also why the repeating of votes in point 1 helps today. | Decision, with point 1 |
| 11 | The window parameters are not checked against each other. | | With the defaults about 2 s are left for the next agreement; our simulation estimates the slowest one at 3.45 s for 8 validators. The normal case takes about 0.45 s. | To fix: a warning at start |
| 12 | Data Availability stores nothing. | F-da-replay | A restart of all validators can lose a proposal's data and stop the chain. | Known, put off |
| 13 | Vote signatures are a stand-in that anybody can compute. | | Votes can be forged. | Known; needed before any open network |
| 14 | The gap between two repeats doubles up to 8Δ, and nothing sets it back. | F-repeat-after-cut | A message lost in a cut arrives up to 9Δ and one hop after the cut. The first slots after a cut can miss proposals that the paper's reliable links would include. | Decision: a reset would need the repeater to read consensus |

Point 1 in detail: in two cases a chain vote is cast for blocks that are not held.

- CS-12, repeating a vote for slots above the own chain. It cannot simply be removed: without it five of 81 scenarios fail. One of them is a real stop, a validator far behind with its peers split over two states.
- The vote right after a State Sync hand-over (CS-38, CS-39). It does not copy other votes, but nothing below it is held.

For slots below a State Sync hand-over a vote is not repeated (CS-14). A certificate there can therefore lack its last vote, which is rare and open (F-cs-echo-anchor).

## Limits of these texts

- Each specification was checked against the code of 2026-12-25 by a second reader. The corrections for the changes since were checked by their author only.
- Claims shown only by a reviewer's probe, not by a test in the repository, are marked.
