# monad-pq-harness authoring guide

<!-- catalog:begin -->
| op | sim | in-process | udp |
|---|---|---|---|
| `.crash(.., Loses::Memory)` | native | native; the ledger writer's crash token fires on every crash, so it loses queued ledger writes too | native; SIGKILL after the mux unbinds it; the process kill also loses its queued ledger writes and fds |
| `.crash(.., Loses::QueuedWrites)` | unsupported: the sim has no ledger writer queue | emulated: the ledger writer finishes the block in hand | native; SIGKILL after the mux unbinds it: memory, queued ledger writes and fds go with the process |
| `.crash(.., Loses::Fds)` | unsupported: the node is no process of its own | unsupported: the node is no process of its own | native; SIGKILL after the mux unbinds it: memory, queued ledger writes and fds go with the process |
| `.restart(.., Persist::Kept)` | native | native | native |
| `.restart(.., Persist::Lost)` | native | native | native |
| `.restart(.., Persist::LedgerLost)` | native | native | native |
| `.restart(.., Persist::Torn { logs: vec![PersistLog::Ledger] })` on `.storage(Storage::Memory)` | unsupported: the sim's stores are in memory, with no log tail to tear: run it on .storage(Storage::File) | native | native |
| `.restart(.., Persist::Torn { logs: vec![PersistLog::Ledger] })` on `.storage(Storage::File)` | native | native | native |
| `.join(.., Stores::Empty)` | native | native | native |
| `.join(.., Stores::Stale { frozen_at: Slot(5) })` | native | native | native |
| `.partition(..)` | native | native | native |
| `.isolate(..)` | native | native | native |
| `.drop_kind(..)` | native | native | native |
| `.drop_kind(..)` or any kind matcher naming proposal-resp, metablock-resp or state-resp | native | native | unsupported: a kind matcher naming proposal-resp, metablock-resp or state-resp: they arrive on UDP as fragments the mux sees only by family |
| `.delay(..)` by at least the timer resolution | native | native | native |
| `.delay(..)` by less than the timer resolution | native | unsupported: a delay under the hub's timer resolution cannot be released on time | unsupported: a delay under the mux's timer resolution cannot be released on time |
| `.late_votes(..)` by at least the timer resolution | native | native | native |
| `.late_votes(..)` by less than the timer resolution | native | unsupported: a delay under the hub's timer resolution cannot be released on time | unsupported: a delay under the mux's timer resolution cannot be released on time |
| `.link(..)` with a delay of at least the timer resolution, with or without jitter | native | native | native |
| `.link(..)` with a delay of less than the timer resolution | native | unsupported: a delay under the hub's timer resolution cannot be released on time | unsupported: a delay under the mux's timer resolution cannot be released on time |
| `.link(..)` with jitter and no delay | native | unsupported: a jitter with no base delay draws delays under the timer resolution, which cannot be released on time | unsupported: a jitter with no base delay draws delays under the timer resolution, which cannot be released on time |
| `.link(..)` with loss | native | native | native |
| `.link(..)` with duplicate | native | native | native |
| `.drop_last_fragment(..)` | native | native | native |
| `.delay_past_ttl(..)` | native | native | native |
| `.mtu(..)` | native | native | native |
| `.hold_until(..)` | native | native | emulated: the mux sends a fired hold's datagrams one at a time, so a large release can go out late; each run gates its own release lateness |
| `.link_latency(..)`, `.jitter(..)` | native | unsupported: a whole-network latency or jitter is the sim's network model; a .link delay of at least the timer resolution runs on every backend | unsupported: a whole-network latency or jitter is the sim's network model; a .link delay of at least the timer resolution runs on every backend |
| `.clock_offset(..)` | native | unsupported: a skewed clock needs a clock seam this backend does not have yet | unsupported: a skewed clock needs a clock seam this backend does not have yet |
| `.inject(..)` | native | native | native |
| `.inject(..)` with a message over the transport's largest | native | unsupported: a message over the transport's largest message cannot be framed on this backend | unsupported: a message over the transport's largest message cannot be framed on this backend |
| `.inject_fragment(FragmentAttack::Conflicting, ..)` | native | native | unsupported: activation needs per-id reassembly outcomes from the hosted child, whose transport reassembles out of the harness's sight |
| `.inject_fragment(FragmentAttack::CountMismatch, ..)` | native | native | unsupported: activation needs per-id reassembly outcomes from the hosted child, whose transport reassembles out of the harness's sight |
| `.inject_fragment(FragmentAttack::SpamPartials, ..)` | unsupported: needs honest partials in flight; the sim delivers a message's frames at once (UDP) | unsupported: needs honest partials in flight; the hub hands a message's frames to the victim's port in one burst, open only between two of its polls (UDP) | unsupported: activation needs per-id reassembly outcomes from the hosted child, whose transport reassembles out of the harness's sight |
| `.txs(..)` | native | native | native |
| `.check(..)` | native | native | native |
| `.behavior(..)` | native | native | native |
| `.double_vote(..)` | native | native | native |
| `.expect_restart_hazard(..)` | native | native | native |
| `.expect_open_revote(..)` | native | native | native |
| `.node_config(..)` | native | native | native |
| `.sim_*` hatches | native | unsupported: acts on the sim's swarm | unsupported: acts on the sim's swarm |

A `.rule(Rule { .. })` is labelled by its action and matcher, as the template rows above.

| backend | node cap | timing-faithful n | model |
|---|---|---|---|
| sim | 300 | any (virtual time) | no transport (whole messages: no frames, fragments or sender check), compute cost not modelled, virtual time |
| in-process | 96 | 80 | no kernel buffers, compute shared by every node |
| udp | 40 | 32 | real processes and sockets through the mux |

| scenario | sim | in-process | udp |
|---|---|---|---|
| `Question::Protocol` | runs | runs | runs |
| `Question::Runtime` | refused: does not serve a runtime question | runs | runs |
| `Question::Operations` | refused: does not serve an operations question | refused: does not serve an operations question | refused: an operations question needs the stock binary, which the UDP backend does not run yet |
| a hollow scheme | runs | runs | refused: scheme d33_hollow_leansig is unsupported: the stock binary is built without enable_hollow |
<!-- catalog:end -->
