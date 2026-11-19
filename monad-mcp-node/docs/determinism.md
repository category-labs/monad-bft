# Determinism under simulation

A simulated run of MCP nodes is a pure function of its configuration and
seeds: the same scenario gives the same finalized history and the same
delivered messages at the same times, in one process or across processes.
`tests/scenarios/determinism.rs` checks this.

## Where seeds come from

- The simulation seed goes to `Swarm::build`, which seeds the network
  (loss, jitter).
- Each node gets `NodeConfig::seed`. The scenario harness derives it from the
  simulation seed and the node id (`harness::node_seed`). `NodeConfig::rng`
  builds the node's generator from it; without a seed (production default) it
  draws from OS entropy.

No component in the node, cadence or DA crates needs genuine entropy: keys come
from config or the keystore.

## Rules for simulated code

- No `thread_rng`, `rand::random`, `OsRng` or `from_entropy`: take an RNG or
  seed from the config or the constructor.
- No output (messages, their order, certificates, requests) may depend on
  the iteration order of a std `HashMap`/`HashSet`. std hashers are seeded
  per process and per instance, and hashbrown lays tables out differently on
  arm and x86 (16- vs 8-byte probe groups), so even a fixed seed does not give
  a portable order. Pick the container for how it is used (the module docs of
  `monad_mcp_common::containers` say which when): `ValidatorSet`/
  `ValidatorMap` for validators of an epoch, a `DenseVec` for dense state
  over another index (DA's `ByNode`), a `Vec` for lists that are only
  iterated, a `BTreeMap`/`BTreeSet` where the order means something, a hash
  container only for lookups. `clippy::iter_over_hash_type` is denied in these
  crates; it catches `for` loops over hash containers, not iterator chains
  (`.iter().map(..).collect()`), which the determinism test has to catch.
  Mark a justified exception with `#[allow]` and a reason.
- No wall-clock reads (`Instant::now`, `SystemTime::now`): take `now` from
  the caller, i.e. the injected clock.

## Sources found and what was done

Audited on `mcp-dev` `e297f5204` (`monad-mcp-cadence`, `-da`, `-node`,
`-common`, `-cadence-sim`, the scenario harness).

Explicit randomness:

| source | resolution |
|---|---|
| random payloads, `thread_rng` (`component/proposing.rs`, `random_payload`) | `RandomProposing` takes a `ChaCha8Rng` from `NodeConfig::rng` |
| chunk-assignment shuffle in d33 (`ChaCha20Rng`) | unchanged: seeded from the header (slot, timestamp, author key), part of the protocol |
| conductor test (`StdRng::seed_from_u64`) | unchanged: test, seeded |

Containers whose order reached outputs, and the related DA state:

| source | resolution |
|---|---|
| `Dissemination.to` (DA `egress.rs`), iterated by the router's DA output handler | a `Vec<NodeId>` in send order (see below) |
| rebroadcast targets (DA `instance_rc`) | no set: `ChunkRouting::rebroadcast_targets` filters the instance's send order down to the chunk's targets |
| `unassigned_nodes`, the header-only first-hop recipients | a `Vec<NodeIndex>` in index order |
| `ProposalEnvelope::group` (DA `chunk.rs`) | a short list, envelopes in order of each header's first chunk |
| `MissingChunks`, `everything_missing` (pull recovery to owners) | a `Vec<(NodeId, ChunksSubset)>` in assignment (or validator) order, grouped in a `Vec` indexed by `NodeIndex`; requests in send order |
| `ServingTracker.served` | a `Vec` indexed by `NodeIndex` |
| `Recovery.decoded_holders` (pull recovery of our own chunks) | the author plus a `ValidatorSet` of hinted holders, listed in index order; requests in send order |
| `SignatureCollection::signers`/`verify` and the `aggregate`/`try_aggregate` inputs (cadence `spec.rs`, stub env) | `signers`/`verify` return a `ValidatorSet`; aggregation takes `(ValidatorIndex, &Signature)` pairs; their signers address header pulls and decoded-holder hints |
| `MissingHeaders` voters (header pull fan-out) | `ValidatorSet`; DA pulls in send order |
| `VotePool` buckets, voters and votes (cadence `types.rs`); a tally's bucket order decides weak QC order, timeout certificate groups, header-wait and fallback-wait lists | a tally sorts its buckets by the bytes each vote signs (canonical, independent of arrival); the pool keeps them in a short `Vec` in first-vote order, voters in a `ValidatorSet`, votes in a `ValidatorMap` |
| timeout certificate signer check (MVBA `certificates.rs`) | `ValidatorSet`, disjointness per group |

Validators are addressed by `ValidatorIndex` from the point a sender is
checked against the validator set (`Chorus::handle_message`, and
`MvbaRuntime::receive` for a standalone MVBA). The stub indexes validators in
`NodeId` order, so iterating a `ValidatorSet` in index order lists the same
nodes in the same order as the `BTreeSet<NodeId>` it replaced.

Send order: an ordered container alone would send to low node ids first,
every time. DA instead shuffles a sender's rebroadcasts, recovery requests
and header pulls for one proposal with `util::shuffle_sends`, an `OrderKey`
(ChaCha20 seeded from Blake3 of a domain tag and the RLP of pid and sender).
That is uniform over proposals and senders, the same in every run and
process, and pinned by a test so that it also stays the same across
releases. The first hop already follows the assignment's holder order, which
D33 shuffles per proposal. This stands in for a send strategy
(prioritized sends) still to be designed.

Drawing a pseudo-random order: use `monad_mcp_common::containers::OrderKey`,
an explicit keyed permutation, with a domain tag of its own; never the
iteration order of a hash container. Even with a fixed hasher seed,
hashbrown lays its table out differently on x86 (16-byte probe groups) and
arm (8-byte groups) and across versions, so its order is not portable. The
permutation costs one pass over the elements; where the list is materialized
anyway (the requests DA builds) the shuffle is in place and needs no extra
buffer, and where the same order is reused (a raptorcast instance's send
order) it is computed once and filtered per use.

Hash containers kept, lookup or membership only: DA `authenticated_headers`,
`ProposerRaptorcast.tracked`; cadence availability
`headers`/`decoded`/`invalid`, MVBA `BlockStore` and its gc set, the timeout
certificate's distinct votes, the conductor's `ActiveDeadlineRound.armed`
timer due times, the stub `ValidatorData`'s
`NodeId -> ValidatorIndex` map (stakes, pubkeys and node ids are in
index-ordered `ValidatorVec`s); node finalization `resolved`, mempool
`pending`/`recent_set`; cadence-sim's per-node logs. All are std's, SipHash
with random keys, which also covers the mempool's sender-chosen tx hashes.

Wall clock:

| source | resolution |
|---|---|
| `LedgerFollower` rescan timer, `Instant::now` (cadence `ledger/store.rs`) | `poll` and `follow_from_now` take `now`; the rpc's `LedgerWatch` passes `Instant::now()` |

Outside the simulated path, unchanged: the production `Clock` and
`AsyncNode`, log timestamps (`logging.rs`), the UDP network's peer map, the
swarm example and the UDP tests; `monad-mcp-rpc` and `monad-mcp-explorer`
(client tooling).



Stable hashing: the stub `ProposalId::pid` and stub signatures digest their
input with `monad_mcp_common::stub::noncrypto_digest` (rapidhash v3, over the
header's rlp encoding and over the signed bytes). Its output is fixed by the
reference algorithm, so it is the same on every platform and across crate
versions, unlike std's `DefaultHasher`, whose algorithm and derived-`Hash`
input Rust does not promise to keep across releases. It is not
cryptographic: the stub provides no security (keys derive from public
u64s), and it costs a few nanoseconds per call, which matters because every
vote re-verifies its pool's signatures. A production pid or signature needs a
cryptographic hash. With that, a seeded run should be the same across
releases too, except where a dependency changes its output (rand,
rand_chacha, blake3). Tests pin the send order, the digest and the random
payload lengths.

Platforms: simulated code avoids transcendental float functions (`log2`,
`powf`, `ln`, `exp`, ...). libm does not round them correctly, and results
differ in the last bit between platforms (macOS vs Linux, FMA vs no FMA on
arm and x86), so a seeded run could diverge between machines. The random
payload length is drawn with integers only. Basic float operations (`+`,
`*`, `ceil`, comparisons) are exact under IEEE 754 and safe; the network's
loss draw and DA's chunk counts use only those.

Not yet portable: `monad_sim::dist`'s normal and log-normal distributions
(rand_distr). rand_distr does its `exp`/`ln` through num-traits, which uses
the pure-Rust `libm` crate (bit-identical on arm and x86) unless some crate in
the build enables `num-traits/std`, and then the system libm. Cargo unifies
features, so which one applies depends on what is built together: MCP-only
builds get `libm`; `monad-mock-swarm` and `--workspace` builds get std (via
criterion, among others). MCP scenarios use only `uniform_duration` and
constant latencies; do not use the normal or log-normal ones until
`monad-sim` samples them through `libm` directly.

Not yet independent of thread timing in one case: hollow chunks
(`enable_hollow`) take their messages from a store the nodes of the process
share, and a node that creates its decoder after every holder dropped the
message never resolves the proposal. Under the parallel engine, such a drop
and lookup in the same window can happen in either order. No scenario runs
into it today; see [simulation-data.md](simulation-data.md#known-gap-a-message-missing-from-the-store).
