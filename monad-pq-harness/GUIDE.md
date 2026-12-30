# monad-pq-harness authoring guide

This guide is for writing whole-validator scenarios for the monad-pq node. It is the
only API reference for `Scenario`; the source of truth is `src/scenario.rs`,
`src/needs.rs`, `src/select.rs`, `src/oracle.rs` and `src/run_record.rs`. Every example
below is an excerpt of real code: scenario tests (one of them `#[ignore]`d), their
helpers, and one of the harness's own routers. Two tests keep this file
honest: one checks the generated catalog in section 7, and one checks that every
`Scenario` builder method is named here and every excerpt cites a function that exists.

## 1. What a scenario is

A scenario is one Rust test that builds and returns a `Scenario` value. The runner
derives its **needs** (or refuses before genesis, one reason per line), **selects** the
cheapest backend that serves the question and runs every op (or refuses, one row per
backend), runs the whole validator set into backend-neutral run records (blocks,
commits, votes, boots, wire-rule counts), and **judges** them with always-on oracles
before running your checks.

Three backends, cheapest first:

- **sim**: deterministic virtual time, whole messages by default, no compute cost. A
  transport (frames, fragments, the sender check) is switched on only when the scenario
  needs one, and the header then says `on sim (transport)`.
- **in-process**: every node on its own thread with its own runtime, real transports
  over an in-memory hub, wall-clock time.
- **udp**: one hosted child process per node (the test binary re-executed), real
  sockets through a mux in the test process.

The **question** (`Question::Protocol | Runtime | Operations`) says which backends may
answer: Protocol runs anywhere (normally the sim), Runtime needs in-process or UDP,
Operations needs the stock binary, which no backend runs yet, so it is always refused.
Ask Protocol unless the claim is about timing, threads, sockets or processes; a
Protocol scenario `.pin(Backend::InProcess)` or `.pin(Backend::Udp)` is a runtime twin.
A Runtime scenario whose ops only the sim runs (a hatch, `.clock_offset`) is refused "by the
question alone".

## 2. Shape, location, running

excerpt of tests/scenarios/fast.rs::fast_path
```rust
fn fast_path(validators: u64) -> Scenario {
    Scenario::new(Question::Protocol, validators)
        .seed(SEED)
        .slots(SLOTS)
        .scheme(Scheme::D33LeanSig)
        .sim_check(|swarm, _| {
            let horizon = Slot(SLOTS);
            assert_committed_on(swarm, horizon, CommitPath::Fast);
            let blocks = assert_blocks_agree(swarm, horizon);
            // ...
        })
}
```

- `use monad_pq_harness::prelude::*;` brings in the builder, its enums, `Slot`,
  `NodeId`, `Duration`, `Offset`, `CommitPath`, `WireMessage`, `CadenceWireMsg`, the
  router traits, `Mute`, `cadence_message`, `chain_sync_message`, `ConfigGen` and the
  sim readers. Message parts from other crates are listed under Injection (section 4).
- `scenario! { fn name() { <expr returning Scenario> } ... }` makes each fn a `#[test]`
  and passes attributes through (`#[should_panic(..)]`, `#[ignore = ".."]`). The body
  only builds the value (`fast_path(4).repeater(..)`): no I/O, no setup. The runner builds
  it many times (planning, every attempt, restart, rep, solo rerun and cross-backend leg),
  so a builder keeps no state across builds. Shared builders, constants and check fns go
  outside the macro as ordinary fns.
- Files go in `tests/scenarios/<theme>.rs`, one theme per file, with `mod <theme>;` in
  `tests/scenarios/main.rs`. That binary holds **only** scenarios: the describe pass
  runs every test in it. Name tests by what they show
  (`a_late_validator_catches_up_by_chain_sync`); runtime twins end in `_in_process` or
  `_on_udp`.
- Node ids are `u64` (`0..n`) in builder calls and `NodeId::dummy(id)` inside closures.

Running (all cargo commands need the repo's build environment):

```bash
export TRIEDB_TARGET=triedb_driver CC=gcc-15 CXX=g++-15 CFLAGS=-march=haswell \
  CXXFLAGS=-march=haswell ASMFLAGS=-march=haswell RUSTFLAGS="-C target-cpu=haswell"
cargo test --release -p monad-pq-harness --all-features --test scenarios -- --nocapture <filter>
cargo nextest run --release -p monad-pq-harness --all-features --test scenarios --no-capture <filter>
# timing-faithful runtime runs: the harness profile; PQ_HARNESS_SOLO=1 runs each alone on the host
cargo nextest run --cargo-profile harness -p monad-pq-harness --all-features --test scenarios <filter>
# describe pass: needs + selection or refusal per scenario as JSON lines; runs nothing
PQ_HARNESS_DESCRIBE=/abs/path/describe.jsonl \
  cargo test --release -p monad-pq-harness --all-features --test scenarios -- --include-ignored
# an out-of-tree crate that depends on monad-pq-harness by path: from its dir, no -p
cargo test --release --test <file stem> -- --nocapture <filter>
```

`--nocapture` shows the header and verdict on success too. In the describe pass a
refused scenario panics with the same text as a real run, so
`#[should_panic(expected = "refused")]` holds in both; an unrefused scenario returns
without running, so a test expecting `"vacuous: .."` or any other run-time panic fails
in that pass. Every `PQ_*` variable but `PQ_HARNESS_*` is echoed in the header;
`PQ_SIM_SCHEME` that contradicts `.scheme(..)` is refused, and
`PQ_SIM_THREADS` sets the determinism rerun's threads (default 4).

Admission: every run takes a lease from a host-wide table in `$TMPDIR/pq-harness-<euid>/`
(a 0700 dir of your own; `PQ_HARNESS_ADMISSION_DIR` moves it, and then it may be a
shared dir its owner provisions) before its backend starts, so `cargo test` threads,
nextest processes and separate test binaries share one budget (the host's cores). Pids
in the table are checked against `/proc`, so use one pid namespace per admission dir. A
sim run and a runtime run with no wall-clock gate take the bulk lane, costing the
determinism rerun's threads on the sim (1 with `.sim_sequential()`) and the measured
cores of its backend and n at runtime. A runtime run under Assert, or with a delay or
hold, a crash, restart or join, or txs, takes the timing lane: at most 2 at once, in
queue order, never beside bulk, and a waiting timing run holds back new bulk ones.
`PQ_HARNESS_SOLO=1` makes every run hold the host alone. A runtime run then waits on a
host-wide start gate that spaces run starts (not the node spawns within a run, nor
mid-run restarts) by a stagger growing with n; `PQ_HARNESS_STAGGER_MS` overrides it for
measurement and the header's TMPDIR line records it. The run's deadlines start after both.

Genesis is a verified lead. Every node first prepares (the UDP child parses its spec and
builds its runtime; an in-process node thread builds its runtime); only once all are
prepared does the runner fix genesis, at now + the proposal lead + a margin growing with
n, and send it (UDP: a `genesis` command on the child's stdin). The node then builds
everything genesis-dependent, opens and fsyncs its persist logs, and binds. Every node up
at genesis must bind at least `REQUIRED_BIND_MARGIN` before slot 0's proposals open; the
least such margin is printed as the `genesis bind margin` precondition. UDP checks it as
soon as every node is up; in-process judges it at the end of the run. A run that misses it
is thrown away and started afresh (a new run dir, mux or hub, and scenario value), at most
twice; the verdict then says `[restarted: genesis bind margin missed by ..]`. An
in-process run that missed it but saw a harness panic, a stuck node thread or a failure
other than the liveness floor (a correct node's panic is one) is judged instead, with the
miss as a precondition.
If all three attempts miss, the run is retried under a solo lease: missing there too is a
host failure (red); passing solo warns `inconclusive (bind margin)` and passes;
inconclusive solo with the floor held warns `inconclusive after a solo rerun`. Mid-run
restarts take genesis at once and are not checked against the margin. Both margins are
provisional.

Teardown settles, then quiesces, then kills, with no fixed sleep. On UDP the harness
first flushes every live child's tap stream up to the run's end, then waits, polling,
until the mux has seen every vote a live node tapped a slot or more before the end and
after its previous crash, for at most 1 s; a vote still unseen then makes the run
inconclusive ("never reached the mux"). Then the wire-rule host freezes (the UDP mux; the
in-process hub, once every node thread reached the run's end): datagrams after it are
counted as after the quiesce, observed but never delivered, and never loss. On UDP every
live child then gets a `quiesce` command, drains its tap and acknowledges with the number
of votes it streamed; the harness reads the kernel drop counters and SIGKILLs every
child. A child that does not acknowledge within 2 s is killed anyway and the run is
inconclusive (its last tap events are unflushed). The harness kill is not a node
failure; a child that exits on its own before it still is. The `phases:` line after the
verdict gives the spawn, prepared, lead, run, post-run (UDP), settle (UDP) and teardown
times.

Every runtime run is checked against an envelope by a host probe: a 1 ms sleep loop on a
harness thread of its own (its own runtime, beside the in-process hub or the UDP mux, sharing
no runtime or lock with node, hub or mux code), over the steady window from 15 slots after
genesis to the run's end. Its input is the p99 sleep past the 1 ms tick over the idle baseline
(1.14 ms); past the limit, 1.5 ms, provisional (one host), the run is distorted. A window
spanning under 1 s is "not applicable", never unmeasured. Nothing else makes a run distorted,
so a protocol slowdown cannot excuse itself; a protocol bug that spins every node on a host
with fewer cores than threads can still delay the probe, a known residual. On a host with
fewer cores than node threads every in-process run can be distorted, so an intermittent floor
failure there becomes a warned pass while a reproduced one stays red. Each node runtime also
carries a canary on its own thread (in-process: the node thread; UDP: the child's main thread,
returned with the quiesce ack, so a crashed incarnation's canary is not reported), from 15
slots after its boot (`run_node_with` returning) and only while up; a node whose canary passes
2 ms (its own solo figures × 3) prints `node-local stall (node k), never distorting`. The
verdict prints a `steady window` line (the probe and the worst node canary) and a `limits:
host probe ..: inside` or `distorted: ..` line; neither the host-load finality print below nor
the release lag line distorts, and release lag keeps its own unmeasured gate. The header's
`envelope:` line names the host (CPU, cores, kernel, TMPDIR filesystem) and says `provisional
defaults`. A distorted run's liveness-floor failure alone becomes `inconclusive: distorted:
..`, and an inconclusive result is labelled the same way; safety oracles, `tx-committed` and
vacuity are never changed. The host-load finality print (`commit after its slot's proposals
open`) excludes slot 0 from its p50/p99 and shows slot 0 apart.

The output's admission line shows the lane, the wait and the runs beside it; the
header's TMPDIR line marks the k, stagger and costs provisional (one host). Lib tests
that call a backend directly bypass admission. nextest has no host-wide solo of its own:
tests of other crates take no lease. The describe pass adds `lane`, `cost` and `repeat`
(the `.repeat(n)` reps) to each line.

## 3. The value

| method | meaning |
|---|---|
| `Scenario::new(question: Question, nodes: u64)` | n validators, ids `0..n`; `f(n) = (n-1)/3` |
| `.slots(slots: u64)` | **required**: judges slots `0..slots`; the run goes on 10 slot intervals past it |
| `.scheme(scheme: Scheme)` | **required**: `D33LeanSig` (signed headers fragment), `D33Secp`; `D33HollowLeanSig`/`D33HollowSecp` with the `hollow` feature, refused on UDP |
| `.seed(seed: u64)` | default 0; drives the sim, the config and every per-transmission draw |
| `.repeat(reps: u64)` | default 1; runs the scenario `reps` times in a row, rep i on seed `rapidhash(seed, i)` (rep 0 on `seed`), each rep its own run with its own lease; prints `k/N <verdict>` per kind and passes only if every rep passes |
| `.outcome(outcome: Outcome)` | `Assert` (default), `ExpectViolation(Some(Safety::X))` or `ExpectViolation(None)`, `Characterize` |
| `.timing(timing: TimingPreset)` | `Sim` (default: Δ is `preset::DELTA`, slots `preset::SLOT_INTERVAL` apart) or `Wan { delta_ms }`; a scenario reads the `Sim` timing from `preset` at build time (`needs.delta()` in checks) |
| `.repeater(interval: Duration, backoff_limit: Duration)` | `[pq]` repeater; whole ms, limit ≥ interval; refused at a limit ≥ 5Δ wherever the floor judges a recovery; each repeat is one more `Sent` in `sends()`, a wire-dropped one too, byte-identical to its original; under the `Sim` preset a clean run of four caps every slot before even a 50 ms interval and repeats nothing (`replay_attacks.rs` pins it), so a scenario about repeats needs a stall (there: `.late_votes` on two of four) |
| `.source(source: Source)` | every node's proposal source: `Random` (default), `Fixed`, `Mempool` |
| `.node_source(node: u64, source: Source)` | one node's source |
| `.sync_profile(sync: SyncProfile)` | `Default` (State Sync past 3000 slots behind) or `Small` (300); normally derived |
| `.storage(storage: Storage)` | sim persist logs in `Memory` (default) or `File`; in-process and UDP always use files |
| `.pin(backend: Backend)` | run on this backend or refuse |
| `.allow_emulated(kind: OpKind)` | accept an `emulated` label for ops of this kind (`Crash`, `Restart`, `Join`, `Delay` for drop/delay/duplicate rules, `Hold`) |

**Outcome modes.** Safety oracles are always on; the mode says what else is judged.

- `Assert`: no oracle fires, every op takes effect, and the liveness floor holds.
- `ExpectViolation(Some(Safety::X))`: oracle X must fire and nothing else may.
  `Safety::{Agreement, NoEquivocation, LostPersistRevote, TxCommitted, TxDuplicates}`.
  `ExpectViolation(None)` means agreement or no-equivocation. Under both forms
  `TxCommitted` is judged only when it is X, a lost-persist re-vote counts only when
  named, and `TxDuplicates` is always judged: an unnamed duplicate commit fails the run.
  Liveness is not judged.
- `Characterize`: report, don't judge liveness or `TxCommitted`. A safety violation
  still fails the run. Your checks are the finding: see section 9.

## 4. Ops

Ops are backend-neutral unless the catalog (section 7) says otherwise. Slots in typed
ops act at that slot's deadline (`Offset::deadline(slot)`: `preset::GENESIS` plus
`preset::SLOT_INTERVAL` per slot). Windows are `Range<Slot>` and match by **send time**,
from the deadline of the first slot to the deadline of the last. Times are `Offset`
(signed nanoseconds from node time zero), built by `Offset::deadline(s)`,
`Offset::end_of(slots)` (10 slot intervals past `deadline(slots)`), `from_millis`,
`from_nanos`, `ZERO` and `offset ± duration`, ordered, and read by `as_nanos()`
(`i128`), `magnitude()` (the absolute value as a `Duration`) and `slot()` (whole slot
intervals since genesis). There is no `Offset - Offset`: subtract `as_nanos()`, as
`lag_ms` in section 6 does.

### Lifecycle

| method | meaning |
|---|---|
| `.crash(at: Slot, node: u64, loses: Loses)` | `Loses::Memory`, `QueuedWrites`, `Fds` |
| `.restart(at: Slot, node: u64, persist: Persist)` | `Kept` (real recovery path), `Lost` (all persist logs replaced by empty ones), `LedgerLost` (only the Ledger log), `Torn { logs: vec![PersistLog::Cadence \| ChainSync \| Ledger] }` (needs `.storage(Storage::File)` on the sim) |
| `.join(at: Slot, node: u64, stores: Stores)` | first op of a node down from genesis (`Stores::Empty`) or from `frozen_at` (`Stores::Stale { frozen_at }`) |

- A restart follows a crash of the node, later; a crash at the slot it came up is
  refused. Under `Assert` it needs `restart + 20 < slots` (recovery 10, catch-up K 10).
- A join is **short** (over 50 slots under the sync threshold: Chain Sync, needs
  `.slots(join + 21)`) or **far** (over 10 above it: State Sync, an `anchored`
  milestone, 50 slots after the join); in between is refused, naming joins that work.
- Lost persist exempts re-votes from no-equivocation and reports them as
  `lost-persist-revote`; such a node counts toward f (table below).

### Adversaries and milestones

| method | meaning |
|---|---|
| `.byzantine(node: u64)` | leave the node out of the safety oracles and the floor; injects no behavior by itself (flagged in the header) |
| `.behavior(node: u64, wrap: Fn(NodeRouter, &Config, &EpochHandle) -> R)` | wrap the node's router on every backend; the node becomes byzantine; one per node |
| `.double_vote(node: u64, from: Slot)` | one second, different vote per incarnation at the first slot ≥ `from` it votes in, from a node the safety oracles still judge as correct, so `ExpectViolation(Some(Safety::NoEquivocation))` fires; only under `ExpectViolation`; refused with `.byzantine`, `.behavior` or `.sim_node` on the node, or when the node is the claimed sender of an `.inject_fragment` |
| `.node_config(node: u64, tweak: Fn(&mut Config))` | an opaque config change; the node stays judged as correct |
| `.expect_restart_hazard(node: u64)` | declare that each kept-persist restart of the node must be eligible to vote again at or below its last vote, else the run is vacuous |
| `.expect_open_revote(node: u64)` | declare that each restart must re-vote a key it voted before while that slot is still open at a peer, else vacuous |

**What counts toward f.** `.byzantine`, `.behavior` and `.double_vote` nodes together
may not exceed f (refused). Every row counts toward the header's "exceeds f" label,
which is labelled, never refused: more than f of them is outside the fault model.

| counts toward f | judged by the safety oracles |
|---|---|
| `.byzantine(n)`, `.behavior(n, ..)` | no |
| `.double_vote(n, ..)`, `.node_config(n, ..)` | yes |
| `.sim_node(n, ..)` | yes, unless also `.byzantine` |
| a `.restart(.., Persist::Lost)` node | yes; its re-votes are exempt |
| each member an `.inject` claims as sender | (the forger is no node) |
| senders of a withholding drop: `.drop_kind`, `.rule` with `Action::Drop` or `Loss { per_million: 1_000_000 }`, a `.link` with loss 1, the nodes of `.sim_drop` | yes |

Partitions, isolation, `.mtu`, delays, holds, duplicates, partial loss and fragment
victims count none. `.partition` has no direction: a one-way cut is a `.rule` with
`Action::Drop` (e.g. `Match::any().to([1, 2, 3])`), and every sender it matches counts,
so the header labels it as exceeding f. A `.sim_drop` that models lost links rather than a
withholding sender is labelled the same way; the label is no refusal.

`.behavior(3, Mute::new)` mutes node 3. A router implements
`Router<W>::route(&mut self, now, effect, sink)` (`Router<WireMessage>` to read or
rewrite wire frames) and forwards to `inner.route(..)`;
helpers: `inbound_cadence(&effect)` (`Option<(sender, &msg)>`),
`outbound_cadence(&effect)`, `send_cadence(sink, to: Vec<NodeId>, msg)` (e.g.
`(1..4).map(NodeId::dummy).collect()`). To stack behaviors on one node, wrap one router
inside another in a single closure (see the equivocator in section 5).

A byzantine double voter (under `Assert`, to show the others are unaffected) is a
`.behavior`. The router behind `.double_vote` is the recipe: `Outbound` and
`cadence::CadenceOutput` are in `monad_pq_api`, `key` is `config.node.cadence_key_pair`
taken in the wrap closure (a `monad_mcp_common::stub::KeyPair`, not in the prelude), and
`other` flips one entry; it is `pub(crate)`, so copy it from the same file. A flipped
⊥ becomes a root, and a vote or path vote with a root on a vacant lane (a lane with no
proposer that slot) is dropped by every receiver: flip only occupied lanes
(`epoch.proposers_at(slot)?.occupancy()`) when the second vote must count.

excerpt of src/behavior.rs::route
```rust
fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
    if !self.done
        && let Effect::Cadence(CadenceOutput::Message(outbound)) = &effect
        && let CadenceWireMsg::Vote { slot, entries, .. } = &outbound.message
        && *slot >= self.from
    {
        let message = CadenceWireMsg::signed_vote(*slot, entries.clone().map(other), &self.key);
        let second = Outbound {
            to: outbound.to.clone(),
            message,
            qos: outbound.qos,
        };
        self.inner
            .route(now, Effect::Cadence(CadenceOutput::Message(second)), sink);
        self.fired.fetch_add(1, Ordering::Relaxed);
        self.done = true;
    }
    self.inner.route(now, effect, sink);
}
```

### Injection

| method | meaning |
|---|---|
| `.inject(injections: IntoIterator<Item = Injection>)` | `Injection { at: Offset, to, claimed, message: WireMessage }`: hand each message to `to` at `at` as if sent by `claimed`; one call is one op |
| `.inject_fragment(kind: FragmentAttack, claimed: u64, to: [u64], window: Range<Offset>, ahead: u64, refresh: Duration)` | poison `claimed`'s next fragment ids at the victims; `Conflicting`, `CountMismatch`, `SpamPartials` |

- Build messages with `cadence_message(CadenceWireMsg::..)` or
  `chain_sync_message(ChainSyncMessage::..)`. Outside the prelude (depend on the crates):
  `monad_pq_api::{Entry, Lanes, Metablock, chain_sync::{ChainSyncMessage, ChainVote}}`,
  `monad_pq_cadence::PathEntry`, `monad_pq_coda::CodaMessage`. A metablock is
  `Lanes::new(num_lanes, |lane| Entry::..)`, with `num_lanes` from `ConfigGen` (below).
- `Vote { slot, entries: Metablock, sig }` and `PathVote { slot, entries:
  Lanes<PathEntry>, sig }` are signed: build them with `CadenceWireMsg::signed_vote(slot,
  metablock, &key)` or `signed_path_vote`; member i's key is
  `NodeId::dummy(i).keypair()`. `Finalized { slot, metablock }` and Coda messages are
  unsigned. Signing as a member that is not `.byzantine` assumes forgeable signatures:
  refused under `Assert`, labelled otherwise.
- A metablock has `num_lanes` entries but only some lanes have a proposer in a slot; a
  root on a vacant lane drops the whole message at every receiver. Get the slot's lanes
  from `ConfigGen::sim(n, seed).scheme(..).node(0).node.epoch_manager()?.genesis()`
  (an `EpochHandle`): `.proposers_at(slot)?` gives `occupancy()` and `lane_of(&id)`.
  `ProposalId` has no public constructor: decode one (`0xa0` then 32 bytes) with
  `alloy_rlp::Decodable`, as `other` does. Coda's view-v leader is validator index
  `(v - 2) % n` in the epoch's shuffled order, not node v - 2:
  `validators_at(slot)?.node_id(index)` (trait `monad_mcp_common::spec::validator::ValidatorData`).
- Each claimed member sender counts toward f (one forged sender is one byzantine
  validator). A claim of a non-member, or a non-tx message claiming the recipient's own
  id, turns on the sim's transport, whose sender check drops it.
- Refused: no injection, a recipient down at that time by the schedule, before genesis,
  or a last injection whose slot + 10 reaches `slots`.
- `.inject_fragment` claims a correct node (neither byzantine nor behaved), needs
  `ahead` in `1..=MAX_IN_FLIGHT-1` and a refresh under the reassembly timeout; under
  `D33Secp` nothing fragments, so it poisons nothing (vacuous).

excerpt of tests/scenarios/spoofing.rs::bottom
```rust
fn bottom(validators: u64) -> Metablock {
    let lanes = ConfigGen::sim(validators, SEED)
        .scheme(Scheme::D33LeanSig)
        .node(0)
        .node
        .proposal
        .num_lanes;
    Lanes::new(lanes, |_| Entry::Excluded)
}
```

`spoofing.rs::finalized_from_strangers_and_f_senders` checks both counts per op: one op
forges from strangers (dropped by the sender check), the other from f members.

### Wire rules

Every wire op lowers onto one rule engine (at the sender on the sim, in the hub
in-process, in the mux on UDP). A rule matches on `Match` and acts with `Action`; drop wins over everything, delays on
one message add up, and a hold releases at its trigger (or its cap), then any delay.

| method | meaning |
|---|---|
| `.partition(window: Range<Slot>, groups: [[u64]])` | drop every message between groups; one group cuts it from the rest; scopes every node |
| `.isolate(window: Range<Slot>, node: u64)` | drop everything to and from one node |
| `.drop_kind(window: Range<Slot>, from: [u64], to: [u64], kinds: [&str])` | drop those kinds on those links |
| `.delay(window: Range<Slot>, from: [u64], to: [u64], kinds: [&str], by: Duration)` | delay those kinds |
| `.late_votes(window: Range<Slot>, node: u64, by: Duration)` | delay a node's votes and path votes |
| `.link(window: Range<Slot>, from: [u64], to: [u64], link: LinkFault)` | `LinkFault { delay, jitter, loss, duplicate }`: delay plus a seeded per-transmission jitter draw, loss and duplicate chances in `0..=1` |
| `.drop_last_fragment(window: Range<Slot>, victim: u64)` | drop the last fragment of every fragmented message to the victim |
| `.delay_past_ttl(window: Range<Slot>, victim: u64, kinds: [&str])` | delay the last fragment of one in 16 fragmented messages past the reassembly timeout |
| `.mtu(window: Range<Slot>, limit: usize)` | drop every frame longer than `limit` bytes |
| `.hold_until(window: Range<Slot>, matcher: Match, hold: Hold)` | hold matches until `Hold { until: Trigger::Booted { node, incarnation }, after, cap }`; name senders, recipients and kinds |
| `.rule(rule: Rule)` | `Rule { name, window, matcher, action }`, the general form |

`Match::any()` matches everything; narrow it with `.from([..])`, `.to([..])`,
`.kinds([..])`, `.frame(FrameMatch::LastFragment { every } | LongerThan(bytes))` and
`.about(slots)`. `Action::{Drop, Delay(d), Hold(h), Loss { per_million }, Jitter { delay,
max }, Duplicate { per_million }}`. Wire kinds (`wire_kind(&msg)`): `vote`, `path-vote`,
`finalized`, `coda-prepare`, `coda-vote1`, `coda-vote2`, `coda-echo`,
`cadence-malformed`, `da-signed-header`, `da-chunk`, `da-pull`, `tx`, `chain-vote`,
`proposal-req`, `proposal-resp`, `metablock-req`, `metablock-resp`,
`chain-sync-malformed`, `state-vote`, `state-req`, `state-resp`, `state-sync-malformed`.
An unknown kind is refused.

**`window` vs `about`.** The window is when the message is **sent**; `about` is the
slot the message is **about** (its content). One rule can use both: send-time window
24..37 and `about(30..34)` holds only the votes about slots 30–33 sent in that window,
including late repeats. A vote about slot s is sent before `deadline(s)`, so a window
for `about(s..s+1)` opens a few slots before s (below: s-5). `about` covers the Cadence
kinds only (the first seven above) and is refused on any other kind or without `kinds`.

excerpt of tests/scenarios/rules.rs::drop_votes_about_one_slot
```rust
fn drop_votes_about_one_slot() -> Scenario {
    let matcher = Match::any()
        .from([1])
        .to(DROPPED_TO)
        .kinds(["vote"])
        .about(ABOUT..Slot(ABOUT.0 + 1));
    base().rule(Rule {
        name: format!("drop node 1's votes about {ABOUT:?} to nodes 0, 2"),
        window: Slot(ABOUT.0 - 5)..Slot(ABOUT.0 + 5),
        matcher,
        action: Action::Drop,
    })
}
```

A hold's trigger must be booted by a `.restart` or `.join` of that node (incarnation 1
is its first boot after genesis), release before its cap, and its cap must fall before
the run's end. A hold whose every match came after the trigger fired is vacuous
("released nothing by its trigger"). `persist.rs` holds the peers' votes until a
restarted node boots, plus 2Δ, to keep a slot open across the restart.

**Overtakes.** A jittered rule counts the messages planned to overtake an earlier one
on the same link by at least `max(1 ms, Δ/20)`, on the summed delay of every rule that
delayed the message, attributed to the jitter rule. Nothing checks that reordering
happened: when reorder is the point, assert `run.overtakes(op) > 0`.

**Copies.** A duplicate sends one extra copy with the original after any delay or hold;
the copies a node received are `run.copies(node)`. Only in a clean control (no crash, no
loss) does `Σ copies == acted(op, WireAction::Duplicate)` hold; with crashes or loss
assert `> 0`. The "no copy reached a node" vacuity check is run-wide, not per rule.

DA dispersal, pulls and taints are in Protocol facts at the end of this section.

### Workload

| method | meaning |
|---|---|
| `.txs(to: [u64], window: Range<Offset>, count: u64)` | shorthand for `.workload(Txs::new(Target::nodes(to), window, count))` |
| `.workload(txs: Txs)` | `Txs::new(target, window, count)` or `Txs::at_rate(target, window, per_second)`, then `.size(bytes)`, `.senders(n)`, `.resend(after, times)`; `Target::nodes([..])`, `Random`, `RpcLike` |
| `.max_duplicate_commits(max: u64)` | declare the duplicate-commit bound that `TxDuplicates` judges |
| `.judge_scoped_txs()` | judge txs sent to scoped-out targets too |

Every target must propose from a mempool (`.source(Source::Mempool)` or a
`.node_source`). `TxCommitted` requires every delivered tx to commit within 16 slots of
a delivered send; txs sent to a scoped-out target are not judged unless
`.judge_scoped_txs()`. `needs.injected_txs()` and `needs.txs_of(op)` give the hashes.
A node forwards a tx it has no lane for soon to an upcoming lane holder, so a tx sent to
a correct node can land in a `.behavior` node's mempool: if that behavior drops or
empties its proposals, `TxCommitted` fails ("forwarded some to node n"). Send the txs
only to the behaved node when its lane should carry them.

excerpt of tests/scenarios/txs.rs::client_txs
```rust
let window = Offset::deadline(16)..Offset::deadline(40);
mempools(4, SLOTS)
    .workload(Txs::new(Target::nodes(0..4), window, TXS))
    .max_duplicate_commits(0)
    .check(|run, needs| {
        assert_eq!(needs.injected_txs().len() as u64, TXS);
        every_tx_commits_once_on_every_node(run, needs);
    })
```

### Network model and clocks (sim only)

| method | meaning |
|---|---|
| `.link_latency(from: Slot, to: Slot, delay: Duration)` | every link takes `delay` (> 10 ms) between the two deadlines; no overlap, no `.sim_network`, no `.sim_at` before `to` |
| `.jitter(max: Duration)` | the base network becomes 10 ms plus up to `max` hashed per link and send time; a precondition, scopes nothing |
| `.geo_network(GeoNet { table, jitter, uplink_bps, vote_size })` | the base network becomes the validators placed over a `GeoTable` with jitter and a bounded uplink with the nodes' priority classes, Vote and PathVote sized `VoteSize::Wire` or `VoteSize::MlDsa44`; at most once, no `.sim_network`, `.jitter` or `.link_latency`; a precondition, scopes nothing |
| `.clock_offset(node: u64, offset: Offset)` | the node's clock runs ahead (negative: behind); scopes nothing; if a quorum's clocks are behind, the run is extended by the lag + 3Δ |

Prefer `.link` (every backend) to `.link_latency` and `.jitter`. The default sim network
is `sim::LATENCY` (10 ms) on every link, lossless: a message arrives that long after it
leaves its sender's wire rules, so a rule delay of `d` lands it `d + LATENCY` after the send.

### Protocol facts

What the node does that scenarios lean on; a file named after a fact exercises it.
Under `Sim`, D is `deadline(s)` for slot s. The `Sim` timing is `preset` in the prelude:
`DELTA` (150 ms), `SLOT_INTERVAL` (100 ms) and `PROPOSE_LEAD` (500 ms) are the node's
provisional defaults; `GENESIS` (200 ms), the first deadline, is the harness's own.

**DA dispersal**

- Dispersal is two hops: a proposer sends its signed header to every validator and each chunk owner its chunks; each owner then relays its chunks to the others. A `da-chunk` rule `.from([p])` matches p's own lane on the first hop **and** every lane p relays, while the victim still gets p's lane relayed by the other owners.
- No matcher selects a lane. To starve one, use a sim hatch keyed on `da_scope(&msg)` and the lane's proposer (`silent_proposers`, `relayed_chunks`), and check that the attack happened.
- Pull answers are `da-signed-header` and `da-chunk` messages too, so a kind-based DA drop also kills recovery by pull. A node holding chunks without their header pulls it, once the chunks' senders hold more than a third of the stake, from those senders only: delaying only `da-signed-header` from p costs a victim one pull round trip while other owners hold the header and relay to it.
- At the default 4 KiB proposals one owner's chunks decode the proposal, so a withheld relay changes nothing. To make relays matter, give the proposer large fixed proposals: `.node_config(p, |c| { c.node.proposal.source = SourceKind::Fixed; c.node.proposal.max_payload_bytes = Some(64 << 10); })` (`SourceKind` is `monad_mcp_node::config::SourceKind`; with `.node_source(p, ..)` as well it is refused). That `.node_config` counts toward f (section 4), so at n = 4 a test whose attacker is another node is labelled "exceeds f".
- Under `large`, a proposal is 180 chunks, any 54 decode, and each validator owns 45; the share's chunk ids change from slot to slot, so pick a chunk by its link, not by its id.
- A decode rebuilds the node's own chunks and fulfils its obligation, so denying a validator its own chunks, or the proposer's direct chunks altogether, changes nothing while relays still bring 54, and never causes a pull.
- A `DelayRule` gets the recipient, not the sender, so a per-sender lane rule is one `.sim_delay` per sender. A hold on an honest node's link (say, the other holder's link to the victims) is an honest but slow link, a delay that counts toward no f, not a second byzantine node.
- Prove the starvation at the victim, not just that a rule acted: `.sim_observe(victim, ..)` sees DA's per-lane events, when the header arrived (`HeaderReceived`), when its own chunks did or it decoded (`ObligationFulfilled`) and when it decoded (`Resolved(_, Ok(_))`). That the proposer's direct chunks were late is in the proposer's `sends()`, as `direct_chunks_handed` reads them.

excerpt of tests/scenarios/da.rs::da_events
```rust
let scenario = scenario.sim_observe(node, move |now, effect| {
    if let Effect::Da(DAOutput::Consensus(slot, ChorusDAEvent { j, event })) = effect {
        let mut events = record.lock().expect("not poisoned");
        events.push((offset_of(now), *slot, *j, event.clone()));
    }
});
```

- `ChorusDAEvent` and `ProposalDAEvent` are in `monad_pq_api`, `DAOutput` in `monad_pq_api::da`. `da.rs` keeps them per node (`da_logs`) and reads them with `header_at`, `own_chunks_at`, `decoded_at` and `failed_to_decode`.
- A victim may never vote at all: if the others finalize the slot before D, it finalizes by the halting gadget on their `Finalized` and halts the slot.
- A chunk carries its Merkle proof, so a chunk with altered bytes is dropped on arrival (bad proof) and acts as a withheld relay: it never makes a decode fail. `Resolved(_, Err(_))` comes only from a proposer whose chunks do not encode back to their root.
- A node serves each requester at most the header, the requester's chunks and its own per Δ per proposal, so a pull flood is bounded per window. A router not forwarding a received `Pull` is a node that never answers pulls; `.drop_kind(.., [victim], .., ["da-pull"])` is a network that loses its pulls.
- A router sees a node's DA traffic at three points: the proposer's payload as `Effect::Proposing(ProposingOutput::Propose(scope, payload))` (`monad_pq_api::proposing`); outbound frames as `Effect::Network(NetworkOutput::ToWire(outbound))` (a `WireMessage::Chunk` there is one encoded chunk; rewrite its bytes here); decoded inbound messages as `Effect::Network(NetworkOutput::Received(Inbound { sender, message: AppMessage::Pull(..) | ..}))` (`monad_pq_api::network`). Inbound raw frames arrive as `Effect::Transport(TransportOutput::FromWire(..))`, which `.sim_observe` sees too; a router puts a raw frame on the wire with `sink.send(Routed::Transport(TransportInput::ToWire(outbound)))` (`monad_pq_api::transport`).
- To build DA messages: `monad_pq_api::da::Pull` with `monad_mcp_node::da::ChunksSubset`; a validly signed header and its chunks for any scope with `monad_mcp_node::da::FirstHopDissemination::build(scheme, scope, &payload, &NodeCredential::dummy(signer), &epoch.validators_at(slot)?)` (`NodeCredential` in `monad_mcp_node::common`), then `.signed_header_msg().write()` for a `WireMessage::SignedHeader` and `Chunk { header, chunk_id, data }.write()` (`monad_mcp_node::da::Chunk`, from `.into_disseminations(&[])`) for a `WireMessage::Chunk`. A mempool payload is `rlp[sealed_at_ns, txs]`: `monad_mcp_ledger::{decode_sealed_batch, encode_batch}`.
- A chunk that passes its proof but whose proposal decodes to another root (`Resolved(_, Err(InvalidEncoding))`) needs a byzantine proposer, and only a hollow scheme can build one: under `.scheme(Scheme::D33HollowLeanSig)` (this crate's tests enable `hollow`), the proposer's router reads its outbound `WireMessage::SignedHeader` with `monad_mcp_node::da::SignedHeaderMsg::read` and calls `monad_mcp_node::da::taint(&msg.signed_header.header)` before any chunk lands, and the proposer gets large fixed payloads (`network_da_attacks.rs`). A taint marks every live copy of that message in the process, so a control running beside it in one `cargo test` process must use another seed. A correct node can vote such a root (its own chunks fulfil the obligation in the instant the decode fails) yet still commits the lane as ⊥.

**Slot timers**

- A proposer disperses slot s `PROPOSE_LEAD` before D.
- A node votes on slot s at D, or earlier once every occupied lane is positive at it: it holds the lane's header and its own chunks of it (or has decoded it). A lane not positive by D gets a ⊥ vote. Votes usually go out early, about 470 ms before D, so a `.late_votes` or `.delay` on votes changes a path vote only if it exceeds that lead plus Δ (`gadget_attacks.rs` uses 1 s).
- It path-votes at D+Δ once a quorum has voted, or as soon as every lane has a matching quorum of votes, except that a lane whose root has f+1 positive votes but is not decoded here waits for DA until the data deadline D+3Δ, then takes `Fallback(⊥)` if f+1 voted against the root, otherwise it keeps waiting. Under `Sim`, D+Δ falls half a slot interval past a slot boundary.
- A path vote at D+Δ is fast on a lane only if the votes it holds by then match on it: delaying votes that all match only postpones the fast path; it is lost when votes cast at D disagree without the late one (`timing_attacks.rs` forces votes at D with a header that lands after it).
- DA pulls a pinned root's missing parts from D+Δ.
- A node adopts and starts Coda at D+2Δ, or when its last clean set completes if later. Coda drops a message that lands before its own start (only a repeat counts), so a node that adopts after the others' view-1 VOTE-2s landed misses view 1 and finalizes by the halting gadget (`dispersal_attacks.rs`).

**Ties and Coda inputs**

- A lane without a quorum of matching votes is path-voted `Fallback` of an f+1-backed root this node decoded (most backed, then lowest pid).
- A node's Coda input on the lane comes from its clean set: the heaviest accepted fast value, then fallback path votes by arrival (its own counts when sent) until a quorum. With no fast entry in it, the input is the root with the most backing (at least f+1) in the set, then the lowest pid; otherwise ⊥.
- At n = 4 a clean set has 3 members, so two roots always split 2–1 and the pid tie-break cannot fire. A path vote that reaches one validator late therefore changes that validator's input only (`gadget_attacks.rs` steers one input of an equivocated lane this way).

## 5. Sim hatches

Hatches are closures over sim internals. Each makes the scenario sim-only and is
labelled "a sim-only closure, not minimizable; activation not checked by the harness",
unless noted. Use one only where no typed op says it.

| method | meaning |
|---|---|
| `.sim_node(node: u64, build: Fn(NodeSpec) -> SimNode)` | build the node: `spec.validator()`, `spec.mute()`, `spec.wrap_router(wrap)` (as `.behavior`), `spec.with_config(tweak)`; then `.crash_on_send(pred, down_for)`; scopes the node, which counts as correct unless `.byzantine` |
| `.sim_network(network: Fn(&Config) -> Network<NodeId, SimMessage>)` | the whole network; at most once; **scopes every node for the whole run** |
| `.sim_drop(nodes: [u64], rule: Fn(&Config) -> DropRule)` | a drop rule applied only to messages from or to the listed nodes; scopes only them; counted, vacuous at zero |
| `.sim_drop_during(from: Slot, to: Slot, nodes: [u64], rule: ..)` | the same within a window |
| `.sim_delay(nodes: [u64], delay: Fn(&Config) -> DelayRule)` | the listed nodes delay a send by the `Some(d)` the rule returns, given the send time (`Time.0`, sim nanoseconds); counted, vacuous at zero |
| `.sim_delay_during(from: Slot, to: Slot, nodes: [u64], delay: ..)` | the same within a window |
| `.sim_at(at: Slot, act: Fn(&mut Swarm<SimNode>, &Needs))` | change the swarm at a deadline; **scopes every node from `at`** |
| `.sim_probe(at: Slot, probe: FnOnce(&Swarm<SimNode>, &Needs))` | read-only at a deadline, sequential run only; scopes nothing |
| `.sim_observe(node: u64, observer: FnMut(Timestamp, &Effect<WireMessage>))` | read-only view of a node's router effects, sequential run only; scopes nothing |
| `.sim_check(check: FnOnce(&Swarm<SimNode>, &Needs))` | asserts on the swarm after the run |
| `.sim_sequential()` | skip the parallel determinism rerun; say why |

`.sim_drop` and `.sim_delay` act as wire rules at the sender: the closure is built once per
run and shared by every sender, from many threads in the parallel rerun, so a `DropRule`
keys any state it builds by `link.from`; a `DelayRule` has no sender, so keep its state per
recipient or give each sender its own `.sim_delay`. A drop's `nodes` match the sender or the recipient, a delay's the
sender only. A drop lands in the sender's `Sent.dropped`, not its `to`, and a delay in its
`to` times. `DropRule` is
`Box<dyn Fn(&Link<NodeId>, &SimMessage) -> bool>` (`link.from`, `link.to`,
`link.now`, `msg.kind`, `msg.message`, `msg.resend`: a Cadence payload the sender already
sent to that recipient, i.e. a repeat); `DelayRule` is `Box<dyn Fn(Time, &WireMessage,
NodeId) -> Option<Duration>>` (send time, message, recipient), with no `resend`: to tell a
repeat there, keep the first `(recipient, payload)` in the closure's state. Returning
`release - now` from a delay holds an original and its repeats to one release. Ready-made rules:
`silent_proposers(cfg, set)` (a proposer's own headers and chunks never leave it),
`relayed_chunks(cfg, set)` (drop the chunks `set` relays for other lanes). Network
pieces: `reliable()` (10 ms links), `drop_any(network, rules)`. Message helpers:
`da_scope`, `message_slot`, `cadence_of`, `coda_of`, `sim_wire_size`, `lane_slots(cfg,
who, from, to, every)`. An equivocating proposer: `let split = Equivocation::new(half_b,
|slot| .., Equivocations::default())`, then `split.wrap(inner, cfg, epoch)` inside a
router (below). Its `Equivocations` fills with the (A, B) pids per `(slot, lane index)`
as each envelope resolves; a router that steers on them (say, to vote B to half B)
creates the map inside the `.behavior` closure, so it is per run, and shares it with the
equivocator; a map shared with a check may only record.

The router below wraps an equivocating proposer in one node's `.behavior` as
`Relay { inner: split.wrap(inner, config, epoch), .. }`:

excerpt of tests/scenarios/hatches.rs::route
```rust
fn route(&mut self, now: Timestamp, effect: Effect<W>, sink: &mut impl Sink<Routed<W>>) {
    if let Some((_, CadenceWireMsg::Vote { .. })) = inbound_cadence(&effect) {
        self.counts.votes_heard.fetch_add(1, Ordering::Relaxed);
    }
    if let Some(finalized @ CadenceWireMsg::Finalized { .. }) = outbound_cadence(&effect) {
        send_cadence(sink, self.peers.clone(), finalized.clone());
        self.counts.relayed.fetch_add(1, Ordering::Relaxed);
        return;
    }
    self.inner.route(now, effect, sink);
}
```

At one deadline the typed lifecycle ops act first, then `.link_latency` changes, then
`.sim_at`s, then probes: a probe at a restart slot sees the node booted.

## 6. Checks

`.check(|run: &RunView, needs: &Needs| ..)` runs on **every** backend, after judging,
over the run records. Prefer it to `.sim_check`; a runtime twin is then `.pin(..)` away.

| `RunView` | returns |
|---|---|
| `run.nodes()` | n |
| `run.commits(node)` | iterator of `(Slot, Offset)` per decided slot, every path, with its decision time |
| `run.commit_paths(node)` | iterator of `(Slot, CommitPath)`: `Fast`, `Coda`, `HaltingGadget`, `ChainSync` |
| `run.committed_txs(node)` | `&[(Slot, Hash)]` |
| `run.delivered(op)` / `run.accepted(op)` | per `.inject` op (in call order): messages that reached a live recipient / that its transport took (`Option`, see section 7) |
| `run.acted(op, WireAction)` | messages a wire op dropped, delayed, held or duplicated |
| `run.overtakes(op)` | planned overtakes of a jittered wire op |
| `run.copies(node)` | duplicate copies the node received |
| `run.booted(node, incarnation)` | `Option<Offset>`: when it booted |

`Needs` gives `slots()`, `f()`, `delta()`, `slot_interval()`, `run_end()`,
`injected_txs()` and `txs_of(op)`. `PathMix::of(paths)` summarises paths.

**Op numbers.** `.inject` calls are numbered `0, 1, ..` in author order; typed wire ops
(`.partition` through `.rule`) are numbered separately, also in author order (one
`.link` is one op even when it lowers to a delay, a duplicate and a loss rule); sim
hatches have no number; `.workload`/`.txs` calls number `txs_of(op)`. `acted` and
`overtakes` panic, naming what exists, for a wrong number or action.

**Commit lag** (recovery speed) is the commit time against the slot's deadline;
`median_lag_ms` beside it takes the median over `run.commits(node)` in a range:

excerpt of tests/scenarios/rules.rs::lag_ms
```rust
pub(crate) fn lag_ms(slot: Slot, at: Offset) -> i128 {
    (at.as_nanos() - Offset::deadline(slot.0).as_nanos()) / 1_000_000
}
```

After a partition or isolation, `run.commits(node)` (`RunView`) includes slots Chain Sync
filled (filter them out with `commit_paths`; `SimNode::commits()` never has them), and slots that commit just after a window opens were decided
before it. `RunView` has no per-message receive record: to show a message was
**received** on the sim, count it in `.sim_observe(receiver, ..)` with `inbound_cadence`,
which also sees the node's own broadcasts looped back (sender == the node).
Injections appear there too, under the claimed sender, so the order of a forgery and the
genuine copy (which one took a first-wins seat) is checkable; the observer's `now` is node
time, `Offset::from_nanos(now.as_nanos() as i128)`. What a node sent itself is
`own_votes()`: `(slot, kind, view)` to the encoded message to incarnation to send time
(`sent_votes()` decodes them).

To compare an op's acted count with the `Sent` records it dropped, assert in
`.sim_check` against the sending node's `acted_by_rule()`: one count per rule, in rule
order, of what the rule did at that node (wire rules act at the sender on the sim), not
one per op (a `.partition` is one rule per side). `.check`s run before `.sim_check`s, so
only a count no reader can reach (a `.sim_observe` counter) needs an `Arc<AtomicU64>`
captured by both closures.

**Sim readers** (in `.sim_check`, `.sim_probe`, `.sim_at`):
`swarm.with_node(&NodeId::dummy(i), |node| ..)` and `swarm.node_ids()`. On a `SimNode`:

| reader | returns |
|---|---|
| `blocks()` / `commits()` | slot → ledger record (any path) / `(Metablock, CommitPath, Offset)`, its own decisions only: a slot Chain Sync filled is in `blocks()` and `blocks_on(CommitPath::ChainSync)`, not here; a decision whose proposals never arrive is in `commits()` only, and the node emits no block from that slot on |
| `blocks_on(path)`, `committed_on(path)` | `Vec<Slot>` |
| `block_time(slot)`, `commit_time(slot)`, `first_sent_at(kind, slot)` | `Option<Time>` (sim time) |
| `decided()`, `last_committed_by(time)` | `Vec<(Slot, Time, CommitPath)>`, `Option<Slot>` |
| `sends()`, `traffic()` | `&[Sent]` (`Sent { at, kind, message, to: [(node, time)], dropped }`: `to` were handed to the network at that time, after any wire-rule or `.sim_delay` delay, `dropped` were dropped by wire rules; link loss and `.sim_network` act later), per-kind traffic |
| `sent(kind)`, `delivered(kind)`, `empty_blocks()`, `excluded_in_blocks()`, `excluded_in_votes()` | `u64` |
| `sent_votes()`, `own_votes()`, `equivocations()` | `Vec<SentVote>`, own votes by `VoteKey`, `Vec<VoteKey>` |
| `acted_by_rule()` | `Vec<u64>`: per wire rule, what it acted on at this sender |
| `max_coda_view()` | `Option<u64>`: the highest Coda view it sent a message of |
| `incarnation()`, `persist_era()`, `is_down()`, `anchors()`, `agreed_cap()` | `u32`, `u32`, `bool`, `&[(u32, Slot)]`, `Slot` |
| `arrivals_from(sender)`, `partials_lost_from(sender)` | `(u64, u64)` |

Asserts: `assert_blocks_agree(swarm, horizon)` (every node has every slot below
horizon; returns the agreed blocks, so end a closure's call with `;`),
`assert_blocks_agree_from`, `assert_emitted_blocks_agree`, `assert_commits_agree`, `assert_committed_on`, `assert_no_equivocation`;
`summarize(name, swarm)` returns a per-node summary for assert messages (printed with `PQ_SIM_VERBOSE`). Time: `at_deadline(slot)`, `end_of(slots)`.

## 7. Capability catalog and backend caveats

Generated from the selector; `native` runs as on a real node, `emulated` runs only
with `.allow_emulated(OpKind::..)`, `unsupported` refuses that backend.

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
| `.geo_network(..)` | native | unsupported: a geographic network with a bounded uplink is the sim's network model | unsupported: a geographic network with a bounded uplink is the sim's network model |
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

**Backend caveats.** Every other section refers here.

- **Captured state does not cross the UDP process boundary.** A `.behavior` or
  `.node_config` closure runs inside the hosted child on UDP, so an `Arc` counter it
  captures stays at zero in the test process. Assert through `RunView`; captured
  counters work on the sim and in-process only.
- **`accepted(op)` is `None`** on the sim without a transport (always, unless an
  injection claims a non-member or the recipient's own id, or a frame rule or fragment
  attack is present), and on UDP for an op whose target crashed or did not acknowledge
  the quiesce, or for ops sharing a message (recipient, claimed sender, kind and payload)
  with an undelivered injection. It is `Some` in-process. `delivered(op)` is always
  counted.
- **Timing on in-process and UDP.** The header always says "timing is faithful only
  in the timing lane: at most 2 timing runs on the host and no bulk run beside them".
  Outside the `harness` profile it adds the precondition "build: profile <p>, ..; run
  under --cargo-profile harness for timing-faithful results". Only above the
  timing-faithful n (under the `Sim` preset) or under any other timing preset does it add
  an "advisory, not judged" line. None of these fails the run.
- **Wall-clock gates.** In-process and UDP judge their own lateness: a scheduled change
  more than 2 slots late is a host failure; delayed messages released more than
  `max(1 ms, Δ/20)` late at p99, or a held burst whose sends are that late (or any held
  item more than Δ/4 late), make the run inconclusive. Under host load a timing-gated
  runtime test can go inconclusive.
- **Wire rules do not act on harness-injected traffic.** `.inject`, `.inject_fragment`
  and `.txs` sends go past the wire rules; the header says so on each.
- **UDP sees fragments by family.** A matcher on a kind whose messages also arrive as
  fragments makes the run inconclusive if such a fragment could have matched, and so
  does an `about` rule meeting a fragmented Cadence message. UDP has no
  stranded-per-target tx counts.
- **`Duplicate` on the sim transport with a `.sim_network`** is refused (it can't tell a
  copy from a delivery).
- **The sim fragment attacker is an upper bound**: it sees ids the moment they are
  spent.

## 8. What the runner does, and reading the verdict

The output is a header, printed before the run, then the judged part, then your
checks. Abridged output of `links::slow_links_from_two_nodes_delay_commits_by_about_the_delay`:

```text
sim: the cheapest backend for a protocol question on which every op runs
  .link(Slot(20)..Slot(40), [2, 3], [0, 1, 2, 3], LinkFault { .. }): native; delays every message ...
  precondition: persist logs in memory: the file format is not exercised
  safety agreement: held; over 75 slots finalized by two or more correct nodes, ...
  wire rule .link(..): delayed 1453 messages: 859 planned to overtake an earlier one on their link by at least 7.5ms
  liveness floor (every judged (node, slot) has a block by the run's end, on any path): held; 176 (node, slot) checked of slots 0..60
    nodes 0, 1: judged at slots 0..60
    nodes 2, 3: judged at slots 0..18, 50..60
    scoped out: node 2, slots 18..50, by .link(..): its sends may be delayed (2 slots in flight before it), then the recovery allowance (10 slots)
  oracle verdict: pass
```

**Header.**

- The backend and why, then one label per op (section 7 vocabulary, with what the op
  does on this backend), then the determinism mode.
- Preconditions: scheme, timing, sync profile, storage, and on in-process and UDP the
  timing lines of section 7.
- Quorum labels ("2 of 4 down from slot 30 exceeds f = 1: the floor will fail"); quorum
  loss is labelled, never refused.
- The **exceeds f** label, over the nodes in the table of section 4.
- "counted correct: node 2 carries a .sim_node ..." and "declared .byzantine with no
  behavior".

**Always-on oracles**, from the records, by origin node:

- *agreement*: correct nodes that record a block or commit for a slot agree. "all
  empty (every lane excluded)" means it held over nothing proposed.
- *no-equivocation*: no correct node sends two different votes (vote, path-vote,
  finalized, Coda prepare, vote1, vote2) under one key within one persist era;
  re-votes across a lost persist are exempt and reported as lost-persist re-votes.
- *finalization*: at most one per slot per node, checked in step.
- *tx oracles* when the scenario sends txs: `tx-committed`, `tx-duplicates`.
- *op activation*: every lifecycle op took effect; every wire rule acted at least once;
  every injection reached a live recipient; a fragment attack killed something; a
  double vote fired; declared milestones were met. An undeclared restart hazard that
  never arose prints "vacuous, NOT passed" without failing.
- *liveness floor* (`Assert` only): every judged (node, slot) has a block by the run's
  end, on any path. It is judged outside the **scopes** below and checks existence,
  not timing: use `run.commits(node)` times for recovery speed.

| cause | scope (not judged) |
|---|---|
| crash at c, restart at r | that node, c-2 .. r+20 (to its State Sync anchor if it syncs, at most r+50) |
| crash never restarted | that node, c-2 .. end |
| join at j | that node, frozen_at-2 .. j+20 (short) or until anchored, at most j+50 (far) |
| `.byzantine`, `.behavior`, `.sim_node` | that node, whole run |
| typed wire op over `a..b` | its nodes (below), a-2 .. b+10 (a hold: from the later of b and its cap's slot + 1) |
| `.sim_drop`/`.sim_delay([ids], ..)` | those nodes, whole run, or a-2 .. b+10 with `_during` |
| `.inject`, first at slot a, last at b | the recipients, a-2 .. b+10 |
| `.inject_fragment` over a..b | the victims, a .. b+10, extended to the poison's tail |
| `.link_latency(a, b, ..)` | every node, a .. b+10 |
| `.sim_at(s, ..)` | **every node, s .. end** |
| `.sim_network(..)` | **every node, whole run** |
| `.sim_observe`, `.sim_probe`, `.jitter`, `.geo_network`, `.clock_offset`, `.double_vote`, `.node_config`, `.txs`, checks | nothing |

A windowed op (a typed wire op, a `_during` hatch, `.inject`, `.inject_fragment`,
`.link_latency`) whose last slot (a hold: its release) plus the 10-slot recovery allowance
reaches `slots` is refused under every outcome, naming the `.slots(..)` that works; a
restart is checked the same way plus K (10 slots) under `Assert` only, a short join plus K
under every outcome.

A wire op's nodes: every node for `.partition` and `.mtu`; the node for `.isolate`,
`.late_votes`, `.drop_last_fragment`, `.delay_past_ttl`; senders and recipients for
`.drop_kind`, a lossy `.link` and `.rule`; senders for `.delay`, a delaying or
duplicating `.link` and `.hold_until`.

**The verdict line** is `oracle verdict: <result>`:

- `pass`: Assert, nothing fired, the floor held.
- `safety pass; liveness NOT judged (every (node, slot) scoped out by ..)`: the floor
  judged nothing. The test passes, and your checks are the only liveness evidence.
- `expected-violation-observed: <oracle>`, or `characterized`: the mode was met.
- `vacuous: <reasons>`: the run proved nothing ("agreement compared nothing", "<op>
  never took effect", "<rule> dropped nothing", "released nothing by its trigger",
  "delivered nothing", a milestone not met, a short join that State Synced). **The test
  fails.** Fix the scenario.
- `inconclusive: <reasons>`: a measurement the run depends on is missing (an
  unmeasured gate, a possibly-missed fragment, an unjudged node), or the run left the
  envelope (`distorted: ..`, first) and failed only its liveness floor. **The test fails**
  on the sim; at runtime it reruns (below).
- `fail: <causes>`: an oracle fired unexpectedly, the floor failed ("liveness floor:
  no block node 3 at slot 12..=39"), the expected violation was not observed (with
  hints), or a host failure (a node panic, a node not up in time, hub or mux loss, or a
  genesis bind margin missed on every attempt). A failure that
  matches a known issue says so: `fail (known F-sender-auth — ..; pinned by ..)`.

Fail outranks vacuous, which outranks inconclusive, which outranks pass; an observed
expected violation outranks inconclusive. The verdict line is printed, then `.check`s
and `.sim_check`s run, then on the sim the run repeats on parallel threads and must
give the same `run_digest`; only then is the verdict asserted. A panicking check
therefore fails the test with its own message, masking a failed verdict's panic text:
read the printed verdict line (`--nocapture`). The test passes only if the verdict
passed, every check passed and the digests match. At runtime the checks run inside each
attempt, outside the rerun and distortion policy below: a check that panics on the
selected backend fails the test at once, with no rerun, whatever the verdict.

**Runtime reruns.** The sim never reruns. On in-process and UDP a run that did not pass
may rerun once, on the same seed, under a solo lease taken after its own lease is
released; the output labels it `solo rerun`:

| first run | action |
|---|---|
| missed the genesis bind margin on all three attempts | solo rerun (three attempts again): pass ⇒ warn `inconclusive (bind margin)`; inconclusive with the floor held ⇒ warn `inconclusive after a solo rerun`; missed again ⇒ red host failure; otherwise red, labelled |
| vacuous, or a fail with a safety oracle violated (`tx-committed` too) | red, no rerun |
| a fail on the liveness floor alone in a distorted run (now `inconclusive: distorted: ..`) | rerun: pass ⇒ warn `inconclusive (distorted)` and pass; the floor failing again, distorted or not ⇒ red `[reproduced 2/2]`; inconclusive with the floor held ⇒ warn `inconclusive after a solo rerun` and pass; otherwise red |
| inconclusive, above the timing-faithful n | warn `inconclusive (host-bound)` and pass, no rerun |
| inconclusive | rerun: pass ⇒ `pass [rerun]`; inconclusive again with the floor held ⇒ warn `inconclusive after a solo rerun` and pass; otherwise red |
| any other fail, the liveness floor alone in an undistorted run included | rerun for the label, red: `[intermittent 1/2]` if the rerun passes, `[reproduced 2/2]` if it fails, else `[rerun vacuous]`, `[rerun inconclusive]` or `[rerun margin-missed]` |

A warning goes to stderr as `::warning title=pq-harness::<test> ..` (a GitHub annotation
in CI) and as a JSON line in `warnings.jsonl` in the admission dir. A line has `run`
(`GITHUB_RUN_ID-GITHUB_RUN_ATTEMPT-GITHUB_JOB`, or else the parent pid and its start time,
`<pid>@<starttime>`), `test`, `warning` and `reasons`, and where they apply `rep` (1-based,
as printed), `seed`, `known` (the known issue the failure matches), `backend` (the
backend, on cross-backend lines and on a crossed backend's own warnings) and
`cross_backend`. An intermittent fail on the liveness floor alone also writes a triage line
there, and stays red. After 5 runtime runs in one process were distorted on their first
judged try, one more warning (`distorted runs`, also a line there) says the host is likely
outside the envelope; under nextest, one process per test, it rarely fires. Under
`.repeat(n)` each rep follows this on its own.

**Cross-backend reruns.** With `PQ_CROSS_BACKEND=1` (echoed in the header), a scenario
whose run passed reruns on every other backend that serves its question, whose node cap
covers n and on which every catalog row is native (an emulated row, even an allowed one,
leaves that backend out), ignoring `.pin`. The sim reruns with the scenario's reps, a
runtime backend with at least 3. Each backend's run settles on its own as above (its own
leases, reruns and warnings; a crossed backend's warnings carry its `backend`), then the
backends are compared:

- red: a rep on some backend fails on its own, a cause other than the liveness floor, an
  expected violation not observed or a distortion (a safety oracle fired under Assert, a
  node or host failure, an inconclusive runtime rep that was not warned);
- fidelity note, not red: an inconclusive rep on a crossed sim; the expected violation
  observed on one backend and not on another; the liveness floor held, failed, skipped or
  reported differently; vacuity on one backend and not on another; or a `.check` that
  panicked on a crossed backend, which carries the panic message (author checks often
  assert sim-exact timing), while on the selected backend a panicking check still fails
  the test as usual. A panic inside the run view the check reads (`acted` on a missing
  wire op) stays a panic.

The output prints one line `<test>: cross-backend: sim 1/1 pass; in-process 3/3 pass`
with each red and note under it. Reds and notes also go to `warnings.jsonl`, with
`"cross_backend": "red" | "fidelity note"`. The describe pass lists the backends a
scenario would cross to as `crossable`. `scripts/nightly.sh [libtest args]` runs the
scenarios binary this way under the `harness` profile, keeps its log under
`target/nightly-logs/`, and appends its exit, its failed tests and the `warnings.jsonl`
lines whose `run` is its own to `target/pq-harness-nightly-summary.txt`
(`PQ_HARNESS_NIGHTLY_SUMMARY` moves it).

**Refusals** panic with `<test>: refused before genesis:` and one reason per line, or
`refused: no backend meets the scenario's needs` with one `sim: ..`, `in-process: ..`,
`udp: ..` row each. Reasons name the fix ("restart at Slot(11) or later", "set
.slots(370) or more", "allow it with .allow_emulated(OpKind::Hold)"). Ship an expected
refusal or vacuity with `#[should_panic(expected = "refused")]` or the exact text (a
vacuity expectation fails in the describe pass, which runs nothing):

excerpt of tests/scenarios/rules.rs::a_drop_kind_that_never_flows_is_vacuous
```rust
#[should_panic(
    expected = "vacuous: .drop_kind(Slot(20)..Slot(40), [1], [0, 2, 3], {\"tx\"}) dropped nothing"
)]
fn a_drop_kind_that_never_flows_is_vacuous() {
    base().drop_kind(WINDOW, [1], [0, 2, 3], ["tx"])
}
```

## 9. Writing an honest scenario

The harness can only check what it can see. Most dishonest scenarios pass.

- **Make the dangerous moment happen, and assert that it did.** Behaviors, injection
  effects and hatch closures have no built-in activation check beyond "it ran". Every
  scenario carries an explicit activation check: a `run.delivered(op)` or
  `run.accepted(op)` count, `run.acted(..)`, `run.overtakes(..)`, a declared milestone
  (`.expect_open_revote`, `.expect_restart_hazard`), or a sim reader (`sent(kind)`,
  `sends()`, `equivocations()`) showing the attack's messages left and arrived.
- **Positive and negative controls are two tests.** "Compared with a control run" can't
  be one test. Write the attack with an absolute assertion, and commit its negative
  control beside it: the same scenario with the attack's cause removed, asserting the
  opposite. Both must pass; a meter that reads the same in both measures nothing.

excerpt of tests/scenarios/persist.rs::restart_after_voting_positive_control_persist_lost_revotes_the_open_slot
```rust
fn restart_after_voting_positive_control_persist_lost_revotes_the_open_slot() {
    open_at_restart(restart_after_voting_held(wide(), Persist::Lost, revoted()))
        .sim_check(|swarm, _| assert!(revoted_at(swarm, VOTED)))
}
```

excerpt of tests/scenarios/persist.rs::restart_after_voting_negative_control_persist_kept_never_revotes
```rust
fn restart_after_voting_negative_control_persist_kept_never_revotes() {
    restart_after_voting_held(wide(), Persist::Kept, Outcome::Assert)
        .expect_restart_hazard(2)
        // ...
}
```

  Here the open slot is forced by holding the peers' votes until the node reboots
  (`.hold_until` with `Trigger::Booted`), the milestone proves the re-vote landed while
  the slot was open, and the probe `open_at_restart` asserts the slot was still open.
- **A meter must be able to move.** Before trusting a number, remove the attack (or
  flip the beyond-f knob) and see it change. "The protocol absorbs it" needs a meter
  that moved without the defence, not one that read zero in both runs.
- **Read the judged ranges.** The floor line prints exactly which (node, slot) it
  judged. A scenario whose hatches scope everyone out has no liveness result: add a
  `.check` over `run.commits(..)` or narrow the hatch (`.sim_drop([ids])` instead of
  `.sim_network`, a typed op instead of `.sim_at`).
- **Agreement over empty blocks is not safety of substance.** If the header says "all
  empty", nothing was proposed; assert included lanes as `fast.rs` does.
- **Beyond f is labelled, not refused.** When a finding needs more than f faulty senders,
  write the test of the correct behavior as `#[ignore = "<finding>: why"]`, and next to
  it a `_today` test that pins what happens now with `ExpectViolation` or
  `Characterize`:

excerpt of tests/scenarios/spoofing.rs::finalized_forged_from_f_plus_one_senders_forks_the_target_today
```rust
#[ignore = "F-sender-auth, F-cadence-unsigned: Finalized is unsigned and the sender unauthenticated, so f+1 forged senders make a validator finalize their metablock"]
fn finalized_forged_from_f_plus_one_senders_changes_nothing() {
    untouched(
        "spoofing finalized f+1".to_owned(),
        SLOTS,
        SLOT,
        forge_finalized_at_the_target(),
    )
}

fn finalized_forged_from_f_plus_one_senders_forks_the_target_today() {
    finalized_forks_the_target()
}
```

- **Use `Characterize` only when the run is beyond f or the liveness floor is expected to
  fail; say why** (in the test name or an assertion message). The header's "exceeds f"
  label alone is not a reason: `.node_config`, withholding drops and `.inject` senders raise it. A within-f attack runs under
  `Assert`, so the floor judges every (node, slot) the attack leaves in scope.
- **Don't conclude from code reading.** State only what the run's records and your
  asserts show; say "not shown" otherwise.
- **Don't fake a runtime question with a hatch.** If the attack needs frames, sockets,
  processes or wall-clock time and the op is unsupported on the backend that would
  answer it, write it with the honest question and typed op and ship the refusal.

## 10. Gotchas

- Sim closures (`.sim_node`, `.sim_network`, `.sim_at`, `.sim_drop`, `.sim_delay`) and
  `.behavior` wraps are `Fn` and run again for the parallel rerun: build per-run state
  inside the closure (a router's own fields), or the rerun diverges ("a hatch keeps state
  across the two runs"); an `Arc` shared with a check may only record, never steer. `.sim_check`,
  `.sim_probe` and `.sim_observe` run once, on the sequential run.
- `swarm.set_network(..)` replaces the whole network including `.sim_network` drop
  rules; `drop_any` takes the network's one drop slot. Never set a mid-run network
  faster than 10 ms links: the parallel rerun's lookahead asserts on it.
- Slots commit before their deadlines (under the `Sim` preset about 470 ms, nearly five
  slot intervals), and the run goes on 10 slots past `slots`, so nodes record more than
  `slots` blocks. A fault window `a..b` therefore first stalls about slot `a + 5`; slots
  `a..a+5` were decided before it opened.
- `Time - Time` gives a `ClockDiff`, so compare sim times with `abs_diff`; `RunView`
  times are `Offset`. `CommitPath::ChainSync` marks a block filled by Chain Sync
  without its own consensus.
- A `.sim_node` must build its node from the `NodeSpec` it is given; with a transport
  it must use `validator`, `wrap_router` or `mute`.
- Wire rules and `.sim_drop` judge a message once, when it is sent: a message sent
  before a drop window opens (slow link, rule delay) still arrives inside it.
