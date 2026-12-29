# monad-pq-node

The post-quantum (Quantum Cadence) validator. It reads the same `node.toml` as `monad-mcp-node`,
extended with a `[pq]` table, and works with the `monad-mcp-rpc` and `monad-mcp-explorer`
binaries.

## Build

```sh
cargo build --release -p monad-pq-node -p monad-mcp-rpc -p monad-mcp-explorer \
    --bin monad-pq-node --bin monad-mcp-rpc --bin monad-mcp-explorer \
    --features monad-mcp-node/enable_stub
```

Keys are stub keys derived from small integers, so nothing of value belongs behind a node built
this way.

## Configuration

The mcp tables keep their meaning, except that the PQ node runs no windows:
`cadence.slots_per_window`, `cadence.sync_boundary_slots` and `cadence.lag_threshold` are read
by the mcp parser and unused here. Slot `s` has the deadline `genesis_deadline + s · cadence.slot_interval`, and the optional
`[pq]` table sets how slots open around it:

| key | default | meaning |
|---|---|---|
| `clock_skew_ms` | 2 Δ | the bound on how far two correct clocks are apart |
| `lead_ms` | max(Δ, `propose_before_deadline` + clock skew) | a slot opens this long before its deadline |
| `concurrency` | ⌈(lead + Λ) / τ⌉, Λ = (16 + 9 k) Δ, k = f + 1 at equal stake | the gate width B: slot `s` opens only once the node halted in every slot up to `s − B`; at its deadline a slot that is not open is declined (the all-⊥ vote, sent in a range) |
| `book_window` | max(2 B, 1024) | the decline book decides nothing beyond the agreed cap plus this |

The node refuses to start if `B · τ` is below the lead plus Δ, if the book window is below
`2 B`, or if the lead is below `propose_before_deadline`, and warns if the lead is below
`propose_before_deadline` plus the clock skew. The other `[pq]` keys (repeater, persistence,
`[pq.chain_sync]`, `[pq.state_sync]`) are documented in `src/config.rs`.

## Local swarms

`scripts/` runs validators on loopback, one process each, and checks that they agree
(`check.py`). Each script builds first unless given `--no-build`. Timing knobs (`PQ_DELTA_MS`,
`PQ_SLOT_MS`, `PQ_LEAD_MS`, `PQ_SKEW_MS`, `PQ_GATE_WIDTH`, ...) are documented in
`scripts/common.sh`.

```sh
monad-pq-node/scripts/single.sh [--secs S]              # one validator
monad-pq-node/scripts/swarm.sh -n 4 [--secs S]          # N validators, then the agreement check
monad-pq-node/scripts/e2e.sh -n 4 [--restart K]         # txs via explorer, rpc and udp; latency
                                                        # and agreement; optional kill -9/restart
```

A run dir (default: a new temp dir, `--dir` to choose) holds each node's config, log, ledger
and persist dir, plus `summary.json`.

## Before committing or pushing

These are CI's checks (`.github/workflows/rust.yml`) scoped to the `monad-pq-*` crates you
touched (`-p monad-pq-node -p monad-pq-cadence ...`):

```sh
cargo +nightly-2025-12-09 fmt -p <crates> --check
cargo sort --workspace --grouped --check
cargo update --workspace --locked
cargo shear
cargo clippy --all-targets --all-features -p <crates> -- <the -D/-A flags in .github/workflows/rust.yml>
cargo test --release --all-targets --all-features -p <crates>
PQ_SIM_SCHEME=d33_hollow cargo test --release --all-targets --all-features -p monad-pq-node  # hollow DA
```

`tests/scenarios/` holds the whole-validator scenarios on the deterministic simulator (fast
path, Coda, catch-up, State Sync, restart, loss, partition, stall, clock skew, equivocation,
spoofing, and a randomized adversarial sweep).

Deploying to a real network is not done from this repo; the deploy tooling lives with each
network's data in the infra repo.
