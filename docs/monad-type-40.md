# Baseline native transaction development profile

Snapshot: 2026-11-12; RPC compatibility fixes: 2026-11-13; numeric-bound amendment: 2026-11-16; Rust client crate: 2026-11-17. Branch: `feat/monad-type-40`.

## Matched revisions

- Consensus base on `master` is `d008766007e5e8e5560ccad9e1831ad2b8ce369c`.
- Execution base on `main` is `616b743998f340a1aeee8dccb9d6f7416ad02c7c`. The `monad-execution` submodule pins `1bd947c81d687a54e6025885be257f75788d5c70`.
- RPC and its archive readers live in [monad-services](https://github.com/category-labs/monad-services). Its workspace pins BFT and the matching execution revision so RPC, archive readers and consensus share one transaction type. See the [RPC compatibility report](https://github.com/category-labs/monad-services/blob/feat/monad-type-40/docs/rpc-type40-compatibility.md).
- Viem vector source: `40e3a58c1c8c9c0326558eee8991992173059ea4`.
- Protocol source: the supplied universal transaction draft's main injection design, SHA-256 `79ce4f8c4910a71e3a2932c1083312577e2ef99774a98ddba081bf20face1cb9`.

Build the consensus node, execution engine and RPC service from the matched revisions. The execution client preserves partially specified native fee caps, and native receipts require an explicit success or failure status.

## Scope and commitments

This profile accepts ordinary sender-paid, single-call or contract-creation transactions on devnet chain **20143** after Prague. It supports access lists. It rejects authorization-list feature `0x05`, sponsorship, batching, unknown features, nonempty auxiliary data and nonempty receipt extensions.

Confirmed milestone decisions (2026-11-12): reject feature `0x05` even when its authorization list is empty, and retain the [pre-NEXT devnet configuration](#required-devnet-fork-setting). Native EIP-7702 execution and reconciliation of NEXT's gas rules remain outside this milestone.

```text
canonical = 0x40 || RLP([chainId, signedFeatures])
signDigest = keccak256(0x40 || RLP([chainId, features with 0x06 = []]))
txHash = keccak256(canonical)
submission = 0x40 || RLP([chainId, signedFeatures, []])
receipt = 0x40 || RLP([status, cumulativeGasUsed, logsBloom, logs, []])
```

Required feature keys: `0x01` nonce, `0x02` gas, `0x03` CALL, `0x06` signature and `0x07` inclusion gas bid. Optional `0x04` is an access list. CALL contains exactly keys 1 destination, 2 value and 3 calldata. All maps have unique ascending single-byte keys. All RLP containers are bounded before nested decoding; integers are minimal unsigned encodings. Empty destination means contract creation.

Native outer chain IDs are uint64 and fee caps are uint128; values and signature scalars remain uint256, and nonce/gas remain uint64. Admission requires the actual development chain ID without truncation. Received signatures are never normalized: recovery and validity reject high-s/invalid signatures. The maximum encoded uint64 nonce is invalid under EIP-2681, and gas × fee/balance accounting remains uint256 (a uint64 × uint128 product fits).

Omitted and explicitly empty access lists execute equivalently but have different commitments. Presence survives Rust decoding, C++ decoding, storage and execution-event reconstruction. RPC returns the canonical transaction hash, not the submission hash. Internal ledger, gossip and trie objects use canonical bytes.

Block and IPC items add RLP framing around that identity: typed envelopes are byte strings containing the raw canonical bytes, while legacy Ethereum envelopes remain lists. Transaction and receipt readers bound the item before decoding and require exact consumption. The wrapper does not enter the transaction hash or signing digest.

Database adapters explicitly distinguish two existing stored representations: C++ TrieDB stores raw EIP-2718 bytes inside the record's byte-string field, whereas Rust archives store network RLP bytes there. `TxEnvelopeWithSender` and `ReceiptWithLogIndex` bound both the outer record and that field, decode the appropriate representation exactly, then consume only the required metadata. Archive writers retain their existing representation; no storage migration is introduced. This compatibility is confined to stored records.

## Implementation boundaries

The shared [`monad-transaction`](../monad-execution/rust/crates/monad-transaction/) crate owns native Rust transaction/receipt codecs and aliases for Alloy's generic RPC representations. Existing Ethereum variants continue to use Alloy signed payloads and encoders. The native transaction and mixed envelope implement Alloy's `Transaction` trait; `TxMonad` implements `SignableTransaction<Signature>` with the existing native signing preimage. BFT uses its execution submodule. Services pins that same execution revision for its RPC and consensus dependencies. The companion `monad-alloy` client adapter lives in the same execution Rust workspace and remains outside the node dependency graph.

Native envelopes now flow through RPC submission, sender recovery, pool ingress and forwarding, proposal generation, block validation, block persistence, state readers, archive adapters and RPC buffers. Fee sorting and fee-history rewards use uint128 values. Transaction-generator readers accept mixed native/Ethereum blocks and receipts; its raw-send helper applies native submission framing. Execution dispatch uses the existing single-call EVM, sender-paid fees and normal nonce/account rules.

`eth_call` and `eth_estimateGas` preserve explicit `type: "0x40"` and use canonical bytes through the execution bridge. Transaction, block and receipt responses retain standard RPC fields. Both raw-submission methods use the three-field decoder. Node-managed signing and explicit native `eth_fillTransaction` are outside this milestone.

The draft's separate execution/consensus input objects and new header input roots are deferred: this profile produces no such inputs. Native transaction support adds no voting/finality algorithm or EVM opcode changes.

## Required devnet fork setting

Execution's default devnet is `MONAD_NEXT`, while the matched BFT source models Prague-era transaction gas. NEXT additionally charges access-list bytes under EIP-7981. For this baseline set:

```sh
export MONAD_DEVNET_FORK_TS=18446744073709551615
```

Apply that environment to **execution and RPC** (which hosts an execution engine), and genesis initialization. At the execution pin above, it selects `MONAD_LATEST_STABLE_REVISION`, now `MONAD_TEN`, whose relevant transaction gas rules match the BFT baseline. TEN uses page-encoded storage; the integration profile selects `MONAD_DB_STATE_MACHINE=monad`. Supporting NEXT requires separately reconciling the fork rules; do not use the default NEXT configuration for this milestone.

The optional [Compose overlay](../docker/single-node/nets/compose.type40.yaml) sets the fork timestamp for genesis and execution. Set the same variable in the environment of the separately launched `monad-rpc` service. From `docker/single-node/`, the existing source-build launcher can use it with:

```sh
COMPOSE_FILE=compose.yaml:compose.type40.yaml ./nets/run.sh --toolchain gcc-avx2
```

The launcher requires the project's Docker/toolchain setup and builds the local checkouts. Use a fresh data directory. This launch command has not been verified as a running network in this workspace.

The execution event header gains a uint8 presence flag in existing padding and has a new schema fingerprint. Build producers and readers together; use a fresh event ring. Production schema validation remains strict. The Rust `test-utils` feature reframes only historical Ethereum test snapshots, allowing their existing payloads to remain in regression coverage without accepting old live rings.

## Verification

Run from the repository root unless noted. Linux checks used x86-64 Debian, Rust 1.97.1 and Clang 19. The host was Apple Silicon; Linux checks ran through an amd64 container.

```sh
cargo test -p monad-eth-block-policy -p monad-eth-block-validator -p monad-eth-txpool
cargo test -p monad-eth-types -p monad-eth-txpool-types -p monad-eth-txpool-ipc
cargo test --locked --manifest-path monad-execution/rust/Cargo.toml -p monad-transaction
CC=clang-19 CXX=clang++-19 LIBCLANG_PATH=/usr/lib/llvm-19/lib \
  cargo test --manifest-path monad-execution/rust/Cargo.toml \
  -p monad-exec-events --features alloy
monad-execution/scripts/test-monad-type40.sh
CC=clang-19 CXX=clang++-19 LIBCLANG_PATH=/usr/lib/llvm-19/lib \
  cargo check -p monad-node -p monad-archive \
  -p monad-eth-txpool-executor -p monad-updaters -p monad-triedb-utils --all-targets
# In the matched monad-services checkout, with execution/TrieDB libraries linked:
cargo test --locked -p monad-rpc --lib
cargo test --locked -p monad-rpc --test ethereum_wire_compat
```

The standalone C++ script compiles the actual transaction/receipt codecs, recovery, gas functions and static validators. It uses Linux x86-64 AVX2 and initialized source submodules, plus Clang 19 in C++26 mode, Boost, GoogleTest, libsecp256k1 and TBB headers. It does not build the complete EVM or a node process.

Results recorded in November 2026, before the RPC repository split:

| Check | Result |
| --- | --- |
| Consensus policy, block validator and pool suites | 170 tests passed |
| Block/database adapters and IPC types | 10 tests passed, including 7 new framing/storage regressions |
| Shared Rust codec/RPC/trie-root regressions | 14 tests passed, including 4 new framing/stream regressions |
| C++ native plus existing Ethereum transaction/receipt RLP and validity tests | 30 tests passed, covering native validity and transaction-list framing alongside upstream Ethereum regressions |
| RPC receipt/log regression source harness | 3 tests passed; all 3 fail with the previous helper |
| Execution-event tests | 4 passed; 2 existing tests ignored; documentation test passed |
| Linux `cargo check --all-targets` for node, RPC, archive, pool executor, updaters and TrieDB utilities | Passed, including RPC test and benchmark compilation |
| Linux `cargo check --all-targets` for test utilities, mock swarm, consensus state, secp, TrieDB utilities and system calls | Passed, including transaction generator examples |
| C++ event writer syntax check with execution ctypes definitions | Passed |
| Rust formatting with BFT CI toolchain `nightly-2025-12-09`, execution formatting and Clang 19 formatting | Passed |
| Upstream license-header check against `origin/main` | Passed after updating newly added execution files to the required 2025–26 header |
| Compose overlay configuration | Confirmed setting reaches genesis, execution and RPC |

Coverage includes:

- SDK golden vectors in independent Rust/C++ codecs: exact canonical and submission bytes, signing preimages/digests, sender recovery and canonical hashes.
- RLP truncation/overflow, nonminimal quantities, missing/duplicate/out-of-order/unknown keys, unsupported feature combinations, high-s and invalid scalars.
- Five-field native receipts and empty auxiliary/receipt-extension boundaries.
- Exact transaction/receipt network framing, actual block-body and IPC/event decoding, and mixed Ethereum/native streams.
- Raw TrieDB and existing archive record decoding, unchanged archive writes, metadata boundaries and rejection of extra/truncated fields.
- Native/empty receipt log extraction, address/topic filters and mixed-block log metadata/ordering without panics.
- Bounded RPC transaction/fee-history round trips and unchanged Ethereum effective-fee behavior.
- Submission → pool → proposal → block-validation regression for owned/forwarded transactions, including canonical block-body round trip, wrong-chain and invalid-fee-bid rejection.
- Native execution-event reconstruction, presence fidelity and legacy Ethereum snapshot replay.
- C++ activation, dynamic pricing, fee/nonce bounds and existing intrinsic/calldata/access-list gas.

The original checks above did not link the complete node. Subsequent [integration PR #478](https://github.com/category-labs/monad-integration/pull/478), at `c493731b18c69bfe552995713645e3781e2d061d`, built BFT `d1861e6c3fbf5bbf2a57d65724fcc04958d4e831` with execution `75800de50c3983f536afa0ef1ee2966abfe2368c` and passed five live tests on two TEN validators plus a separate database RPC on category-box. These cover native submission, execution, receipts, canonical bytes, both trie roots, access-list simulation, creation, storage, logs and reverts, with an Ethereum EIP-1559 control. That profile still records the earlier pair; the RPC compatibility fixes below were validated separately against their exact source snapshot. The shared RPC fork-environment correction is [PR #479](https://github.com/category-labs/monad-integration/pull/479), merged into that integration branch. Live Rabby browser use, node restart/replay and MongoDB/archive-indexed queries remain unverified. Existing ignored event snapshot tests remain ignored.

## Review fixes (2026-11-12)

Both findings are fixed without changing canonical encoding, signatures or transaction identity:

1. **P1 — native log queries:** `receipt_envelope_to_logs_iter` uses the shared envelope's exhaustive `into_receipt()` accessor. It handles native and Ethereum receipts, including empty logs, through the same filtering path. Three regressions fail with the previous helper and pass with the fix.
2. **P2 — block/IPC framing:** both shared envelopes override the permissive Alloy network decoder with bounded, exact RLP decoding. Actual block-body, IPC admission/event and database adapter regressions cover the boundary. Raw canonical parsing remains separate from network parsing. Existing archive writes are preserved, with explicit support for both archive and TrieDB record payloads.

Independent Rust/C++ comparisons of 14,112 raw transaction/receipt cases found no differences in acceptance, re-encoding, hashes, signing digests or recovery. After the framing fix, both implementations reject the unwrapped, undersized and split-payload transaction-list probes; the correctly wrapped list is accepted and re-encodes identically.

## Main integration (2026-11-12)

Execution includes upstream `main` at `27ad173ddf730deadc433987770e5c886ff1255b`. Conflict resolution retains the two-field canonical identity, separate submission envelope and five-field native receipt. Native activation now fits upstream's trait-based type validation and still requires Monad traits, Prague or later, and chain 20143. The expanded regression also rejects Ethereum Amsterdam traits and unknown transaction types.

Execution events use upstream's `monad_address`/`monad_bytes32` types. The native presence flag is unchanged, and the schema fingerprint was refreshed from the merged headers. Historical Ethereum snapshots and native canonical reconstruction pass with the new fingerprint.

At this November revision, the RPC forwarded an explicit `validation` argument and rejected `validation: false`. The current service supports both validation modes and forwards the selected mode to execution.

The pre-NEXT environment setting remains required. The merge introduces no change to this milestone's agreed scope. All codec, policy/pool, event, RPC log-harness and Linux compilation checks above were rerun against the merged source; Rust/C++ differential acceptance, encoding, hashes, signing digests and recovery still agree across 14,112 cases. The later TEN integration run is recorded above; wallet interoperability remains unverified.

## Ethereum RPC compatibility review (2026-11-12)

The [compatibility report](https://github.com/category-labs/monad-services/blob/feat/monad-type-40/docs/rpc-type40-compatibility.md) compares this PR with master across existing Ethereum transaction types. Regression tests cover wire representations, hashes, fee calculations, simulation request conversion and raw-submission policy. Two regressions were reproduced and are corrected on this branch: wrong-chain submissions again return `-32003`, and missing/null receipt prices default to zero while preserving valid uint256 values. The receipt fix affects Rust consumers rather than the server's emitted receipt JSON. Category-box validation on 2026-11-13 passes all 221 tests: 17 shared-crate tests, 13 wire tests and 191 RPC unit tests. Formatting passes in both Rust workspaces. The execution fix was committed first as `d2fadff7c960e655ff7d3e76ea244f4dc8346aa4`; the BFT gitlink recorded that commit before the numeric-bound amendment below.

## CI cleanup (2026-11-13)

Native dependency entries follow the workspace's ordering, test-only dependencies are scoped to development targets, and obsolete Alloy dependencies/imports are removed. The compatibility tests use the exact repository license header. Benchmark/test conversion cleanup preserves behavior; transaction codecs, signing, hashing and fork selection are unchanged.

OpenRPC validation still runs for fork PRs. Its diff is always written to the job summary; posting a PR comment is restricted to same-repository branches because fork tokens are read-only. The schema artifact remains available. Eight routing checks cover changed/unchanged schemas, fork/same-repository PRs, and creation/update of comments.

License, lockfile, dependency ordering, unused-dependency and formatting checks pass. Category-box also passes release Clippy across all targets/features with the CI deny list. Existing non-fatal warnings remain. Logs are retained in the integration checkout under `.build/type40/category-box-ci-3352/`; the integration profile records the final node commits used for its subsequent network run.

## Alloy numeric-bound amendment (2026-11-16)

Approved scope: native fee caps are `u128`; outer chain IDs are `u64`. This narrows the main draft's fee domain without changing in-range RLP bytes, signing digests or canonical hashes. Value, balances, accounting and signature scalars remain `U256`. Authorization-list chain IDs are unaffected; native authorization lists remain unsupported.

Rust decoders reject oversized inputs. The unchanged C++ decoder still parses uint256 quantities; C++ static validation rejects the same oversized native quantities. Consequently, earlier raw-codec differential results are historical: structural decoding now intentionally differs for wide native values, while executable validity must agree. The C++ decoder, transaction/event layout, event writer and schema fingerprint are unchanged. Only the Rust event reader's three field conversions change, using checked conversion under validated-event invariants.

RPC aliases now use Alloy 2.0.4's generic transaction, receipt, block and fee-history types. Native simulation checks user fee caps before gas filling; native JSON readers reject oversized `gasPrice` metadata instead of saturating it. Existing Ethereum conversion/admission behavior remains covered by differential regressions. Wrong-chain native IDs within uint64 retain `-32003`; IDs above uint64 fail decoding and use each raw method's existing decode-error category.

Execution commit `6be73f870c34e4ba380dfe8ec0e6430d8022edeb` introduced the numeric-bound amendment; the current submodule pin also includes the client adapter described below. No deployment or data migration has been performed. Before deployment, audit historical native transactions for oversized quantities or use a fresh devnet. Viem/Rabby numeric validators remain a follow-up.

Validation on Linux x86-64 category-box used isolated source and build copies based on BFT `f8858f4704fb9eb562bfabcb887e149117cbaa27` and execution `d2fadff7c960e655ff7d3e76ea244f4dc8346aa4`, with this amendment applied. Commit preparation updated documentation and the execution gitlink; the implementation and regression tests match the validated source manifest. The shared devnet and demo were left running unchanged. Results:

| Check | Result |
| --- | --- |
| Shared transaction crate, release | 19 passed |
| Execution-event reader with `alloy,test-utils`, release | 4 passed and 1 documentation test passed; 2 existing snapshot tests remain ignored |
| Policy, block validator, pool and block/IPC type suites, release | 180 passed |
| Ethereum RPC wire compatibility, release | 14 passed |
| Complete RPC unit suite, release | 193 passed |
| Standalone C++ transaction/receipt codecs and static validation | 31 passed |
| BFT release Clippy, all workspace targets/features, repository CI deny list | Passed; existing non-fatal warnings remain |
| Shared transaction crate Clippy | Passed |
| Unused dependencies (`cargo shear`) | Passed; existing test-target and unlinked-file warnings remain |
| Rust/C++ formatting, dependency ordering, locked dependency resolution and license headers | Passed |

The boundary tests retain the original SDK fixtures: in-range bytes, signing digests, sender recovery and hashes still match; wide fixtures now prove Rust rejection and C++ validation rejection. Additional regressions cover uint64/uint128 maxima and overflow, unchanged uint256 values/accounting, checked event reconstruction, native simulation before fee normalization, native RPC metadata overflow and upstream Ethereum price-reader behavior. No dependency versions changed; the node example and mock-swarm tests explicitly depend on the existing Alloy trait crate.

An independent review also exercised 480 freshly signed boundary cases: 180 in-range cases matched Rust and C++ on canonical bytes, signing preimages/digests, hashes and sender recovery, while all 300 oversized cases were rejected by Rust decoding and C++ validation. RPC transaction round trips, metadata overflow rejection and effective-price/tip calculations passed. The probe and its results are retained in the validation directory's `review/` subdirectory.

Logs and the tested source manifest are retained in `/home/hsellami/Projects/monad-integration/.build/type40/alloy-widths-20261116/`. This run verifies the paired source and regression suites; it does not deploy the narrower profile or establish restart/replay compatibility for old wide native transactions.

## Rust crate separation (2026-11-17)

The execution repository owns two separate workspace crates: `rust/crates/monad-transaction` for shared protocol code and `rust/crates/monad-alloy` for client integration. BFT and execution adapters depend directly on `monad-transaction`; the client crate depends on it and upstream Alloy 2.0.4. No separate repository, external checkout or new git pin is required. BFT continues to use its existing execution submodule.

The new unsigned `TypedTransaction` implements Alloy signing traits. Newly signed native envelopes normalize low-s and recompute canonical hashes; existing decoders never rewrite received signatures. The provider preserves explicit `0x40` through estimation/signing and adds empty auxiliary data only for wallet or signed-envelope submission. It checks the returned canonical hash, and synchronous receipts also require `type: 0x40`. Raw-send APIs remain literal and require `encode_submission()` bytes from callers. Ethereum envelopes retain their existing bytes.

The execution workspace contains the tests, fixtures, client example and [client instructions](../monad-execution/rust/crates/monad-alloy/README.md). Its existing Rust CI covers both crates; fixture checks compare the protocol/client copies with C++'s independent Viem snapshot. Selecting just these crates does not build the C++ execution engine. Node adapters do not acquire provider or transport dependencies.

Native/receipt/framing/RPC implementation files, C++ validation and codecs, execution-event adapters/layouts/schema, storage and RPC wire contracts are unchanged. The crates retain GPL-3.0-or-later. The execution gitlink includes both crates at `cf7d565bc557e1c57eebb1e175be064b8717d3c4`.

Validation of the execution-owned layout passed locally with its existing Rust 1.91.1 toolchain and on Linux x86-64 category-box with the paired BFT Rust 1.97.1 toolchain:

| Check | Result |
| --- | --- |
| Protocol and client suites | 44 passed (19 protocol, 25 client) |
| Client documentation example | 1 passed |
| Protocol/client Clippy, all targets, warnings denied | Passed |
| Execution-event reader, release, `alloy,test-utils` | 4 tests and 1 documentation test passed; 2 existing snapshot tests ignored |
| Ethereum RPC wire compatibility, release | 14 passed |
| BFT release workspace check, all targets and features | Passed; existing non-fatal warnings remain |

Formatting, rustdoc with warnings denied, fixture equality and dependency isolation also pass. BFT's manifest and lockfile are unchanged from the committed implementation. The execution lockfile retains every previously locked package version and adds the client dependency graph. Neither the execution toolchain nor C++ sources were changed.

The checked sources are based on BFT `32b270cb29c41579da77d71c7f361f1af534e25b` and execution `6be73f870c34e4ba380dfe8ec0e6430d8022edeb`, plus the client implementation committed as execution `cf7d565bc557e1c57eebb1e175be064b8717d3c4`. Commit preparation changed only publication notes and the execution gitlink after validation. Logs and source manifests are retained under `/home/hsellami/Projects/monad-integration/.build/type40/execution-sdk-crates-20261117/`. Earlier full policy/pool/RPC validation is recorded above; those broader suites were not repeated for the directory correction. The shared devnet and demo were not redeployed.
