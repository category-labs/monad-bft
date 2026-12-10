# Flexible authentication, Level 1: consensus and txpool plan

- **Branch:** `feat/flex-auth-l1`
- **Base:** `feat/universal-tx-0x40-base` ([category-labs/monad-bft#3410](https://github.com/category-labs/monad-bft/pull/3410), `301106eb`)
- **Depends on:** monad `feat/flex-auth-l1`. Its `docs/flex-auth-l1-plan.md` holds the Level 1 rules and the canonical decision log.
- **Followed by:** monad-services `feat/flex-auth-l1`
- **Status:** draft, opened 2026-12-10

This file mirrors the status of the decisions that affect consensus. Update the execution plan's decision log first, then this file.

Line references point at `301106eb` and will drift as this branch changes.

## 1. Goal

Admit, forward, propose and validate 0x40 transactions authenticated with `FLEX_AUTH` (`0x0b`) and `SENDER` (`0x0c`), following the rules in section 2 of the execution plan. That means:

- verify every signature before inclusion;
- never verify for an account that cannot pay;
- match execution's validity and gas rules exactly.

## 2. Decisions this PR depends on

| ID | Decision | Status | Impact here |
|---|---|---|---|
| D1 | Level 1 scope | Decided | Only `0x0b` and `0x0c` become valid, and `0x0c` may accompany `0x06`. `0x05` and `0x0d` still fail decoding. Schemes `0x01` (ML-DSA-65) and `0x02` (SLH-DSA-SHA2-128s) are active. |
| D2 | Authentication gas | Open | `compute_intrinsic_gas`, and possibly `compute_floor_data_gas`, must match C++ exactly. |
| D3 | Verifier implementation | Proposed | Call execution's C API through the gitlink instead of a Rust verifier. |
| D4 | SLH-DSA library | Decided | SLH-DSA comes from #2966's verifier, through the execution C API (D3). No Rust implementation is needed here. |
| D5 | Rust transaction and authentication API | Open | Replaces the three `secp256k1_recover` call sites and the EIP-2 check. |
| D7 | Activation flag and active schemes | Proposed | New `ExecutionChainParams` fields, with `0x01` and `0x02` active. The pool and the validator check the gate before verifying. |
| D9 | Txpool verification order | Proposed | See section 4.3. |
| D10 | RPC surface | Proposed | New drop reasons are part of the IPC format shared with monad-rpc. |
| D12 | Verifier on its own branch | Decided | The verifier crate comes from monad `feat/flex-auth-verifier`, through the gitlink. |
| D13 | Build order inside Level 1 | Proposed | Commit order only, in one PR: first move the three sender call sites to `authenticate()` with `SENDER` and its ECDSA rule, then add flex verification. |

## 3. Baseline behaviour

### Where senders come from

Three production calls produce every sender, all through `monad_secp::RecoverableAddress::secp256k1_recover` (`monad-secp/src/recoverable_address.rs:25-53`):

- RPC ingress: `monad-eth-txpool-executor/src/lib.rs:649`
- forwarded transactions: `monad-eth-txpool-executor/src/lib.rs:716`
- block validation: `monad-eth-block-validator/src/lib.rs:382`

The function rejects a high-s 0x40 signature (`:32`). Its error type wraps only secp256k1 errors (`monad-secp/src/secp.rs:50`).

Everything downstream reads `Recovered::signer()`: pool grouping and sequencing, proposals, block policy (signer extraction, nonce and reserve-balance checks), system-call isolation, and txpool events.

### Concurrency

Recovery runs on the global rayon pool of 8 threads (`monad-node/src/main.rs:124-127`). The pool and the validator share no cache of verified signatures, and a duplicate forwarded transaction is recovered again.

### Txpool order today

1. IPC batching: up to 128 transactions or 8 ms (`monad-eth-txpool-executor/src/ipc/mod.rs:42-43`).
2. Sender recovery.
3. `PoolTx::validate` (`monad-eth-txpool/src/pool/transaction.rs:77-172`): size, system sender, restricted system call, minimum fee, static validation, maximum value and gas cost, EIP-7702 authorities.
4. Balance filter (`pool/mod.rs:209-225`).
5. Nonce lookup (`:227-249`).
6. `try_insert_txs` (`:262`).

### Validator order today

1. Transaction count.
2. Total gas.
3. Sender recovery (`monad-eth-block-validator/src/lib.rs:377-386`).
4. System transactions.
5. Proposal byte size (`:403-419`).
6. System nonces.
7. Static validation (`:456-464`).
8. EIP-7702 authorities.
9. Fees and nonces.

## 4. Work breakdown

### 4.1 Dependencies

- [ ] Bump the `monad-execution` gitlink to the execution Level 1 commit. The baseline pins `8c7209f2`, which is no longer on any branch.
- [ ] Path-link the verifier crate from the gitlink in `Cargo.toml`, the way `monad-transaction` already is (`:62`). The crate is built on monad `feat/flex-auth-verifier` (D12) and reaches this repository through the execution Level 1 commit.

### 4.2 Authentication (D3, D5)

- [ ] For 0x40, replace `secp256k1_recover` with D5's `authenticate()`. Keep ECDSA recovery and EIP-2 for the other types.
- [ ] Add an error type for flex failures, and map it in the validator (`monad-eth-block-validator/src/error.rs:97-98`).
- [ ] Skip the EIP-2 `normalize_s` check (`monad-eth-block-policy/src/validation.rs:153-159`) for flex transactions.

### 4.3 Txpool (D9)

- [ ] In the executor (IPC path `lib.rs:640-668`, forwarded path `:712-731`):
  1. Decode the transaction.
  2. Check the gate (D7) and the lengths.
  3. Check that the derived address equals `SENDER`.
  4. Build `Recovered::new_unchecked(tx, SENDER)`. Do not verify the signature yet.
- [ ] In `insert_txs` (`monad-eth-txpool/src/pool/mod.rs:136-273`):
  1. After the balance filter and the nonce lookup, drop transactions whose nonce is below the account nonce (the rule at `tracked/list.rs:148-151`).
  2. Verify the remaining transactions in parallel.
  3. Call `try_insert_txs`.
- [ ] Record in `PoolTx` (`pool/transaction.rs:60-68`) that a transaction was verified. Revalidation after a revision change (`static_validate_all_txs`, `tracked/list.rs:256-283`) then re-checks only the gate.
- [ ] Optional: skip verifying forwarded transactions whose hash is already in the pool.
- [ ] Accept or mitigate the trade-off: unverified transactions can now trigger account-state reads, which may reach TrieDB.

### 4.4 Block validation

- [ ] Run the gate, the scheme check and the proposal byte-size check (`lib.rs:403-419`) before verification.
- [ ] Verify in parallel, as recovery does today.
- [ ] Map flex failures to a validator error.

### 4.5 Static validation and gas (D2, D7)

- [ ] Extend the gate (`monad-eth-block-policy/src/validation.rs:70-77`) with the flex flag and the active schemes.
- [ ] Add authentication gas to `compute_intrinsic_gas` (`:266-305`), and apply the `compute_floor_data_gas` decision (`:307-312`).
- [ ] Append new `StaticValidationError` variants (`:22-57`) at the end, to keep the bincode indices. `NonceExceedsMax` is the precedent.

### 4.6 Chain configuration (D7)

- [ ] Add the flag and the active-scheme list to `ExecutionChainParams` (`monad-chain-config/src/execution_revision.rs:42-81`), and set them in `V_NEXT`.

### 4.7 Wire compatibility with monad-rpc

- [ ] Append new `EthTxPoolDropReason` variants at the end (`monad-eth-txpool-types/src/lib.rs:80-92`), with text in `as_user_string` (`:100-144`).
- [ ] Deploy together with the matching RPC. An event with an unknown variant ends the RPC's event stream (`monad-eth-txpool-ipc/src/lib.rs:221-227`).

### 4.8 System calls

- [ ] Isolation compares authenticated senders (`monad-system-calls/src/validator.rs:76-78`, `:128-191`). It holds as long as authentication runs first.
- [ ] Test that a flex transaction whose `SENDER` is the system sender, or the staking address `0x…1000`, fails authentication.

### 4.9 Mocks, tools and documentation

- [ ] Update sender recovery in mocks and tests:
  - `monad-updaters/src/txpool.rs:463` and `:601`
  - `monad-execution-state-read/src/in_memory.rs:270`
  - `monad-triedb-utils/src/mock_triedb.rs:156` and `:176`
  - the archive V0 readers (`monad-archive/src/model/block_data_archive.rs:426`, `index_repr.rs:161`)
- [ ] Add a post-quantum txgen generator for both schemes, and decode flex RPC objects in `rpc-request-generator`.
- [ ] Document the keys, validation and limits in `docs/monad-type-40.md`.

## 5. Capacity and limits

| Limit | Value | Effect |
|---|---|---|
| `max_eip2718_encoded_length` (`monad-eth-txpool/src/pool/transaction.rs:40-42`) | 384 KiB from V_TWO | Fits any Level 1 transaction. |
| `proposal_byte_limit` (`monad-chain-config/src/revision.rs:132`) | 1,500,000 bytes | About 280 ML-DSA-65 or 185 SLH-DSA transactions per block. This is the binding limit. |
| `tx_limit`, `proposal_gas_limit` | 3,750; 150M | Not binding for post-quantum transactions. |
| Forward egress cap (`monad-eth-txpool-executor/src/forward.rs:45-47`) | 384 KiB per message | About 72 ML-DSA-65 or 48 SLH-DSA transactions per message. |
| IPC batch; IPC frame | 128 transactions or 8 ms; 64 MiB | Unchanged. |

Benchmark the worst case on validator hardware: the validator checks a full block of post-quantum transactions, for each scheme, while the pool ingests the same load, both on the shared rayon pool.

## 6. Tests

- [ ] Authentication for both schemes with the execution vectors, including every negative case.
- [ ] Pool ordering: unfunded and stale-nonce transactions are never verified. Assert this with a verification counter.
- [ ] The gate in the pool and in the validator, including the fork boundary: rejected at T-1, accepted at T.
- [ ] A drop-reason serialization round trip with monad-rpc.
- [ ] The validator with mixed blocks: system, EIP-1559, 0x40 ECDSA and 0x40 flex transactions.
- [ ] The system-sender and staking-address cases.

## 7. Change log

| Date | Decision | Change |
|---|---|---|
| 2026-12-10 | All | Plan created. Statuses mirror the execution plan. |
| 2026-12-10 | D12, D13 | Mirrored: D12 decided, D13 proposed. |
| 2026-12-10 | D1, D13 | Mirrored: D1 decided, D13 reworded as commit order only. |
| 2026-12-10 | D1, D4, D7 | Mirrored: SLH-DSA deferred, D4 deferred, `0x01` is the only active scheme. |
| 2026-12-10 | D1, D4, D7 | Mirrored: SLH-DSA restored through #2966 (D4 decided); `0x01` and `0x02` are active. |
