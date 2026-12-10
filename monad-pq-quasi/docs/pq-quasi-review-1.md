# monad-pq-quasi review, round 1

Scope: the untracked `monad-pq-quasi/` crate (Lean spec and proofs, Rust implementation, differential and property tests, gate) on `michael/pq-quasi`, checked against arXiv 2612.06526 §3, §4.1, §4.2 and §5. This was a read-only review: no repo files were edited. The probe files are in the scratchpad at `/tmp/claude-1025/-var-home-mchen-github-monad-bft/8b872855-c396-4cf5-bde5-fcc43bd6437c/scratchpad/leanprobe/`.

## What I ran

- `sha256sum -c scripts/contract.sha256`: all OK. `lake build`: succeeded with 4495 jobs. `CheckAxioms.lean`: all 9 theorems rely only on `propext`, `Classical.choice` and `Quot.sound`. `gf256_rs_unique` and `unforgeability` also rely on the 7 `Quasi.Proofs.GF256Ring.*._native.native_decide.ax_1_1` axioms.
- `QUASI_LEAN_MODEL=… cargo test -p monad-pq-quasi`: 16 passed (5 unit, 8 differential, 3 property).
- Gate probes, run under the crate's toolchain (v4.37.0-rc2):
  - `Probe2.lean`: an unchecked `False` theorem added with `debug.skipKernelTC` passes the gate.
  - `Probe3.lean`: a `protected axiom` with a whitelisted name passes the gate.
  - `Probe4.lean`: `decide +native` is **not** a bypass; its axiom name fails the whitelist.
- I asked the model for `qots_sign` with an empty `sk`, and for cohort layouts at n = 186 and n = 187.

No Critical findings: the current proofs, statements and Rust code have no soundness or forgery bug. The highest-ranked items are a liveness bug in `q_combine`, its missing correctness theorem, and gate holes that today's tree does not exploit.

## Findings

| # | Rank | Area | Location | Finding |
|---|------|------|----------|---------|
| 1 | Important | Rust / spec | `src/quasi.rs:39`, `lean/QuasiSpec/Defs/Quasi.lean:26` | `qCombine` never verifies shares. One bad low-index or duplicate share makes the combined attestation fail even when 2f+1 valid shares are present. |
| 2 | Important | Lean statements | `lean/QuasiSpec/Statements.lean:52` | No theorem covers `qCombine`. `CorrectnessStatement` skips it and assumes a pre-sorted `S`, whereas the paper's Theorem 1 goes through qCombine. |
| 3 | Important | Gate | `scripts/gate.sh:19`, `scripts/gate.sh:29` | Two demonstrated bypasses: `skipKernelTC` with `addDecl` (no axiom is reported), and `protected axiom` under a whitelisted name. |
| 4 | Important | Crypto / API | `src/qots.rs:29`, `src/hash.rs:39` | No key generation and no one-time enforcement. Reusing `sk` across `ctx` leaks `sk_j` whenever an exposure is 0. The tweak binds no network, epoch or layout. |
| 5 | Important | Diff tests | `src/hash.rs:55`, `lean/QuasiSpec/Defs/Hash.lean:34` | ToyHash sees the tweak only as `7p+13c+17ch+19s mod 256`, so truncating a tweak field (step reaches 4080) goes undetected. `Blake3Hash` has no known-answer vector. |
| 6 | Important | Diff tests | `tests/diff_lean.rs:74` | Without `QUASI_LEAN_MODEL` all 8 differential tests "pass" silently, including in the hand-run precommit flow for pq crates. |
| 7 | Minor | Rust / spec | `src/quasi.rs:63`, `lean/QuasiSpec/Defs/Quasi.lean:38` | `qVerify` accepts ≥ 2f+1 shares where the paper requires exactly 2f+1, so attestations are malleable. |
| 8 | Minor | Lean statements | `lean/QuasiSpec/Defs/QOTS.lean:56` | `Break.valid .collision` does not tie the collision to the honest chain. The reduction targets collision resistance, a stronger assumption than the paper's (second-)preimage resistance. |
| 9 | Minor | Rust vs Lean | `src/qots.rs:39`, `lean/QuasiSpec/Defs/QOTS.lean:30` | A wrong-length `sk` diverges: Rust uses `[0;32]`, Lean uses `[]` (confirmed on the model). Rust also signs with a zero key without complaint. |
| 10 | Minor | Spec / oracle | `lean/QuasiModel.lean:76`, `scripts/contract.sha256` | The striped validity guard (`4≤n≤256, 1≤m`) exists only in the unhashed model glue, not in the spec. `QuasiModel.lean` and `gate.sh` are not pinned. |
| 11 | Minor | Rust API | `src/assignment.rs:25`, `src/assignment.rs:91`, `src/hash.rs:55` | Public `Layout` fields allow inconsistent layouts (`Cohort { k: 0 }` panics in `coords`). `ToyHash` is public production API. |
| 12 | Minor | Rust | `src/assignment.rs:40` | `(m + f)` overflows for huge `m`. Use `m.div_ceil(f + 1)`. |
| 13 | Minor | Design | `lean/QuasiSpec/Defs/Assignment.lean:72` | The cohort K deviation (maximal K) is sound, with m̂ ∈ [94,186]. Coordinates move only when K steps (n=187, 280, 373 at m=32), as with the paper's K. Document this. |
| 14 | Minor | Design | `lean/QuasiSpec/Defs/QOTS.lean:10` | The 255·d checksum chain is sound, but costs about 1.8x the verification hashing of base-256 WOTS at d=16 (n=4). |
| 15 | Minor | Lean statements | `lean/QuasiSpec/Statements.lean:64` | The statements cover a single context. Independence of keys across contexts is assumed, not modelled. |
| 16 | Minor | Diff tests | `tests/diff_lean.rs:287` | Layouts are compared only for n ≤ 300, and protocol tests only for n ≤ 256. Large cohort n is never compared with Lean (large K is covered through small m). |
| 17 | Minor | Perf | `src/quasi.rs:69`, `src/assignment.rs:113` | `q_verify` re-encodes the whole statement once per share. |
| 18 | Minor | Docs | `tasks/todo.md:13`, `tasks/todo.md:23`, `tasks/todo.md:70`, `tasks/todo.md:79` | Stale: D3 says no theorem depends on `native_decide` (`unforgeability` does). The `ChainHash` signature and the allowed-axiom list are out of date. |
| 19 | Minor | Conventions | `tests/props.rs:22`, `Cargo.toml:13`, `lean/README.md` | A qualified path call, an unused `serde` dev-dependency (cargo-shear), and template boilerplate in the README. |

## Details

### 1. [Important] `qCombine` does not verify shares, so combining fails under one bad share
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/quasi.rs:39` (Lean: `lean/QuasiSpec/Defs/Quasi.lean:26`)

`q_combine` does the following:
1. Sorts the shares by party.
2. Keeps the first share for each party (`dedup_by_key`, line 43).
3. Drops parties ≥ n.
4. Takes the 2f+1 **lowest** indices (line 47).

At no point does it check a signature. `todo.md` records this as the intended contract but gives no reason, and the task brief does not list it as a deviation. The paper's qCombine (§4.1, "output it if qVerify(...) = 1; otherwise, output ⊥"), and §2.1's "collecting 2f+1 valid, mutually non-conflicting qShares", both assume shares are validated.

Scenario: n = 4, f = 1. Party 0 is Byzantine and sends a share on M′ (or garbage). Parties 1, 2 and 3 send valid shares on M. `q_combine` returns parties [0, 1, 2], and `q_verify` rejects that attestation. The valid quorum [1, 2, 3] is never formed. With f Byzantine parties at indices 0..f-1, combining never succeeds. Shares authenticate themselves through QOTS, so the transport may not bind the sender. A relayer that injects a bogus share under an honest party's index, ahead of the real one, has the same effect, because the first share per party is kept.

Fix:
- Have `q_combine` take `(h, ctx, pks, msg)` and keep only shares that pass `qots_verify` on their word, before deduplicating.
- When a party has several shares, prefer one that verifies.
- Mirror the change in `Defs/Quasi.lean`, then state correctness through it (see #2).

### 2. [Important] `qCombine` is in no theorem; correctness skips it
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Statements.lean:52`

`CorrectnessStatement` builds the attestation directly as `S.map (qShareSign …)` with `S.Pairwise (· < ·)`, i.e. a list that is already canonical. Nothing proves either of the following:
- `qCombine` returns a canonical list of length 2f+1.
- `qCombine` returns `some` whenever at least 2f+1 distinct in-range parties are present.

The paper's Theorem 1 is stated through qCombine. The current statement is therefore QOTS correctness lifted to a hand-built attestation, and the executable `qCombine` (contract code mirrored in Rust) has no formal guarantee. Today only `qcombine_matches` and `attest_matches` tie it to anything.

Fix: add a `CombineCorrectStatement`. For any list of shares (in any order, with duplicates and out-of-range parties) in which every share for a party in some set `S` is honest on `msg`, with `|S| ≥ 2f+1` and every member of `S` below n:
- `qCombine L shares = some att`, and
- `qVerify … msg att = true`.

With #1 applied, extend it to: "honest shares plus arbitrary adversarial shares".

### 3. [Important] The gate can be bypassed in two ways (the current tree is clean)
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:19` and `:29`

The gate is the trust boundary for proof files written by agents. Both bypasses below reproduce under the crate's toolchain.

- **Unchecked declaration** (`Probe2.lean`): `set_option debug.skipKernelTC true in run_meta addDecl (.thmDecl {name := …, type := False, value := True.intro})` adds `bad : False` without a kernel check. A theorem that uses it prints `depends on axioms: [propext]`, so it passes the sorry grep, the whitelist and the "9 reports" count.
- **Disguised axiom** (`Probe3.lean`): `protected axiom Quasi.Proofs.GF256Ring.foo._native.native_decide.ax_1_1 : False`. The grep is anchored on `^\s*axiom`, so it misses `protected` and `@[…] axiom`. The name then matches the regex whitelist on line 29.
- `decide +native` is not a bypass: it produces `._native.decide.ax_…`, which the whitelist rejects.
- `Proofs/RS.lean` itself is unpinned. Whoever edits it can use `native_decide` together with `@[implemented_by]` to prove anything.

Fixes:
- **Pin the axioms.** Replace the regex with the exact 7 expected names (`mul_eq_tbl`, `mulT_assoc`, `mulT_xor`, `mulT_comm`, `mulT_one`, `mulT_zero`, `no_zero_div'`). Move those 7 lemmas, with their `tbl`/`mulT` definitions, into a hash-pinned contract file so the trusted `native_decide` surface is frozen.
- **Widen the source grep.** Drop the `^\s*` anchor and skip comment lines: `grep -rn -E '^[^-]*\baxiom\b' … | grep -v -E '^\S+:\s*--'`. Also forbid `skipKernelTC|run_cmd|run_meta|run_elab|addDecl|implemented_by|extern|unsafe|\belab\b|macro_rules|csimp` in `QuasiSpec/`. A bare `\baxiom\b` grep would fail on the current tree, because of the comment at `Proofs/RS.lean:85`. I ran both proposed greps on the current tree and neither matches.
- **Replay in the kernel.** Add an independent replay with `leanchecker`, which ships in the toolchain's `bin`. It exits 1 on `Probe2` ("(kernel) declaration type mismatch, 'Quasi.Proofs.bad'"). On the real tree, `lake env leanchecker QuasiSpec.Theorems QuasiSpec.Proofs.{RS,Quasi,QOTS,Assignment}` exits 0 in about 43 s. `leanchecker` trusts axioms, so it complements the pinned axiom list rather than replacing it.

Other gate notes:
- `GATE_ALLOW_SORRY=1` silently disables every proof check. Print a loud "INCOMPLETE" banner when it is set.
- `contract.sha256` can be changed in the same commit as a weakened statement. Make diffs to it a mandatory review item.

`native_decide` itself is confined (only in `Proofs/RS.lean`) and justified: it runs finite checks over 256² and 256³ cases on a product table, to get `CommRing`/`IsDomain` for `GF256`.

### 4. [Important] Production path: no key generation, no one-time enforcement, tweak not bound to a deployment
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/qots.rs:29`, `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/hash.rs:39`

`sk` is a caller-supplied `&[Digest]`, and `q_share_sign`/`qots_sign` are stateless.

- **Reuse across contexts.** The paper requires fresh keys per context (§2.1). Suppose a caller reuses one `sk` across contexts. The tweak changes, so `pk` changes, but any chain with exposure 0 (word byte 0, about d/256 per signature; or the checksum when every byte is 255) publishes `sk_j` itself. From `sk_j` the adversary can compute every position of chain j under any other context's tweaks. In that context it can then lower coordinate j to any value, because the checksum chain only moves forward. That changes the honest party's word, which is all weak-f-unforgeability has to rule out.
- **Reuse within a context.** Signing two different words a and a′ with one key reveals both exposures on each chain. The adversary can then sign any a″ with a″ᵢ ≥ min(aᵢ, a′ᵢ) for every i and Σa″ ≤ max(Σa, Σa′). For d = 1, a = 5 and a′ = 9, that covers every value in [5, 9]. This breaks one-time security.
- **Tweak scope.** The `Blake3Hash` tweak `(party, ctx, chain, step)` is fixed-width with a domain tag, so it is unambiguous. It carries no network, chain or epoch identifier and no public seed. Tweaks repeat when party indices are reused, for example:
  - after a validator-set change, if `ctx` does not encode the epoch;
  - between testnet and mainnet;
  - across layouts that share a `ctx`.
  Within a deployment where `(party, ctx)` is unique, multi-target resistance holds.

Fixes:
- Add `qots_keygen(seed, KeyId, d) -> (OneTimeSk, pk)` that derives `sk_j = BLAKE3_derive_key("monad-pq-quasi/sk/v1", seed ‖ party ‖ ctx ‖ j)`.
- Make `OneTimeSk` a non-`Clone` type consumed by `sign(self, …)`, so one-time use is enforced by the type system.
- Add a deployment identifier (chain id, epoch, layout hash) or a per-key public seed to `KeyId`, and hash it into every step.

The ±1 chain/checksum design itself is sound; see #14.

### 5. [Important] ToyHash is too weak to tie tweak handling; `Blake3Hash` has no known-answer test
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/hash.rs:55`, `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/Hash.lean:34`

ToyHash depends on the tweak only through `(7·party + 13·ctx + 17·chain + 19·step) mod 256`. Because of the `mod 256`, every field matters only modulo 256, so truncating any field to 8 bits changes nothing.

Consider a Rust change to `step: (start + i) as u8 as u64`. Checksum chains reach step 255·d (4080 at n = 4), so the bug matters, yet every differential test would still pass. The same holds for a `party as u8` or `ctx as u8` bug.

`Blake3Hash`, the only production hash, is tested only by round trips (`tests/props.rs`). Its byte layout (tag, field order, little-endian, digest last) is pinned by nothing.

Fixes:
- Make ToyHash depend on every byte of each 64-bit field. For example, add `x[(b+1)%32]·167 + byte_{b mod 8}(field_{b div 8}) + b`, so that bytes 0–7, 8–15, 16–23 and 24–31 mix party, ctx, chain and step respectively. Change Lean and Rust together.
- Add 2–3 known-answer vectors for `Blake3Hash::step` and for `qots_pk` under `Blake3Hash`.

ToyHash is otherwise adequate: it is injective, so honest chains never merge, and the order of tweaks matters through the powers of 167.

### 6. [Important] Differential tests pass without running
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/tests/diff_lean.rs:74`

When `QUASI_LEAN_MODEL` is unset, `with_model` prints to stderr and returns, so all 8 tests report `ok`. `gate.sh` sets the variable. Plain `cargo test`, workspace CI, and the repo's hand-run `precommit-mcp`-style steps for `monad-pq-*` crates do not. In those runs the Rust/Lean tie is silently absent.

Fix: either mark the tests `#[ignore = "needs QUASI_LEAN_MODEL"]` and have the gate run them with `--include-ignored`, or panic when the variable is unset unless `QUASI_SKIP_LEAN=1` is set.

### 7. [Minor] `qVerify` accepts more than 2f+1 shares
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/quasi.rs:63`, `lean/QuasiSpec/Defs/Quasi.lean:38`

The paper's qVerify rejects attestations "not containing exactly 2f + 1 distinct registered parties". Here any canonical superset verifies. `todo.md` records "length ≥ 2f+1" as the contract but gives no reason, and the task brief does not list it as a deviation from the paper.

This is not a security problem, but one statement has up to C(n, ≥2f+1) valid encodings. That matters if attestations are hashed, deduplicated or used as identifiers, and verification cost grows to n shares.

Fix: use `att.len() == 2f+1` in both Lean and Rust, which `qCombine` already produces.

### 8. [Minor] `Break.valid .collision` is weaker than what extraction finds
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:56`

The predicate requires only `tw.key = k ∧ x ≠ y ∧ h tw x = h tw y`, which is an arbitrary collision at some tweak of the key. `findCollision` actually always walks the honest chain forward from σ_j, so one input is an honest-chain value. Because the statement forgets this, the theorem reduces to tweaked collision resistance rather than the paper's (second-)preimage argument. At 256 bits the cost is small, but the statement is needlessly weak.

Fix: add the condition `y = iter h k chain e (tw.step - e) (σ.getD chain default)` to the collision case (with `e` the honest exposure). The proof already has this fact.

### 9. [Minor] A wrong-length `sk` diverges between Rust and Lean, and Rust accepts it silently
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/qots.rs:39`, `lean/QuasiSpec/Defs/QOTS.lean:30`

Lean's `sk.getD j default` uses `default = []` for `List UInt8`. Rust's `unwrap_or_default()` uses `[0u8; 32]`. The model confirms the difference: `{"op":"qots_sign","party":0,"ctx":0,"sk":[],"word":"00"}` returns `["", "652e…"]`, whereas Rust would return a 32-zero-byte first digest. No test covers this case. More importantly, Rust signs with an all-zero key without any error.

Fix: return `None`/`Result` from `qots_sign`, `qots_pk` and `q_share_sign` (or `assert!`) when `sk.len() != word.len() + 1`, and have the model reject the same input.

### 10. [Minor] The striped validity rule and the oracle are outside the pinned spec
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiModel.lean:76`

`striped` is total in Lean. The `4 ≤ n ≤ 256 ∧ 1 ≤ m` rule that Rust enforces is written by hand in the model glue, which is not hash-pinned. So the "rejected parameters" differential tests compare Rust against hand-copied glue, not against the spec. `QuasiModel.lean` and `gate.sh` are not in `contract.sha256`.

Fix: make `striped : Nat → Nat → Option Layout`, with the guard, in `Defs/Assignment.lean`, as `cohort` already is. Restate `StripedStatement` as `striped n m = some L → WF L ∧ Coverage L`. Add `QuasiModel.lean` to the pinned set, or at least keep its glue minimal.

### 11. [Minor] `Layout` invariants are not enforced; `ToyHash` is public
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/assignment.rs:25` (fields), `:91` (`party / k`), `src/hash.rs:55`

All fields of `Layout` and `Construction` are `pub`. A hand-built `Layout { construction: Cohort { k: 0 }, … }` panics on division by zero in `coords`, and blocks can disagree with `n`, `m` or `d`. `ToyHash` is exported next to `Blake3Hash`, so production code can select it.

Fix: make the fields private and add getters. Put `ToyHash` behind `#[cfg(any(test, feature = "toy-hash"))]`, or in a `testing` module.

### 12. [Minor] Overflow in `Layout::striped`
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/assignment.rs:40`

`(m + f) / (f + 1)` panics in debug builds (and wraps in release) when `m` is close to `usize::MAX`. Lean has no overflow. Use `m.div_ceil(f + 1)`, and consider an upper bound on `m`, since d blocks are allocated.

### 13. [Minor] The cohort K deviation is sound; document where K steps
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/Assignment.lean:72`

`K = ⌊f/(m−1)⌋` is the largest K that satisfies the paper's own Lemma 3 condition, `f+1 > (m−1)K`. `CohortStatement` proves coverage for it, and the first valid n for m = 32 is 94, matching the paper. It also gives shorter codewords: a model sweep over n = 94..3000 at m = 32 gives m̂ ∈ [94, 186], against the paper's fixed 187.

The codeword does not change with m̂. `encode` evaluates at the fixed points 0..len, so the byte at coordinate t is the same for every m̂, and changing m̂ only truncates. Party i's coordinate `⌊i/K⌋` changes only when K steps: at n = 187, 280 and 373 for m = 32. The paper's `K = ⌊n/94⌋` steps at similar points (188, 282). This is no worse than the paper.

Fix: none needed. Record in D-notes that K is maximal, and where it steps, because verifiers must agree on n (and therefore K) for each context.

### 14. [Minor] The single checksum chain of length 255·d is sound but costly for large d
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:10`

Exposures always sum to 255·d, so any a′ ≠ a of the same length lowers some exposure. `qots_reduction` proves exactly this. For d ≤ 2 the scheme is identical to the paper's (255 − v; 510 − v₁ − v₂).

For d ≥ 3 the paper reverts to WOTS with base-256 checksum digits. At n = 4, m = 32 (d = 16), that is 2 checksum chains of 255 steps, against this design's single 4080-step chain. Average verification is about 2295 against about 4080 hashes per share (≈1.8x), and key generation costs 8160 against 4590. The signature is one digest smaller (17 against 18).

Fix: none needed for security; record the trade-off in D2, or cap the design at d ≤ 2 and use base-256 checksum digits beyond.

### 15. [Minor] The statements cover a single context
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Statements.lean:64`

`sks : Nat → List D` is per party and is used with key `⟨i, ctx⟩` for one fixed `ctx`. Security across contexts depends on fresh keys per context (see #4), which no statement models.

This is acceptable for the paper's per-context definition. State the assumption in the docstring, so nobody reads `unforgeability` as covering reuse of one `sk` across contexts.

### 16. [Minor] No differential coverage of large cohort n
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/tests/diff_lean.rs:287`

Large K is already covered: the sweep's m ∈ {2, 3, 8} and the configs `(Cohort, 256, 2)` and `(Cohort, 94, 2)` give K up to 85. What is never compared with Lean is n above 300 for layouts and above 256 for protocol tests. Cohort is the construction meant for large n.

Fix: add n ∈ {373, 500, 1000, 4096, 10000} to the layout sweep (it is cheap), and add one protocol config at n = 500.

### 17. [Minor] `q_verify` re-encodes the statement once per share
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/quasi.rs:69`, `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/assignment.rs:113`

`layout.word(msg, s.party)` calls `encode_statement` for every share, which costs O(n · m̂ · m) GF multiplications per attestation. Encode once and index into the result. `pks: &dyn Fn(usize) -> Vec<Digest>` also clones every key; consider `&[Vec<Digest>]` or returning `&[Digest]`.

### 18. [Minor] Stale design notes
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/tasks/todo.md:13`, `:23`, `:70`, `:79`

- **D3** says `native_decide` is confined to `GF256.lean` and that the RS, coverage and QUASI theorems do not depend on it. In fact it lives in `Proofs/RS.lean`, and `unforgeability` depends on all 7 aux axioms (it uses `gf256_rs_unique`).
- **Line 23** gives the old `ChainHash` signature `(chain: u32, step: u32)`; the real tweak is `Tweak { key: KeyId { party, ctx }, chain, step }` as u64 fields.
- **Line 79** lists `Lean.ofReduceBool` and `Lean.trustCompiler` as allowed. The gate actually allows only the per-use `._native.native_decide.ax_*` names, which is stricter.

### 19. [Minor] Repo conventions and housekeeping

- `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/tests/props.rs:22`: `rand::RngCore::fill_bytes(&mut rng, &mut x)` is a qualified-path call. Import `RngCore` at module level, as `diff_lean.rs` does.
- `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/Cargo.toml:13`: the `serde` dev-dependency is unused, since only `serde_json` is used. CI runs cargo-shear (`.github/workflows/rust.yml:99`, "Lint unused dependencies"), which should flag it.
- `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/README.md`: unedited Mathlib template ("GitHub configuration"). Replace it with how to build and run the gate, or delete it.
- Comment length: the ToyHash docstring in `lean/QuasiSpec/Defs/Hash.lean` runs 6 lines, and the `QuasiModel.lean` header 5 lines. These are Lean files, so this is borderline; trim them if the 1–2 line rule is meant to cover Lean.
- The Rust side follows the conventions: module-level `use`, blank lines between items, no glob re-exports.

## Verified, no finding

- **Statements against the paper.**
  - `StripedStatement` and `CohortStatement` match Lemma 2 and Lemma 3 (Definition 2's coverage, stated as "any f+1 parties cover ≥ k_b coordinates of each block").
  - `UnforgeabilityStatement` matches Theorems 4 and 5 in symbolic form. Corrupt keys are arbitrary, at most f parties are corrupt, honest keys are honest, and the conclusion is `msg' = msg` or a break extracted from the share of an honest party in the attestation.
  - The break disjunct is not vacuous: `.none` is `False`, and `.backward` and `.collision` are checked against the honest signature.
  - The `QotsReductionStatement` hypotheses (honest valid word, same length, `a' ≠ a`, verifying forgery) are satisfiable and not trivial.
  - The non-vacuity anchors (`cohort 200 32`, `cohort 94 32`, `¬cohort 93 32`, `striped 70 32`.d = 2) are kernel-`decide`d.
- **Rust mirrors Lean** in the following:
  - GF mul step order (conditional xor, then xtime, then shift) and xtime reduction.
  - Horner `foldr` against `rev().fold`, and `points` wrapping modulo 256.
  - Cohort: `cohortK` division by zero giving 0 (`checked_div`), m̂ = ⌈n/K⌉, and condition order. Striped: `min(f+1, m − l(f+1))` with saturation.
  - QOTS: `exposures` truncated subtraction; `qots_pk` lengths from `sk.len() − 1`; `qots_verify` length checks.
  - `canonical`.
  - `qCombine`: Lean `mergeSort` is stable and the `foldr` keeps the first share per party, which equals Rust's stable `sort_by_key` plus `dedup_by_key`.
- **Proof files.** Grep found no `implemented_by`, `extern`, `unsafe`, `skipKernelTC`, `run_*`, `elab`, `macro` or `csimp`. The only `instance`s are `Neg`, `CommRing` and `IsDomain` on `GF256` in `Proofs/RS.lean`. They are declared after `Statements.lean` is elaborated, so they cannot change the meaning of any statement.
- **Differential test parameters** cover the striped boundaries (n = 4, 5, 7, 10, 31, 70, 93, 94, 186, 187, 200, 256), the cohort threshold (93 rejected, 94 accepted), m ∈ {1, 2, 32, 33}, a layout sweep over n = 0..300 including rejections, and parties n and n+1. Rejection cases include tampered, short or long messages, wrong ctx, tampered or flipped chains, short quorum, duplicates, order, out-of-range party, wrong signature lengths, swapped signatures, and corrupt or empty keys.
