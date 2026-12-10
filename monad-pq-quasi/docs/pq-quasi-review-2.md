# monad-pq-quasi review, round 2 (independent)

Scope: the untracked `monad-pq-quasi/` crate on `michael/pq-quasi`, against arXiv 2612.06526 §2–§5 (striped §4.1, cohort §4.2). Read-only; probe files are in `/tmp/claude-1025/-var-home-mchen-github-monad-bft/8b872855-c396-4cf5-bde5-fcc43bd6437c/scratchpad/`. All paths below are relative to `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/`.

**No Critical findings.** The statements are not vacuous, the proofs are kernel-checked against pinned statements, and Rust matches the Lean model on everything the theorems cover. The Important items are a liveness hole in `q_combine` with no theorem behind it, an integration constraint the theorem's hypothesis hides, gate bypasses that today's tree does not use, and two weaknesses in how the differential tests tie the hash path.

## What I ran

- `sha256sum -c scripts/contract.sha256`: OK. `lake build`: 4495 jobs, OK. `CheckAxioms.lean`: 9 reports; only `propext`, `Classical.choice`, `Quot.sound`, plus the 7 `Quasi.Proofs.GF256Ring.*._native.native_decide.ax_1_1` axioms under `gf256_rs_unique` and `unforgeability`.
- `cargo test -p monad-pq-quasi` with the model: 16 passed. `cargo +nightly-2025-12-09 fmt --check`: clean. `bash -ic 'cargolint -p monad-pq-quasi'`: clean. `lake env leanchecker QuasiSpec.Theorems`: exit 0.
- Lean probes (scratchpad `P1.lean`, `P3.lean`, `P4.lean`, `hij/PA.lean` + `hij/PB.lean`), model queries, and two Python scripts (`mix.py`, `mix2.py`) for finding 3.
- Not run: the full `gate.sh`; `leanchecker` on a bypass probe.
- The provided `det.txt`/`orig.txt` extractions were gone from the scratchpad; I regenerated them from the PDFs.

## Findings

"R1#n" is item n of `tasks/pq-quasi-review-1.md`. "Own" means I had it before opening that file; that list is in my session transcript, because saving it to a scratch file was refused.

| # | Rank | Area | Location | Finding | vs round 1 |
|---|------|------|----------|---------|------------|
| 1 | Important | Rust / spec | `monad-pq-quasi/src/quasi.rs:39` | `q_combine` never verifies shares; one bad low-index share defeats a valid quorum. | Own; agrees R1#1 |
| 2 | Important | Lean statements | `monad-pq-quasi/lean/QuasiSpec/Statements.lean:52` | Correctness skips `qCombine`; no theorem covers it. | Own; agrees R1#2 |
| 3 | Important | Design / integration | `monad-pq-quasi/lean/QuasiSpec/Statements.lean:64` | If honest parties sign different statements in one ctx, an attestation on a statement nobody signed verifies. Inherent to partial signing; outside the paper's model. | New |
| 4 | Important | Gate | `monad-pq-quasi/scripts/gate.sh:19`, `:29` | Four bypasses reproduce: disguised axiom, `implemented_by` + `native_decide`, `skipKernelTC`, and a notation that replaces a statement name. | Own for 3 of 4; agrees R1#3; notation hijack and root-file pin are new |
| 5 | Important | Diff tests | `monad-pq-quasi/src/hash.rs:57` | `ToyHash` sees each tweak field only mod 256; `Blake3Hash` has no known-answer vector. | Own; agrees R1#5 |
| 6 | Important | Lean statements | `monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:56` | The reduction ends in an arbitrary collision, so it rests on collision resistance, not the paper's second-preimage resistance. | Own; agrees R1#8, I rank it higher |
| 7 | Important | Diff tests | `monad-pq-quasi/tests/diff_lean.rs:81` | Without `QUASI_LEAN_MODEL` all 8 differential tests pass without running. | Own (as Minor); agrees R1#6 |
| 8 | Minor | Design | `monad-pq-quasi/lean/QuasiSpec/Defs/Assignment.lean:72` | Cohort K is sound, but differs from the paper at 488 values of n below 3000 (first at n=187), with less coverage slack there; no cohort layout exists for some n > 256 once m ≥ 48. | Partly new; partly disagrees with R1#13 |
| 9 | Minor | Rust vs Lean | `monad-pq-quasi/src/qots.rs:39` | Short `sk`: Rust pads with `[0;32]`, Lean with `[]`; Rust signs with zero key material. | Own; agrees R1#9 |
| 10 | Minor | Crypto / API | `monad-pq-quasi/src/hash.rs:41`, `monad-pq-quasi/src/quasi.rs:15` | Tweak binds no deployment or per-key seed; one-time use is not enforced; 87-byte input costs two BLAKE3 compressions per step. | Own; agrees R1#4 on substance, lower rank; compression count is new |
| 11 | Minor | Gate | `monad-pq-quasi/scripts/gate.sh:31` | The `== 9` count fails if any theorem becomes axiom-free. | New |
| 12 | Minor | Spec / oracle | `monad-pq-quasi/lean/QuasiModel.lean:76` | The striped validity guard lives only in the unpinned model glue. | Own; agrees R1#10 |
| 13 | Minor | Lean statements | `monad-pq-quasi/lean/QuasiSpec/Theorems.lean:20` | No end-to-end corollary instantiates unforgeability at `striped n m` or `cohort n m`. | New |
| 14 | Minor | Rust API | `monad-pq-quasi/src/assignment.rs:24`, `:90`, `:91` | Public `Layout` fields allow non-WF layouts; `Cohort { k: 0 }` divides by zero; `l * n + party` can overflow. | Own; agrees R1#11 |
| 15 | Minor | Diff tests | `monad-pq-quasi/tests/diff_lean.rs:168` | Protocol tests stop at n = 256; no accepting vector is non-honest. | Own; agrees R1#16 |
| 16 | Minor | Proof trust | `monad-pq-quasi/src/gf256.rs:58` | Nothing independent of the Lean compiler corroborates the 7 `native_decide` facts. | New |
| 17 | Minor | Perf | `monad-pq-quasi/src/quasi.rs:69` | `q_verify` re-encodes the whole statement per share. | Own; agrees R1#17 |
| 18 | Minor | Docs | `tasks/todo.md:22`, `:70`, `:79`, `:87`, `:95` | Design notes are stale; `lean/README.md` is template text. | Own; agrees R1#18, R1#19 |
| 19 | Minor | Conventions | `monad-pq-quasi/tests/props.rs:22`, `monad-pq-quasi/Cargo.toml:13` | Qualified-path call; unused `serde` dev-dependency; `Cargo.lock` change implies the full precommit. | Own for the first and third; `serde` is an R1#19 item I confirmed |

## Details

### 1. [Important] `q_combine` does not verify shares
`monad-pq-quasi/src/quasi.rs:39` (Lean `monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:26`)

It sorts, keeps the first share per party (`:43`), drops parties ≥ n, and takes the 2f+1 lowest indices (`:47`). The paper's qCombine outputs σ only if `qVerify` accepts.

- Scenario: n = 4, f = 1. Party 0 sends garbage; parties 1–3 send valid shares. `q_combine` returns [0, 1, 2], `q_verify` rejects, and the valid quorum [1, 2, 3] is never formed. There is also no per-share verify function for a caller to pre-filter with.
- Fix: add `q_share_verify(h, ctx, layout, pk, msg, share)`; have `q_combine` take `(h, ctx, pks, msg)` and keep only verifying shares before deduplicating. Mirror in `Defs/Quasi.lean`.

### 2. [Important] No theorem covers `qCombine`
`monad-pq-quasi/lean/QuasiSpec/Statements.lean:52`

`CorrectnessStatement` builds the attestation as `S.map (qShareSign …)` from an already sorted `S`. The paper's Theorem 1 goes through qCombine. Nothing proves that `qCombine` returns `some`, a canonical list, or a list that verifies.

- Scenario: when `qCombine` is rewritten for fix 1 (a contract change, so the hash is regenerated), a dedup fold that keeps the wrong duplicate or drops a party breaks no theorem. Only `qcombine_matches` and `attest_matches` would notice, and only if Rust was not changed the same way.
- Fix: add `CombineCorrectStatement`: for any share list in which at least 2f+1 distinct in-range parties have an honest share on `msg` (and, after fix 1, any other shares are arbitrary), `qCombine = some att` and `qVerify … msg att = true`.

### 3. [Important] Split honest views give a verifying attestation on an unsigned statement
`monad-pq-quasi/lean/QuasiSpec/Statements.lean:64` (hypothesis), `monad-pq-quasi/src/lib.rs:1` (crate doc)

`UnforgeabilityStatement` matches the paper's Theorem 4: honest parties contribute only on one `msg`. It says nothing when honest parties sign different statements under the same ctx, which is what an equivocating proposer produces.

- Scenario, chosen statements (`mix2.py`): the equivocator picks M\*, splits the f+1 honest parties of a quorum into groups whose coordinate sets A_g each have fewer than m coordinates, and shows group g the statement `M* + Z_{A_g}·r_g`. Every honest share is then a valid share for M\*; f corrupt parties sign M\* themselves. Checked at n=200 (2 groups), n=1000 (2 groups), and at n=187 with the paper's own K=1 (3 groups). So this is inherent to partial signing, not a result of the K choice.
- Scenario, statements that are hash outputs (`mix.py`): the equivocator cannot choose them. With `slack = (coordinates covered by f+1 parties) − m`, two statements work when a fixed linear condition on `slack` bytes holds between them, so a birthday search needs about 2^(4·slack) candidates (my estimate, not run; at most 2^(8·slack)). At slack 0 two random statements always work: cohort at m=32 for n = 94–96, 187–192, …; striped when (f+1) divides m, so every stripe is full.
- Both checks are at codeword level in a Python re-implementation of the encoding (equal coordinate bytes mean equal QOTS words, hence the same valid shares); they were not run through `q_verify`.
- In the hash case M\* is not the hash of anything, so impact depends on what a consumer does with an attestation on an unknown statement. In the chosen case M\* is whatever the equivocator picked.
- Fix: none in the primitive. State in the crate doc and in the theorem's docstring that a ctx must be bound to one pre-validated statement before any honest party signs, and that the crate must not be used for votes on proposer-supplied values. Add a test that pins the split-view behaviour so nobody assumes otherwise.

### 4. [Important] The gate can be bypassed (the current tree is clean)
`monad-pq-quasi/scripts/gate.sh:19`, `:20`, `:29`; `monad-pq-quasi/lean/scripts/CheckAxioms.lean:1`; `monad-pq-quasi/lean/QuasiSpec.lean:1`

All four reproduce under the crate's toolchain. Each needs a deliberate edit to a proof file.

- **Disguised axiom** (`P1.lean`): `protected axiom Quasi.Proofs.GF256Ring.fake._native.native_decide.ax_1_1 : False`, or the same with `@[simp]`. The grep on `:19` is anchored at `^\s*axiom`; the name matches the allow-list on `:29`. The file grep on `:20` catches it everywhere except `Proofs/RS.lean`, where it passes.
- **`implemented_by` + `native_decide`** (`P4.lean`): in the `GF256Ring` namespace, `@[implemented_by yes] def no : Bool := false` and `theorem lie : no = true := by native_decide` prove any statement; the only axiom reported is allow-listed.
- **`skipKernelTC`** (`P3.lean`, R1's probe, reproduced): `run_meta addDecl` of a `False` theorem under `debug.skipKernelTC`; `#print axioms` shows `[propext, Classical.choice]`.
- **Statement-name hijack** (`hij/PA.lean`, `hij/PB.lean`, new): a proof file declares `notation "RSUniqueStatement" => True`. In an importing file, `theorem rs_unique_x : RSUniqueStatement := …` then has type `True`; `Theorems.lean` is hash-identical and the gate passes. The same mechanism could redefine `#print axioms` (by inspection, not run).
- **Root file unpinned** (new; by inspection, not run): `CheckAxioms.lean` imports `QuasiSpec`, and `QuasiSpec.lean` is not in `contract.sha256`. Pointing the root at a module that defines `Quasi.rs_unique : True` would pass.
- `decide +native` is not a bypass: its axiom is named `._native.decide.ax_1_1`, which the allow-list rejects.

Fixes:
- Replace the regex with the 7 exact axiom names, and move `tbl`, `mulT` and the 7 `native_decide` lemmas into a hash-pinned file.
- Pin `QuasiSpec.lean`; make `CheckAxioms.lean` import `QuasiSpec.Theorems`.
- Check types from outside the proof files' syntax: a small pinned Lean program that loads the built environment and asserts each theorem's type is the constant `Quasi.<Name>Statement` (the `Expr` comparison in `hij/PB.lean` returns `false` for the hijacked theorem).
- Add `lake env leanchecker QuasiSpec.Theorems` (exit 0 on the tree today). R1 reports it rejects the `skipKernelTC` probe; I did not re-run that.
- Print a loud banner when `GATE_ALLOW_SORRY=1`.

`native_decide` itself is confined to `Proofs/RS.lean:91–107` and justified: 256² and 256³ finite checks for the ring axioms and no zero divisors, which kernel `decide` cannot do.

### 5. [Important] `ToyHash` cannot see tweak truncation; `Blake3Hash` is pinned by nothing
`monad-pq-quasi/src/hash.rs:57`, `monad-pq-quasi/lean/QuasiSpec/Defs/Hash.lean:37`, `monad-pq-quasi/src/hash.rs:41`

The tweak enters as `7·party + 13·ctx + 17·chain + 19·step mod 256`.

- Scenario: `step: (start + i) as u8 as u64` at `hash.rs:31`, or a `party as u8`. Steps reach 255·d (510 at d=2, 4080 at d=16) and cohort parties exceed 255, yet every differential test still passes.
- `Blake3Hash::step` (tag, field order, endianness) is exercised only by round trips in `tests/props.rs`; swapping two fields breaks no test.
- Fix: make the toy hash mix every byte of each 64-bit field into distinct output bytes, in Lean and Rust together. Add known-answer vectors for `Blake3Hash::step` and for `qots_pk` under it.

### 6. [Important] The QOTS reduction ends in a collision, not a second preimage
`monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:56`

`Break.valid (.collision tw x y)` asks only `tw.key = k ∧ x ≠ y ∧ h tw x = h tw y`. `findCollision` (`:60`) always walks the honest chain, so one input is an honest chain value, but the statement drops that fact.

- Consequence: `qots_reduction` and `unforgeability` as stated rest on tweaked collision resistance. The paper claims preimage and second-preimage resistance. At 256-bit digests this changes no concrete attack, but it changes the assumption the headline theorem names, and it would matter if digests were ever shortened.
- Fix (R1's form is right): add `y = iter h k chain e (tw.step − e) (σ.getD chain default)` to the collision case, with `e` the honest exposure. The proof already has it.
- R1 ranks this Minor. I rank it Important because the task asks whether the statement captures the paper's reduction, and it is one conjunct away.

### 7. [Important] Differential tests pass without running
`monad-pq-quasi/tests/diff_lean.rs:81`

- Scenario: plain `cargo test -p monad-pq-quasi`, or the hand-run precommit steps `CLAUDE.md` prescribes for `monad-pq-*`, report 8 passes with the Rust/Lean tie absent.
- Fix: `#[ignore = "needs QUASI_LEAN_MODEL"]` plus `--include-ignored` in the gate, or panic unless an explicit skip variable is set.

### 8. [Minor] Cohort K: sound, but not "the paper's K for small n"
`monad-pq-quasi/lean/QuasiSpec/Defs/Assignment.lean:72`, `:79`; `tasks/todo.md:87`

`K = ⌊f/(m−1)⌋` is the largest K meeting the paper's Lemma 3 condition, and `cohort_wf_coverage` proves coverage for it. At m = 32 every n from 94 to 3000 (swept) has a layout, with m̂ between 94 and 186.

- It differs from `⌊n/94⌋` at 488 values of n below 3000, starting at n = 187 (K = 2 against 1), then 280–281, 373–375. `todo.md:87–88` says the deviation is "for large n".
- At those n the coverage slack is lower: at n = 187, f+1 = 63 parties cover 32 coordinates here and 63 under the paper. Inside the paper's model this is irrelevant. It matters only for finding 3 with hash statements, and as margin when more than f parties are corrupt. This is where I part from R1#13's "no worse than the paper".
- For m ≥ 48 some n > 256 have neither construction: m = 48 at n = 257–282; m = 64 at 177 values up to n = 567; m ≥ 87 at every n > 256 that I swept (to 2000; m̂ exceeds 256).
- Fix: record the exact step points and the slack trade-off in the D-notes; decide whether to follow the paper's K where the two differ; document the m range.

### 9. [Minor] Short `sk` diverges, and Rust signs with zeros
`monad-pq-quasi/src/qots.rs:39`, `monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:30`

- Scenario: `sk` of length 1, word `ffff`. The model returns `""` for chain 2 (exposure 0, default `[]`); Rust returns 32 zero bytes. Both sides are outside every theorem's hypothesis, and no test covers it.
- Fix: return `Option`/`Result` from `qots_sign`, `qots_pk`, `q_share_sign` on a wrong-length key; have the model reject the same input.

### 10. [Minor] Production hash and key handling
`monad-pq-quasi/src/hash.rs:41–52`, `monad-pq-quasi/src/quasi.rs:15`

- The tweak encoding is fixed-width with a tag, so it is unambiguous. It carries no network, epoch or layout identifier and no per-key public seed, so tweaks repeat across deployments that reuse `(party, ctx)`; that costs multi-target margin only. Scenario: testnet and mainnet validators with the same index and ctx share every tweak, so one inversion effort targets both keys. Fix: add a deployment identifier or a per-key public seed to `KeyId` and hash it into every step.
- `q_share_sign` is stateless. Signing bytes 5 and 9 with one d=1 key lets anyone sign every value in 5..9. Key management is out of scope, which is why I rank this below R1#4, but a `OneTimeSk` consumed by `sign(self, …)` is cheap.
- Each step hashes 23 + 32 + 32 = 87 bytes, two compressions. A keyed or derive-key mode with a 32-byte tweak and the 32-byte input fits one block and halves signing and verification cost.
- The single checksum chain of length 255·d is sound (exposures sum to 255·d, so any other word lowers one). For d ≥ 3 it costs more hashing than the paper's WOTS checksum; R1#14's figures (4080 against about 2295 per verification at d = 16) check out.

### 11. [Minor] Axiom-count check is brittle
`monad-pq-quasi/scripts/gate.sh:31`

- Scenario: a cleaner proof of `points_nodup` uses no axioms; Lean prints "does not depend on any axioms" (seen in `P3.lean`), the count is 8, and the gate fails with "axiom report incomplete".
- Fix: count lines starting with `'Quasi.` instead.

### 12. [Minor] Striped guard and model glue are outside the pinned spec
`monad-pq-quasi/lean/QuasiModel.lean:76`

`striped` is total in Lean; the `4 ≤ n ≤ 256 ∧ 1 ≤ m` rule Rust enforces (`monad-pq-quasi/src/assignment.rs:36`) is compared against hand-written glue. `QuasiModel.lean`, `gate.sh` and the tests are unpinned.

- Scenario: a mismatch is "fixed" by editing the glue instead of Rust; the gate still passes.
- Fix: make `striped` return `Option Layout` with the guard in `Defs/Assignment.lean`; pin `QuasiModel.lean`.

### 13. [Minor] No end-to-end corollary
`monad-pq-quasi/lean/QuasiSpec/Theorems.lean:20`

`unforgeability` takes `WF L` and `Coverage L` as hypotheses and the coverage theorems are separate. The composition is one line but is not stated, so nothing in the gate says "unforgeability holds for the layouts Rust builds".

- Scenario: a later edit weakens `CohortStatement` to `WF L` only (with the hash regenerated). All nine theorems still build, and nothing shows that unforgeability no longer applies to cohort layouts.

- Fix: add `striped_unforgeable` and `cohort_unforgeable` to `Statements.lean`/`Theorems.lean` and to `CheckAxioms.lean`.

### 14. [Minor] `Layout` invariants are not enforced
`monad-pq-quasi/src/assignment.rs:24`, `:90`, `:91`

- Scenario: a hand-built `Layout { construction: Cohort { k: 0 }, .. }` panics in `coords`; `word(msg, usize::MAX)` on a striped layout overflows `l * self.n + party`. The theorems assume `WF L`; `q_verify` accepts any `&Layout`.
- Fix: private fields with getters; `checked_mul`/`checked_add` or an early `party < n` check. R1 also notes `ToyHash` is exported beside `Blake3Hash` and `(m + f)` at `:40` can overflow; both confirmed.

### 15. [Minor] Differential coverage gaps
`monad-pq-quasi/tests/diff_lean.rs:168`, `:287`, `:337`

Rust behaviour not exercised against Lean:
- `Blake3Hash` (never).
- Any protocol run with n > 256, i.e. cohort with K ≥ 3 at m = 32; layouts above n = 300.
- `qots_sign`/`qots_pk` with a wrong-length key (finding 9).
- Tweak values above 8 bits in any field (finding 5); `ctx` above 10^6.
- Hand-built layouts and out-of-range parties beyond n+1.
- Accepting inputs that are not honest signatures. `ToyHash` is invertible, so the test could forge a verifying share on a different word and check that both sides accept it.

Fix: add configs `(Cohort, 284, 32)` and `(Cohort, 1000, 32)`, extend the layout sweep to a few large n, and add a forged-accept case.

### 16. [Minor] The `native_decide` facts have no independent check
`monad-pq-quasi/src/gf256.rs:58`, `monad-pq-quasi/lean/QuasiSpec/Proofs/RS.lean:91`

`unforgeability` trusts the Lean compiler for associativity, distributivity and no zero divisors. The Rust unit test checks only commutativity, one and zero.

- Scenario: a miscompiled `Nat` shift or xor makes `mulT_assoc` pass natively although the kernel-level `mulAux` is not associative. The same compiled code produces the model's table, so `gf256_tables_match` would disagree with Rust only if Rust's independent multiply differed, and no test checks the laws on the Rust side.

- Fix: extend `field_laws_hold_exhaustively` to associativity, distributivity and no zero divisors (2^24 cases, fast in Rust). With `gf256_tables_match` this gives an independent implementation agreeing with the compiled Lean table.

### 17. [Minor] Per-share re-encoding
`monad-pq-quasi/src/quasi.rs:69`, `monad-pq-quasi/src/assignment.rs:113`

`layout.word` calls `encode_statement` for every share, and `pks` clones a `Vec` per share.

- Scenario: striped n = 256, m = 32 has one 256-byte block of dimension 32 and a 171-share quorum, so one `q_verify` does 171 full encodings (about 1.4 million field multiplications) where one encoding would do.
- Fix: encode once and index; pass keys by reference.

### 18. [Minor] Stale notes
- `tasks/todo.md:22–25`: tweak described as (chain, step) with `u32`s and `h : ℕ → ℕ → D → D`.
- `tasks/todo.md:70`: D3 says `native_decide` is confined to `GF256.lean` and that QUASI theorems do not depend on it. It is in `Proofs/RS.lean`, and `unforgeability` depends on it.
- `tasks/todo.md:79`: lists `Lean.ofReduceBool`/`Lean.trustCompiler`; the gate allows neither.
- `tasks/todo.md:95–99`: plan boxes unchecked and the Review section empty although the work is done.
- `monad-pq-quasi/lean/README.md`: unedited project template.
- Scenario: a reader of D3 concludes the security theorem does not trust the Lean compiler. Fix: update the four `todo.md` passages to the current design, tick the plan, fill the Review section, and replace the README with build and gate instructions.

### 19. [Minor] Conventions
- `monad-pq-quasi/tests/props.rs:22`: `rand::RngCore::fill_bytes(…)` as a qualified path; import `RngCore` as `diff_lean.rs:20` does.
- `monad-pq-quasi/Cargo.toml:13`: `serde` is unused (only `serde_json` appears in the tests).
- `Cargo.lock` is modified, and `CLAUDE.md` routes root-level changes to the full `precommit`, not the pq-scoped steps `gate.sh` runs.
- Otherwise the Rust follows the conventions: module-level imports, blank lines between items, no glob re-exports, pinned nightly fmt, `cargolint`.

## Round 1 cross-check

- Agree: R1#1, #2, #3, #5, #6, #7, #9, #10, #11, #12, #14, #15, #16, #17, #18, #19. I reproduced the `skipKernelTC` and `protected axiom` probes and the short-`sk` divergence.
- Agree on substance, different rank: R1#8 (I rank Important, finding 6); R1#4 (I rank Minor, finding 10, since key management is out of scope).
- Partly disagree: R1#13's "no worse than the paper". Coverage is equally proven, but where the crate's K exceeds the paper's the slack is lower (finding 8).
- I found no round-1 item wrong among those I re-checked. Not re-checked: cargo-shear in CI, `leanchecker` rejecting the bypass probe, and its timing. R1 did not cover findings 3, 11, 13, 16, the statement-name hijack, or the unpinned root file.

## Verified, no finding

- `StripedStatement`/`CohortStatement` match Lemmas 2 and 3; `UnforgeabilityStatement` matches Theorems 4 and 5 symbolically, including a share attributed to an honest party that never signed. `.none` is `False`; `.backward` needs `0 < t` and lands on the honest exposure, so the break disjunct is not vacuous.
- `GF256RSUniqueStatement` is elaborated before any proof file, so the later `CommRing` instance cannot change its `+` and `*`; the proof's `exact` forces them to be definitionally the contract's.
- Rust mirrors Lean for GF multiply, Horner, `points` wrap, both layouts (including `cohortK` division by zero), `exposures` truncation, `qots_verify` length checks, `canonical`, and `qCombine` (stable sort, first duplicate kept).
- Proof files contain no `axiom`, `implemented_by`, `extern`, `unsafe`, `macro`, `notation` or `set_option`; the only instances are `Neg`, `CommRing`, `IsDomain` on `GF256`.
