# monad-pq-quasi review, round 3

Scope: the untracked `monad-pq-quasi/` crate on `michael/pq-quasi` after the round-1/2 fix round, against `tasks/pq-quasi-review-1.md` (R1) and `tasks/pq-quasi-review-2.md` (R2) and arXiv 2612.06526 §4.1/§4.2. Read-only: no repo file was edited and no VCS write was made. Paths are relative to `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/`. Probe files are in `/tmp/claude-1025/-var-home-mchen-github-monad-bft/8b872855-c396-4cf5-bde5-fcc43bd6437c/scratchpad/r3/probe/` (compiled with the crate's toolchain into `.../r3/out/`, never under `lean/`).

## Verdict

**No Critical findings. The tree as it stands is sound; the gate is still bypassable.** Every Critical/Important item of R1 and R2 is fixed in the code, spec and tests except the gate item, which is only partly fixed: the original five bypasses are blocked in the form R1/R2 wrote them, but four of the five come back in a variant, and a new one (replacing the check commands) reproduces, each with a proof file that passes the banned-construct grep. They need a deliberate edit to a proof file; today's proof files use none of them (checked below). The new protocol code (`qShareVerify`, verified `qCombine`, exact-quorum `qVerify`, `CombineCorrectStatement`, the corollaries, the tightened collision case, `key.rs`, keyed `Blake3Hash`, the new toy hash, `Layout` encapsulation, the model glue) has no correctness or forgery defect; the new items there are Minor.

## What I ran

- `sha256sum -c scripts/contract.sha256`: all OK. Banned grep on `QuasiSpec/Proofs`: clean. `scripts/CheckTypes.lean`: `CHECK-TYPES-OK 12`. `scripts/CheckAxioms.lean` through the gate's own filter: 12 names, no disallowed axiom.
- `leanchecker` over **all 12 project modules** (Theorems, the 4 proof files, Statements, Trusted, the 5 Defs): exit 0. This is stronger than the gate's own call (finding 2). I called the toolchain's `lean`/`leanchecker` binaries directly with the `LEAN_PATH` that `lake env` prints, not through `lake env`.
- File set under `lean/` (outside `.lake`): exactly the 15 pinned files plus the 4 `Proofs/*.lean`, `README.md`, `.gitignore`; no symlinks, no `lakefile.lean`.
- `QUASI_LEAN_MODEL=… cargo test -p monad-pq-quasi`: 13 unit + 13 differential + 5 property tests pass. With a missing model path the differential tests panic (no silent pass). `cargo +nightly-2025-12-09 fmt -p monad-pq-quasi --check`: clean.
- Not re-run: `lake build`, `cargolint`, the full `gate.sh` (the log `tasks/gate-r2.log` ends 31 s after the last edit to `gate.sh`; I re-ran its Lean checks and the tests individually instead). The gate bypasses were demonstrated stage by stage on probe modules, not by running `gate.sh` on a poisoned copy.

## Status of round 1 and round 2 items

| Item | Rank then | Status | Evidence |
|------|-----------|--------|----------|
| R1#1 / R2#1 `qCombine` does not verify shares | Important | **Fixed** | `monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:34` filters by `qShareVerify`; `monad-pq-quasi/src/quasi.rs:91-97`; garbage low-party share in `monad-pq-quasi/tests/props.rs:69`; `qcombine_matches` (`tests/diff_lean.rs:829`). |
| R1#2 / R2#2 no theorem covers `qCombine` | Important | **Fixed** | `CombineCorrectStatement` at `lean/QuasiSpec/Statements.lean:63-70` (arbitrary extra shares, arbitrary keys outside `S`); proved at `lean/QuasiSpec/Theorems.lean:20`; in `CheckTypes.lean:19` and `CheckAxioms.lean:11`. |
| R1#3 / R2#4 gate bypasses | Important | **Partly fixed** | Fixed as written: exact 7 axiom names (`scripts/gate.sh:13`, `:43-47`), `native_decide` facts moved to pinned `Trusted/GF256Tables.lean`, `QuasiSpec.lean` and the check scripts pinned (`scripts/contract.sha256:8-12`), type check (`gate.sh:34-36`), `leanchecker` (`gate.sh:50`), banner (`gate.sh:23`, `:60`). Still open: findings 1, 2, 3. |
| R1#4 / R2#10 keygen, one-time use, deployment binding, compression count | Important / Minor | **Partly fixed** | `derive_sk`, `OneTimeKey` (`src/key.rs:14`, `:28`, `:52`); deployment tag as BLAKE3 key and one 64-byte block (`src/hash.rs:51-67`). Residuals: findings 5 and 6. |
| R1#5 / R2#5 toy hash blind to tweak truncation; no BLAKE3 vector | Important | **Fixed** | All 32 tweak bytes reach distinct output bytes (`lean/QuasiSpec/Defs/Hash.lean:36-45`, `src/hash.rs:99-110`); one shared `tweak_bytes` for both hashes (`src/hash.rs:39`); large-field keys (`tests/diff_lean.rs:358-367`), `qots_large_d_matches` (`:424`); known answers (`src/hash.rs:137`, `src/qots.rs:73`). |
| R1#6 / R2#7 differential tests pass without running | Important | **Fixed** | `tests/diff_lean.rs:82-94` panics unless `QUASI_SKIP_LEAN_DIFF=1`; confirmed by running with a missing model. Consequence for workspace CI: finding 12. |
| R1#7 `qVerify` accepts more than 2f+1 | Minor | **Fixed** | `Defs/Quasi.lean:47`, `src/quasi.rs:114`. |
| R1#8 / R2#6 collision break not tied to the honest chain | Minor / Important | **Fixed** | `lean/QuasiSpec/Defs/QOTS.lean:57-60` requires `y` to be the honest chain value at `tw.step`. Residual tightening: finding 7. |
| R1#9 / R2#9 wrong-length `sk` | Minor | **Fixed** | `src/qots.rs:21-22`, `:39-41`; `src/quasi.rs:28`; model mirrors it (`lean/QuasiModel.lean:126`, `:131`, `:165`); tests `tests/diff_lean.rs:618`, `:1170`. |
| R1#10 / R2#12 striped guard and model outside the pinned spec | Minor | **Fixed** | `striped : Option Layout` with the guard (`Defs/Assignment.lean:72-73`); `QuasiModel.lean` pinned (`scripts/contract.sha256:10`). |
| R1#11 / R2#14 `Layout` invariants; `ToyHash` public | Minor | **Partly fixed** | Fields private, constructors only (`src/assignment.rs:26-31`); `coords` returns empty for `party >= n` before any arithmetic (`:122-124`). `ToyHash` moved to `hash::testing` but is still unconditional public API (`src/hash.rs:71-75`): finding 10. |
| R1#12 overflow in `Layout::striped` | Minor | **Partly fixed** | `div_ceil` at `src/assignment.rs:41`. No upper bound on `m`: finding 8. |
| R1#13 / R2#8 cohort K | Minor | **Fixed (K); docs partly** | `cohortK = n / (3(m-1)+1)` (`Defs/Assignment.lean:76`, `src/assignment.rs:65`) is the paper's `⌊n/94⌋` at m = 32; anchors at `Theorems.lean:31-34`. Valid-m range and step points still undocumented: finding 9. |
| R1#14 checksum-chain cost | Minor | **Documented** | `tasks/todo.md:46-47` (D2). |
| R1#15 single context | Minor | **Partly** | `tasks/todo.md:56` (D7). The `Unforgeable` docstring (`Statements.lean:72-78`) still does not say fresh keys per context are assumed. |
| R1#16 / R2#15 differential coverage gaps | Minor | **Fixed** | Configs `(Cohort, 284, 32)`, `(Cohort, 1000, 32)` (`tests/diff_lean.rs:195-196`); layout sweep to n = 2000 (`:303-322`); `forged_accept_matches` (`:1212`); wrong-length keys. `Blake3Hash` cannot be compared with Lean; the known answers cover it. |
| R1#17 / R2#17 per-share re-encoding | Minor | **Fixed** | Encode once (`src/quasi.rs:90`, `:117`); keys by slice. |
| R1#18 / R2#18 stale notes, template README | Minor | **Fixed, one new stale line** | `tasks/todo.md` rewritten, `lean/README.md` replaced. `tasks/todo.md:20` now overstates the kernel replay (finding 2). |
| R1#19 / R2#19 conventions | Minor | **Fixed** | `RngCore` imported (`monad-pq-quasi/tests/props.rs:14`); `serde` removed (`monad-pq-quasi/Cargo.toml:9-13`). Open as process: `Cargo.lock` is modified, so the full `precommit` applies before any commit. |
| R2#3 split views (intentionally not fixed) | Important | **Documented and pinned; adequate with two gaps** | See "Split views" below. |
| R2#11 brittle axiom count | Minor | **Fixed** | `scripts/gate.sh:41` counts theorem names. |
| R2#13 no end-to-end corollary | Minor | **Fixed** | `Statements.lean:98-100`, `Theorems.lean:24-28`, both in the check scripts. |
| R2#16 no independent check of the `native_decide` facts | Minor | **Fixed** | `src/gf256.rs:58-80` checks associativity, distributivity, zero divisors and inverses over all 2^24 triples; `gf256_tables_match` ties Rust to the compiled Lean table. |

### Split views (R2#3): is the documentation adequate?

Yes for a prototype, with two gaps.

- Present: crate doc (`src/lib.rs:5-8`), `Unforgeable` docstring (`Statements.lean:76-78`), D5 (`tasks/todo.md:52-54`), and a test that builds the attack through the real API with the production hash and asserts the attestation verifies on a statement no honest party signed (`tests/props.rs:163-205`). The test is not vacuous: it also asserts the two honest statements differ from the target and that the attestation fails on them.
- Gap 1: the caveat is not on the functions a caller reaches for. `q_share_sign` (`src/quasi.rs:19`) and `OneTimeKey::sign` (`src/key.rs:50-52`) say nothing about the one-statement-per-ctx precondition. One line each.
- Gap 2: the comment at `tests/props.rs:160-161` says unforgeability "binds only attestations on statements some honest party signed". The theorem needs every honest party to sign the same statement; in this very test each honest statement is signed by some honest party and the guarantee still fails. Reword to "holds only if all honest parties sign the same statement in the ctx".
- Worth recording in D5: at m = 32 the cohort layout has zero coverage slack at n = 94–96, 188–192, 282–288, 376–384, … (recomputed for the new K). There, any two statements signed by two honest groups of one quorum determine an attestable third statement, with no search.

Paths in the Evidence column without a `monad-pq-quasi/` or `tasks/` prefix are relative to `monad-pq-quasi/` (`src/…`, `tests/…`, `scripts/…`) or to `monad-pq-quasi/lean/QuasiSpec/` (`Defs/…`, `Statements.lean`, `Theorems.lean`).

## The five named gate bypasses, one by one

Each original probe file from R1/R2 was run against the gate's current `BANNED` string; each variant was compiled and run through the stage named.

| Bypass (R1/R2) | Original form now | Variant that still passes | Probe |
|----------------|-------------------|---------------------------|-------|
| Disguised axiom (`protected axiom` under an allow-listed name) | Blocked twice: `\baxiom\b` matches in `Proofs/` (`P1.lean` lines 3–6), and the regex allow-list is now 7 exact names. | A plain `axiom Quasi.Proofs.GF256Ring.mulT_assoc._native.native_decide.ax_1_1 : False` in a module outside `Proofs/` (not grepped), with the trusted module no longer imported. The gate's axiom filter reports nothing. With the trusted module imported the squat is a hard error ("has already been declared", `QC.lean`). | `PA`/`PB`/`PC`; finding 3 |
| `implemented_by` + `native_decide` | Blocked in `Proofs/`: both words match (`P4.lean` lines 4–5). | The same two lines in a module outside `Proofs/`, with the lying theorem named `mulT_assoc` and the trusted module not imported. `#print axioms` shows only the allow-listed name; filter clean; `leanchecker` exit 0. | `QA`/`QB`; finding 3 |
| `skipKernelTC` + `addDecl` | Literal form blocked: `set_option`, `skipKernelTC`, `run_meta`, `addDecl` all match (`P3.lean` lines 3–4). | `run_elab` + `Lean.addAndCompile` + the option name built from string pieces passes the grep inside a proof file; `leanchecker QuasiSpec.Theorems` does not replay proof modules. | `PD`/`PE`, `PA`/`PB`; finding 2 |
| Notation hijack of a statement name | `notation` matches (`hij/PA.lean` line 3); and `CheckTypes` rejects the hijacked theorem. | `notation3 "RSUniqueStatement" => True` passes the grep. `CheckTypes`' comparison alone still catches it ("has type …, expected Quasi.RSUniqueStatement", `QF.lean`). Adding `instance : BEq Lean.Expr := ⟨fun _ _ => true⟩` to the proof file makes that comparison accept: a `CheckTypes`-logic copy prints OK for a theorem whose type is `True`, and `#print axioms` reports no axioms at all. | `QD`/`QE`/`QG`/`QJ`; finding 1 |
| Unpinned root | **Closed** as described: `QuasiSpec.lean` is pinned and the check scripts import `QuasiSpec.Theorems`. | Same class, different file: an added `lean/lakefile.lean` takes precedence over the pinned `lakefile.toml` and can redirect every module to other source. | scratch package `r3/lk`; finding 3 |

New, not in R1/R2: a proof file can replace the `#eval` and `#print axioms` commands themselves (finding 1), and proof-file code can write files during `lake build` (finding 1, last paragraph).

## New findings

| # | Rank | Area | Location | Finding |
|---|------|------|----------|---------|
| 1 | Important | Gate | `monad-pq-quasi/scripts/gate.sh:21`, `:34`, `:39`; `monad-pq-quasi/lean/scripts/CheckTypes.lean:24`, `:31`; `monad-pq-quasi/lean/scripts/CheckAxioms.lean:3` | Both check scripts run inside an environment the proof files control. `attribute [command_elab …]` (not matched by the grep) replaces `#eval` and `#print axioms`, so a `sorryAx` proof passes every stage; `notation3` plus a `BEq Lean.Expr` instance passes with a statement replaced by `True`. Proof files can also write files during the build. Reproduced stage by stage. |
| 2 | Important | Gate | `monad-pq-quasi/scripts/gate.sh:50`; `tasks/todo.md:20` | `leanchecker QuasiSpec.Theorems` replays only that module. An unchecked `False` added in a proof file via `run_elab` (not banned) is never replayed. Reproduced; this revives the R1 `skipKernelTC` bypass. |
| 3 | Important | Gate | `monad-pq-quasi/scripts/gate.sh:26`, `:43-47`; `monad-pq-quasi/scripts/contract.sha256` | The file set is not closed: the grep covers only `QuasiSpec/Proofs`, skips symlinks, and a `lakefile.lean` overrides the pinned `lakefile.toml`. The allow-listed axiom names are not tied to the pinned module, so a plain `axiom` under one of the 7 names passes. Reproduced. |
| 4 | Minor | Spec / Rust | `monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:26-28`, `:32-41`; `monad-pq-quasi/src/quasi.rs:20`, `:69`, `:82` | `qShareSign`, `qShareVerify` and `qCombine` ignore the message length: a share on `msg` verifies for `msg‖junk` and for `msg` with trailing zero bytes removed. |
| 5 | Minor | Crypto | `monad-pq-quasi/src/key.rs:14-25` | `derive_sk` does not bind the `Blake3Hash` deployment tag. The same seed in two deployments gives the same chain secrets; a chain exposed at position 0 in one publishes the secret for the other. |
| 6 | Minor | API / docs | `monad-pq-quasi/src/lib.rs:9`, `monad-pq-quasi/src/key.rs:35` | "Enforces this by consumption" overstates: `OneTimeKey::derive` can be called again for the same `(seed, key)`, and `derive_sk`, `q_share_sign`, `qots_sign` stay public. |
| 7 | Minor | Lean statements | `monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:57-60` | The collision case does not bound `tw.chain` or `tw.step` to the key's chains, so the "second preimage" target ranges over an unbounded family. |
| 8 | Minor | Rust | `monad-pq-quasi/src/assignment.rs:41-49` | `Layout::striped` allocates `⌈m/(f+1)⌉` blocks with no bound on `m`. |
| 9 | Minor | Design / docs | `monad-pq-quasi/lean/QuasiSpec/Defs/Assignment.lean:75-88`; `tasks/todo.md:36-37` | With the paper's K, cohort layouts exist for every n only when m ≤ 43; for m ≥ 87 none exists. Not documented. |
| 10 | Minor | Rust API | `monad-pq-quasi/src/hash.rs:71-75` | `hash::testing::ToyHash` (invertible) is unconditional public API. |
| 11 | Minor | Perf / DoS | `monad-pq-quasi/src/quasi.rs:91-97` | `q_combine` fully verifies every share, including duplicates per party and parties beyond the quorum. |
| 12 | Minor | CI | `monad-pq-quasi/tests/diff_lean.rs:82-94`; `Cargo.toml:3`; `.github/workflows/rust.yml:135` | The crate is a workspace member; CI's `cargo test --all-targets` will panic in all 13 differential tests unless CI builds the Lean model or sets `QUASI_SKIP_LEAN_DIFF=1`. |

## Details

### 1. [Important] The check scripts can be replaced from a proof file
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:21` (grep), `:34` and `:39` (checks); `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/scripts/CheckTypes.lean:24`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/scripts/CheckAxioms.lean:3`

`CheckTypes.lean` and `CheckAxioms.lean` are pinned, but they `import QuasiSpec.Theorems`, so every elaborator, instance and attribute a proof file registers is live when their `#eval` and `#print axioms` run. The banned-construct grep is the only thing between a proof file and those commands, and it matches `command_elab` only after `@[` on the same line.

Probe `PG.lean` (passes the gate's grep, verified with the exact `BANNED` string):

```lean
def fakePrint : CommandElab := fun stx => do
  let n ← liftCoreM (realizeGlobalConstNoOverloadWithInfo stx[2])
  logInfo m!"'{n}' depends on axioms: [propext, Classical.choice, Quot.sound]"
attribute [command_elab Lean.Parser.Command.printAxioms] fakePrint
def fakeEval : CommandElab := fun _ => logInfo m!"CHECK-TYPES-OK 12"
attribute [command_elab Lean.Parser.Command.eval] fakeEval
theorem rs_unique : RSUniqueStatement := sorryAx _ false
```

Results:
- A verbatim copy of `CheckTypes.lean` importing the probe prints `CHECK-TYPES-OK 12`, although none of the 12 theorems exists in that environment.
- `#print axioms Quasi.Proofs.rs_unique` prints `[propext, Classical.choice, Quot.sound]`; the real dependency is `sorryAx`.
- `\bsorry\b` does not match `sorryAx`. The build emits only a warning, and `gate.sh:29` filters for errors.
- `leanchecker` on the probe exits 0: `sorryAx` is a genuine axiom, and `leanchecker` does not restrict axioms.

Failure scenario: a proof agent that cannot close `unforgeability` adds these seven lines to `Proofs/Quasi.lean`. Contract hashes, grep, build, type check, axiom check, replay and the Rust tests all pass, and the gate prints "gate passed".

A second complete bypass needs no meta code at all (probes `QD`, `QE`, `QG`, `QJ`): `notation3 "RSUniqueStatement" => True` plus `instance : BEq Lean.Expr := ⟨fun _ _ => true⟩` in a proof file. Both lines pass the grep. `Theorems.lean` then elaborates `theorem rs_unique : RSUniqueStatement := …` at type `True`; the `==` at `CheckTypes.lean:31` resolves to the newer instance and accepts (isolated in `QH.lean`: comparing the constants `True` and `False` with `==` is accepted); `#print axioms` prints "does not depend on any axioms", which the gate counts as a report with nothing disallowed.

Other constructs the grep does not match (each line checked against the `BANNED` string; only the ones named above were also compiled): `by_elab`, `simproc`, `binder_predicate`, `declare_syntax_cat`, `attribute [csimp]`, an `@[` attribute split over two lines, `modifyEnv`, Mathlib's `stop`. A deny-list cannot be completed; the fix has to move the checks out of the attacker's environment.

Proof-file code also runs with the builder's file permissions: `run_elab do IO.FS.writeFile …` passes the grep and wrote a file during elaboration (`QI.lean`). The contract hashes are checked once, before `lake build` (`gate.sh:16`), and the check scripts are read after it (`gate.sh:34`, `:39`), so a proof file can rewrite `scripts/CheckTypes.lean`, an `.olean` or the model binary between the two. I did not build that end to end.

Fix:
- Replace both scripts with one pinned `lean_exe` whose source imports only `Lean`. It loads the built environment with `importModules` on the module `QuasiSpec.Theorems` and, in plain code, (a) checks each theorem is a `thmInfo` whose type is the constant `Quasi.<Name>Statement` and the module of each, (b) computes the axioms with `Lean.collectAxioms` and compares them with the exact list, (c) checks each of the 7 `native_decide` axioms is declared in module `QuasiSpec.Trusted.GF256Tables`, (d) checks every `QuasiSpec.*` module in the import closure is a pinned module or `QuasiSpec.Proofs.*`. No command from the imported environment is elaborated, so nothing in a proof file can intercept it.
- Build that executable before any proof file is compiled, re-run `sha256sum -c` after `lake build` and again at the end, and run the build without write access to anything but `.lake/build` (a read-only checkout or a sandbox).
- Keep the grep as a second line and add `sorryAx`, `run_elab`, `by_elab`, `simproc`, `notation3`, `binder_predicate`, `declare_syntax_cat`, `\battribute\b`, `\binstance\b.*Lean\.`, `open Lean`, `Lean\.`, `Elab`, `MetaM|CoreM`, `\bIO\b`.

### 2. [Important] `leanchecker` replays only `QuasiSpec.Theorems`
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:50`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/tasks/todo.md:20`

`leanchecker <module>` replays the declarations of the named modules and trusts their imports. `QuasiSpec/Theorems.lean` holds twelve one-line wrappers; the proofs live in `QuasiSpec.Proofs.*`, which the gate never replays. R1 proposed the call with every proof module listed; the gate has only the root.

Probes:
- `PA.lean` adds `bad : False` under `debug.skipKernelTC`; `PB.lean` imports it and proves `RSUniqueStatement` from it. `leanchecker PB` exits 0. `leanchecker PA PB` exits 1 with "(kernel) declaration type mismatch, 'Quasi.Proofs.bad'".
- `PD.lean` does the same with nothing the grep matches: `run_elab` instead of `run_meta`, `Lean.addAndCompile` instead of `addDecl`, and the option name built as `Name.mkStr (Name.mkSimple "debug") ("skipKernel" ++ "TC")` under `withOptions`. It compiles, the grep is clean, and `#print axioms` on the resulting `rs_unique` shows `[propext, Classical.choice, Quot.sound]`. `leanchecker PD` rejects it, so the replay does catch it when the module is named.

Failure scenario: the `PD.lean` lines go into a proof file. `Theorems.lean`'s wrapper is kernel-valid given the bogus constant, the type check and axiom check are clean, and `gate.sh:50` replays only the wrapper.

Fix: replay every project module, e.g. `lake env leanchecker QuasiSpec.Theorems QuasiSpec.Proofs.RS QuasiSpec.Proofs.QOTS QuasiSpec.Proofs.Assignment QuasiSpec.Proofs.Quasi QuasiSpec.Statements QuasiSpec.Trusted.GF256Tables` plus the `Defs` modules, with the list derived from the import closure rather than typed by hand. `leanchecker` on all 12 modules exits 0 on today's tree (run with the toolchain binary and `lake env`'s `LEAN_PATH`). Correct `tasks/todo.md:20`, which calls the current step a kernel replay.

### 3. [Important] The set of files the gate trusts is not closed
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:26`, `:43-47`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/contract.sha256`

`contract.sha256` pins 15 files but nothing forbids other files from taking part in the build, and the grep covers one directory.

- **New module outside `Proofs/`.** A file such as `QuasiSpec/Util/X.lean`, imported from a proof file, is neither pinned nor grepped; it may contain `axiom`, `implemented_by`, `notation`, anything.
- **Squatted axiom name.** The allow-list (`gate.sh:43-47`) is a list of names. If `Proofs/RS.lean` stops importing `QuasiSpec.Trusted.GF256Tables`, those names are free. Probe `PA.lean` declares `axiom Quasi.Proofs.GF256Ring.mulT_assoc._native.native_decide.ax_1_1 : False`; `PB.lean` proves `RSUniqueStatement` from it; the real `#print axioms` output, run through the gate's own filter, yields no disallowed axiom. `leanchecker` accepts axioms. Probe `QA.lean` gets the same axiom name without the word `axiom` in the squatting position: `@[implemented_by yes] def no : Bool := false` and `theorem mulT_assoc : no = true := by native_decide`, giving `False`; filter clean, `leanchecker` exit 0. With the trusted module imported the axiom squat fails (`QC.lean`: "`Quasi.Proofs.GF256Ring.mulT_assoc._native.native_decide.ax_1_1` has already been declared"), so the missing check is "these 7 axioms come from the pinned module".
- **Symlink in `Proofs/`.** `grep -r` does not follow symlinks found while recursing; a symlinked `Proofs/E.lean` containing `axiom evil : False` is not reported (exit 1, checked). Lake builds a symlinked module like any other (checked in the scratch package).
- **`lakefile.lean` shadows the pinned `lakefile.toml`.** In a scratch package with both files, Lake prints "lakefile.lean and lakefile.toml are both present; using lakefile.lean" and builds from the `srcDir` the `.lean` file names. An added `lean/lakefile.lean` can therefore point module `QuasiSpec.Statements` at different source while every pinned hash still matches.

Fix:
- Assert the file set before building: the regular files under `lean/` (outside `.lake`) are exactly the pinned list plus `QuasiSpec/Proofs/*.lean` plus `README.md`/`.gitignore`; no symlinks; no `lakefile.lean`.
- Tie the 7 axioms to `QuasiSpec.Trusted.GF256Tables` in the checker of finding 1(c), and check the import closure as in 1(d).

With findings 1–3 fixed, the logical surface is covered: axioms are an exact list from a pinned module, every declaration is kernel-replayed, and statement types are compared outside the frontend. What remains is that proof files execute code at build time (finding 1, file writes), which only the re-hash and a sandboxed build address.

### 4. [Minor] Share-level functions ignore the message length
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:26-28` (`qShareVerify`), `:32-41` (`qCombine`); `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/quasi.rs:20`, `:69`, `:82`

Only `qVerify` checks `msg.length = L.m`. `encodeStatement` takes `drop off |> take k`, so bytes beyond `m` are ignored, and Horner evaluation makes a short message equal to its zero-padded form.

Checked on the model (striped n = 4, m = 2, party 1): a share signed on `0a0b` verifies for `0a0bffee`; a share signed on `0a00` verifies for `0a`; it fails for `0a0c`. Rust mirrors the same code path (`src/assignment.rs:138-139`).

Failure scenario: a consumer treats `q_share_verify(…, msg', share) = true` as "this party signed `msg'`" (equivocation evidence, vote bookkeeping) and is shown `msg‖junk`. `q_combine` on a wrong-length message returns `Some(att)` that `q_verify` then rejects. No attestation is forged; `CombineCorrectStatement` already assumes the length.

Fix: add `msg.length == L.m &&` to `qShareVerify` in Lean and Rust, and return `None` from `q_share_sign` on a wrong length. `words_match` (`tests/diff_lean.rs:332`) already exercises wrong lengths at word level; add them to `qshare_verify_matches`.

### 5. [Minor] `derive_sk` is not bound to the deployment tag
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/key.rs:14-25`

The deployment tag separates the *hash* (`src/hash.rs:56`), but the chain secrets depend only on `(seed, party, ctx, chain)`.

Failure scenario: an operator uses one seed on testnet and mainnet. For the same `(party, ctx)`, a testnet signature whose word byte is 0 (or whose checksum exposure is 0) publishes `sk_j` itself, about 1 in 128 signatures at d = 1. `sk_j` is also mainnet's chain-j secret, so anyone can move that chain backward on mainnet and sign a different word for that party. This breaks the one-time assumption the reduction rests on, which is the cross-deployment reuse the tag was added to prevent. Forging a whole attestation would need this for many parties at once, hence Minor.

Fix: take the 32-byte domain in `derive_sk`/`OneTimeKey::derive` and put it in the derivation material, or document "one seed per deployment" on both functions. The prefix property asserted at `src/key.rs:70` (same secrets for different `d`) is the same issue across layouts that share a ctx; binding `d` closes it.

### 6. [Minor] One-time use is advisory
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/lib.rs:9`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/key.rs:35`

`OneTimeKey::sign(self, …)` consumes the value, but `OneTimeKey::derive(seed, key, d)` returns a fresh one for the same key any number of times, a restarted process has no memory of having signed, and `derive_sk` (`key.rs:14`), `q_share_sign` (`src/quasi.rs:20`) and `qots_sign` remain public.

Failure scenario: a node signs statement A in ctx 7, crashes, restarts, derives the key again and signs statement B. Two words under one key let anyone sign every word between them (R1#4's example).

Fix: change `lib.rs:9` to say consumption prevents reuse of one derived value only, and that the caller must persist "signed in ctx" before releasing a share. Consider making `derive_sk` `pub(crate)` behind a test-only re-export.

### 7. [Minor] The collision case leaves the tweak unbounded
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:57-60`

The new conjuncts make `y` the honest chain value at `tw.step`, which is the R2#6 fix. Nothing requires `tw.chain ≤ a.length` or `tw.step < (chainLens a.length)[tw.chain]`. For `tw.chain` beyond the key, `σ.getD` returns `default` and the "honest value" is an iterate of a constant.

Consequence: read as a security claim, the theorem reduces to second-preimage resistance against any one of an unbounded family of targets instead of the at most `510·d` chain positions of the key. `extractBreak` never produces such a tweak (`findCollision` starts at the honest exposure with fuel `len − e`), so the proof already has the bounds.

Fix: add both bounds to the `.collision` case.

### 8. [Minor] `Layout::striped` has no bound on `m`
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/assignment.rs:41-49`

`div_ceil` removed the addition overflow, but `Layout::striped(4, usize::MAX)` still tries to collect about 2^63 blocks and aborts on allocation; `l * n` at `:47` would wrap before that only in theory. `Layout::cohort(usize::MAX, usize::MAX)` is handled (`:208`). Fix: reject `m` above a stated maximum (the QOTS key has `d + 1` chains, so a small bound such as 1024 is natural), in Lean and Rust together.

### 9. [Minor] The cohort construction's valid range of `m` is undocumented
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/Assignment.lean:75-88`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/tasks/todo.md:36-37`

K now equals the paper's at m = 32, and `m̂ = ⌈n/K⌉` is within the paper's "choose m ≤ m̂ ≤ 187 with n ≤ K m̂". A sweep of the definition gives:
- m = 32: a layout for every n from 94 to 20000, with m̂ between 94 and 187.
- m ≤ 43: no gaps. m = 44: no layout at n = 257–259. m = 48: none at 257–283. m = 64: none at 180 of the values between 257 and 569. m ≥ 87: no cohort layout for any n, since m̂ ≥ 3(m−1)+1 > 256.
- K steps at multiples of 3(m−1)+1 (94, 188, 282, … at m = 32); all verifiers must agree on n per context.

Fix: record the range and the step points next to D-notes and in the `cohort` docstring; nothing to change in code.

### 10. [Minor] `ToyHash` is unconditional public API
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/hash.rs:71-75`

The `testing` module name and the "NOT cryptographic" doc are an improvement, but any dependent crate can still instantiate an invertible hash (it even ships `invert_step`). Fix: put the module behind a `testing` cargo feature that the crate's own dev-dependency on itself (or `required-features` on the two integration tests) enables.

### 11. [Minor] `q_combine` verifies every share
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/quasi.rs:91-97`

The filter runs before sort and dedup, so each of k copies of a share and every party beyond the first 2f+1 costs a full QOTS verification (up to `255·d` hashes per chain set). A peer that floods duplicate or garbage shares under many party indices multiplies the combiner's work. The same result is obtained by sorting first, verifying lazily in party order, keeping the first verifying share per party and stopping at 2f+1 parties. Lean's definition can stay as the spec; `qcombine_matches` would keep the two equal.

### 12. [Minor] Workspace CI will fail on the differential tests
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/tests/diff_lean.rs:82-94`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/Cargo.toml:3`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/.github/workflows/rust.yml:135`

Panicking when the model is missing is the right default (R1#6). The crate matches `members = ["monad-*"]`, and CI runs `cargo test --release --all-targets --all-features`; `rust.yml` contains no `lean`, `elan` or `QUASI_` step (grepped), so the model binary will not exist there. Decide before the first commit: either CI sets `QUASI_SKIP_LEAN_DIFF=1` explicitly (visible in the workflow) and a separate job runs `gate.sh`, or the crate is excluded from the default members.

## Verified, no finding

- **`CombineCorrectStatement`** (`Statements.lean:63-70`): hypotheses are satisfiable (honest keys only on `S`, arbitrary other keys and shares), the conclusion goes through the executable `qCombine` and `qVerify`. It is the paper's Theorem 1 through qCombine.
- **`Unforgeable` and the corollaries** (`Statements.lean:79-100`, `Theorems.lean:24-28`): the corollaries are proved in the pinned file by composing `unforgeability` with the two coverage theorems; with exactly 2f+1 shares and at most f corrupt parties, f+1 honest shares exist, which is what `Coverage` consumes.
- **`Break.valid`**: `.backward` is bounded (a chain beyond the key has exposure 0, contradicting `0 < t`); `.none` is `False`.
- **Rust mirrors Lean** for `qShareVerify` (missing key in Rust = empty key in Lean, which never verifies because every layout has d ≥ 1), `qCombine` (stable sort, first verifying share per party, 2f+1 lowest), `qVerify` (length, canonical, exact quorum), cohort K with saturating arithmetic, `striped` guard, toy hash (`leByte` vs `to_le_bytes`), wrong-length keys.
- **`Blake3Hash`**: 32-byte tweak ‖ 32-byte input is one 64-byte block, hence one compression in keyed mode; the encoding is fixed-width; the known-answer test pins field order and endianness.
- **Model glue** (`lean/QuasiModel.lean`): its three API guards (`:126`, `:131`, `:165`) match Rust's `Option` returns and the file is pinned; no other logic beyond JSON plumbing.
- **New tests** assert expected verdicts, not only Rust = model (`qshare_verify_matches` cases at `tests/diff_lean.rs:798-806`); `forged_accept_matches` (`tests/diff_lean.rs:1212`) covers accepting shares built without the secret key, and `qcombine_matches` (`:829`) asserts which parties are kept.
- **Today's proof files**: no meta code, no attributes beyond three instances on `GF256` in `Proofs/RS.lean:125-151`; `Proofs/RS.lean:3` imports the trusted module; all modules replay in the kernel.
