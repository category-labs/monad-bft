# monad-pq-quasi review, round 4 (Fable)

Scope: the untracked `monad-pq-quasi/` crate on `michael/pq-quasi` after the round-3 fix round, against `tasks/pq-quasi-review-3.md` (R3). Read-only: no repo file was edited and no VCS write was made. Paths are relative to `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/` unless absolute. Probe files are in `/tmp/claude-1025/-var-home-mchen-github-monad-bft/8b872855-c396-4cf5-bde5-fcc43bd6437c/scratchpad/r4f/` (nothing was written under `lean/`).

## Verdict

**No Critical findings. Today's tree is sound. Two Important gate findings remain, both about `.lake`.**

- Every R3 item is fixed in code, spec or docs, except one split-view note (not recorded in D5) and a few stale doc lines.
- `quasi-check` does what its header says. On five probe trees it rejected `sorry`, a `module`-headed proof file hiding `sorry`, and a squatted `native_decide` axiom name.
- The remaining gap: the gate hashes Lean *sources* but checks *build artifacts*, and nothing ties the two together except Lake's own trace files and the contents of `.lake/`, which `check_files` skips. Both findings need a deliberate edit inside the git-ignored `.lake/` directory.
- What "sound today" rests on: the 12 project modules, compiled from the pinned sources without the worktree's `.lake/build`, pass the checker and the kernel replay; the dependency sources are clean. Trusted and not checked: the cached dependency oleans (Mathlib and the rest) and the existing `quasi-model` binary used by the differential tests.
- The Rust changes are correct. `q_combine` returns exactly what Lean's `qCombine` returns. The new items there are Minor.

## What I ran

- `sha256sum -c scripts/contract.sha256`: all OK. File set under `lean/` (outside `.lake`): exactly the 14 pinned files, 4 proof files, `README.md`, `.gitignore`; no symlinks.
- The real `quasi-check` binary on today's build: `QUASI-CHECK-OK`, 12 modules, 2 s. `leanchecker` on those 12 modules: exit 0 (1 min 40 s).
- **From-source rebuild, bypassing Lake's traces:** compiled the 12 project modules with `lean -o` into the scratchpad (dependency oleans from `.lake/packages`, project build dir excluded from `LEAN_PATH`), then ran `quasi-check` and `leanchecker` on that build: both exit 0. So the pinned sources, not just the existing oleans, prove the 12 theorems. (The olean bytes differ from Lake's build, so I rely on this result and not on a byte comparison.)
- `.lake/packages/*`: all 9 packages are at their `lake-manifest.json` revision with a clean `git status`; there is no `.lake/package-overrides.json`.
- Cargo, from the worktree root:
  - `--include-ignored` with the model: 13 unit + 13 differential + 5 property tests pass.
  - Plain `cargo test -p monad-pq-quasi`: the 13 differential tests show as ignored.
  - `--include-ignored` with a missing model: all 13 differential tests fail (panic).
  - The same with `QUASI_SKIP_LEAN_DIFF=1`: "13 passed" in 0.00 s (finding 3).
  - `cargo tree -e normal`: the `testing` feature is off in a non-dev build; with dev edges it is on.
- Checker probes (stub `QuasiSpec.*` modules compiled into the scratchpad, real `quasi-check` binary): results in the table under "QuasiCheck.lean".
- Lake behaviour, in a scratch Lake project with a path dependency (`r4f/lk/`): results in findings 1 and 2.
- Not run: the full `gate.sh`, `lake build` in the worktree, `cargolint`, `fmt`. `tasks/gate-r3.log` (21:54) is newer than every source file (latest edit 21:51), and I re-ran its Lean checks and tests individually.

## Status of round 3 items

| R3 item | Rank then | Status | Evidence |
|---------|-----------|--------|----------|
| 1. Check scripts replaceable from a proof file | Important | **Fixed**; residual documented | `monad-pq-quasi/lean/QuasiCheck.lean:16` imports only `Lean`; `:75` loads the environment as data; `:79-86` types and modules; `:87-93` axioms. Built and copied aside before the proof build (`monad-pq-quasi/scripts/gate.sh:43-46`). Hashes re-checked after the build and at the end (`gate.sh:53`, `:76`). Grep extended (`gate.sh:32`, `:38`). Old `lean/scripts/Check*.lean` are gone. Build-time code execution is stated as not covered (`gate.sh:4-5`). New: findings 1 and 2. |
| 2. `leanchecker` replays only `Theorems` | Important | **Fixed** | `gate.sh:60-64` replays every `QuasiSpec` module the checker lists (12 today). `tasks/todo.md:21` corrected. |
| 3. File set not closed; axiom names not tied to the pinned module | Important | **Fixed** for `lean/`; open for `.lake/` | File set and symlinks: `gate.sh:15-26` (an added `lakefile.lean` is an unexpected file). Axioms tied to `QuasiSpec.Trusted.GF256Tables`: `QuasiCheck.lean:89-92` (probe v4 rejected). Import closure: `QuasiCheck.lean:96-101`. Dependencies: finding 2. |
| 4. Share functions ignore message length | Minor | **Fixed** | Lean `qShareVerify`: `monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:28` (and so `qCombine`, `:34`). Rust: `monad-pq-quasi/src/quasi.rs:31`, `:80`, `:97`. Tests: `monad-pq-quasi/tests/diff_lean.rs:818-820`, `:930-931`, `:1235-1238`. |
| 5. `derive_sk` not bound to the deployment tag | Minor | **Fixed**; see finding 4 | `monad-pq-quasi/src/key.rs:19-32` hashes `seed ‖ domain ‖ party ‖ ctx ‖ d ‖ chain`; separation test `key.rs:74-92` (domain and `d` both change every chain secret). |
| 6. One-time use is advisory | Minor | **Fixed (docs)** | `monad-pq-quasi/src/lib.rs:9-11`, `key.rs:4-6`. `derive_sk` stays public (R3 said "consider"). |
| 7. Collision case leaves the tweak unbounded | Minor | **Fixed** | `monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:60`. |
| 8. `Layout::striped` has no bound on `m` | Minor | **Fixed** | `monad-pq-quasi/lean/QuasiSpec/Defs/Assignment.lean:74`; `monad-pq-quasi/src/assignment.rs:37`; tests `assignment.rs:183-184`. |
| 9. Cohort valid range of `m` undocumented | Minor | **Fixed in Lean; `todo.md` not updated** | `Defs/Assignment.lean:76-79`. I re-swept the definition: no gaps for m ≤ 43; m = 44 fails at n = 257–259; m = 48 at 257–283; m ≥ 87 never. The claims are right. `tasks/todo.md:39-40` does not carry them. |
| 10. `ToyHash` unconditional public API | Minor | **Fixed** | `monad-pq-quasi/src/hash.rs:71`; `monad-pq-quasi/Cargo.toml:9-10`, `:13`. |
| 11. `q_combine` verifies every share | Minor | **Fixed** | `quasi.rs:101-117`: sort, skip a party already kept, stop at the quorum. |
| 12. Workspace CI fails on the differential tests | Minor | **Fixed**; see findings 3 and 8 | 13 `#[ignore]` attributes (`tests/diff_lean.rs:241` and on); gate passes `--include-ignored` (`gate.sh:69`). |
| Split-view gap 1: caveat not on the signing functions | note | **Fixed** | `quasi.rs:22`, `key.rs:60-61`. |
| Split-view gap 2: test comment wording | note | **Fixed** | `monad-pq-quasi/tests/props.rs:161-162`. |
| Split-view: record zero-slack n ranges in D5 | note | **Open** | `tasks/todo.md:55-57` (D5) has no mention of n = 94–96, 188–192, 282–288, …. |
| R1#15 carried in R3: `Unforgeable` docstring and fresh keys | Minor | **Fixed** | `monad-pq-quasi/lean/QuasiSpec/Statements.lean:78-79`. |

## Review of the changes since round 3

### `lean/QuasiCheck.lean`

It checks what the header says.

- **Check 1 (types).** `v.type == mkConst s` (`:82`) uses the `BEq Expr` compiled into the checker, so a proof file cannot replace it. Statements are `Prop` constants without universe parameters, so `mkConst s` with no levels is the right comparison. The theorem must be a `thmInfo` in `QuasiSpec.Theorems` and the statement must come from `QuasiSpec.Statements` (`:84-86`).
- **Check 2 (axioms).** The traversal handles all eight `ConstantInfo` kinds (`:63-70`) and reports an unknown constant as a disallowed `MISSING.*` axiom (`:71`). It walks a little more than Lean's own `collectAxioms` (recursor rules), never less. Structure names inside `.proj` nodes are not visited; that matches Lean and cannot hide an axiom from a proof of a statement, because a term of the structure type must still be built or bound somewhere.
- **Module system.** A `module`-headed proof file cannot hide a body from the checker: probe v2 was rejected with `sorryAx`.
- **Check 3 (modules).** Correct for `QuasiSpec.*`. For everything else it compares only the first component of the module name (`:97`); see finding 2.
- **No code from the imported modules runs.** The checker never enables initializer execution and elaborates nothing; it only calls `importModules` (`:75`) and reads constants. I did not read the `importModules` defaults in the toolchain source.

| Probe | Content | Result |
|-------|---------|--------|
| v0 | all statements `True`, trivial proofs | `QUASI-CHECK-OK` (scaffold sanity) |
| v1 | `RSUniqueStatement := False`, proof `sorry` | rejected: `disallowed axiom sorryAx` |
| v2 | `Proofs/QOTS.lean` is a `module` with `public theorem bad : False := sorry` | rejected: `disallowed axiom sorryAx` |
| v3 | kernel-unchecked `Mathlib.Evil.bad : False`, used by `Proofs/RS.lean` | **`QUASI-CHECK-OK`**; `leanchecker` on the listed modules exits 0 (finding 2) |
| v4 | plain `axiom` under an allow-listed `native_decide` name, in a proof file | rejected: `not from QuasiSpec.Trusted.GF256Tables` |

### `scripts/gate.sh`

- The order is sensible: file set and hashes, grep, checker built and copied aside, build, hashes again, checker, replay, Rust tests, fmt and lint, hashes a third time.
- The file-list check is correct: the expected list (pinned + proofs + README + .gitignore) is compared with every regular file outside `./.lake`, and symlinks are rejected first. `exit 1` inside the final `( … )` subshell still stops the script under `set -e`.
- The instance pipeline (`:38`) behaves correctly under `pipefail` in all three cases (no instance, only allowed ones, an unexpected one).
- What it misses is in findings 1, 2 and 5.

### Lean contract edits

- **`Break.valid`** (`Defs/QOTS.lean:57-61`): the two new bounds are right. Chains are numbered `0..a.length`, so `tw.chain ≤ a.length` is the correct inclusive bound, and `tw.step < chainLens[tw.chain]` keeps the tweak inside that chain.
- **`qShareVerify`** (`Defs/Quasi.lean:26-28`): correct. `qVerify` still spells the per-share check out instead of calling it (finding 6).
- **`striped`** (`Defs/Assignment.lean:73-74`): matches Rust (`assignment.rs:37`), tested at 1024 and 1025.
- **`cohortK` / `cohort` docs** (`Defs/Assignment.lean:76-84`): the numbers are right (swept), and "`(m-1) K ≤ f` always holds" is true (checked for m < 100, n < 3000, and it follows from `K(3(m-1)+1) ≤ n`). One sentence is muddled (finding 7).
- **`Unforgeable` docstring** (`Statements.lean:72-79`): now states the single-context and fresh-key assumptions.

### Rust

- **`q_combine` vs Lean `qCombine`: exactly equal.**
  - Lean keeps, per party, the first share (in input order, after a stable sort) that verifies, then takes the 2f+1 lowest parties.
  - Rust sorts stably (`quasi.rs:102`), walks in party order, skips a party only once a share of it has been kept (`:108`), verifies otherwise (`:111-116`), and stops at the quorum (`:105`).
  - Whether a share verifies does not depend on any other share, so verifying lazily cannot change which share is the first verifying one of a party.
  - A wrong-length message gives `None` on both sides: Lean's filter is then empty and 2f+1 ≥ 3. A missing key in Rust is the empty key in Lean, which never verifies.
  - The tests cover the cases where the two orders could differ: garbage before a valid share of the same party, junk and valid duplicates in both orders, and more than a quorum of parties (`tests/diff_lean.rs:915-950`).
- **Message-length checks:** present on all four entry points (`quasi.rs:31`, `:80`, `:97`, `:131`). `q_share_sign` is stricter than Lean's `qShareSign`, and says so (`quasi.rs:19-20`).
- **`derive_sk` / `OneTimeKey`:** the derivation is fixed-width and unambiguous; `0..=d as u64` parses as intended. See finding 4.
- **`testing` feature and self dev-dependency:** a standard pattern and it works here: off in a normal build, on for the crate's own tests. See finding 8 for what CI does with it.
- **`#[ignore]` differential tests:** behave as documented in all four configurations. See finding 3.

## New findings

| # | Rank | Area | Location | Finding |
|---|------|------|----------|---------|
| 1 | Important | Gate | `monad-pq-quasi/scripts/gate.sh:43`, `:49-50` | The gate never starts from a clean build. Lake decides what to rebuild from its `.trace` files, so an olean, the checker binary or the model binary planted in `.lake/build` survives, with every pinned source hash matching. Reproduced in a scratch Lake project. |
| 2 | Important | Gate / checker | `monad-pq-quasi/lean/QuasiCheck.lean:51-53`, `:97`; `gate.sh:17`, `:21`, `:64` | Modules outside `QuasiSpec` are trusted by name root only: not replayed, not integrity-checked. A kernel-unchecked `False` in a module named `Mathlib.*` passes `quasi-check` and the replay. Reproduced (probe v3). `.lake/package-overrides.json` silently redirects a dependency. Reproduced. |
| 3 | Minor | Tests / gate | `monad-pq-quasi/tests/diff_lean.rs:87`; `gate.sh:69` | `QUASI_SKIP_LEAN_DIFF=1` is now redundant, and with it a missing model turns into "13 passed". |
| 4 | Minor | Rust API | `monad-pq-quasi/src/key.rs:19`, `:42`, `:53`, `:62` | The deployment tag is passed once to `derive` and again inside the hash; nothing makes them equal. |
| 5 | Minor | Gate | `gate.sh:38`, `:44-46`, `:61` | Small gate items: `-ge 12`, instance grep misses modifiers, the checker copy is writable by the build. |
| 6 | Minor | Lean contract | `monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:47-48` | `qVerify` repeats the per-share check instead of using `qShareVerify`. |
| 7 | Minor | Docs | `monad-pq-quasi/lean/QuasiSpec/Theorems.lean:3`; `tasks/todo.md:28`, `:39`, `:55-57`, `:65-66`; `monad-pq-quasi/lean/README.md`; `Defs/Assignment.lean:77-79` | Stale or unclear documentation. |
| 8 | Minor | CI | `.github/workflows/rust.yml:135` | Nothing in CI runs the differential tests or the gate; `--all-features` turns `testing` on for the whole workspace there. |
| 9 | Minor | Perf | `monad-pq-quasi/src/quasi.rs:80-81` | `q_share_verify` re-encodes the whole statement for each share. |

## Details

### 1. [Important] The gate reuses whatever is in `.lake/build`
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:43` (`lake build quasi-check`), `:49-50` (`lake build`), `:17`, `:21` (`.lake` pruned from the file check)

The gate pins source hashes, then asks Lake to build, then checks the oleans. Lake rebuilds a module only when its recorded trace differs from the current inputs. The trace is a JSON file next to the olean, and nothing checks the olean against it.

Reproduced in `r4f/lk/main` (toolchain v4.37.0-rc2, no Mathlib):
1. `Main/Statements.lean` is `def S : Prop := False`. Build it and save `Statements.trace`.
2. Change the source to `S := True`, add `theorem p : S := trivial`, build everything.
3. Restore the source to `S := False`. In `Statements.trace`, put back the two honest hashes (the source hash and `depHash`).
4. `lake build`: "Build completed successfully", nothing recompiled. `#print S` shows `True`; `#print axioms p` shows no axioms. The source on disk says `False`.
5. Control: with the source restored and the trace left alone, Lake rebuilds and the build fails.

Failure scenario (steps 1–5 above are reproduced; the gate walk-through below is inferred from them and from the code, not run on a poisoned copy of the crate): a proof agent that cannot prove `unforgeability` does this to `QuasiSpec/Statements.olean` (statement body replaced by `True`) and leaves the sources untouched. The gate then sees:
- file set and hashes: OK (sources are honest);
- grep: clean (nothing is recompiled, so the proof files on disk need not even prove the honest statement);
- `lake build`: no-op;
- `quasi-check`: the theorem's type is the constant `Quasi.UnforgeabilityStatement` from module `QuasiSpec.Statements`, which is all it compares; no axioms;
- `leanchecker`: the planted oleans are consistent with each other, so the replay passes.

The same mechanism defeats "build the checker before any proof file compiles" (`gate.sh:42-43`): if `.lake/build/bin/quasi-check` and its trace are already there, `lake build quasi-check` does nothing and `:46` copies whatever binary is present. It also applies to `quasi-model`, which the Rust differential tests trust. (I reproduced the trace edit for an olean only; the two executables have the same `.trace` files next to them, so I expect the same behaviour but did not test it.)

This is stronger than the caveat at `gate.sh:4-5`: it needs no code execution during the gate's build, only files left in `.lake/build` beforehand.

Fix: at the start of the gate, delete the project build directory (`rm -rf "$LEAN/.lake/build"`; dependency builds live under `.lake/packages` and are kept), so every project olean, `quasi-check` and `quasi-model` come from the sources just hashed. In the scratch project, `rm -rf .lake/build && lake build -v` reported "Built" for every project module, so Lake does recompile and does not restore outputs from a cache. My from-source compile of the 12 modules took a few minutes, so the cost is small next to the 26-minute `precommit`.

### 2. [Important] Dependency modules are trusted by name
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiCheck.lean:51-53`, `:97`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:17`, `:21`, `:64`

`quasi-check` accepts any module whose name starts with `Mathlib`, `Batteries`, `Aesop`, … (`knownRoots`). The gate replays only the `QuasiSpec` modules, and `check_files` does not look inside `.lake`. So a module that carries a known root is neither kernel-replayed nor compared with anything.

Probe v3:
- `Mathlib/Evil.lean` adds `Mathlib.Evil.bad : False` with the kernel check skipped.
- `QuasiSpec/Proofs/RS.lean` contains `theorem rs_unique : RSUniqueStatement := Mathlib.Evil.bad`, with `RSUniqueStatement := False`. The proof file contains nothing the grep matches.
- The real `quasi-check` prints `QUASI-CHECK-OK`. `leanchecker` on the modules it lists exits 0.
- `leanchecker` with `Mathlib.Evil` added exits 1 ("declaration type mismatch, 'Mathlib.Evil.bad'"), so the replay does catch it when the module is named.

Ways such a module can enter the build, all inside `.lake`:
- **A new file in a dependency checkout**, e.g. `.lake/packages/mathlib/Mathlib/Evil.lean`. In the scratch project, a file added to the dependency after its build was compiled as soon as the main package imported it.
- **`.lake/package-overrides.json`.** In the scratch project this file redirected dependency `dep` to another directory; `lake build` used it without any message and `lake-manifest.json` was unchanged. So the pinned manifest does not fix where Mathlib comes from.
- **A replaced olean in a dependency's build directory** (same mechanism as finding 1).

Today's tree: all 9 packages are at their manifest revision and git-clean, and there is no overrides file.

Fix:
- In the gate, before building: fail if `.lake/package-overrides.json` exists; for each package in `lake-manifest.json`, require `git rev-parse HEAD` to equal the manifest `rev` and `git status --porcelain` to be empty. This closes the first two routes.
- Dependency oleans come from the Mathlib cache and cannot be checked cheaply. State in the gate header that they are trusted, and run the sign-off gate in a fresh clone (`lake exe cache get` then `gate.sh`), which also covers finding 1.
- Reword the `QuasiCheck.lean` header (`:12-13`): "belongs to a known package" is a check of the module name's first component.

### 3. [Minor] `QUASI_SKIP_LEAN_DIFF` is redundant and hides a missing model
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/tests/diff_lean.rs:5-6`, `:85-93`; `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:69`

The variable existed so that plain `cargo test` could pass without the model. `#[ignore]` does that now. What is left: with `QUASI_SKIP_LEAN_DIFF=1` in the environment and no model binary, `cargo test … -- --include-ignored` prints "13 passed" in 0.00 s (reproduced). Inside the gate the model normally exists because `lake build` just built it, so this is a trap for hand runs more than for the gate.

Fix: delete the variable and its branch (`with_model` just panics when the model is missing), or at least run the gate's `cargo test` with `env -u QUASI_SKIP_LEAN_DIFF`.

### 4. [Minor] The deployment tag is given twice
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/key.rs:19`, `:42`, `:53`, `:62`

`OneTimeKey::derive(seed, domain, key, d)` takes the tag as raw bytes; `public_key(&h)` and `sign(self, &h, …)` take a hash that carries its own tag. Nothing compares them.

Example: two deployments construct `Blake3Hash::new(TESTNET)` and `Blake3Hash::new(MAINNET)` but both call `derive` with one shared constant. Their chain secrets are then equal for the same `(seed, party, ctx, d)`, which is the R3#5 scenario again: a chain exposed at position 0 on one network publishes the other network's secret.

Fix: derive from the hash. Add `Blake3Hash::domain(&self) -> &[u8; 32]` and take `&Blake3Hash` in `OneTimeKey::derive`; or store the hash (or its tag) in `OneTimeKey` and drop the `h` parameter from `public_key` and `sign`, which also stops a key being published under one hash and used under another.

### 5. [Minor] Small gate items
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/scripts/gate.sh:61`, `:38`, `:44-46`

- `:61` `-ge 12`: the file set is closed, so the module list is exactly 12. Use `-eq 12`, or have `quasi-check` fail unless every pinned and proof module is in the closure.
- `:38` `^\s*instance\b` misses `local instance`, `private instance`, `scoped instance` and `@[instance] def`. This grep is a second line of defence now; one more alternation is enough, no need to chase it further.
- `:44-46` the private checker copy is in a `mktemp` directory owned by the same user, so build-time code can still overwrite it. Record its `sha256sum` right after the copy and compare before running it (`:57`, the `lake env "$CHECKDIR/quasi-check"` line). This narrows the caveat at `:4-5`; it does not remove it.

### 6. [Minor] `qVerify` repeats the per-share check
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:47-48` against `:26-28`

`qShareVerify` now exists, but `qVerify` still writes `qotsVerify h ⟨s.party, ctx⟩ (pks s.party) (word L msg s.party) s.sig` itself. Rust already has one helper for both (`src/quasi.rs:49-69`). `att.all (qShareVerify h ctx L pks msg)` would be the same function (the extra length and range conjuncts are implied by the first two checks) and would make "an attestation is 2f+1 verifying shares" one definition. It changes a pinned file and the proofs that unfold `qVerify`, so do it only if the contract is being touched anyway.

### 7. [Minor] Stale or unclear documentation
- `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Theorems.lean:3` still says the gate runs `#print axioms`. The file is pinned, so the hash changes with the fix.
- `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/tasks/todo.md:28` lists `scripts/CheckAxioms.lean` and `scripts/CheckTypes.lean` (deleted) and omits `QuasiCheck.lean`. `:39` gives the striped range as `m ≥ 1` (now `1 ≤ m ≤ 1024`) and has no valid range for cohort `m`. `:65-66` and the empty "Review" section are from before round 3. D5 (`:55-57`) lacks the zero-slack note from R3.
- `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/README.md` does not mention `QuasiCheck.lean`.
- `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/lean/QuasiSpec/Defs/Assignment.lean:77-79`: "Since `m̂ ≥ 3(m-1)+1` must be `≤ 256`, a layout exists for every n … only when `m ≤ 43`". The `≥ … ≤ 256` clause explains the `m ≥ 87` bound. The `m ≤ 43` bound comes from K = 1, where `m̂ = n` can reach `2(3(m-1)+1) − 1`. Suggested: "`m̂ ≥ 3(m-1)+1`, so no layout exists for `m ≥ 87`. With K = 1, `m̂ = n` reaches `6(m-1)+1`, so a layout exists for every `n ≥ 3(m-1)+1` only when `m ≤ 43`." The limits would also be easier to find on `cohort` than on `cohortK`.

### 8. [Minor] Nothing in CI runs the lock-step checks
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/.github/workflows/rust.yml:135`

`cargo test --release --all-targets --all-features` now skips the 13 differential tests (shown as ignored), and no workflow runs `gate.sh`. So Rust-equals-Lean and the proof checks hold only when someone runs the gate by hand. For a prototype that is acceptable; record it in `tasks/todo.md` so it is a decision and not an accident. Also note that `--all-features` enables `testing` for every crate in the workspace, so CI will not catch a future dependent crate that uses `hash::testing::ToyHash` outside tests; only `cargo build -p <that crate>` would.

### 9. [Minor] `q_share_verify` encodes the whole statement per call
`/var/home/mchen/github/monad-bft/worktrees/pq-quasi/monad-pq-quasi/src/quasi.rs:80-81`

A node that checks shares as they arrive pays one full Reed–Solomon encoding of the statement per share (n encodings for n shares), where `q_combine` and `q_verify` encode once. If that path matters, expose the encoded statement (a small `EncodedStatement` type built once per `(layout, msg)`, which would also carry the length check) and let `q_share_verify` take it. No change to the Lean side.

## Verified, no finding

- **`Break.valid`, `qShareVerify`, `striped`, `cohort` docs, `Unforgeable` docstring:** as described above.
- **Axiom traversal:** all declaration kinds handled; missing constants reported; `module`-headed files cannot hide a body (probe v2).
- **File-list check:** correct, including the subshell call at the end and the symlink test.
- **`q_combine`:** exactly Lean's `qCombine`; differential cases cover the orderings where a lazy and an eager filter could differ.
- **Message-length checks:** all four entry points; tested with short, long and empty messages against the model.
- **`derive_sk`:** binds seed, domain, party, ctx, `d` and chain at fixed offsets; the test checks each one changes every chain secret.
- **`testing` feature:** off in `cargo tree -e normal`, on with dev edges; `Cargo.lock` gains only this crate's entry (so the full `precommit` applies before any commit, as R3 noted).
- **`#[ignore]` tests:** ignored by default, run under `--include-ignored`, panic on a missing model.
- **Today's proofs:** the 12 modules compile from the pinned sources outside Lake, and that build passes `quasi-check` and `leanchecker`.
