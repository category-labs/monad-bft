# monad-pq-quasi review, round 4

Scope: the untracked `monad-pq-quasi/` crate on `michael/pq-quasi` after the round-3 fixes, against `tasks/pq-quasi-review-3.md` (R3). I made no repo edits and no VCS writes. Paths are relative to `/var/home/mchen/github/monad-bft/worktrees/pq-quasi/` unless absolute. Experiments are in `/tmp/claude-1025/-var-home-mchen-github-monad-bft/8b872855-c396-4cf5-bde5-fcc43bd6437c/scratchpad/r4/` (scratch Lake packages `pkg/`, `pkg2/`, `dep/`, `alt*/`, `probe/`). They use the crate's toolchain (Lean 4.37.0-rc2, Lake 5.0.0) and never touch `lean/`.

## Verdict

**No Critical findings. Every R3 item is fixed or mostly fixed, and the proof-file attack surface R3 described is closed.** `quasi-check` runs outside the proof files' environment. The axiom walk covers every kind of declaration. Every project module is replayed, and the file set under `lean/` is closed. I found no way for a proof file alone, if it passes the grep, to get past the gate.

**What is still open is everything under `lean/.lake/`.** The gate neither hashes it, cleans it nor replays it. I reproduced three variants on scratch packages:
- a pinned module's `.olean` built from a weakened source;
- a replaced checker binary;
- a "shadow" set of `QuasiSpec` `.olean`s placed in a dependency's build directory.

`lake build` leaves all three in place. With any of them, the checker and `leanchecker` check something other than what the pinned sources say. Each needs a deliberate write under `.lake/`, not just a proof-file edit. One example: a proof file uses the grep-clean `stop` tactic (which yields `sorryAx`) and a shadow set hides it. Today's tree shows no sign of tampering (checked below). The fixes are cheap:
- `rm -rf .lake/build .lake/config` at the start of the gate;
- a full `leanchecker --fresh` replay (2 min 20 s, measured);
- a package-cleanliness check;
- a check that the checker loaded the project's own `.olean`s.

The Rust changes are correct. The lazy `q_combine` is equivalent to Lean's `qCombine`.

## What I ran

- `scripts/gate.sh` was not re-run. The log `tasks/gate-r3.log` shows every stage passing: 12 theorems (3 or 10 axioms each), `QUASI-CHECK-OK`, a silent `leanchecker` and 13+13+5 tests.
- `lake env leanchecker --fresh QuasiSpec.Theorems` on today's tree: exit 0, 2:20 wall time, 2.6 GB RSS (`r4/fresh.log`). This replays every declaration in the closure, Init and Mathlib included.
- Every package in `.lake/packages` is at its `lake-manifest.json` rev, with `git status --porcelain` empty. `find .lake/packages -path '*QuasiSpec*'` is empty. `lake env` puts the project lib *last* before the toolchain (output below).
- `cargo check -p monad-pq-quasi` passes with and without `--features testing`.
- Scratch experiments are cited in the findings. I tried to check that today's `.olean`s match their sources by rebuilding two of them with `lake env lean -o`. That test told me nothing: the files are not byte-identical to Lake's output even without tampering, so I draw no conclusion from it.

## 1. Status of the review-3 findings

| R3 # | Rank then | Status | Evidence |
|------|-----------|--------|----------|
| 1 Check scripts replaceable from a proof file | Important | **Fixed** | `monad-pq-quasi/lean/QuasiCheck.lean:16` imports only `Lean`. `:75` uses `importModules`, whose defaults `loadExts := false` and no plugins mean no proof-module code runs (Lean `src/lean/Lean/Environment.lean:2918-2919`). The type comparison `:82` runs in the checker's own environment. The checker is built and copied before the proof build (`monad-pq-quasi/scripts/gate.sh:43-46`). Residual: the binary itself can come from stale `.lake/build` (finding G1). |
| 2 `leanchecker` replays only `Theorems` | Important | **Fixed** | `gate.sh:60-64` replays every `QuasiSpec` module in the closure, as listed by the checker (`QuasiCheck.lean:96-101`, at least 12). Residual: non-project modules are never replayed (G2). |
| 3 File set not closed; axiom names not tied to a module | Important | **Fixed for `lean/` outside `.lake`** | `gate.sh:15-26`: no symlinks, exact file list, so no `lakefile.lean` and no extra modules. Hashes are checked before and after the build and at the end (`:29`, `:53`, `:76`). The native axioms must come from `QuasiSpec.Trusted.GF256Tables` (`QuasiCheck.lean:89-93`). Each `QuasiSpec` module must be pinned or a proof module (`:99-101`). Residual: `.lake/` (G1, G2). |
| 4 Share functions ignore message length | Minor | **Fixed** | Lean `monad-pq-quasi/lean/QuasiSpec/Defs/Quasi.lean:28`. Rust `monad-pq-quasi/src/quasi.rs:31` (sign), `:80` (verify), `:97` (combine). Tests: `monad-pq-quasi/tests/diff_lean.rs:818-820` (short, long, empty with expected `false`) and the combine cases at `:928-932`. |
| 5 `derive_sk` not bound to deployment tag | Minor | **Fixed** | `monad-pq-quasi/src/key.rs:19-31` derives from `seed ‖ domain ‖ party ‖ ctx ‖ d ‖ chain`, fixed width, through `blake3::derive_key`. The test changes every input at `:74-91`. Binding `d` also closes the prefix property R3 noted. Residual nit: R2 below. |
| 6 One-time use advisory | Minor | **Fixed (docs); API unchanged** | `monad-pq-quasi/src/lib.rs:9-11` and `src/key.rs:4-6` now say consumption only stops reuse of one derived value and that the caller must persist "signed in ctx". `derive_sk` and `q_share_sign` are still `pub`, which is acceptable for a prototype. |
| 7 Collision case leaves the tweak unbounded | Minor | **Fixed** | `monad-pq-quasi/lean/QuasiSpec/Defs/QOTS.lean:60` adds `tw.chain ≤ a.length` and `tw.step < chainLens[tw.chain]`. Together with `e ≤ tw.step` this is exactly the key's honest steps `[e_j, len_j)`. Review in §3. |
| 8 `Layout::striped` has no bound on `m` | Minor | **Fixed** | Lean `Defs/Assignment.lean:74`, Rust `src/assignment.rs:37` (`1 ≤ m ≤ 1024`). `layouts_match` compares both. |
| 9 Cohort's valid `m` range undocumented | Minor | **Fixed in the spec; notes stale** | `Defs/Assignment.lean:76-79` (step points, `m ≤ 43`, `m ≥ 87`, the `m = 48` gap). `tasks/todo.md:39-40` was not updated (G6). |
| 10 `ToyHash` unconditional public API | Minor | **Fixed** | `src/hash.rs:71` is `#[cfg(any(test, feature = "testing"))]`. `monad-pq-quasi/Cargo.toml:9-13`: feature `testing`, enabled only by the crate's dev-dependency on itself. A plain `cargo check` builds without it. |
| 11 `q_combine` verifies every share | Minor | **Mostly fixed** | `src/quasi.rs:100-118` sorts first and verifies lazily. Valid duplicates and parties past the quorum are never verified. Residual: each *invalid* duplicate of one party is still verified (R1 below). |
| 12 Workspace CI panics on differential tests | Minor | **Fixed** | Every differential test is `#[ignore = "needs the Lean model; run via scripts/gate.sh"]` (e.g. `tests/diff_lean.rs:241`). The gate passes `--include-ignored` (`gate.sh:69`). CI's `cargo test --all-targets` lists them as ignored. |
| Split views, gap 1 (caveat missing at call sites) | — | **Fixed** | `src/quasi.rs:22`, `src/key.rs:60-61`. |
| Split views, gap 2 (test comment wrong) | — | **Fixed** | `monad-pq-quasi/tests/props.rs:161-162` now says "holds only if all honest parties sign the same statement in the ctx". |
| Split views, zero-slack note for D5 (optional) | — | **Not added** | `tasks/todo.md:55-57`. Optional. |

## 2. Does the gate do its job?

### What holds

- **The checker cannot be intercepted by a proof module.** It elaborates nothing from the imported environment, runs no environment-extension initialisers (`loadExts := false`) and compares `Expr`s with its own `BEq`.
- **The axiom walk is complete** (`QuasiCheck.lean:56-71`).
  - The `match` has no wildcard, so if Lean added a new `ConstantInfo` kind, the checker would stop compiling.
  - It visits a superset of what Lean's own `collectAxioms` visits: it also walks `quotInfo` types and `recInfo` rule right-hand sides.
  - A missing constant becomes a disallowed `MISSING.*` axiom.
  - Like Lean's `collectAxioms`, it follows `Expr.const` only, not the structure name inside `Expr.proj`. That cannot hide an axiom a proof actually uses: obtaining the structure value references its constructor or recursor.
- **Provenance and statement checks use data written by the compiler of the module that owns each fact:**
  - `getModuleIdxFor?` reports which `.olean` contains the constant;
  - a duplicate declaration across modules is an import error;
  - the theorem types come from `Theorems.olean`.

  A proof module controls only its own `.olean` and its own imports, and the import list is name-checked.
- **No grep-clean source of a disallowed axiom exists in the core of this toolchain.** It has only `propext`, `Quot.sound`, `Classical.choice` and `sorryAx`; `Lean.ofReduceBool` no longer exists. `sorryAx` is banned as a substring. A proof file that passes the grep and builds is therefore kernel-checked with allowed axioms. The exception is `stop` (G5), which the checker still catches.
- **Statement types are tied to the pinned constants**, whatever notation a proof file declares.
- **Order of steps:** file set and hashes → grep → build and copy the checker → `lake build` → file set and hashes → checker → `leanchecker` → cargo → file set and hashes. That order is right for an attacker who controls only the proof files.

### Concrete gaps

All of them sit in state the gate does not hash. `check_files` prunes `.lake` entirely (`gate.sh:17`, `:21`).

**G1 [Important]. Stale or replaced build products in `lean/.lake/build` are reused.**

Lake decides whether a build is up to date from its input traces. It does not re-hash its outputs. I demonstrated this in `r4/pkg`:
1. I replaced `P/A.olean`, a module with unchanged source, with one compiled elsewhere from `def Stmt : Prop := True`.
2. I replaced the exe `chk` with a shell script.
3. I changed `P/B.lean` to `theorem t : Stmt := trivial`.

Results:
- `lake build`: "Build completed successfully". The swapped `.olean` keeps its hash.
- `lake build chk`: still the fake binary.
- `leanchecker P.A P.B`: exit 0. The swapped `.olean` is self-consistent.

In the gate, the same steps mean:
- a `Statements.olean` with `RSUniqueStatement := True` passes every check: the type is the constant, the constant lives in `QuasiSpec.Statements`, there are no axioms, and the replay succeeds;
- a fake `.lake/build/bin/quasi-check` survives `lake build quasi-check` (`gate.sh:43`) and is copied aside (`:46`), so the "pinned executable" is pinned only by its source;
- a fake `quasi-model` survives the same way, and the differential tests would then compare Rust with whatever that binary answers.

Failure scenario: during development an agent runs `lake build` with a proof file that writes into `.lake/build` (any meta code; the grep runs only in the gate), or writes the file from a shell. It then removes the code. The final proof file is grep-clean, and the gate passes against a weakened statement.

Fix: `rm -rf .lake/build .lake/config` before `lake build quasi-check`. This rebuilds only the project (12 modules and 2 exes); the Mathlib `.olean`s live under `.lake/packages`. `.lake/config` holds cached elaborated dependency lakefiles (`.lake/config/1/lakefile.olean` is mathlib's, `/5` is proofwidgets'). Lake runs them as code on every `lake` call, including the `lake env` around the checker and `leanchecker`.

**G2 [Important]. `.lake/packages` is trusted wholesale: not hashed, not replayed, and checked only by root name. A dependency's build directory can shadow project `.olean`s for the checker.**

- **Shadowing (demonstrated, `r4/pkg2` + `r4/dep`).** `lake env` puts every dependency's lib directory before the project's. Here is the real `LEAN_PATH` order:

  ```
  .lake/packages/Cli/.lake/build/lib/lean
  .lake/packages/batteries/…  …  .lake/packages/mathlib/.lake/build/lib/lean
  .lake/build/lib/lean
  <toolchain>/lib/lean
  ```

  I compiled a consistent alternative world elsewhere (`Stmt := True`, `t := trivial`) and dropped its `.olean`s into the dependency's `.lake/build/lib/lean/P/`.
  - `lake build` still compiled the real tree. Lake 5 hands `lean` the project's own artefacts, so a broken real `B` fails the build.
  - `lake env leanchecker P.A P.B` exited 0 on the shadow world.
  - A checker-style `importModules` read `t := trivial`; `findOLean P.A` resolved into the dependency's directory.

  So `quasi-check` and `leanchecker` check whatever is first on `LEAN_PATH`, not what `lake build` produced. The shadow directory is git-ignored inside the package, so a `git status` check would not see it, and `rm -rf .lake/build` (G1) does not remove it.

  Failure scenario: a proof agent that cannot close a lemma writes `stop` (G5). That passes the grep and builds with a warning the gate filters out (`gate.sh:49`), and the real `.olean` depends on `sorryAx`. A shadow set of `QuasiSpec` `.olean`s compiled from a clean copy then makes `quasi-check` and `leanchecker` pass. Without the shadow the checker does catch `sorryAx`.
- **New or edited package modules.** A file such as `.lake/packages/mathlib/Mathlib/X.lean` passes the provenance check, since it only compares root names (`QuasiCheck.lean:51-53`, `:97`). Such a file can hold a declaration added under `debug.skipKernelTC`. It contributes no axiom, and `leanchecker` replays only `QuasiSpec` modules. Demonstrated in `r4/pkg`:
  - `P/Evil.lean` adds `Nat.helper_lemma : False` unchecked, and `P/B.lean` uses it;
  - `leanchecker P.A P.B` exits 0;
  - `leanchecker --fresh P.B` exits 1 ("expected to have type False").

  Editing a package's `lakefile.lean` also runs arbitrary code on every `lake` call.
- **Package `.olean`s.** They were downloaded or built once, and Lake does not re-hash them (G1 mechanism). A kernel-invalid declaration in one is never replayed.

Fix (all cheap, together):
1. Replace `gate.sh:64` with `lake env leanchecker --fresh QuasiSpec.Theorems`. It replays the whole closure (Init, Std, Mathlib, project) from scratch: 2:20 and exit 0 on today's tree. Keep the checker's module list for the count check.
2. In `quasi-check`, for each `QuasiSpec` module, require that `← findOLean m` lies under the project's `.lake/build/lib/lean`. Pass that directory as an argument. Alternatively the gate can run the checker and `leanchecker` with `LEAN_PATH` rebuilt to put the project first, and assert `find .lake/packages -path '*/lib/lean/QuasiSpec*'` is empty.
3. For each package in `lake-manifest.json`, assert `git -C .lake/packages/<name> rev-parse HEAD` equals the manifest `rev` and `git -C … status --porcelain --untracked-files=all` is empty. This catches edited lakefiles and new modules.

`--fresh` does not catch a *consistent* replacement of a package `.olean` (one rebuilt from edited source, which then had its source reverted). Only a clean rebuild of the packages or an `.olean` checksum against Mathlib's cache closes that. That takes a deliberate multi-hour rebuild, so I leave it as residual.

**G3 [Important, process]. Nothing anchors the root of trust.**

`scripts/contract.sha256` and `scripts/gate.sh` sit in the same writable tree as the proof files and are checked by nothing. The crate is untracked, so not even a VCS diff shows edits. The lazy path is direct:
1. an agent edits `Statements.lean`;
2. it sees "contract hash mismatch";
3. it regenerates that line of `contract.sha256`;
4. the gate passes.

Fix: commit the contract files. Have the orchestrating thread, not the proof agent, verify `sha256sum scripts/gate.sh scripts/contract.sha256` against values it holds, or `git diff --quiet <contract-rev> -- monad-pq-quasi/scripts monad-pq-quasi/lean` restricted to the pinned paths, before accepting a gate result.

**G4 [Minor]. `GATE_ALLOW_SORRY=1` exits 0.**

At `gate.sh:33-36`, `:55` and `:77` the run skips the checker and replay, prints a banner and still returns success. A script or agent that reads only the exit status counts it as a pass, and the variable can stay exported in a shell. Fix: `exit 3` at the end when it is set.

**G5 [Minor]. Grep residuals (second line of defence).**

- `stop` (core: `repeat sorry`) is not banned. It builds with a "declaration uses `sorry`" warning, which `gate.sh:49` filters out because it greps for errors only. Probe `r4/probe/ST.lean`: grep clean, `lean` exit 0, `#print axioms` gives `[sorryAx]`. The checker catches it (G2 is the way around that).
  - Fix: add `\bstop\b` to `BANNED`, and fail if the build log contains ``declaration uses `sorry` ``.
- `^\s*instance` (`:38`) misses `noncomputable instance`, `local instance`, `scoped instance` and `@[instance] def`. The checker no longer depends on instances, so this matters less now.
- `import Lean…` in a proof file is not banned (`\bLean\.` misses `import Lean`). `namespace Lean` is not banned either.
  - Fix: ban `^import (Lean|Lake)\b`.

**G6 [Minor]. Stale contract and notes text.**

- `monad-pq-quasi/lean/QuasiSpec/Theorems.lean:2-3` still says "The gate runs `#print axioms` on every theorem here". The file is pinned, so changing this means re-hashing it.
- `tasks/todo.md:28` lists `scripts/CheckAxioms.lean` and `scripts/CheckTypes.lean` as pinned. They no longer exist; `QuasiCheck.lean` is pinned now.
- `tasks/todo.md:39` says striped needs `m ≥ 1`; it is now `1 ≤ m ≤ 1024`.
- `tasks/todo.md:65-69` (Plan and Review) is stale.

### Can the Rust tests pass without comparing anything?

Not with today's files.
- Every differential test goes through `with_model` (`tests/diff_lean.rs:83-95`). With `QUASI_LEAN_MODEL` pointing at an existing binary, the tests always run.
- `QUASI_SKIP_LEAN_DIFF=1` only matters when the binary is missing, and the gate's `lake build` builds it.
- `Model::ask` panics on a model error (`:57-63`). Each check asserts `lean == rust` and, in most cases, a pinned expected verdict (`:749-750`, `:832-835`).

Two residuals:
- The model binary can be stale or replaced (G1).
- `tests/diff_lean.rs` is unpinned, and the gate does not check how many tests ran. An agent that cannot make Rust match could delete an assertion or a test, and the gate would still pass.
  - Smallest fix: add `monad-pq-quasi/tests/diff_lean.rs` to a pinned list (a second hash file under `scripts/`), and have the gate require `test result: ok. 13 passed; 0 failed; 0 ignored` for the `diff_lean` binary. **[Minor]**

## 3. New Rust code and contract edits

**Lazy `q_combine` (`src/quasi.rs:89-118`) is equivalent to Lean `qCombine` (`Defs/Quasi.lean:32-41`).**
- Lean computes `take q (dedupFirst (stableSort (filter V shares)))`.
- `V` is a per-element predicate and `mergeSort` with `≤` is stable, so `filter V ∘ stableSort = stableSort ∘ filter V`.
- `dedupFirst ∘ filter V` on a sorted list keeps, for each party, the first element that satisfies `V`.
- Rust walks the stable `sort_by_key` order and skips `s` only when the last *kept* share has the same party. That means a party is skipped only after one of its shares has verified, so it keeps exactly the first verifying share per party.
- `take q` is a prefix, so stopping at `q` gives the same result.
- The length guard (`:97`) matches Lean's `msg.length == L.m` inside `qShareVerify`, which filters everything out when the length is wrong. `q ≥ 1`, so both return `none`.
- A missing `pks` entry is rejected in Rust and is the empty key in the model; it never verifies (crate doc at `src/quasi.rs:3-4`).

The tests cover the cases that would tell lazy and eager apart:
- garbage before a valid share of the same party (`tests/diff_lean.rs:916-920`);
- duplicate floods in both orders (`:933-949`);
- low-party garbage spliced at the front (`:884-889`).

**R1 [Minor]. Invalid duplicates are still each verified.** `src/quasi.rs:108-115`: a party's shares are tried until one verifies. A peer that sends `k` junk shares under one honest party's index, ahead of the real one, costs `k` full QOTS verifications (up to `255·(2d)` hashes each), and it can do this for every low party index. Fix: skip a share whose `(party, sig)` equals an earlier failed one (a `HashSet` of failures), or document that callers must accept at most one share per party at ingress. The spec stays as it is.

**Key derivation (`src/key.rs:19-31`):** sound.
- The material is fixed width (96 bytes), so the encoding is injective.
- The context string is a constant used only here.
- `d` and `domain` are bound.
- `OneTimeKey::sign` with a key derived for another `d` returns `None`, through `qots_sign`'s length check (test at `:104-105`).

**R2 [Minor/nit]. `domain` is passed separately from the hash.** `src/key.rs:19`, `:42`: `domain` is a separate argument from the `Blake3Hash` that will use the keys, and `Blake3Hash.domain` is private (`src/hash.rs:51-53`). A caller can derive under one tag and hash under another. Nothing breaks, but the separation R3#5 wanted is silently lost. Fix: `OneTimeKey::derive(seed, h: &Blake3Hash, key, d)`, or a `Blake3Hash::domain()` accessor and a doc line.

**Feature gating:** correct. The module is `#[cfg(any(test, feature = "testing"))]`. The self dev-dependency enables the feature for integration tests and is not unified into normal builds (workspace resolver 2, root `Cargo.toml:2`). Unit tests see the module through `cfg(test)`. CI's `--all-features` enables it in CI builds, which is harmless.

**Bounded collision case (`Defs/QOTS.lean:57-61`):** correct and tight.
- Steps run from position `s` to `s+1`. The honest signer publishes position `e_j`, so the honest steps are `s ∈ [e_j, len_j)`, which is exactly `e ≤ tw.step ∧ tw.step < chainLens[tw.chain]`.
- `tw.chain ≤ a.length` covers the `d` message chains plus the checksum chain at index `d`.
- `.backward` needs no chain bound: past the key, `getD` gives exposure 0, which contradicts `0 < t ∧ s + t = 0`.
- The proof still goes through: the gate passes and `qots_reduction`/`unforgeability` are among the 12 theorems. So `extractBreak` meets the bounds, as R3 predicted from `findCollision`'s fuel `len − e`.

**Other contract edits:**
- `qShareVerify` (`Defs/Quasi.lean:28`) adds `msg.length == L.m`. `CombineCorrectStatement` already assumes the length, so it is unaffected.
- `striped` (`Defs/Assignment.lean:74`) is `m ≤ 1024`. The `StripedStatement` and `StripedUnforgeableStatement` guards follow automatically.

No defect in these.

## Findings, ranked

| # | Rank | Location | Finding | Smallest fix |
|---|------|----------|---------|--------------|
| G1 | Important | `monad-pq-quasi/scripts/gate.sh:43-50`, `:57` | Stale or replaced `.olean`s and binaries in `lean/.lake/build` survive `lake build` (demonstrated); the checker and replay then accept a weakened statement, or the checker or model is fake. | `rm -rf .lake/build .lake/config` before line 43. |
| G2 | Important | `monad-pq-quasi/scripts/gate.sh:64`; `monad-pq-quasi/lean/QuasiCheck.lean:51-53`, `:97` | Dependency lib directories come first on `lake env`'s `LEAN_PATH` and can shadow project `.olean`s for the checker and `leanchecker` (demonstrated). Package modules, lakefiles and `.olean`s are never replayed or checked beyond root names (demonstrated). | `leanchecker --fresh QuasiSpec.Theorems` (2:20); require `findOLean` of each `QuasiSpec` module to lie under the project's lib; packages clean at manifest revs. |
| G3 | Important | `monad-pq-quasi/scripts/contract.sha256`, `monad-pq-quasi/scripts/gate.sh` | The root of trust is in the writable tree and untracked; a lazy agent can re-hash a weakened pinned file. | Commit; the orchestrator verifies the hashes of `gate.sh` and `contract.sha256` (or a VCS diff of the pinned paths) itself. |
| G4 | Minor | `monad-pq-quasi/scripts/gate.sh:77` | `GATE_ALLOW_SORRY=1` returns exit 0. | Non-zero exit when set. |
| G5 | Minor | `monad-pq-quasi/scripts/gate.sh:32`, `:38`, `:49` | `stop` (giving `sorryAx`) passes the grep and the build log filter; the instance regex misses modifiers; `import Lean` is allowed. | Ban `\bstop\b` and `^import (Lean\|Lake)\b`; fail on ``declaration uses `sorry` ``. |
| G6 | Minor | `monad-pq-quasi/lean/QuasiSpec/Theorems.lean:2-3`; `tasks/todo.md:28`, `:39`, `:65-69` | Stale text (old check scripts, striped range, plan). | Update at the next contract change. |
| T1 | Minor | `monad-pq-quasi/tests/diff_lean.rs`; `monad-pq-quasi/scripts/gate.sh:69` | The differential harness is unpinned and the gate does not count tests; a deleted assertion or test still passes. | Pin `diff_lean.rs`; require `13 passed; 0 failed; 0 ignored`. |
| R1 | Minor | `monad-pq-quasi/src/quasi.rs:108-115` | Each invalid duplicate share of one party is fully verified. | Remember failed `(party, sig)` pairs, or cap shares per party at ingress. |
| R2 | Minor | `monad-pq-quasi/src/key.rs:19`, `:42` | The derivation domain is not tied to the `Blake3Hash` instance. | Take `&Blake3Hash` or expose `domain()`. |

None of these weakens what today's tree proves. G1–G3 are ways a later edit could weaken it without the gate noticing.
