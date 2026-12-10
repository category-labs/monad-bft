# quasi: deterministic QUASI, Rust + Lean in lock step

Source: Ioffe, Malkhi, Marsh, Ranchal-Pedrosa, "Aggregate Hash-Based Signatures via
Deterministic QUASI" (arXiv 2612.06526v1), on top of QUASI (arXiv 2611.10403v3).
Scope: striped (§4.1) + cohort (§4.2). Out: §6 short codeword, lower bounds, accountability layouts,
XMSS-style key management (minimal keygen only). Built in monad-bft as `monad-pq-quasi` (Dec 2026),
moved here after review round 4.

## Lock-step rule
The Lean definitions (`lean/QuasiSpec/Defs/*.lean`) are the spec; `src/*.rs` mirrors them name for name.
The executable model `lean/QuasiModel.lean` runs the same definitions; `tests/diff_lean.rs` compares Rust
and the model byte for byte. Gate: `scripts/gate.sh`:
1. Closed Lean file set (pinned files + 4 proof files + README + .gitignore, no symlinks) and contract
   hashes (`scripts/contract.sha256`); dependency packages at their manifest revisions, clean, no
   `package-overrides.json`. Re-checked after the build and at the end.
2. Banned-construct grep on the proof files (second line of defence).
3. Delete the project build (`.lake/build`), build the pinned `quasi-check` executable (imports only
   `Lean`) and keep a hashed copy, then `lake build` from the hashed sources.
4. `quasi-check` loads the built environment as data: each of the 12 theorems is a theorem in
   `QuasiSpec.Theorems` of type literally `Quasi.<Name>Statement` from `QuasiSpec.Statements`; axioms
   (walked from kernel declarations) are only propext, Classical.choice, Quot.sound and the 7
   `native_decide` axioms, which must come from `QuasiSpec.Trusted.GF256Tables`; every `QuasiSpec`
   module in the closure is pinned or a proof module.
5. `leanchecker --fresh QuasiSpec.Theorems`: kernel replay of the whole import closure, dependencies
   included.
6. `cargo test -- --include-ignored` (differential tests are `#[ignore]` so a plain `cargo test` skips
   them visibly); fmt (nightly-2025-12-09); cargolint.
Anchor: `scripts/gate.sh` and `scripts/contract.sha256` are committed; a gate result counts only if both
match the committed versions. Trusted: dependency .olean files from the Mathlib cache; code that proof
files run during `lake build` (only a sandboxed build closes that). No CI runs the gate; it is run by hand.

## Pinned (main-owned) files
`lean/QuasiSpec/Defs/*.lean`, `Statements.lean`, `Theorems.lean`, `Trusted/GF256Tables.lean`,
`QuasiSpec.lean`, `QuasiModel.lean`, `QuasiCheck.lean`, `lakefile.toml`, `lean-toolchain`,
`lake-manifest.json`. Proof files supply `theorem … : …Statement` only.

## Contract summary
- Hash: tweakable `h : Tweak → D → D`, `Tweak = (KeyId(party, ctx), chain, step)`. Proofs are over any `h`.
  Rust: `Blake3Hash::new(domain)` = keyed BLAKE3 over 32-byte tweak ‖ 32-byte input (one compression);
  `hash::testing::ToyHash` (feature `testing`) = Lean `toyHash`, injective, every tweak byte reaches a
  distinct output byte.
- GF(2^8), AES polynomial 0x11B; RS = Horner evaluation at points 0..len−1; no decoder.
- QOTS: d chains of length 255 + one checksum chain of 255·d; exposures sum to 255·d.
  Reduction: forgery ⇒ backward step onto the honest exposure, or a second preimage of an honest chain
  value at a tweak of that key, within the key's chains and steps.
- Layouts: `striped n m` (4 ≤ n ≤ 256, 1 ≤ m ≤ 1024; greedy f+1-byte stripes); `cohort n m` with
  K = ⌊n/(3(m−1)+1)⌋ (= paper's ⌊n/94⌋ at m = 32), m̂ = ⌈n/K⌉ ≤ 256, guard includes (m−1)K ≤ f.
  Cohort exists for every n ≥ 3(m−1)+1 only when m ≤ 43; never for m ≥ 87. K steps at multiples of
  3(m−1)+1, so verifiers must agree on n per context.
- QUASI: `qShareVerify` (message length, party, QOTS); `qCombine` drops non-verifying shares, sorts,
  keeps the first share per party, takes 2f+1; `qVerify` needs a canonical attestation of exactly 2f+1.
- Theorems (12): rs_unique, gf256_rs_unique, points_nodup, qots_correct, qots_reduction,
  striped_wf_coverage, cohort_wf_coverage, correctness, combine_correct, unforgeability,
  striped_unforgeable, cohort_unforgeable.

## Design decisions (D)
- D1 Lean is spec and oracle; Rust is the implementation; tie = differential tests.
- D2 One checksum chain of 255·d for every d (paper: WOTS for d ≥ 3). Sound; ~1.8× the paper's
  verification hashing at d = 16; equal for d ≤ 2.
- D3 `native_decide` only in pinned `Trusted/GF256Tables.lean` (7 multiplication-table facts).
  `gf256_rs_unique`, `unforgeability` and the two end-to-end corollaries trust the Lean compiler for
  them; Rust's exhaustive GF(2^8) law tests check the same facts independently.
- D4 Same names on both sides.
- D5 Split views (review 2, #3): if honest parties sign different statements in one ctx, an attestation
  on a statement none signed can verify. Inherent to partial signing; outside the paper's model.
  Callers must bind a ctx to one pre-validated statement before signing. Pinned by a Rust test.
  At m = 32 the cohort layout has zero coverage slack at n = 94–96, 188–192, 282–288, 376–384, …:
  there two honestly signed statements determine an attestable third one with no search.
- D6 Replay corollary dropped: false without assumptions on `h`.
- D7 Unforgeability covers one context; fresh keys per context are assumed, not modelled.
- D8 One-time keys: `OneTimeKey` is consumed by `sign`, but derivation is deterministic; callers must
  persist "signed in ctx" before releasing a share.

## History
- Round 0: contract skeleton, proofs (4 agents), Rust + model + differential tests.
- Reviews 1 (Opus) and 2 (Fable): no Critical; merged fix round (verified qCombine, combine theorem,
  end-to-end corollaries, tighter reduction, paper's cohort K, keygen, gate type and axiom checks).
- Review 3 (Fable): gate bypasses through the proof files' own environment → pinned `quasi-check`.
- Review 4 (Opus and Fable): no Critical; `.lake` trust gaps → clean build, package checks,
  `leanchecker --fresh`, committed gate and hashes.
Reports: `docs/pq-quasi-review-*.md`; gate logs: `docs/gate-r*.log`.
