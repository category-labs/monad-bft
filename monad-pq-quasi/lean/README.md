# QuasiSpec

Lean 4 specification, proofs and executable model for the `quasi` crate (deterministic QUASI,
arXiv 2612.06526).

- `QuasiSpec/Defs/`: computable definitions; the Rust crate mirrors them.
- `QuasiSpec/Statements.lean`: the theorems' statements. `QuasiSpec/Theorems.lean`: the assembled theorems.
- `QuasiSpec/Proofs/`: proofs. `QuasiSpec/Trusted/GF256Tables.lean`: the only `native_decide` facts.
- `QuasiModel.lean`: the `quasi-model` executable used by the Rust differential tests.
- `QuasiCheck.lean`: the `quasi-check` executable the gate uses to check the built theorems.

Build: `lake exe cache get && lake build`. Full check, from the repository root: `scripts/gate.sh`.
