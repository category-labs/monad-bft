# monad-pq-quasi

Copy of [michael-yxchen/quasi](https://github.com/michael-yxchen/quasi) as a monad-bft crate; keep the two
in sync by hand. Run the gate from this directory's `scripts/gate.sh`.

Deterministic QUASI (arXiv 2612.06526): a hash-based, post-quantum quorum attestation of a
pre-validated statement. Each party authenticates a few bytes of a Reed–Solomon encoding of the
statement with a one-time hash-chain signature; 2f+1 shares attest to the whole statement.

- `src/`: Rust implementation (striped and cohort layouts, QOTS, qShareSign/qCombine/qVerify, keygen).
- `lean/`: Lean 4 specification, proofs (correctness, combine correctness, weak-f-unforgeability,
  coverage) and the executable model the Rust tests compare against.
- `scripts/gate.sh`: the full check: closed and hashed contract, clean Lean build, `quasi-check`,
  kernel replay, Rust tests including the differential tests, fmt, lint.
- `docs/design.md`: design, decisions and trust assumptions; `docs/pq-quasi-review-*.md`: reviews.

Setup: install elan, then `cd lean && lake exe cache get`. Run `scripts/gate.sh` from anywhere.
Use only for statements fixed before signing; see the split-view caveat in `src/lib.rs`.
