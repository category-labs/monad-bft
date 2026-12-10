//! Deterministic QUASI (arXiv 2612.06526): hash-based quorum attestation of a pre-validated
//! statement. Each module mirrors `lean/QuasiSpec/Defs/<Module>.lean`; the Lean definitions are the
//! specification and differential tests in `tests/` check this crate against the Lean model.
//!
//! Use only for statements fixed before signing: bind each `ctx` to one pre-validated statement that
//! every honest party derives itself. If honest parties sign different statements under one `ctx`
//! (an equivocating proposer), an attestation on a statement none of them signed can verify; see
//! `split_view_attestation_verifies_on_statement_no_honest_party_signed` in `tests/props.rs`.
//! Each one-time key must sign at most one word. `key::OneTimeKey` only stops reuse of one derived
//! value: the caller must persist "signed in ctx" before releasing a share, or a restart can
//! re-derive the key and sign a second word.

pub mod assignment;
pub mod gf256;
pub mod hash;
pub mod key;
pub mod qots;
pub mod quasi;
pub mod rs;
