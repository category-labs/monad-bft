/-
Contract file (main-thread owned). Tweakable chain hash and its iteration.
Mirrors `src/hash.rs`.
-/

namespace Quasi

/-- Identity of one one-time key: the party and the signing context (e.g. a certified position). -/
structure KeyId where
  party : Nat
  ctx : Nat
deriving DecidableEq, Repr

/-- Tweak of a single hash step: key, chain index, step index along the chain. -/
structure Tweak where
  key : KeyId
  chain : Nat
  step : Nat
deriving DecidableEq, Repr

/-- `iter h k chain s t x` applies `t` steps starting at step index `s`:
`h ⟨k, chain, s+t-1⟩ (… (h ⟨k, chain, s⟩ x))`. -/
def iter {D : Type} (h : Tweak → D → D) (k : KeyId) (chain : Nat) : Nat → Nat → D → D
  | _, 0, x => x
  | s, t + 1, x => iter h k chain (s + 1) t (h ⟨k, chain, s⟩ x)

/-! ### Toy hash (differential testing only; identical definition in Rust `ToyHash`)

A digest is a list of 32 bytes. Byte `b` of the output is
`(167 * x[(b+1) % 32] + T[b] + b) mod 256`, where `T` is the 32 little-endian bytes of the four
64-bit tweak fields party, ctx, chain, step (in that order). Every tweak byte reaches a distinct output
byte, so truncating a field is visible. Injective on 32-byte inputs (odd multiplier, byte rotation).
Not a cryptographic hash. -/

/-- Little-endian byte `i` (< 8) of the low 64 bits of `v`. -/
def leByte (v i : Nat) : Nat := (v / 256 ^ i) % 256

def tweakBytes (tw : Tweak) : List Nat :=
  [tw.key.party, tw.key.ctx, tw.chain, tw.step].flatMap fun v => (List.range 8).map (leByte v)

def toyHash (tw : Tweak) (x : List UInt8) : List UInt8 :=
  let t := tweakBytes tw
  (List.range 32).map fun b =>
    let xn := (x.getD ((b + 1) % 32) 0).toNat
    UInt8.ofNat (167 * xn + t.getD b 0 + b)

end Quasi
