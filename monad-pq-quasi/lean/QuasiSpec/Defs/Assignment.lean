/-
Contract file (main-thread owned). Coordinate assignments: the encoded statement is a concatenation of
Reed–Solomon blocks, and each party authenticates `d` coordinates of it. Mirrors `src/assignment.rs`.
-/
import Mathlib.Data.Finset.Card
import Mathlib.Data.Finset.Union
import QuasiSpec.Defs.GF256

namespace Quasi

/-- Block `b` encodes message bytes `[off, off + k)` to `len` coordinates `[base, base + len)`. -/
structure Block where
  off : Nat
  k : Nat
  len : Nat
  base : Nat
deriving DecidableEq, Repr

structure Layout where
  n : Nat
  m : Nat
  f : Nat
  d : Nat
  blocks : List Block
  coords : Nat → List Nat

/-- Blocks partition the message `[off, m)` and the codeword from `base`, in order. -/
def BlocksWF : List Block → Nat → Nat → Nat → Prop
  | [], off, _, m => off = m
  | b :: bs, off, base, m =>
      b.off = off ∧ b.base = base ∧ b.k ≤ b.len ∧ b.len ≤ 256 ∧ BlocksWF bs (off + b.k) (base + b.len) m

def totalLen (L : Layout) : Nat := (L.blocks.map Block.len).sum

structure WF (L : Layout) : Prop where
  f_eq : L.f = (L.n - 1) / 3
  n_ge : 4 ≤ L.n
  blocks : BlocksWF L.blocks 0 0 L.m
  coords_len : ∀ i < L.n, (L.coords i).length = L.d
  coords_lt : ∀ i < L.n, ∀ c ∈ L.coords i, c < totalLen L

/-- Coordinates of block `b` covered by the parties in `H`. -/
def covers (L : Layout) (H : Finset Nat) (b : Block) : Finset Nat :=
  (H.biUnion fun i => (L.coords i).toFinset).filter fun c => b.base ≤ c ∧ c < b.base + b.len

/-- Any `f + 1` parties cover at least `k` coordinates of every block. -/
def Coverage (L : Layout) : Prop :=
  ∀ H : Finset Nat, (∀ i ∈ H, i < L.n) → H.card = L.f + 1 →
    ∀ b ∈ L.blocks, b.k ≤ (covers L H b).card

/-- Encoded statement ĉ(M). -/
def encodeStatement (L : Layout) (msg : List GF256) : List GF256 :=
  L.blocks.flatMap fun b => encode (points b.len) ((msg.drop b.off).take b.k)

/-- The word party `i` authenticates for statement `msg`. -/
def word (L : Layout) (msg : List GF256) (i : Nat) : List Nat :=
  (L.coords i).map fun c => ((encodeStatement L msg).getD c 0).val.val

/-! ### Constructions -/

/-- Striped layout without the parameter guard (see `striped`). -/
def stripedLayout (n m : Nat) : Layout :=
  let f := (n - 1) / 3
  let d := (m + f) / (f + 1)
  { n, m, f, d
    blocks := (List.range d).map fun l =>
      { off := l * (f + 1), k := min (f + 1) (m - l * (f + 1)), len := n, base := l * n }
    coords := fun i => (List.range d).map fun l => l * n + i }

/-- Striped (§4.1): `d = ⌈m/(f+1)⌉` stripes of `f+1` bytes (the last may be shorter), each encoded to
length `n`; party `i` gets coordinate `i` of every stripe. `none` unless `4 ≤ n ≤ 256` and
`1 ≤ m ≤ 1024`. -/
def striped (n m : Nat) : Option Layout :=
  if 4 ≤ n ∧ n ≤ 256 ∧ 1 ≤ m ∧ m ≤ 1024 then some (stripedLayout n m) else none

/-- Cohort parameter, the paper's `⌊n/94⌋` generalized to `⌊n/(3(m-1)+1)⌋` (equal at `m = 32`).
K steps at multiples of `3(m-1)+1`, so all verifiers must agree on `n` per context.
`m̂ ≥ 3(m-1)+1`, so no layout exists for `m ≥ 87`. With `K = 1`, `m̂ = n` reaches `6(m-1)+1`, so a
layout exists for every `n ≥ 3(m-1)+1` only when `m ≤ 43` (e.g. `m = 48`: none for `257 ≤ n ≤ 283`). -/
def cohortK (n m : Nat) : Nat := n / (3 * (m - 1) + 1)

/-- Cohort (§4.2): `K` cohorts, one block of length `m̂ = ⌈n/K⌉`; party `i` is in cohort `i mod K` and
gets coordinate `⌊i/K⌋`. `none` unless `m ≥ 2`, `K ≥ 1`, `(m-1) K ≤ f`, `m ≤ m̂ ≤ 256`, `n ≥ 4`.
(`(m-1) K ≤ f` always holds for this `K`; it is checked so the guard states Lemma 3's condition.) -/
def cohort (n m : Nat) : Option Layout :=
  let K := cohortK n m
  let mh := (n + K - 1) / K
  if 2 ≤ m ∧ 1 ≤ K ∧ (m - 1) * K ≤ (n - 1) / 3 ∧ m ≤ mh ∧ mh ≤ 256 ∧ 4 ≤ n then
    some { n, m, f := (n - 1) / 3, d := 1
           blocks := [{ off := 0, k := m, len := mh, base := 0 }]
           coords := fun i => [i / K] }
  else none

end Quasi
