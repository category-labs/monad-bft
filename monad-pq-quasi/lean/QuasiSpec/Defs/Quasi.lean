/-
Contract file (main-thread owned). The QUASI API over a layout. Mirrors `src/quasi.rs`.
-/
import QuasiSpec.Defs.QOTS
import QuasiSpec.Defs.Assignment

namespace Quasi

variable {D : Type} [DecidableEq D] [Inhabited D]

structure QShare (D : Type) where
  party : Nat
  sig : List D

/-- Party `i`'s share on `msg` in context `ctx`. -/
def qShareSign (h : Tweak → D → D) (ctx : Nat) (L : Layout) (sk : List D) (i : Nat)
    (msg : List GF256) : QShare D :=
  ⟨i, qotsSign h ⟨i, ctx⟩ sk (word L msg i)⟩

/-- Canonical attestation: party indices strictly increasing and below `n`. -/
def canonical (L : Layout) (att : List (QShare D)) : Bool :=
  (att.map QShare.party).all (· < L.n) &&
    ((att.map QShare.party).zip ((att.map QShare.party).drop 1)).all fun p => p.1 < p.2

/-- One share verifies on its party's word of `msg` (of length `m`) under that party's key. -/
def qShareVerify (h : Tweak → D → D) (ctx : Nat) (L : Layout) (pks : Nat → List D)
    (msg : List GF256) (s : QShare D) : Bool :=
  msg.length == L.m && s.party < L.n && qotsVerify h ⟨s.party, ctx⟩ (pks s.party) (word L msg s.party) s.sig

/-- Drop shares that do not verify, sort by party, keep the first share per party, and take the
`2f+1` lowest parties. `none` if fewer than `2f+1` parties have a verifying share. -/
def qCombine (h : Tweak → D → D) (ctx : Nat) (L : Layout) (pks : Nat → List D) (msg : List GF256)
    (shares : List (QShare D)) : Option (List (QShare D)) :=
  let valid := shares.filter (qShareVerify h ctx L pks msg)
  let sorted := valid.mergeSort fun a b => a.party ≤ b.party
  let dedup := sorted.foldr (fun s acc =>
    match acc with
    | t :: _ => if t.party = s.party then s :: acc.drop 1 else s :: acc
    | [] => [s]) []
  let kept := dedup.take (2 * L.f + 1)
  if kept.length = 2 * L.f + 1 then some kept else none

/-- Accept iff `msg` has length `m`, the attestation is canonical with exactly `2f+1` shares, and every
share verifies on its word of `msg`. -/
def qVerify (h : Tweak → D → D) (ctx : Nat) (L : Layout) (pks : Nat → List D) (msg : List GF256)
    (att : List (QShare D)) : Bool :=
  msg.length == L.m && canonical L att && att.length == 2 * L.f + 1 &&
    att.all fun s => qotsVerify h ⟨s.party, ctx⟩ (pks s.party) (word L msg s.party) s.sig

end Quasi
