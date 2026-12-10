/-
Contract file (main-thread owned). Statements of every theorem the prototype must prove.
Proof files supply `theorem … : …Statement`; they may not restate or weaken these.
The theorems quantify over the same computable definitions the executable model runs.
-/
import Mathlib.Algebra.Ring.Defs
import Mathlib.Algebra.Ring.Basic
import Mathlib.Algebra.Order.Group.Nat
import QuasiSpec.Defs.Quasi

namespace Quasi

/-- RS uniqueness, generic: over any integral domain with distinct points, two messages of equal
length whose encodings agree on at least `msg.length` distinct coordinates are equal. -/
def RSUniqueStatement : Prop :=
  ∀ (F : Type) [CommRing F] [IsDomain F] (pts msg msg' : List F) (S : Finset Nat),
    pts.Nodup → msg.length = msg'.length → msg.length ≤ S.card → (∀ j ∈ S, j < pts.length) →
    (∀ j ∈ S, (encode pts msg)[j]? = (encode pts msg')[j]?) → msg = msg'

/-- RS uniqueness for the concrete `GF256`, with the contract's `+`, `*`, `0` from `Defs/GF256.lean`.
(Expected proof: a `CommRing`/`IsDomain` structure on `GF256` agreeing with these operations, then
`RSUniqueStatement`.) -/
def GF256RSUniqueStatement : Prop :=
  ∀ (pts msg msg' : List GF256) (S : Finset Nat),
    pts.Nodup → msg.length = msg'.length → msg.length ≤ S.card → (∀ j ∈ S, j < pts.length) →
    (∀ j ∈ S, (encode pts msg)[j]? = (encode pts msg')[j]?) → msg = msg'

def PointsNodupStatement : Prop := ∀ len, len ≤ 256 → (points len).Nodup

/-- QOTS reduction: a verifying signature on a different valid word of the same length, under an honest
key, yields a valid break computed from the forgery. -/
def QotsReductionStatement : Prop :=
  ∀ (D : Type) [DecidableEq D] [Inhabited D] (h : Tweak → D → D) (k : KeyId) (sk : List D)
    (a a' : List Nat) (σ' : List D),
    sk.length = a.length + 1 → validWord a → a'.length = a.length → a' ≠ a →
    qotsVerify h k (qotsPk h k sk) a' σ' = true →
    (extractBreak h k a a' (qotsSign h k sk a) σ').valid h k a (qotsSign h k sk a)

/-- QOTS correctness: an honest signature on a valid word verifies. -/
def QotsCorrectStatement : Prop :=
  ∀ (D : Type) [DecidableEq D] [Inhabited D] (h : Tweak → D → D) (k : KeyId) (sk : List D)
    (a : List Nat), sk.length = a.length + 1 → validWord a →
    qotsVerify h k (qotsPk h k sk) a (qotsSign h k sk a) = true

def StripedStatement : Prop :=
  ∀ n m L, striped n m = some L → WF L ∧ Coverage L

def CohortStatement : Prop :=
  ∀ n m L, cohort n m = some L → WF L ∧ Coverage L

/-- Correctness: shares from exactly `2f+1` distinct parties on `msg`, with honest keys, verify. -/
def CorrectnessStatement : Prop :=
  ∀ (D : Type) [DecidableEq D] [Inhabited D] (h : Tweak → D → D) (ctx : Nat) (L : Layout)
    (sks : Nat → List D) (msg : List GF256) (S : List Nat),
    WF L → msg.length = L.m → S.Pairwise (· < ·) → S.length = 2 * L.f + 1 → (∀ i ∈ S, i < L.n) →
    (∀ i, (sks i).length = L.d + 1) →
    qVerify h ctx L (fun i => qotsPk h ⟨i, ctx⟩ (sks i)) msg
      (S.map fun i => qShareSign h ctx L (sks i) i msg) = true

/-- Combine correctness (paper Theorem 1 via qCombine): if the share pool contains honest shares on
`msg` from at least `2f+1` distinct parties with honest keys, plus any other shares at all, then
`qCombine` returns an attestation and it verifies. -/
def CombineCorrectStatement : Prop :=
  ∀ (D : Type) [DecidableEq D] [Inhabited D] (h : Tweak → D → D) (ctx : Nat) (L : Layout)
    (sks : Nat → List D) (pks : Nat → List D) (msg : List GF256) (S : Finset Nat)
    (shares : List (QShare D)),
    WF L → msg.length = L.m → S ⊆ Finset.range L.n → 2 * L.f + 1 ≤ S.card →
    (∀ i ∈ S, (sks i).length = L.d + 1 ∧ pks i = qotsPk h ⟨i, ctx⟩ (sks i)) →
    (∀ i ∈ S, qShareSign h ctx L (sks i) i msg ∈ shares) →
    ∃ att, qCombine h ctx L pks msg shares = some att ∧ qVerify h ctx L pks msg att = true

/-- Weak-f-unforgeability for one layout `L` (symbolic): honest parties hold honest keys and sign only
`msg` in context `ctx`; at most `f` parties are corrupt (their public keys are arbitrary). If an
attestation verifies for `msg'`, then `msg' = msg` or the attestation contains a share of some honest
party from which a valid break of `h` is extracted.
Caveat (outside the paper's model): if honest parties sign *different* statements in one context, an
attestation on a statement none of them signed can verify. A context must be bound to one
pre-validated statement before any honest party signs. The statement covers one context; each
honest key is assumed fresh for it (never used in another context), which is not modelled. -/
def Unforgeable (L : Layout) : Prop :=
  ∀ (D : Type) [DecidableEq D] [Inhabited D] (h : Tweak → D → D) (ctx : Nat)
    (sks : Nat → List D) (pks : Nat → List D) (honest : Finset Nat) (msg msg' : List GF256)
    (att : List (QShare D)),
    msg.length = L.m →
    honest ⊆ Finset.range L.n → (Finset.range L.n \ honest).card ≤ L.f →
    (∀ i ∈ honest, (sks i).length = L.d + 1 ∧ pks i = qotsPk h ⟨i, ctx⟩ (sks i)) →
    qVerify h ctx L pks msg' att = true →
    msg' = msg ∨
      ∃ s ∈ att, s.party ∈ honest ∧
        (extractBreak h ⟨s.party, ctx⟩ (word L msg s.party) (word L msg' s.party)
            (qotsSign h ⟨s.party, ctx⟩ (sks s.party) (word L msg s.party)) s.sig).valid
          h ⟨s.party, ctx⟩ (word L msg s.party)
          (qotsSign h ⟨s.party, ctx⟩ (sks s.party) (word L msg s.party))

/-- Weak-f-unforgeability for every well-formed layout with coverage. -/
def UnforgeabilityStatement : Prop := ∀ L, WF L → Coverage L → Unforgeable L

/-- End to end: unforgeability holds for the layouts the constructions build. -/
def StripedUnforgeableStatement : Prop := ∀ n m L, striped n m = some L → Unforgeable L

def CohortUnforgeableStatement : Prop := ∀ n m L, cohort n m = some L → Unforgeable L

end Quasi
