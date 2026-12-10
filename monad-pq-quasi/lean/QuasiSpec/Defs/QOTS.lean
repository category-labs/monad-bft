/-
Contract file (main-thread owned). QOTS, uniform for every d: d message chains of length 255 and one
checksum chain of length 255*d. A word is a list of byte values (< 256). Mirrors `src/qots.rs`.
-/
import QuasiSpec.Defs.Hash

namespace Quasi

/-- Chain lengths for a word of length `d`. -/
def chainLens (d : Nat) : List Nat := List.replicate d 255 ++ [255 * d]

/-- Exposure of each chain: the word values, then the checksum `255*d - Σ a_i`. -/
def exposures (a : List Nat) : List Nat := a ++ [255 * a.length - a.sum]

def validWord (a : List Nat) : Prop := ∀ v ∈ a, v < 256

instance (a : List Nat) : Decidable (validWord a) := by
  unfold validWord; infer_instance

variable {D : Type} [DecidableEq D] [Inhabited D]

/-- Public key: the end of every chain. `sk.length = d + 1`. -/
def qotsPk (h : Tweak → D → D) (k : KeyId) (sk : List D) : List D :=
  (List.range sk.length).map fun j =>
    iter h k j 0 ((chainLens (sk.length - 1)).getD j 0) (sk.getD j default)

/-- Signature on word `a`: chain `j` exposed at position `(exposures a)[j]`. -/
def qotsSign (h : Tweak → D → D) (k : KeyId) (sk : List D) (a : List Nat) : List D :=
  (List.range (a.length + 1)).map fun j =>
    iter h k j 0 ((exposures a).getD j 0) (sk.getD j default)

/-- Verification: lengths match, the word is valid, and every chain completes to the public key. -/
def qotsVerify (h : Tweak → D → D) (k : KeyId) (pk : List D) (a : List Nat) (σ : List D) : Bool :=
  decide (validWord a) && pk.length == a.length + 1 && σ.length == a.length + 1 &&
    (List.range (a.length + 1)).all fun j =>
      let e := (exposures a).getD j 0
      let L := (chainLens a.length).getD j 0
      iter h k j e (L - e) (σ.getD j default) == pk.getD j default

/-! ### Hash breaks extracted from a forgery -/

/-- Evidence of breaking `h`, computed from a forgery. -/
inductive Break (D : Type) where
  /-- The forged value `x` on `chain` iterates `t > 0` steps from step `s` to the honest exposed
  value: a preimage of a value the honest signer published. -/
  | backward (chain s t : Nat) (x : D)
  /-- A second preimage: `x ≠ y` with equal output at tweak `tw`, where `y` is the honest chain's
  value at step `tw.step` (derived from the published signature). -/
  | collision (tw : Tweak) (x y : D)
  /-- Extraction found nothing (only reachable when the hypotheses fail). -/
  | none

/-- Validity of a break against the honest signature `σ` on `a` under key `k`. -/
def Break.valid (h : Tweak → D → D) (k : KeyId) (a : List Nat) (σ : List D) : Break D → Prop
  | .backward chain s t x =>
      0 < t ∧ s + t = (exposures a).getD chain 0 ∧ iter h k chain s t x = σ.getD chain default
  | .collision tw x y =>
      let e := (exposures a).getD tw.chain 0
      tw.key = k ∧ x ≠ y ∧ h tw x = h tw y ∧ e ≤ tw.step ∧
        tw.chain ≤ a.length ∧ tw.step < (chainLens a.length).getD tw.chain 0 ∧
        y = iter h k tw.chain e (tw.step - e) (σ.getD tw.chain default)
  | .none => False

/-- Walk two values forward from step `s` for `fuel` steps; return the first collision. -/
def findCollision (h : Tweak → D → D) (k : KeyId) (chain : Nat) : Nat → Nat → D → D → Break D
  | 0, _, _, _ => .none
  | fuel + 1, s, u, v =>
      let tw : Tweak := ⟨k, chain, s⟩
      if u ≠ v ∧ h tw u = h tw v then .collision tw u v
      else findCollision h k chain fuel (s + 1) (h tw u) (h tw v)

/-- From an honest signature `σ` on `a` and a forged signature `σ'` on `a'`, extract a break:
take the first chain whose forged exposure is earlier than the honest one. -/
def extractBreak (h : Tweak → D → D) (k : KeyId) (a a' : List Nat) (σ σ' : List D) : Break D :=
  let e := exposures a
  let e' := exposures a'
  match (List.range (a.length + 1)).find? (fun j => e'.getD j 0 < e.getD j 0) with
  | none => .none
  | some j =>
      let ej := e.getD j 0
      let ej' := e'.getD j 0
      let x := σ'.getD j default
      let y := iter h k j ej' (ej - ej') x
      if y = σ.getD j default then .backward j ej' (ej - ej') x
      else findCollision h k j ((chainLens a.length).getD j 0 - ej) ej y (σ.getD j default)

end Quasi
