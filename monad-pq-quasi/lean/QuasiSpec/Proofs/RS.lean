/- Proof file (agent A): RS uniqueness, GF256 ring structure, distinct points. -/
import QuasiSpec.Statements
import QuasiSpec.Trusted.GF256Tables
import Mathlib.LinearAlgebra.Lagrange
import Mathlib.Data.List.GetD

open Polynomial

namespace Quasi.Proofs

section Generic

variable {F : Type} [CommRing F]

/-- The polynomial with coefficient list `l` (constant term first). -/
noncomputable def toPoly : List F → F[X]
  | [] => 0
  | c :: l => C c + X * toPoly l

theorem horner_nil (x : F) : horner ([] : List F) x = 0 := rfl

theorem horner_cons (c : F) (l : List F) (x : F) : horner (c :: l) x = c + x * horner l x := rfl

theorem eval_toPoly (l : List F) (x : F) : (toPoly l).eval x = horner l x := by
  induction l with
  | nil => simp [toPoly, horner_nil]
  | cons c l ih => simp [toPoly, horner_cons, ih]

theorem coeff_toPoly (l : List F) (m : ℕ) : (toPoly l).coeff m = l.getD m 0 := by
  induction l generalizing m with
  | nil => simp [toPoly]
  | cons c l ih =>
    cases m with
    | zero => simp [toPoly]
    | succ m => simp [toPoly, coeff_X_mul, ih]

theorem toPoly_injective {l l' : List F} (hlen : l.length = l'.length)
    (h : toPoly l = toPoly l') : l = l' := by
  apply List.ext_getElem hlen
  intro n h1 h2
  have := congrArg (fun p => p.coeff n) h
  simp only [coeff_toPoly] at this
  rwa [List.getD_eq_getElem _ _ h1, List.getD_eq_getElem _ _ h2] at this

end Generic

theorem rs_unique : RSUniqueStatement := by
  intro F _ _ pts msg msg' S hnd hlen hcard hS hagree
  classical
  have hinj : Set.InjOn (fun j => pts.getD j 0) S := by
    intro i hi j hj h
    simp only at h
    rw [List.getD_eq_getElem _ _ (hS i hi), List.getD_eq_getElem _ _ (hS j hj)] at h
    exact hnd.getElem_inj_iff.1 h
  have hs : (S.image (fun j => pts.getD j 0)).card = S.card := Finset.card_image_of_injOn hinj
  have heq : toPoly msg = toPoly msg' := by
    apply Polynomial.eq_of_degree_sub_lt_of_eval_finset_eq (S.image (fun j => pts.getD j 0))
    · rw [Polynomial.degree_lt_iff_coeff_zero]
      intro m hm
      rw [hs] at hm
      rw [coeff_sub, coeff_toPoly, coeff_toPoly, List.getD_eq_default _ _ (by omega),
        List.getD_eq_default _ _ (by omega), sub_zero]
    · intro x hx
      obtain ⟨j, hj, rfl⟩ := Finset.mem_image.1 hx
      have h := hagree j hj
      simp only [encode, List.getElem?_map, List.getElem?_eq_getElem (hS j hj), Option.map_some,
        Option.some.injEq] at h
      rw [eval_toPoly, eval_toPoly, List.getD_eq_getElem _ _ (hS j hj)]
      exact h
  exact toPoly_injective hlen heq

namespace GF256Ring

open GF256

theorem ext' {x y : GF256} (h : x.val.val = y.val.val) : x = y := by
  cases x; cases y; congr 1; exact Fin.ext h

theorem val_zero : (ofNat 0).val.val = 0 := rfl

theorem val_one : (ofNat 1).val.val = 1 := rfl

theorem val_add (x y : GF256) : (add x y).val.val = x.val.val ^^^ y.val.val :=
  Nat.mod_eq_of_lt (Nat.xor_lt_two_pow (n := 8) x.val.isLt y.val.isLt)

theorem val_mul (x y : GF256) : (mul x y).val.val = mulT x.val.val y.val.val :=
  mul_eq_tbl x.val y.val

theorem add_assoc' (x y z : GF256) : add (add x y) z = add x (add y z) :=
  ext' (by simp only [val_add, Nat.xor_assoc])

theorem add_comm' (x y : GF256) : add x y = add y x :=
  ext' (by simp only [val_add, Nat.xor_comm])

theorem zero_add' (x : GF256) : add (ofNat 0) x = x :=
  ext' (by rw [val_add, val_zero, Nat.zero_xor])

theorem add_zero' (x : GF256) : add x (ofNat 0) = x := (add_comm' _ _).trans (zero_add' x)

theorem add_self' (x : GF256) : add x x = ofNat 0 :=
  ext' (by rw [val_add, val_zero, Nat.xor_self])

theorem mul_assoc' (x y z : GF256) : mul (mul x y) z = mul x (mul y z) :=
  ext' (by simp only [val_mul]; exact mulT_assoc x.val y.val z.val)

theorem mul_comm' (x y : GF256) : mul x y = mul y x :=
  ext' (by simp only [val_mul]; exact mulT_comm x.val y.val)

theorem one_mul' (x : GF256) : mul (ofNat 1) x = x :=
  ext' (by rw [val_mul, val_one]; exact mulT_one x.val)

theorem mul_one' (x : GF256) : mul x (ofNat 1) = x := (mul_comm' _ _).trans (one_mul' x)

theorem zero_mul' (x : GF256) : mul (ofNat 0) x = ofNat 0 :=
  ext' (by rw [val_mul, val_zero]; exact mulT_zero x.val)

theorem mul_zero' (x : GF256) : mul x (ofNat 0) = ofNat 0 := (mul_comm' _ _).trans (zero_mul' x)

theorem left_distrib' (x y z : GF256) : mul x (add y z) = add (mul x y) (mul x z) :=
  ext' (by simp only [val_mul, val_add]; exact mulT_xor x.val y.val z.val)

theorem right_distrib' (x y z : GF256) : mul (add x y) z = add (mul x z) (mul y z) := by
  rw [mul_comm', left_distrib', mul_comm' z x, mul_comm' z y]

instance : Neg GF256 := ⟨id⟩

instance commRing : CommRing GF256 where
  add := (· + ·)
  mul := (· * ·)
  zero := 0
  one := 1
  neg := (- ·)
  sub := (· + ·)
  add_assoc := add_assoc'
  zero_add := zero_add'
  add_zero := add_zero'
  add_comm := add_comm'
  neg_add_cancel := add_self'
  sub_eq_add_neg := fun _ _ => rfl
  nsmul := nsmulRec
  zsmul := zsmulRec
  mul_assoc := mul_assoc'
  mul_comm := mul_comm'
  one_mul := one_mul'
  mul_one := mul_one'
  zero_mul := zero_mul'
  mul_zero := mul_zero'
  left_distrib := left_distrib'
  right_distrib := right_distrib'

instance isDomain : IsDomain GF256 :=
  @NoZeroDivisors.to_isDomain GF256 _
    { exists_pair_ne := ⟨ofNat 0, ofNat 1, by decide⟩ }
    { eq_zero_or_eq_zero_of_mul_eq_zero := by rintro ⟨a⟩ ⟨b⟩ h; exact no_zero_div' a b h }

end GF256Ring

theorem gf256_rs_unique : GF256RSUniqueStatement := by
  intro pts msg msg' S hnd hlen hcard hS hagree
  exact rs_unique GF256 pts msg msg' S hnd hlen hcard hS hagree

theorem points_nodup : PointsNodupStatement := by
  intro len hlen
  apply List.Nodup.map_on _ List.nodup_range
  intro a ha b hb h
  rw [List.mem_range] at ha hb
  have h' := congrArg (fun x : GF256 => x.val.val) h
  simp only [GF256.ofNat, Nat.mod_eq_of_lt (show a < 256 by omega),
    Nat.mod_eq_of_lt (show b < 256 by omega)] at h'
  exact h'

end Quasi.Proofs
