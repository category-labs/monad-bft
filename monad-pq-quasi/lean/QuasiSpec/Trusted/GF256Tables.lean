/-
Contract file (main-thread owned, hash-pinned). The only `native_decide` facts in the project:
finite checks of GF(2^8) multiplication over a 65536-entry product table. The gate allows exactly the
seven axioms these produce. Rust's `gf256` tests check the same laws exhaustively and independently.
-/
import QuasiSpec.Defs.GF256

namespace Quasi.Proofs.GF256Ring

open GF256

-- Product table: the cubic (256^3-case) checks run on it so `native_decide` stays fast.
def tbl : Array Nat :=
  Array.ofFn (n := 65536) fun i => mulAux 8 (i.val / 256) (i.val % 256) 0 % 256

def mulT (a b : Nat) : Nat := tbl[a * 256 + b]!

theorem mul_eq_tbl : ∀ a b : Fin 256, (mul ⟨a⟩ ⟨b⟩).val.val = mulT a b := by native_decide

theorem mulT_assoc : ∀ a b c : Fin 256, mulT (mulT a b) c = mulT a (mulT b c) := by
  native_decide

theorem mulT_xor : ∀ a b c : Fin 256, mulT a (b.val ^^^ c.val) = mulT a b ^^^ mulT a c := by
  native_decide

theorem mulT_comm : ∀ a b : Fin 256, mulT a b = mulT b a := by native_decide

theorem mulT_one : ∀ a : Fin 256, mulT 1 a = a := by native_decide

theorem mulT_zero : ∀ a : Fin 256, mulT 0 a = 0 := by native_decide

theorem no_zero_div' :
    ∀ a b : Fin 256, mul ⟨a⟩ ⟨b⟩ = ofNat 0 → (⟨a⟩ : GF256) = ofNat 0 ∨ (⟨b⟩ : GF256) = ofNat 0 := by
  native_decide

end Quasi.Proofs.GF256Ring
