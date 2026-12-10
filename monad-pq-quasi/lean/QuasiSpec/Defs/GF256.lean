/-
Contract file (main-thread owned). GF(2^8) with the AES polynomial x^8+x^4+x^3+x+1 (0x11B),
and Reed–Solomon encoding by Horner evaluation. Mirrors `src/gf256.rs` and `src/rs.rs`.
-/

namespace Quasi

structure GF256 where
  val : Fin 256
deriving DecidableEq, Repr

namespace GF256

def ofNat (n : Nat) : GF256 := ⟨⟨n % 256, Nat.mod_lt _ (by decide)⟩⟩

def add (a b : GF256) : GF256 := ofNat (a.val.val ^^^ b.val.val)

/-- Multiply by x and reduce. Input < 256, output < 256. -/
def xtime (a : Nat) : Nat :=
  let b := a <<< 1
  if 256 ≤ b then b ^^^ 0x11B else b

/-- Shift-and-add multiplication over 8 bits of `b`. -/
def mulAux : Nat → Nat → Nat → Nat → Nat
  | 0, _, _, acc => acc
  | i + 1, a, b, acc => mulAux i (xtime a) (b >>> 1) (if b % 2 = 1 then acc ^^^ a else acc)

def mul (a b : GF256) : GF256 := ofNat (mulAux 8 a.val.val b.val.val 0)

instance : Add GF256 := ⟨add⟩
instance : Mul GF256 := ⟨mul⟩
instance : Zero GF256 := ⟨ofNat 0⟩
instance : One GF256 := ⟨ofNat 1⟩
instance : Inhabited GF256 := ⟨ofNat 0⟩

end GF256

/-- Horner evaluation of the polynomial with coefficients `msg` (constant term first) at `x`. -/
def horner {F : Type} [Add F] [Mul F] [Zero F] (msg : List F) (x : F) : F :=
  msg.foldr (fun c acc => c + x * acc) 0

/-- Non-systematic Reed–Solomon: evaluate `msg` at every point of `pts`. -/
def encode {F : Type} [Add F] [Mul F] [Zero F] (pts msg : List F) : List F :=
  pts.map (horner msg)

/-- Evaluation points α_j = j for j < len (distinct for len ≤ 256). -/
def points (len : Nat) : List GF256 := (List.range len).map GF256.ofNat

end Quasi
