/- Proof file (agent B): QOTS correctness and the forgery-to-break reduction. -/
import QuasiSpec.Statements

namespace Quasi.Proofs

open Quasi

private theorem iter_add {D : Type} (h : Tweak → D → D) (k : KeyId) (c : Nat) :
    ∀ (t1 t2 s : Nat) (x : D), iter h k c s (t1 + t2) x = iter h k c (s + t1) t2 (iter h k c s t1 x)
  | 0, t2, s, x => by simp [iter]
  | t1 + 1, t2, s, x => by
    rw [show t1 + 1 + t2 = (t1 + t2) + 1 by omega]
    simp only [iter]
    rw [iter_add h k c t1 t2 (s + 1)]
    congr 1
    omega

private theorem sum_le_of_valid : ∀ (a : List Nat), validWord a → a.sum ≤ 255 * a.length
  | [], _ => by simp
  | v :: a, hv => by
    have h1 : v < 256 := hv v (by simp)
    have h2 := sum_le_of_valid a (fun w hw => hv w (by simp [hw]))
    simp only [List.sum_cons, List.length_cons]
    omega

private theorem getD_range_map {D : Type} (n j : Nat) (f : Nat → D) (d : D) (hj : j < n) :
    ((List.range n).map f).getD j d = f j := by
  simp [List.getD_eq_getElem?_getD, List.getElem?_range hj]

private theorem exposures_getD_lt (a : List Nat) (j : Nat) (hj : j < a.length) :
    (exposures a).getD j 0 = a[j] := by
  simp [exposures, List.getD_eq_getElem?_getD, List.getElem?_append_left hj, List.getElem?_eq_getElem hj]

private theorem exposures_getD_last (a : List Nat) :
    (exposures a).getD a.length 0 = 255 * a.length - a.sum := by
  simp [exposures, List.getD_eq_getElem?_getD]

private theorem chainLens_getD_lt (d j : Nat) (hj : j < d) : (chainLens d).getD j 0 = 255 := by
  have : j < (List.replicate d 255).length := by simpa using hj
  simp [chainLens, List.getD_eq_getElem?_getD, List.getElem?_append_left this, hj]

private theorem chainLens_getD_last (d : Nat) : (chainLens d).getD d 0 = 255 * d := by
  simp [chainLens, List.getD_eq_getElem?_getD]

private theorem exposures_le (a : List Nat) (ha : validWord a) (j : Nat) (hj : j < a.length + 1) :
    (exposures a).getD j 0 ≤ (chainLens a.length).getD j 0 := by
  rcases Nat.lt_succ_iff_lt_or_eq.mp hj with hj | rfl
  · rw [exposures_getD_lt a j hj, chainLens_getD_lt _ _ hj]
    have := ha _ (List.getElem_mem hj)
    omega
  · rw [exposures_getD_last, chainLens_getD_last]
    omega

private theorem sign_getD {D : Type} [DecidableEq D] [Inhabited D] (h : Tweak → D → D) (k : KeyId)
    (sk : List D) (a : List Nat) (j : Nat) (hj : j < a.length + 1) :
    (qotsSign h k sk a).getD j default = iter h k j 0 ((exposures a).getD j 0) (sk.getD j default) :=
  getD_range_map _ _ _ _ hj

private theorem pk_getD {D : Type} [DecidableEq D] [Inhabited D] (h : Tweak → D → D) (k : KeyId)
    (sk : List D) (a : List Nat) (hsk : sk.length = a.length + 1) (j : Nat)
    (hj : j < a.length + 1) :
    (qotsPk h k sk).getD j default =
      iter h k j 0 ((chainLens a.length).getD j 0) (sk.getD j default) := by
  unfold qotsPk
  rw [getD_range_map _ _ _ _ (by omega), hsk, Nat.add_sub_cancel]

/-- Completing an honest exposure at `e ≤ L` reaches the chain end. -/
private theorem complete_chain {D : Type} (h : Tweak → D → D) (k : KeyId) (j e L : Nat) (x : D)
    (he : e ≤ L) : iter h k j e (L - e) (iter h k j 0 e x) = iter h k j 0 L x := by
  have := iter_add h k j e (L - e) 0 x
  rw [Nat.add_sub_cancel' he, Nat.zero_add] at this
  exact this.symm

theorem qots_correct : QotsCorrectStatement := by
  intro D _ _ h k sk a hsk ha
  unfold qotsVerify
  simp only [Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq, List.all_eq_true, List.mem_range]
  refine ⟨⟨⟨ha, ?_⟩, ?_⟩, ?_⟩
  · simp [qotsPk, hsk]
  · simp [qotsSign]
  · intro j hj
    rw [sign_getD _ _ _ _ _ hj, pk_getD _ _ _ _ hsk _ hj,
      complete_chain _ _ _ _ _ _ (exposures_le a ha j hj)]

private theorem eq_of_le_of_sum_le : ∀ (a b : List Nat), a.length = b.length →
    (∀ i (hi : i < a.length) (hi' : i < b.length), a[i] ≤ b[i]) → b.sum ≤ a.sum → a = b
  | [], [], _, _, _ => rfl
  | [], _ :: _, hl, _, _ => by simp at hl
  | _ :: _, [], hl, _, _ => by simp at hl
  | x :: a, y :: b, hl, hle, hs => by
    have hxy : x ≤ y := hle 0 (by simp) (by simp)
    have hab : ∀ i (hi : i < a.length) (hi' : i < b.length), a[i] ≤ b[i] := fun i hi hi' =>
      hle (i + 1) (by simpa using hi) (by simpa using hi')
    have hsum : a.sum ≤ b.sum := by
      have hl' : a.length = b.length := by simpa using hl
      clear hs hle hxy
      induction a generalizing b with
      | nil => cases b <;> simp_all
      | cons u a ih =>
        cases b with
        | nil => simp at hl'
        | cons w b =>
          have h0 := hab 0 (by simp) (by simp)
          have := ih b (by simpa using hl') (fun i hi hi' => hab (i + 1) (by simpa using hi)
            (by simpa using hi')) (by simpa using hl')
          simp only [List.sum_cons, List.getElem_cons_zero] at *
          omega
    simp only [List.sum_cons] at hs
    have hx : x = y := by omega
    have : b.sum ≤ a.sum := by omega
    rw [hx, eq_of_le_of_sum_le a b (by simpa using hl) hab this]

/-- Two values that meet after `fuel` steps yield a collision found by `findCollision`, when the
second walks the honest chain `c` from its exposure. -/
private theorem findCollision_valid {D : Type} [DecidableEq D] [Inhabited D] (h : Tweak → D → D)
    (k : KeyId) (c : Nat) (a : List Nat) (σ : List D) (hca : c ≤ a.length) :
    ∀ (fuel s : Nat) (u v : D), s + fuel ≤ (chainLens a.length).getD c 0 →
      (exposures a).getD c 0 ≤ s →
      v = iter h k c ((exposures a).getD c 0) (s - (exposures a).getD c 0) (σ.getD c default) →
      u ≠ v → iter h k c s fuel u = iter h k c s fuel v →
      (findCollision h k c fuel s u v).valid h k a σ
  | 0, s, u, v, _, _, _, hne, heq => absurd heq (by simpa [iter] using hne)
  | fuel + 1, s, u, v, hsL, hes, hv, hne, heq => by
    simp only [findCollision]
    split
    · next hc => exact ⟨rfl, hc.1, hc.2, hes, hca,
        show s < (chainLens a.length).getD c 0 by omega, hv⟩
    · next hc =>
      apply findCollision_valid h k c a σ hca fuel (s + 1) _ _ (by omega) (by omega)
      · have := iter_add h k c (s - (exposures a).getD c 0) 1 ((exposures a).getD c 0)
          (σ.getD c default)
        rw [show s + 1 - (exposures a).getD c 0 = s - (exposures a).getD c 0 + 1 by omega, this,
          show (exposures a).getD c 0 + (s - (exposures a).getD c 0) = s by omega, ← hv]
        rfl
      · intro he; exact hc ⟨hne, he⟩
      · simpa [iter] using heq

theorem qots_reduction : QotsReductionStatement := by
  intro D _ _ h k sk a a' σ' hsk ha hlen hne hver
  unfold qotsVerify at hver
  simp only [Bool.and_eq_true, decide_eq_true_eq, beq_iff_eq, List.all_eq_true,
    List.mem_range] at hver
  obtain ⟨⟨⟨ha', _⟩, _⟩, hchains⟩ := hver
  unfold extractBreak
  dsimp only
  split
  · next hnone =>
    exfalso
    rw [List.find?_eq_none] at hnone
    apply hne
    symm
    have hall : ∀ j, j < a.length + 1 → (exposures a).getD j 0 ≤ (exposures a').getD j 0 := by
      intro j hj
      have := hnone j (List.mem_range.mpr hj)
      simpa using this
    apply eq_of_le_of_sum_le a a' hlen.symm
    · intro i hi hi'
      have := hall i (by omega)
      rwa [exposures_getD_lt a i hi, exposures_getD_lt a' i hi'] at this
    · have := hall a.length (by omega)
      rw [exposures_getD_last, ← hlen, exposures_getD_last, hlen] at this
      have := sum_le_of_valid a ha
      have := sum_le_of_valid a' ha'
      rw [hlen] at *
      omega
  · next j hj =>
    have hjr := List.mem_range.mp (List.mem_of_find?_eq_some hj)
    have hlt : (exposures a').getD j 0 < (exposures a).getD j 0 := by
      simpa using List.find?_some hj
    generalize hE : (exposures a).getD j 0 = E at hlt
    generalize hE' : (exposures a').getD j 0 = E' at hlt
    generalize hL : (chainLens a.length).getD j 0 = L
    have hEL : E ≤ L := hE ▸ hL ▸ exposures_le a ha j hjr
    have hc := hchains j (by omega)
    rw [hE', hlen, hL, pk_getD _ _ _ _ hsk _ hjr, hL] at hc
    -- Split the forged walk at the honest exposure E.
    have hsplit := iter_add h k j (E - E') (L - E) E' (σ'.getD j default)
    rw [show E - E' + (L - E) = L - E' by omega, show E' + (E - E') = E by omega, hc] at hsplit
    have hhon := complete_chain h k j E L (sk.getD j default) hEL
    rw [sign_getD _ _ _ _ _ hjr, hE]
    split
    · next hy =>
      refine ⟨by omega, by omega, ?_⟩
      rw [sign_getD _ _ _ _ _ hjr, hE]
      exact hy
    · next hy =>
      apply findCollision_valid
      · omega
      · rw [hL]; omega
      · rw [hE]
      · rw [hE, Nat.sub_self, sign_getD _ _ _ _ _ hjr, hE]
        rfl
      · exact hy
      · rw [← hsplit, hhon]
