/- Proof file (agent C): well-formedness and coverage of the striped and cohort layouts. -/
import Mathlib.Algebra.Order.BigOperators.Group.Finset
import Mathlib.Order.Interval.Finset.Nat
import QuasiSpec.Statements

namespace Quasi.Proofs

/-- The striped blocks from index `s` on, `c` of them, partition `[min m (s q), m)` when `s + c = d`. -/
private theorem striped_blocks_wf (n m q d : Nat) (hn : n ≤ 256) (hqn : q ≤ n)
    (hge : m ≤ d * q) (hlt : ∀ s, s < d → s * q < m) :
    ∀ c s, s + c = d →
      BlocksWF ((List.range' s c).map fun l =>
          { off := l * q, k := min q (m - l * q), len := n, base := l * n })
        (min m (s * q)) (s * n) m := by
  intro c
  induction c with
  | zero =>
    intro s hs
    have : s = d := by omega
    subst this
    simp only [List.range'_zero, List.map_nil, BlocksWF]
    omega
  | succ c ih =>
    intro s hs
    have hsq := hlt s (by omega)
    have h1 : (s + 1) * q = s * q + q := Nat.succ_mul s q
    have h2 : (s + 1) * n = s * n + n := Nat.succ_mul s n
    have := ih (s + 1) (by omega)
    rw [h1, h2] at this
    have e : min m (s * q + q) = s * q + min q (m - s * q) := by omega
    rw [e] at this
    have hm' : min m (s * q) = s * q := by omega
    rw [List.range'_succ, List.map_cons]
    refine ⟨?_, rfl, ?_, hn, ?_⟩
    · show s * q = min m (s * q)
      omega
    · show min q (m - s * q) ≤ n
      omega
    · show BlocksWF _ (min m (s * q) + min q (m - s * q)) (s * n + n) m
      rw [hm']
      exact this

theorem striped_wf_coverage : StripedStatement := by
  intro n m L hL
  simp only [striped] at hL
  split_ifs at hL with hc
  obtain ⟨hn4, hn256, hm, -⟩ := hc
  cases hL
  set f := (n - 1) / 3 with hf
  set q := f + 1 with hqdef
  set d := (m + f) / q with hd
  have hq : 0 < q := by omega
  have hqn : q ≤ n := by omega
  have hdm := Nat.div_add_mod (m + f) q
  have hmod := Nat.mod_lt (m + f) hq
  rw [← hd, Nat.mul_comm q d] at hdm
  have hge : m ≤ d * q := by omega
  have hlt : ∀ s, s < d → s * q < m := by
    intro s hs
    have : (s + 1) * q ≤ d * q := Nat.mul_le_mul_right q hs
    rw [Nat.succ_mul] at this
    omega
  have htot : totalLen (stripedLayout n m) = d * n := by
    simp only [totalLen, stripedLayout, ← hf, ← hqdef, ← hd, List.map_map]
    have : (Block.len ∘ fun l : Nat =>
        ({ off := l * q, k := min q (m - l * q), len := n, base := l * n } : Block)) =
        fun _ => n := rfl
    rw [this]
    simp [List.map_const', List.sum_replicate]
  refine ⟨⟨rfl, hn4, ?_, ?_, ?_⟩, ?_⟩
  · have h := striped_blocks_wf n m q d hn256 hqn hge hlt d 0 (by omega)
    simp only [Nat.zero_mul, Nat.min_zero] at h
    simpa [stripedLayout, ← hf, ← hqdef, ← hd, List.range_eq_range'] using h
  · intro i _
    simp [stripedLayout, ← hf, ← hqdef, ← hd]
  · intro i hi c hc
    have hi' : i < n := hi
    rw [htot]
    simp only [stripedLayout, ← hf, ← hqdef, ← hd, List.mem_map, List.mem_range] at hc
    obtain ⟨l, hl, rfl⟩ := hc
    have : (l + 1) * n ≤ d * n := Nat.mul_le_mul_right n hl
    rw [Nat.succ_mul] at this
    omega
  · intro H hH hcard b hb
    have hcard' : H.card = q := hcard
    simp only [stripedLayout, ← hf, ← hqdef, ← hd, List.mem_map, List.mem_range] at hb
    obtain ⟨l, hl, rfl⟩ := hb
    have hsub : H.image (fun i => l * n + i) ⊆ covers (stripedLayout n m) H
        { off := l * q, k := min q (m - l * q), len := n, base := l * n } := by
      intro c hc
      simp only [Finset.mem_image] at hc
      obtain ⟨i, hi, rfl⟩ := hc
      have hin : i < n := hH i hi
      simp only [covers, Finset.mem_filter, Finset.mem_biUnion, List.mem_toFinset]
      refine ⟨⟨i, hi, ?_⟩, by omega, by omega⟩
      simp only [stripedLayout, ← hf, ← hqdef, ← hd, List.mem_map, List.mem_range]
      exact ⟨l, hl, rfl⟩
    have hinj : (H.image (fun i => l * n + i)).card = H.card :=
      Finset.card_image_of_injective H (fun a b h => by simpa using h)
    have := Finset.card_le_card hsub
    show min q (m - l * q) ≤ _
    omega

theorem cohort_wf_coverage : CohortStatement := by
  intro n m L hL
  simp only [cohort] at hL
  split_ifs at hL with hc
  obtain ⟨hm2, hK, hmK, hmh, hmh256, hn4⟩ := hc
  cases hL
  set K := cohortK n m with hKdef
  set mh := (n + K - 1) / K with hmhdef
  have hKpos : 0 < K := hK
  have hcoord : ∀ i < n, i / K < mh := by
    intro i hi
    have h1 : i / K * K ≤ i := Nat.div_mul_le_self i K
    have : i / K + 1 ≤ mh := by
      rw [hmhdef, Nat.le_div_iff_mul_le hKpos, Nat.succ_mul]
      omega
    omega
  refine ⟨⟨rfl, hn4, ?_, ?_, ?_⟩, ?_⟩
  · exact ⟨rfl, rfl, hmh, hmh256, Nat.zero_add m⟩
  · intro i _
    rfl
  · intro i hi c hc
    simp only [List.mem_singleton] at hc
    subst hc
    simp only [totalLen, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, Nat.add_zero]
    exact hcoord i hi
  · intro H hH hcard b hb
    simp only [List.mem_singleton] at hb
    subst hb
    have hH' : ∀ i ∈ H, i < n := hH
    have hcard' : H.card = (n - 1) / 3 + 1 := hcard
    have hfib : H.card ≤ K * (H.image (· / K)).card := by
      refine Finset.card_le_mul_card_image H K fun a _ => ?_
      calc (H.filter fun x => x / K = a).card ≤ (Finset.Ico (a * K) (a * K + K)).card := by
            refine Finset.card_le_card fun x hx => ?_
            simp only [Finset.mem_filter] at hx
            obtain ⟨_, rfl⟩ := hx
            have h1 := Nat.div_add_mod x K
            have h2 := Nat.mod_lt x hKpos
            rw [Nat.mul_comm] at h1
            simp only [Finset.mem_Ico]
            constructor <;> omega
        _ = K := by simp
    have hcardImg : m ≤ (H.image (· / K)).card := by
      by_contra hcon
      have : (H.image (· / K)).card ≤ m - 1 := by omega
      have : K * (H.image (· / K)).card ≤ K * (m - 1) := Nat.mul_le_mul_left K this
      rw [Nat.mul_comm K (m - 1)] at this
      omega
    refine le_trans hcardImg (Finset.card_le_card ?_)
    intro c hc
    simp only [Finset.mem_image] at hc
    obtain ⟨i, hi, rfl⟩ := hc
    simp only [covers, Finset.mem_filter, Finset.mem_biUnion, List.mem_toFinset,
      List.mem_singleton]
    exact ⟨⟨i, hi, rfl⟩, Nat.zero_le _, by simpa using hcoord i (hH' i hi)⟩

end Quasi.Proofs
