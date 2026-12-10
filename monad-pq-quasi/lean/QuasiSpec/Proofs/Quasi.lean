/- Proof file (agent D): QUASI correctness and weak-f-unforgeability, from the component statements. -/
import QuasiSpec.Statements

namespace Quasi.Proofs

open Quasi

/-! ### Adjacent-pairs check versus `Pairwise (· < ·)` -/

private theorem adj_iff_pairwise : ∀ l : List Nat,
    ((l.zip (l.drop 1)).all fun p => decide (p.1 < p.2)) = true ↔ l.Pairwise (· < ·)
  | [] => by simp
  | [a] => by simp
  | a :: b :: t => by
    have ih := adj_iff_pairwise (b :: t)
    simp only [List.drop_one, List.tail_cons, List.zip_cons_cons, List.all_cons,
      Bool.and_eq_true, decide_eq_true_eq] at ih ⊢
    rw [ih]
    constructor
    · rintro ⟨hab, hbt⟩
      refine List.Pairwise.cons ?_ hbt
      intro x hx
      rcases List.mem_cons.1 hx with rfl | hx
      · exact hab
      · exact lt_trans hab (List.rel_of_pairwise_cons hbt hx)
    · intro hp
      exact ⟨List.rel_of_pairwise_cons hp (List.mem_cons_self ..), hp.of_cons⟩

/-! ### Words -/

private theorem word_length (L : Layout) (hL : WF L) (msg : List GF256) {i : Nat} (hi : i < L.n) :
    (word L msg i).length = L.d := by
  simp [word, hL.coords_len i hi]

private theorem word_valid (L : Layout) (msg : List GF256) (i : Nat) : validWord (word L msg i) := by
  intro v hv
  simp only [word, List.mem_map] at hv
  obtain ⟨c, -, rfl⟩ := hv
  exact ((encodeStatement L msg).getD c 0).val.isLt

/-! ### Correctness -/

theorem correctness_of (hq : QotsCorrectStatement) : CorrectnessStatement := by
  intro D _ _ h ctx L sks msg S hL hm hS hlen hlt hsk
  have hparty : (S.map fun i => qShareSign h ctx L (sks i) i msg).map QShare.party = S := by
    simp [List.map_map, Function.comp_def, qShareSign]
  simp only [qVerify, canonical, hparty, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq,
    List.all_eq_true, List.length_map, List.mem_map]
  refine ⟨⟨⟨hm, fun i hi => hlt i hi,
    by simpa [List.all_eq_true] using (adj_iff_pairwise S).2 hS⟩, hlen⟩, ?_⟩
  rintro _ ⟨i, hi, rfl⟩
  simp only [qShareSign]
  exact hq D h ⟨i, ctx⟩ (sks i) (word L msg i)
    (by rw [hsk i, word_length L hL msg (hlt i hi)]) (word_valid L msg i)

/-! ### Block decomposition of the encoded statement -/

private theorem blocks_base_ge : ∀ (bs : List Block) (off base m : Nat), BlocksWF bs off base m →
    ∀ b ∈ bs, base ≤ b.base
  | [], _, _, _, _, b, hb => by simp at hb
  | b0 :: bs, off, base, m, hwf, b, hb => by
    obtain ⟨_, hbase, _, _, hrest⟩ := hwf
    rcases List.mem_cons.1 hb with rfl | hb
    · omega
    · have := blocks_base_ge bs _ _ m hrest b hb
      omega

private theorem flatMap_block_get (F : Block → List GF256) (hF : ∀ b, (F b).length = b.len) :
    ∀ (bs : List Block) (off base m : Nat), BlocksWF bs off base m →
    ∀ b ∈ bs, ∀ j < b.len, (bs.flatMap F)[b.base - base + j]? = (F b)[j]?
  | [], _, _, _, _, b, hb => by simp at hb
  | b0 :: bs, off, base, m, hwf, b, hb => by
    intro j hj
    obtain ⟨_, hbase, _, _, hrest⟩ := hwf
    rw [List.flatMap_cons]
    rcases List.mem_cons.1 hb with rfl | hb'
    · rw [List.getElem?_append_left (by rw [hF]; omega)]
      congr 1
      omega
    · have hge := blocks_base_ge bs _ _ m hrest b hb'
      have ih := flatMap_block_get F hF bs _ _ m hrest b hb' j hj
      rw [List.getElem?_append_right (by rw [hF]; omega), hF]
      rw [← ih]
      congr 1
      omega

private theorem encodeStatement_get (L : Layout) (hL : WF L) (msg : List GF256) (b : Block)
    (hb : b ∈ L.blocks) (j : Nat) (hj : j < b.len) :
    (encodeStatement L msg)[b.base + j]? =
      (encode (points b.len) ((msg.drop b.off).take b.k))[j]? := by
  have := flatMap_block_get (fun b => encode (points b.len) ((msg.drop b.off).take b.k))
    (fun b => by simp [encode, points]) L.blocks 0 0 L.m hL.blocks b hb j hj
  simpa [encodeStatement] using this

/-! ### Slices determine the message -/

private theorem eq_of_slices : ∀ (bs : List Block) (off base m : Nat) (msg msg' : List GF256),
    BlocksWF bs off base m → msg.length = m → msg'.length = m →
    (∀ b ∈ bs, (msg.drop b.off).take b.k = (msg'.drop b.off).take b.k) →
    msg.drop off = msg'.drop off
  | [], off, _, m, msg, msg', hwf, h1, h2, _ => by
    have : off = m := hwf
    subst this
    simp [List.drop_eq_nil_of_le, h1, h2]
  | b :: bs, off, base, m, msg, msg', hwf, h1, h2, hs => by
    obtain ⟨hoff, _, _, _, hrest⟩ := hwf
    have ih := eq_of_slices bs _ _ m msg msg' hrest h1 h2 (fun b' hb' => hs b' (by simp [hb']))
    have hb := hs b (by simp)
    rw [hoff] at hb
    rw [← List.take_append_drop b.k (msg.drop off), ← List.take_append_drop b.k (msg'.drop off),
      hb, List.drop_drop, List.drop_drop, ih]

/-! ### Distinct points -/

private theorem points_nodup_le (len : Nat) (hlen : len ≤ 256) : (points len).Nodup := by
  unfold points
  refine List.Nodup.map_on ?_ List.nodup_range
  intro x hx y hy hxy
  simp only [List.mem_range] at hx hy
  have := congrArg (fun g : GF256 => g.val.val) hxy
  simp only [GF256.ofNat] at this
  rwa [Nat.mod_eq_of_lt (by omega), Nat.mod_eq_of_lt (by omega)] at this

/-! ### Unforgeability -/

private theorem gf_ext (a b : GF256) (h : a.val.val = b.val.val) : a = b := by
  obtain ⟨a⟩ := a
  obtain ⟨b⟩ := b
  exact congrArg GF256.mk (Fin.ext h)

private theorem blocks_mem_wf : ∀ (bs : List Block) (off base m : Nat), BlocksWF bs off base m →
    ∀ b ∈ bs, b.k ≤ b.len ∧ b.len ≤ 256
  | [], _, _, _, _, b, hb => by simp at hb
  | b0 :: bs, off, base, m, hwf, b, hb => by
    obtain ⟨_, _, hk, hl, hrest⟩ := hwf
    rcases List.mem_cons.1 hb with rfl | hb
    · exact ⟨hk, hl⟩
    · exact blocks_mem_wf bs _ _ m hrest b hb

/-! ### Combine: the dedup fold of `qCombine` -/

private def dedupStep {D : Type} (s : QShare D) (acc : List (QShare D)) : List (QShare D) :=
  match acc with
  | t :: _ => if t.party = s.party then s :: acc.drop 1 else s :: acc
  | [] => [s]

private def dedupF {D : Type} (l : List (QShare D)) : List (QShare D) := l.foldr dedupStep []

private theorem dedupF_sublist {D : Type} : ∀ l : List (QShare D), (dedupF l).Sublist l
  | [] => by simp [dedupF]
  | s :: l => by
    have ih := dedupF_sublist l
    change (dedupStep s (dedupF l)).Sublist (s :: l)
    unfold dedupStep
    split
    · split
      · exact ((List.drop_sublist _ _).trans ih).cons_cons s
      · exact ih.cons_cons s
    · exact (List.nil_sublist l).cons_cons s

private theorem dedupF_spec {D : Type} : ∀ l : List (QShare D),
    l.Pairwise (fun a b => a.party ≤ b.party) →
    (dedupF l).Pairwise (fun a b => a.party < b.party) ∧
      ∀ x ∈ l, ∃ y ∈ dedupF l, y.party = x.party
  | [] => by simp [dedupF]
  | s :: l => by
    intro hp
    obtain ⟨hs, hl⟩ := List.pairwise_cons.1 hp
    obtain ⟨ihp, ihm⟩ := dedupF_spec l hl
    have hge : ∀ y ∈ dedupF l, s.party ≤ y.party := fun y hy => hs y ((dedupF_sublist l).subset hy)
    change (dedupStep s (dedupF l)).Pairwise _ ∧ ∀ x ∈ s :: l, ∃ y ∈ dedupStep s (dedupF l), _
    cases heq : dedupF l with
    | cons t r =>
      rw [heq] at ihp hge ihm
      obtain ⟨ht, hr⟩ := List.pairwise_cons.1 ihp
      have hts := hge t (List.mem_cons_self ..)
      simp only [dedupStep]
      split_ifs with hte
      · simp only [List.drop_succ_cons, List.drop_zero]
        refine ⟨List.Pairwise.cons (fun y hy => hte ▸ ht y hy) hr, ?_⟩
        intro x hx
        rcases List.mem_cons.1 hx with rfl | hx
        · exact ⟨x, List.mem_cons_self .., rfl⟩
        · obtain ⟨y, hy, hyx⟩ := ihm x hx
          rcases List.mem_cons.1 hy with rfl | hy
          · exact ⟨s, List.mem_cons_self .., hte ▸ hyx⟩
          · exact ⟨y, List.mem_cons_of_mem _ hy, hyx⟩
      · have hlt : s.party < t.party := lt_of_le_of_ne hts (Ne.symm hte)
        refine ⟨List.Pairwise.cons ?_ ihp, ?_⟩
        · intro y hy
          rcases List.mem_cons.1 hy with rfl | hy
          · exact hlt
          · exact lt_trans hlt (ht y hy)
        · intro x hx
          rcases List.mem_cons.1 hx with rfl | hx
          · exact ⟨x, List.mem_cons_self .., rfl⟩
          · obtain ⟨y, hy, hyx⟩ := ihm x hx
            exact ⟨y, List.mem_cons_of_mem _ hy, hyx⟩
    | nil =>
      rw [heq] at ihm
      simp only [dedupStep]
      refine ⟨List.pairwise_singleton _ _, ?_⟩
      intro x hx
      rcases List.mem_cons.1 hx with rfl | hx
      · exact ⟨x, List.mem_cons_self .., rfl⟩
      · obtain ⟨y, hy, -⟩ := ihm x hx
        simp at hy

theorem combine_correct_of (hq : QotsCorrectStatement) : CombineCorrectStatement := by
  intro D _ _ h ctx L sks pks msg S shares hL hm hS hcard hkeys hmem
  set valid := shares.filter (qShareVerify h ctx L pks msg) with hvalid
  set sorted := valid.mergeSort (fun a b => decide (a.party ≤ b.party)) with hsorted
  have hsp : sorted.Pairwise (fun a b => a.party ≤ b.party) := by
    have := List.pairwise_mergeSort (le := fun a b : QShare D => decide (a.party ≤ b.party))
      (fun a b c hab hbc => by simp only [decide_eq_true_eq] at *; omega)
      (fun a b => by simp only [Bool.or_eq_true, decide_eq_true_eq]; omega) valid
    exact this.imp (by simp)
  obtain ⟨hdp, hdm⟩ := dedupF_spec sorted hsp
  have hdsub : ∀ x ∈ dedupF sorted, qShareVerify h ctx L pks msg x = true := by
    intro x hx
    have hx' := (dedupF_sublist sorted).subset hx
    rw [hsorted, List.mem_mergeSort, hvalid, List.mem_filter] at hx'
    exact hx'.2
  -- every honest share passes the filter, so each `i ∈ S` is a party of the dedup list
  have hSsub : S ⊆ ((dedupF sorted).map QShare.party).toFinset := by
    intro i hi
    have hin : qShareSign h ctx L (sks i) i msg ∈ sorted := by
      rw [hsorted, List.mem_mergeSort, hvalid, List.mem_filter]
      refine ⟨hmem i hi, ?_⟩
      have hin := Finset.mem_range.1 (hS hi)
      obtain ⟨hsk, hpk⟩ := hkeys i hi
      simp only [qShareVerify, qShareSign, hpk, hin, hm, beq_self_eq_true, decide_true,
        Bool.true_and]
      exact hq D h ⟨i, ctx⟩ (sks i) (word L msg i)
        (by rw [hsk, word_length L hL msg hin]) (word_valid L msg i)
    obtain ⟨y, hy, hyp⟩ := hdm _ hin
    simp only [List.mem_toFinset, List.mem_map]
    exact ⟨y, hy, by simpa [qShareSign] using hyp⟩
  have hnodup : ((dedupF sorted).map QShare.party).Nodup := by
    rw [List.Nodup, List.pairwise_map]
    exact hdp.imp (fun h => Nat.ne_of_lt h)
  have hlen : 2 * L.f + 1 ≤ (dedupF sorted).length := by
    have := Finset.card_le_card hSsub
    rw [List.toFinset_card_of_nodup hnodup, List.length_map] at this
    omega
  have hklen : ((dedupF sorted).take (2 * L.f + 1)).length = 2 * L.f + 1 := by
    rw [List.length_take]
    omega
  have hksub := List.take_sublist (2 * L.f + 1) (dedupF sorted)
  refine ⟨(dedupF sorted).take (2 * L.f + 1), ?_, ?_⟩
  · show (if ((dedupF sorted).take (2 * L.f + 1)).length = 2 * L.f + 1
      then some ((dedupF sorted).take (2 * L.f + 1)) else none) = _
    exact ite_eq_left hklen
  · have hkv : ∀ s ∈ (dedupF sorted).take (2 * L.f + 1), qShareVerify h ctx L pks msg s = true :=
      fun s hs => hdsub s (hksub.subset hs)
    have hkp := (hdp.sublist hksub)
    simp only [qVerify, canonical, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq,
      List.all_eq_true, List.mem_map]
    refine ⟨⟨⟨hm, ?_, ?_⟩, hklen⟩, ?_⟩
    · rintro _ ⟨s, hs, rfl⟩
      have := hkv s hs
      simp only [qShareVerify, Bool.and_eq_true, decide_eq_true_eq] at this
      exact this.1.2
    · have := (adj_iff_pairwise (((dedupF sorted).take (2 * L.f + 1)).map QShare.party)).2
        (List.pairwise_map.2 hkp)
      simpa [List.all_eq_true] using this
    · intro s hs
      have := hkv s hs
      simp only [qShareVerify, Bool.and_eq_true, decide_eq_true_eq] at this
      exact this.2

theorem unforgeability_of (hrs : GF256RSUniqueStatement) (hq : QotsReductionStatement) :
    UnforgeabilityStatement := by
  intro L hL hcov D _ _ h ctx sks pks honest msg msg' att hm hhon hcorr hkeys hver
  simp only [qVerify, canonical, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq,
    List.all_eq_true] at hver
  obtain ⟨⟨⟨hm', hltn, hadj⟩, hlen⟩, hsig⟩ := hver
  have hpw := (adj_iff_pairwise (att.map QShare.party)).1 (by simpa [List.all_eq_true] using hadj)
  have hltn' : ∀ s ∈ att, s.party < L.n := fun s hs => hltn _ (List.mem_map_of_mem hs)
  by_cases hdiff : ∃ s ∈ att, s.party ∈ honest ∧ word L msg' s.party ≠ word L msg s.party
  · obtain ⟨s, hs, hsh, hne⟩ := hdiff
    right
    refine ⟨s, hs, hsh, ?_⟩
    obtain ⟨hsk, hpk⟩ := hkeys _ hsh
    have hp := hltn' s hs
    have hv := hsig s hs
    rw [hpk] at hv
    exact hq D h ⟨s.party, ctx⟩ (sks s.party) (word L msg s.party) (word L msg' s.party) s.sig
      (by rw [hsk, word_length L hL msg hp]) (word_valid L msg _)
      (by rw [word_length L hL msg hp, word_length L hL msg' hp]) hne hv
  · left
    push Not at hdiff
    set P := (att.map QShare.party).toFinset with hP
    have hPcard : P.card = att.length := by
      rw [hP, List.toFinset_card_of_nodup (hpw.imp (fun h => Nat.ne_of_lt h)), List.length_map]
    have hsub : P \ honest ⊆ Finset.range L.n \ honest := by
      intro x hx
      simp only [Finset.mem_sdiff, Finset.mem_range, hP, List.mem_toFinset] at hx ⊢
      exact ⟨hltn _ hx.1, hx.2⟩
    have hcardH : L.f + 1 ≤ (P ∩ honest).card := by
      have h1 := Finset.card_sdiff_add_card_inter P honest
      have h2 := Finset.card_le_card hsub
      omega
    obtain ⟨H, hHsub, hHcard⟩ := Finset.exists_subset_card_eq hcardH
    have hHmem : ∀ i ∈ H, i < L.n ∧ i ∈ honest ∧ ∃ s ∈ att, s.party = i := by
      intro i hi
      have := hHsub hi
      simp only [Finset.mem_inter, hP, List.mem_toFinset, List.mem_map] at this
      obtain ⟨⟨s, hs, rfl⟩, hh⟩ := this
      exact ⟨hltn' s hs, hh, s, hs, rfl⟩
    have hagree : ∀ i ∈ H, ∀ c ∈ L.coords i,
        (encodeStatement L msg').getD c 0 = (encodeStatement L msg).getD c 0 := by
      intro i hi c hc
      obtain ⟨-, hih, s, hs, rfl⟩ := hHmem i hi
      have hw := hdiff s hs hih
      simp only [word, List.map_inj_left] at hw
      exact gf_ext _ _ (hw c hc)
    have hslice : ∀ b ∈ L.blocks,
        (msg.drop b.off).take b.k = (msg'.drop b.off).take b.k := by
      intro b hb
      have hcv := hcov H (fun i hi => (hHmem i hi).1) hHcard b hb
      have hwfb := blocks_mem_wf L.blocks 0 0 L.m hL.blocks b hb
      apply hrs (points b.len) _ _ ((covers L H b).image (· - b.base)) (points_nodup_le _ hwfb.2)
      · simp [hm, hm']
      · rw [Finset.card_image_of_injOn]
        · exact le_trans (by simp) hcv
        · intro x hx y hy hxy
          simp only [covers, Finset.coe_filter, Set.mem_ofPred_eq] at hx hy
          simp only at hxy
          omega
      · intro j hj
        simp only [Finset.mem_image, covers, Finset.mem_filter] at hj
        obtain ⟨c, ⟨-, hc1, hc2⟩, rfl⟩ := hj
        simp [points]
        omega
      · intro j hj
        simp only [Finset.mem_image, covers, Finset.mem_filter, Finset.mem_biUnion,
          List.mem_toFinset] at hj
        obtain ⟨c, ⟨⟨i, hi, hc⟩, hc1, hc2⟩, rfl⟩ := hj
        have e1 := encodeStatement_get L hL msg b hb (c - b.base) (by omega)
        have e2 := encodeStatement_get L hL msg' b hb (c - b.base) (by omega)
        rw [Nat.add_sub_cancel' hc1] at e1 e2
        have := hagree i hi c hc
        rw [List.getD_eq_getElem?_getD, List.getD_eq_getElem?_getD, e1, e2] at this
        have hjl : ∀ x : List GF256, c - b.base < (encode (points b.len) x).length := by
          intro x
          simp [encode, points]
          omega
        rw [List.getElem?_eq_getElem (hjl _), List.getElem?_eq_getElem (hjl _)] at this ⊢
        simp only [Option.getD_some] at this
        rw [this]
    have := eq_of_slices L.blocks 0 0 L.m msg' msg hL.blocks hm' hm (fun b hb => (hslice b hb).symm)
    simpa using this

end Quasi.Proofs
