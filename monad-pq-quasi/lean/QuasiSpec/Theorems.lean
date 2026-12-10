/-
Contract file (main-thread owned). The top-level theorems, assembled from the proof files.
The gate's `quasi-check` checks each type is its `…Statement` and walks every theorem's axioms.
-/
import QuasiSpec.Proofs.RS
import QuasiSpec.Proofs.QOTS
import QuasiSpec.Proofs.Assignment
import QuasiSpec.Proofs.Quasi

namespace Quasi

theorem rs_unique : RSUniqueStatement := Proofs.rs_unique
theorem gf256_rs_unique : GF256RSUniqueStatement := Proofs.gf256_rs_unique
theorem points_nodup : PointsNodupStatement := Proofs.points_nodup
theorem qots_correct : QotsCorrectStatement := Proofs.qots_correct
theorem qots_reduction : QotsReductionStatement := Proofs.qots_reduction
theorem striped_wf_coverage : StripedStatement := Proofs.striped_wf_coverage
theorem cohort_wf_coverage : CohortStatement := Proofs.cohort_wf_coverage
theorem correctness : CorrectnessStatement := Proofs.correctness_of qots_correct
theorem combine_correct : CombineCorrectStatement := Proofs.combine_correct_of qots_correct
theorem unforgeability : UnforgeabilityStatement :=
  Proofs.unforgeability_of gf256_rs_unique qots_reduction

theorem striped_unforgeable : StripedUnforgeableStatement := fun n m L hL =>
  unforgeability L (striped_wf_coverage n m L hL).1 (striped_wf_coverage n m L hL).2

theorem cohort_unforgeable : CohortUnforgeableStatement := fun n m L hL =>
  unforgeability L (cohort_wf_coverage n m L hL).1 (cohort_wf_coverage n m L hL).2

/-- Non-vacuity anchors: the constructions exist at the parameters that matter. -/
example : ((cohort 200 32).map (·.blocks.map Block.len)) = some [100] := by decide
example : (cohort 94 32).isSome = true := by decide
example : (cohort 93 32).isSome = false := by decide
example : ((cohort 187 32).map (·.blocks.map Block.len)) = some [187] := by decide
example : ((striped 70 32).map (·.d)) = some 2 := by decide
example : (striped 3 32).isSome = false := by decide

end Quasi
