/-
Contract file (main-thread owned, hash-pinned). The `quasi-check` executable: loads the built
environment of `QuasiSpec.Theorems` as data and checks it in plain code. It imports only `Lean`, and
it elaborates nothing from the imported modules, so no proof file can intercept a check.

Checks:
1. each top theorem is a theorem declared in `QuasiSpec.Theorems` whose type is literally the
   constant `Quasi.<Name>Statement` declared in `QuasiSpec.Statements`;
2. the axioms each theorem depends on (computed here by walking the kernel declarations, not read
   from any environment extension) are among propext, Classical.choice, Quot.sound and the seven
   `native_decide` axioms, and those seven are declared in `QuasiSpec.Trusted.GF256Tables`;
3. every `QuasiSpec` module in the import closure is pinned or one of the four proof modules, and
   every module belongs to a known package.
On success it prints `QUASI-CHECK-OK` and the project modules (one per line) for `leanchecker`.
-/
import Lean

open Lean

def theorems : List (Name × Name) :=
  [(`Quasi.rs_unique, `Quasi.RSUniqueStatement),
   (`Quasi.gf256_rs_unique, `Quasi.GF256RSUniqueStatement),
   (`Quasi.points_nodup, `Quasi.PointsNodupStatement),
   (`Quasi.qots_correct, `Quasi.QotsCorrectStatement),
   (`Quasi.qots_reduction, `Quasi.QotsReductionStatement),
   (`Quasi.striped_wf_coverage, `Quasi.StripedStatement),
   (`Quasi.cohort_wf_coverage, `Quasi.CohortStatement),
   (`Quasi.correctness, `Quasi.CorrectnessStatement),
   (`Quasi.combine_correct, `Quasi.CombineCorrectStatement),
   (`Quasi.unforgeability, `Quasi.UnforgeabilityStatement),
   (`Quasi.striped_unforgeable, `Quasi.StripedUnforgeableStatement),
   (`Quasi.cohort_unforgeable, `Quasi.CohortUnforgeableStatement)]

def nativeFacts : List String :=
  ["mul_eq_tbl", "mulT_assoc", "mulT_xor", "mulT_comm", "mulT_one", "mulT_zero", "no_zero_div'"]

def nativeAxiom (fact : String) : Name :=
  ((((`Quasi.Proofs.GF256Ring).str fact).str "_native").str "native_decide").str "ax_1_1"

def baseAxioms : List Name := [``propext, ``Classical.choice, ``Quot.sound]

def pinnedModules : List Name :=
  [`QuasiSpec.Defs.Hash, `QuasiSpec.Defs.GF256, `QuasiSpec.Defs.QOTS, `QuasiSpec.Defs.Assignment,
   `QuasiSpec.Defs.Quasi, `QuasiSpec.Statements, `QuasiSpec.Theorems,
   `QuasiSpec.Trusted.GF256Tables]

def proofModules : List Name :=
  [`QuasiSpec.Proofs.RS, `QuasiSpec.Proofs.QOTS, `QuasiSpec.Proofs.Assignment,
   `QuasiSpec.Proofs.Quasi]

def knownRoots : List Name :=
  [`Init, `Std, `Lean, `Lake, `Mathlib, `Batteries, `Aesop, `Qq, `ProofWidgets, `Plausible,
   `ImportGraph, `LeanSearchClient, `QuasiSpec]

/-- Axioms reachable from `c`, by a direct walk over kernel declarations. -/
partial def axiomsOf (env : Environment) (c : Name) : StateM (NameSet × NameSet) Unit := do
  let (seen, _) ← get
  if seen.contains c then return
  modify fun (s, a) => (s.insert c, a)
  let walk (e : Expr) : StateM (NameSet × NameSet) Unit :=
    e.getUsedConstants.forM (axiomsOf env)
  match env.find? c with
  | some (.axiomInfo v) => modify (fun (s, a) => (s, a.insert c)); walk v.type
  | some (.defnInfo v) => walk v.type; walk v.value
  | some (.thmInfo v) => walk v.type; walk v.value
  | some (.opaqueInfo v) => walk v.type; walk v.value
  | some (.quotInfo v) => walk v.type
  | some (.inductInfo v) => walk v.type; v.ctors.forM (axiomsOf env)
  | some (.ctorInfo v) => walk v.type
  | some (.recInfo v) => walk v.type; v.rules.forM fun r => walk r.rhs
  | none => modify fun (s, a) => (s, a.insert (`MISSING ++ c))

def main : IO UInt32 := do
  initSearchPath (← findSysroot)
  let env ← importModules #[{ module := `QuasiSpec.Theorems }] {} (trustLevel := 0)
  let modOf (n : Name) : Option Name :=
    (env.getModuleIdxFor? n).map fun i => env.header.moduleNames[i.toNat]!
  let mut errs : Array String := #[]
  for (t, s) in theorems do
    match env.find? t with
    | some (.thmInfo v) =>
      unless v.type == mkConst s do errs := errs.push s!"{t}: type is not the constant {s}"
    | _ => errs := errs.push s!"{t}: missing or not a theorem"
    unless modOf t == some `QuasiSpec.Theorems do errs := errs.push s!"{t}: not in QuasiSpec.Theorems"
    unless modOf s == some `QuasiSpec.Statements do
      errs := errs.push s!"{s}: not in QuasiSpec.Statements"
    let ((), (_, axs)) := (axiomsOf env t).run ({}, {})
    for ax in axs.toList do
      let isNative := nativeFacts.any (nativeAxiom · == ax)
      if isNative then
        unless modOf ax == some `QuasiSpec.Trusted.GF256Tables do
          errs := errs.push s!"{t}: axiom {ax} not from QuasiSpec.Trusted.GF256Tables"
      else unless baseAxioms.contains ax do errs := errs.push s!"{t}: disallowed axiom {ax}"
    IO.println s!"{t}: {axs.toList.length} axioms"
  let mut project : Array Name := #[]
  for m in env.header.moduleNames do
    unless knownRoots.contains m.getRoot do errs := errs.push s!"module {m}: unknown package"
    if m.getRoot == `QuasiSpec then
      project := project.push m
      unless pinnedModules.contains m || proofModules.contains m do
        errs := errs.push s!"module {m}: neither pinned nor a proof module"
  if errs.isEmpty then
    IO.println "QUASI-CHECK-OK"
    for m in project do IO.println s!"MODULE {m}"
    return 0
  else
    for e in errs do IO.eprintln s!"quasi-check: {e}"
    return 1
