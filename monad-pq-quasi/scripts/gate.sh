#!/usr/bin/env bash
# Lock-step gate: Lean contract unchanged, proofs complete and kernel-checked, Rust matches the Lean model.
# Anchor: `scripts/gate.sh` and `scripts/contract.sha256` are committed; accept a gate result only from a
# tree whose copies of both match the committed ones (`git diff --exit-code -- scripts/`).
# GATE_ALLOW_SORRY=1 skips the proof checks (development only) and exits 3 instead of 0.
# Trusted, not checked here: the dependency .olean files restored by `lake exe cache get` (their sources
# are checked clean at the manifest revisions, and `leanchecker --fresh` replays everything the theorems
# use); and code that proof files run during `lake build` (only a sandboxed build closes that).
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
LEAN=$ROOT/lean
export PATH=$HOME/.elan/bin:$PATH
cd "$LEAN"

THEOREM_MODULES=12
PROOFS=(QuasiSpec/Proofs/RS.lean QuasiSpec/Proofs/QOTS.lean QuasiSpec/Proofs/Assignment.lean
  QuasiSpec/Proofs/Quasi.lean)

check_files() {
  # The Lean file set is closed: pinned files, the four proof files, README, .gitignore; no symlinks.
  if [[ -n $(find . -path ./.lake -prune -o -type l -print) ]]; then echo "symlink under lean/"; exit 1; fi
  local expect actual
  expect=$( (awk '{print "./" $2}' "$ROOT/scripts/contract.sha256"; printf './%s\n' "${PROOFS[@]}";
    printf './README.md\n./.gitignore\n') | sort)
  actual=$(find . -path ./.lake -prune -o -type f -print | sort)
  if [[ "$expect" != "$actual" ]]; then
    echo "unexpected Lean file set:"; diff <(echo "$expect") <(echo "$actual") || true; exit 1
  fi
  sha256sum --quiet -c "$ROOT/scripts/contract.sha256"
}

check_packages() {
  # Dependencies come from their pinned revisions, unmodified, with no local override.
  if [[ -e .lake/package-overrides.json ]]; then echo ".lake/package-overrides.json present"; exit 1; fi
  local name rev
  while read -r name rev; do
    local dir=.lake/packages/$name
    [[ -d $dir ]] || { echo "package $name missing (run: lake exe cache get)"; exit 1; }
    [[ $(git -C "$dir" rev-parse HEAD) == "$rev" ]] || { echo "package $name not at manifest rev"; exit 1; }
    [[ -z $(git -C "$dir" status --porcelain) ]] || { echo "package $name has local changes"; exit 1; }
  done < <(jq -r '.packages[] | "\(.name) \(.rev)"' lake-manifest.json)
}

echo "== file set, contract hashes, dependency packages"
check_files
check_packages

echo "== banned constructs in proof files (second line of defence)"
BANNED='\bsorry\b|sorryAx|\bstop\b|\badmit\b|\baxiom\b|native_decide|\bnative\b|implemented_by|\bextern\b|\bunsafe\b|skipKernel|addDecl|addAndCompile|run_cmd|run_meta|run_tac|run_elab|by_elab|#eval|\bnotation3?\b|\bmacro\b|macro_rules|\bsyntax\b|declare_syntax_cat|\belab\b|elab_rules|\binfix[lr]?\b|\bprefix\b|\bpostfix\b|binder_predicate|simproc|\binitialize\b|builtin_|set_option|\battribute\b|@\[[^]]*(command_elab|term_elab|tactic|macro|init|csimp|instance)|open Lean|\bLean\.|\bElab\b|MetaM|CoreM|TermElabM|\bIO\b|modifyEnv|^import Lean'
if [[ "${GATE_ALLOW_SORRY:-0}" == 1 ]]; then
  echo "!!!!!!!! GATE_ALLOW_SORRY=1: proof completeness NOT checked; this run proves nothing !!!!!!!!"
  BANNED=${BANNED#'\bsorry\b|sorryAx|\bstop\b|'}
fi
if grep -n -E "$BANNED" "${PROOFS[@]}"; then echo "banned construct in a proof file"; exit 1; fi
if grep -n -E '\binstance\b' "${PROOFS[@]}" |
  grep -v -E 'QuasiSpec/Proofs/RS.lean:[0-9]+:instance (: Neg GF256|commRing : CommRing GF256|isDomain : IsDomain GF256)'; then
  echo "unexpected instance in a proof file"; exit 1
fi

echo "== clean project build: build the checker first and keep a hashed private copy"
rm -rf .lake/build .lake/config
lake build quasi-check >/dev/null
CHECKDIR=$(mktemp -d)
trap 'rm -rf "$CHECKDIR"' EXIT
cp .lake/build/bin/quasi-check "$CHECKDIR/quasi-check"
CHECKSUM=$(sha256sum "$CHECKDIR/quasi-check" | cut -d' ' -f1)

echo "== lake build"
lake build 2>&1 | grep -E "^error|^✖" || true
lake build >/dev/null

echo "== file set, contract hashes, dependency packages after the build"
check_files
check_packages

if [[ "${GATE_ALLOW_SORRY:-0}" != 1 ]]; then
  echo "== quasi-check (types, axioms and their modules, import closure)"
  [[ $(sha256sum "$CHECKDIR/quasi-check" | cut -d' ' -f1) == "$CHECKSUM" ]] ||
    { echo "checker copy changed during the build"; exit 1; }
  OUT=$(lake env "$CHECKDIR/quasi-check")
  echo "$OUT" | grep -v '^MODULE '
  grep -q '^QUASI-CHECK-OK$' <<<"$OUT" || { echo "quasi-check failed"; exit 1; }
  [[ $(grep -c '^MODULE ' <<<"$OUT") -eq $THEOREM_MODULES ]] || { echo "project module list wrong"; exit 1; }

  echo "== kernel replay of the whole import closure (leanchecker --fresh)"
  lake env leanchecker --fresh QuasiSpec.Theorems
fi

cd "$ROOT"
echo "== cargo test, including the differential tests against the Lean model"
QUASI_LEAN_MODEL="$LEAN/.lake/build/bin/quasi-model" cargo test -p monad-pq-quasi -- --include-ignored

echo "== fmt and lint"
cargo +nightly-2025-12-09 fmt -p monad-pq-quasi --check
bash -ic 'cargolint -p monad-pq-quasi'

echo "== file set, contract hashes, dependency packages at the end"
(cd "$LEAN" && check_files && check_packages)
if [[ "${GATE_ALLOW_SORRY:-0}" == 1 ]]; then echo "== gate finished WITHOUT proof checks"; exit 3; fi
echo "== gate passed"
