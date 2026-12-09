#!/usr/bin/env bash
# [p27] Hot-zone diff assertion — machine guard for prism locked decision #5.
#
# Compares the fork's hot-zone files against upstream main since the fork
# baseline (f992c03 = npm 2.4.0), triaging into three grades:
#   L1 verbatim unchanged (no upstream commits)  → record & do nothing
#   L2 minor changes (commits touch hot files, anchors intact) → assess
#      replay/rebase cost at the monthly triage
#   L3 structural rewrite (anchor text gone from upstream main) → alert,
#      re-anchor decision point
#
# Anchors are asserted PER FILE (locked decision #5's four zones live in
# mutation.ts AND record/index.ts AND observer.ts) as FIXED strings via
# grep -F — no regex metacharacter surprises.
#
# Usage: scripts/hotzone-diff.sh [upstream-ref]   (default: upstream/main)
# Exit codes: 0 = L1/L2, 1 = L3 (structural rewrite detected), 2 = setup error
set -uo pipefail

cd "$(dirname "$0")/.." || exit 2 # repo root — pathspecs are CWD-relative

UPSTREAM_REF="${1:-upstream/main}"
BASE="f992c03"

# per-file anchors: file<TAB>anchor (fixed strings, matched with grep -F)
ANCHORS=(
  $'packages/rrweb/src/record/mutation.ts\tpublic processMutations = (mutations: mutationRecord[]) => {'
  $'packages/rrweb/src/record/mutation.ts\tpublic emit = () => {'
  $'packages/rrweb/src/record/mutation.ts\tpublic freeze()'
  $'packages/rrweb/src/record/mutation.ts\tpublic unfreeze()'
  $'packages/rrweb/src/record/mutation.ts\tpublic lock()'
  $'packages/rrweb/src/record/mutation.ts\tpublic unlock()'
  $'packages/rrweb/src/record/index.ts\tprocessedNodeManager.destroy()'
  $'packages/rrweb/src/record/index.ts\tmutationBuffers.forEach((buf) => buf.'
  $'packages/rrweb/src/record/observer.ts\tmutationBuffer.processMutations.bind'
)
HOTFILES=(
  packages/rrweb/src/record/mutation.ts
  packages/rrweb/src/record/index.ts
  packages/rrweb/src/record/observer.ts
  packages/rrweb/src/record/mutation-scheduler.ts
)

command -v git >/dev/null 2>&1 || { echo '[hotzone] git not found'; exit 2; }
git rev-parse --verify "$UPSTREAM_REF" >/dev/null 2>&1 || {
  echo "[hotzone] $UPSTREAM_REF not present — run: git fetch upstream"
  exit 2
}
git rev-parse --verify "$BASE" >/dev/null 2>&1 || {
  echo "[hotzone] fork baseline $BASE not present — refusing to fake an L1"
  exit 2
}

echo "== [hotzone] upstream commits since fork baseline $BASE touching hot files =="
if ! COMMITS=$(git log --oneline "$BASE..$UPSTREAM_REF" -- "${HOTFILES[@]}" 2>/dev/null); then
  echo "[hotzone] git log failed — refusing to fake an L1"
  exit 2
fi
if [ -z "$COMMITS" ]; then
  echo "L1: no upstream commits touch hot-zone files since $BASE — 记账不动"
  exit 0
fi
echo "$COMMITS"
echo "L2: $(echo "$COMMITS" | wc -l | tr -d ' ') upstream commits touch hot-zone files — 月度 triage 评估重放成本"

echo "== [hotzone] anchor assertions against $UPSTREAM_REF (fixed strings, per file) =="
EXIT=0
declare -A FILE_CONTENT
for entry in "${ANCHORS[@]}"; do
  file="${entry%%$'\t'*}"
  anchor="${entry#*$'\t'}"
  if [ -z "${FILE_CONTENT[$file]:-}" ]; then
    FILE_CONTENT[$file]=$(git show "$UPSTREAM_REF:$file" 2>/dev/null)
    if [ -z "${FILE_CONTENT[$file]}" ]; then
      echo "  L3   upstream main has no $file (layout restructured)"
      EXIT=1
      continue
    fi
  fi
  if grep -Fq "$anchor" <<<"${FILE_CONTENT[$file]}"; then
    echo "  OK   [$file] $anchor"
  else
    echo "  L3   anchor GONE from upstream main [$file]: $anchor"
    EXIT=1
  fi
done

if [ "$EXIT" -ne 0 ]; then
  echo "L3: structural rewrite detected — 触发 re-anchor 决策点（锁定决策 #5 安全红线见 P27 文档）"
fi
exit "$EXIT"
