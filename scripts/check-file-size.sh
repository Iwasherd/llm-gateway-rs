#!/usr/bin/env bash
# Fails when a tracked hand-written source file exceeds 600 lines. Counts like
# `wc -l`, plus one for a last line without a trailing newline. Covers *.rs, *.proto and
# *.sql; build output (target/, prost/tonic generated code) is not tracked
# and therefore not checked. No baseline, no exceptions: split the file.
set -euo pipefail

MAX_LINES=600
cd "$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"

violations=0
checked=0
while IFS= read -r -d '' file; do
  [[ -f "$file" ]] || continue
  checked=$((checked + 1))
  lines=$(wc -l < "$file")
  if [[ -s "$file" && "$(tail -c 1 "$file" | od -An -c | tr -d ' ')" != '\n' ]]; then
    lines=$((lines + 1))
  fi
  if (( lines > MAX_LINES )); then
    echo "$file: $lines lines (cap $MAX_LINES)" >&2
    violations=$((violations + 1))
  fi
done < <(git ls-files -z --cached --others --exclude-standard -- '*.rs' '*.proto' '*.sql')

if (( violations > 0 )); then
  echo "File size check failed: $violations file(s) over $MAX_LINES lines." >&2
  exit 1
fi
echo "File size check passed ($checked files, cap $MAX_LINES lines)."
