#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Mutate the lines this branch changes and fail if the tests miss any mutant.
# Only changed lines are mutated, so a change answers for its own tests. A
# mutant that times out counts as caught: it made the tests hang.
set -euo pipefail

readonly base="${1:-origin/main}"
readonly out="${RUNNER_TEMP:-/tmp}/mutants"

git diff "$base"...HEAD -- src > "$out.diff"
if [[ ! -s "$out.diff" ]]; then
  echo "no source changes to mutate"
  exit 0
fi

status=0
cargo mutants --in-diff "$out.diff" --no-shuffle -o "$out" || status=$?
case "$status" in
  0 | 2 | 3) ;;
  *) exit "$status" ;;
esac

readonly missed="$out/mutants.out/missed.txt"
if [[ -s "$missed" ]]; then
  echo "error: the tests miss these mutants of changed lines:" >&2
  cat "$missed" >&2
  exit 1
fi
