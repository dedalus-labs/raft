#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Mutate the source lines this branch changes and fail if the tests miss any
# mutant, so a change brings the tests that prove it. CI runs it on every pull
# request. A mutant that times out counts as caught, since it hung the tests.
#
#   $1           The branch the change is measured against. A wrong base
#                mutates lines the change never touched.
#   RUNNER_TEMP  Where the diff and cargo-mutants' output go. GitHub sets it.
set -euo pipefail

readonly BASE=$1
: "${RUNNER_TEMP:?set RUNNER_TEMP to a directory for the diff and results}"

# The changed lines, and the directory cargo-mutants writes its lists into.
readonly DIFF=$RUNNER_TEMP/mutants.diff
readonly OUT=$RUNNER_TEMP/mutants
# Mutants the tests let through, one per line.
readonly MISSED=$OUT/mutants.out/missed.txt

# A change that touches no source has nothing to mutate.
git diff "$BASE"...HEAD -- src > "$DIFF"
if [[ ! -s "$DIFF" ]]; then
  printf 'no source changes to mutate\n'
  exit 0
fi

# cargo-mutants exits 2 when a mutant is missed and 3 when one times out;
# the missed list below decides. Any other failure is the tool's own.
status=0
cargo mutants --in-diff "$DIFF" --no-shuffle -o "$OUT" || status=$?
if (( status != 0 && status != 2 && status != 3 )); then
  exit "$status"
fi

# Name every mutant the tests missed, so the author knows what to test.
if [[ -s "$MISSED" ]]; then
  printf 'error: the tests miss these mutants of changed lines:\n' >&2
  cat "$MISSED" >&2
  exit 1
fi
