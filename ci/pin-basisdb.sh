#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Open a pull request on BasisDB that pins dedalus-raft at a release, so the
# release meets BasisDB's full CI, Jepsen and Antithesis before it is used.
#
# Runs in a BasisDB checkout. RELEASE_TAG and RELEASE_SHA name the release,
# and GH_TOKEN may push to BasisDB and open pull requests there.
set -euo pipefail

readonly branch="deps/dedalus-raft-${RELEASE_TAG}"
readonly pin='dedalus-raft = { git = "https://github.com/dedalus-labs/raft", rev = "'

sed -i -E "s#^(dedalus-raft = \\{ git = \"https://github.com/dedalus-labs/raft\", rev = \")[0-9a-f]+#\\1${RELEASE_SHA}#" Cargo.toml
if ! grep -qF "${pin}${RELEASE_SHA}\"" Cargo.toml; then
  echo "error: Cargo.toml has no dedalus-raft pin to move" >&2
  exit 1
fi
cargo update -p dedalus-raft

git switch -c "$branch"
git add Cargo.toml Cargo.lock
git -c user.name='cind-bot[bot]' \
  -c user.email='250904090+cind-bot[bot]@users.noreply.github.com' \
  commit -m "build(deps): pin dedalus-raft at ${RELEASE_TAG}" \
  -m "dedalus-raft ${RELEASE_TAG} is commit ${RELEASE_SHA} of github.com/dedalus-labs/raft."
git push origin "$branch"
gh pr create --repo dedalus-labs/basisdb --base main --head "$branch" \
  --title "build(deps): pin dedalus-raft at ${RELEASE_TAG}" \
  --body "Pins [dedalus-raft ${RELEASE_TAG}](https://github.com/dedalus-labs/raft/releases/tag/${RELEASE_TAG}). Merge after CI and an Antithesis run pass."
