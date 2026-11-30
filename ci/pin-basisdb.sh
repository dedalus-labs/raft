#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Open a pull request on BasisDB that pins dedalus-raft at a release, so the
# release meets BasisDB's full CI, Jepsen and Antithesis before it is used.
#
# Runs in a BasisDB checkout after the release is on crates.io. RELEASE_TAG
# names the release, and GH_TOKEN may push to BasisDB and open pull requests.
set -euo pipefail

readonly version="${RELEASE_TAG#v}"
readonly branch="deps/dedalus-raft-${version}"

sed -i -E "s/^dedalus-raft = \"=[^\"]+\"/dedalus-raft = \"=${version}\"/" Cargo.toml
if ! grep -qx "dedalus-raft = \"=${version}\"" Cargo.toml; then
  echo "error: Cargo.toml has no dedalus-raft version to move" >&2
  exit 1
fi
cargo update -p dedalus-raft

git switch -c "$branch"
git add Cargo.toml Cargo.lock
git -c user.name='cind-bot[bot]' \
  -c user.email='250904090+cind-bot[bot]@users.noreply.github.com' \
  commit -m "build(deps): pin dedalus-raft at ${version}"
git push origin "$branch"
gh pr create --repo dedalus-labs/basisdb --base main --head "$branch" \
  --title "build(deps): pin dedalus-raft at ${version}" \
  --body "Pins [dedalus-raft ${version}](https://crates.io/crates/dedalus-raft/${version}). Merge after CI and an Antithesis run pass."
