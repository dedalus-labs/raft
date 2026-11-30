#!/usr/bin/env bash
#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

# Open a pull request on BasisDB that pins dedalus-raft at a release, so the
# release meets BasisDB's CI, Jepsen and Antithesis before BasisDB uses it.
# The release job runs it in a BasisDB checkout once the release is on
# crates.io.
#
#   RELEASE_TAG  The release, such as v0.1.0-alpha.2. A tag crates.io does not
#                have yet fails cargo update.
#   GH_TOKEN     A token that may push to BasisDB and open pull requests.
set -euo pipefail

: "${RELEASE_TAG:?set RELEASE_TAG to the release tag}"
: "${GH_TOKEN:?set GH_TOKEN to a token that may open BasisDB pull requests}"

# The crate version the tag names, and the branch its pull request comes from.
readonly VERSION=${RELEASE_TAG#v}
readonly BRANCH=deps/dedalus-raft-$VERSION
# The manifest line that pins the release.
readonly PIN="dedalus-raft = \"=$VERSION\""

# Move the pin in the manifest, failing if there was none to move.
sed -i -E "s/^dedalus-raft = \"=[^\"]+\"/$PIN/" Cargo.toml
if ! grep -qxF "$PIN" Cargo.toml; then
  printf 'error: Cargo.toml has no dedalus-raft version to move\n' >&2
  exit 1
fi
cargo update -p dedalus-raft

# Commit as cind-bot, whose pull requests run CI as any contributor's do.
git switch -c "$BRANCH"
git add Cargo.toml Cargo.lock
git -c user.name='cind-bot[bot]' \
  -c user.email='250904090+cind-bot[bot]@users.noreply.github.com' \
  commit -m "build(deps): pin dedalus-raft at $VERSION"
git push origin "$BRANCH"
gh pr create --repo dedalus-labs/basisdb --base main --head "$BRANCH" \
  --title "build(deps): pin dedalus-raft at $VERSION" \
  --body "Pins [dedalus-raft $VERSION](https://crates.io/crates/dedalus-raft/$VERSION). Merge after CI and an Antithesis run pass."
