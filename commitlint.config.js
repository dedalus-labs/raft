//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

export default {
  extends: ["@commitlint/config-conventional"],
  rules: {
    "scope-enum": [
      2,
      "always",
      ["raft", "tests", "ci", "deps", "docs", "release"],
    ],
    "scope-empty": [1, "never"],
    "body-max-line-length": [0],
  },
};
