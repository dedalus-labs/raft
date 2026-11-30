#===----------------------------------------------------------------------===#
# Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
# SPDX-License-Identifier: MIT
#===----------------------------------------------------------------------===#

"""Render docs/dissertation.md from DISSERTATION_CHECKLIST.md at build time.

The page shows each chapter as a collapsible table of the rules the library
implements, so it can never drift from the checklist the repository keeps.
"""

import re
from pathlib import Path

CHECKLIST = Path(__file__).resolve().parents[2] / "DISSERTATION_CHECKLIST.md"


def _rule(text: str) -> str:
    """The rule's name, without the quotation that follows it."""
    return text.split(': "', 1)[0].split(": ", 1)[0] if ': "' in text else text


def _code(text: str) -> str:
    """Function names without their file paths, dropping code outside this crate."""
    text = re.sub(r"`raft/[\w/]+\.rs::", "`", text)
    ours = [part.strip() for part in text.split(";") if not re.search(r"\w+\.rs::", part)]
    return "; ".join(ours)


def _chapters(checklist: str) -> list[tuple[str, list[list[str]]]]:
    chapters: list[tuple[str, list[list[str]]]] = []
    for line in checklist.splitlines():
        if line.startswith("## Chapter"):
            chapters.append((line.removeprefix("## "), []))
            continue
        if line.startswith("## "):
            chapters.append(("", []))
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if not chapters or not line.startswith("|") or len(cells) < 3:
            continue
        if cells[0] == "Rule" or set(cells[0]) <= {"-"}:
            continue
        if "not implemented" in cells[2] or not _code(cells[2]):
            continue
        chapters[-1][1].append(cells)
    return [(title, rows) for title, rows in chapters if title and rows]


def on_page_markdown(markdown: str, page, config, files) -> str:  # noqa: ARG001
    if page.file.src_uri != "dissertation.md":
        return markdown
    out = [markdown.rstrip(), ""]
    for title, rows in _chapters(CHECKLIST.read_text()):
        out.append(f'??? note "{title}"')
        out.append("")
        out.append("    | Rule | Section | Code |")
        out.append("    |---|---|---|")
        for cells in rows:
            out.append(f"    | {_rule(cells[0])} | {cells[1]} | {_code(cells[2])} |")
        out.append("")
    return "\n".join(out)
