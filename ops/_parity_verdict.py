"""Turn the comparison's findings into the verdict of ``ops/output_parity.sh``.

The comparison tool only warns when a column is on one side, or when a column's type differs, and then skips
that column's values. Some of those differences are expected and are listed in ``parity_known_differences.json``;
any other one fails here, or a renamed or dropped column would read as agreement.

Usage: ``_parity_verdict.py FINDINGS.json KNOWN.json DATASET TOOL_EXIT_CODE``.
Exit 0 when the two builds agree, 3 when they differ, 2 when the comparison did not run. Python itself exits 1
on a crash, so 1 is never a verdict.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

AGREE, DIFFER, BROKEN = 0, 3, 2
#: finding locator field -> what it says about a column whose values were not compared
SKIPPED = {
    "r_only": "only in R",
    "python_only": "only in Python",
    "columns": "with a different type",
}


def verdict(
    findings: list[dict], known: dict[str, list[str]], tool_rc: int
) -> tuple[int, list[str]]:
    """The exit code and the lines to print."""
    lines, bad = [], False
    for f in findings:
        named = {k: v for k, v in (f.get("locator") or {}).items() if k in SKIPPED}
        if f["severity"].lower() == "error" or not named:
            bad = True
            lines.append(f"  {f['severity'].upper():5} {f['message']}")
            continue
        for field, columns in named.items():
            new = sorted(set(columns) - set(known.get(field, [])))
            expected = len(columns) - len(new)
            if expected:
                lines.append(f"  not compared, as expected: {expected} column(s) {SKIPPED[field]}")
            if new:
                bad = True
                lines.append(
                    f"  ERROR column(s) {SKIPPED[field]}, not on the known list: {', '.join(new)}"
                )
    if tool_rc != 0 and not bad:
        return BROKEN, [*lines, f"  the comparison exited {tool_rc} without a finding"]
    return (DIFFER if bad else AGREE), lines


def main(argv: list[str]) -> int:
    findings_path, known_path, dataset, tool_rc = argv
    try:
        findings = json.loads(Path(findings_path).read_text(encoding="utf-8"))
    except ValueError:
        return BROKEN
    known = json.loads(Path(known_path).read_text(encoding="utf-8"))[dataset]
    code, lines = verdict(findings, known, int(tool_rc))
    if lines:
        print("\n".join(lines))
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
