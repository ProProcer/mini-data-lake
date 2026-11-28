"""Automated Data Quality Gates runner executing declarative YAML checks on Trino."""

from __future__ import annotations

import json
import operator
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import trino
import yaml
from dotenv import load_dotenv

load_dotenv()

OPS = {
    "==": operator.eq,
    "!=": operator.ne,
    ">=": operator.ge,
    "<=": operator.le,
    ">": operator.gt,
    "<": operator.lt,
}


def run_checks(checks_file: Path, output_file: Path) -> list[dict[str, Any]]:
    cfg = yaml.safe_load(checks_file.read_text(encoding="utf-8"))
    host = os.getenv("TRINO_HOST", "localhost")
    if host == "trino" and os.getenv("RUNNING_IN_DOCKER", "0") != "1":
        host = "localhost"
    port = int(os.getenv("TRINO_PORT_HOST", "8085"))
    conn = trino.dbapi.connect(host=host, port=port, user=os.getenv("TRINO_USER", "analyst"))
    cur = conn.cursor()

    results: list[dict[str, Any]] = []
    failed = 0
    for chk in cfg["checks"]:
        cur.execute(chk["sql"])
        actual = cur.fetchone()[0]
        op_fn = OPS[chk["operator"]]
        passed = bool(op_fn(actual, chk["expected"]))
        if not passed:
            failed += 1
        entry = {
            "name": chk["name"],
            "layer": chk["layer"],
            "actual": actual,
            "operator": chk["operator"],
            "expected": chk["expected"],
            "passed": passed,
        }
        results.append(entry)
        status = "PASS" if passed else "FAIL"
        print(f"[{status}] {chk['name']}: actual={actual} ({chk['operator']} {chk['expected']})")

    report = {
        "suite": cfg["suite_name"],
        "run_at": datetime.now(timezone.utc).isoformat(),
        "total": len(results),
        "passed": len(results) - failed,
        "failed": failed,
        "checks": results,
    }
    output_file.parent.mkdir(parents=True, exist_ok=True)
    output_file.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return results


def main() -> int:
    checks_file = Path("pipelines/quality/checks/silver_and_gold.yml")
    output_file = Path("benchmarks/results/quality_report.json")
    results = run_checks(checks_file, output_file)
    if any(not r["passed"] for r in results):
        return 1
    print(f"All {len(results)} quality gates passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
