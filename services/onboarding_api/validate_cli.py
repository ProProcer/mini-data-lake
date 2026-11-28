"""CLI contract validator for local checks and GitHub Actions CI."""

from __future__ import annotations

import sys
from pathlib import Path

from services.onboarding_api.schemas import load_all_contracts, load_contract_from_yaml


def main() -> int:
    target = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("config/datasets")
    try:
        contracts = (
            [load_contract_from_yaml(target)] if target.is_file() else load_all_contracts(target)
        )
    except Exception as exc:
        print(f"[FAILED] Dataset contract validation error: {exc}", file=sys.stderr)
        return 1

    for c in contracts:
        print(
            f"[OK] {c.name} | mode={c.ingestion_mode.value} | pk={c.primary_key} | "
            f"pii={c.pii_columns} | cols={len(c.schema_fields)}"
        )
    print(f"Validated {len(contracts)} dataset contract(s) successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
