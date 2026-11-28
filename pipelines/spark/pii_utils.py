"""Pure-Python deterministic PII hashing and record validation helpers."""

from __future__ import annotations

import hashlib
import json
import os
from typing import Any

DEFAULT_PII_SALT = "mini-data-ocean-salt-2026"


def get_pii_salt() -> str:
    return os.getenv("PII_HASH_SALT", DEFAULT_PII_SALT)


def deterministic_pii_token(value: str | None, salt: str | None = None) -> str:
    """Return a deterministic SHA-256 token ('tok_<hex>') matching Spark's sha2 expression."""
    active_salt = salt if salt is not None else get_pii_salt()
    raw = "" if value is None else str(value)
    digest = hashlib.sha256(f"{active_salt}{raw}".encode("utf-8")).hexdigest()
    return f"tok_{digest}"


def validate_record_against_contract(raw_line: str, contract: dict[str, Any]) -> tuple[bool, str | None]:
    """Validate a raw JSON line against dataset contract rules for unit tests / DLQ logic."""
    try:
        obj = json.loads(raw_line)
    except Exception:
        return False, "corrupt_json_syntax"

    if not isinstance(obj, dict):
        return False, "json_not_an_object"

    rules = contract.get("quality_rules", {})
    for col in rules.get("required_columns", []):
        val = obj.get(col)
        if val is None or str(val).strip() == "":
            return False, f"missing_required_column:{col}"

    for col in rules.get("non_negative_columns", []):
        val = obj.get(col)
        try:
            if val is None or float(val) < 0:
                return False, f"negative_value_violation:{col}"
        except (TypeError, ValueError):
            return False, f"non_numeric_value:{col}"

    for col, allowed in rules.get("allowed_values", {}).items():
        if obj.get(col) not in allowed:
            return False, f"invalid_allowed_value:{col}"

    return True, None
