"""Unit tests for deterministic PII masking and DLQ record validation rules."""

from __future__ import annotations

import json
from pathlib import Path

from pipelines.spark.pii_utils import deterministic_pii_token, validate_record_against_contract
from services.onboarding_api.schemas import load_contract_from_yaml


def test_deterministic_pii_token_matches_sha256_format():
    t1 = deterministic_pii_token("alice@example.com", salt="test-salt")
    t2 = deterministic_pii_token("alice@example.com", salt="test-salt")
    t3 = deterministic_pii_token("bob@example.com", salt="test-salt")
    assert t1 == t2
    assert t1 != t3
    assert t1.startswith("tok_")
    assert len(t1) == 68
    assert "alice" not in t1


def test_dlq_validation_catches_corrupt_and_invalid_rows():
    contract = load_contract_from_yaml(Path("config/datasets/ecommerce_orders.yaml")).model_dump(
        by_alias=True
    )

    ok_corrupt, reason_corrupt = validate_record_against_contract('{"order_id": "broken', contract)
    assert not ok_corrupt
    assert reason_corrupt == "corrupt_json_syntax"

    ok_neg, reason_neg = validate_record_against_contract(
        json.dumps(
            {
                "order_id": "ORD-1",
                "ecosystem_user_id": "U00001",
                "order_amount": -10.5,
                "quantity": 1,
                "order_ts": "2026-09-01T00:00:00Z",
            }
        ),
        contract,
    )
    assert not ok_neg
    assert reason_neg == "negative_value_violation:order_amount"

    ok_valid, reason_valid = validate_record_against_contract(
        json.dumps(
            {
                "order_id": "ORD-1",
                "ecosystem_user_id": "U00001",
                "order_amount": 49.99,
                "quantity": 1,
                "order_ts": "2026-09-01T00:00:00Z",
            }
        ),
        contract,
    )
    assert ok_valid
    assert reason_valid is None
