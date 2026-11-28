"""Integration test asserting zero temporal data leakage in Gold ML features."""

from __future__ import annotations

import pandas as pd

from analytics.common import query_trino_df


def test_zero_temporal_leakage_in_ml_features_pit():
    df = query_trino_df(
        "SELECT ecosystem_user_id, label_ts, max_feature_event_ts "
        "FROM iceberg.gold.ml_features_pit"
    )
    assert len(df) > 0, "ml_features_pit should not be empty"
    df["label_ts"] = pd.to_datetime(df["label_ts"])
    df["max_feature_event_ts"] = pd.to_datetime(df["max_feature_event_ts"])

    populated = df.dropna(subset=["max_feature_event_ts"])
    assert len(populated) > 0
    violations = populated[populated["max_feature_event_ts"] > populated["label_ts"]]
    assert len(violations) == 0, f"Found {len(violations)} temporal leakage violations!"
