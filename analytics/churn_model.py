"""Point-in-Time LightGBM baseline predicting 14-day cross-service FinTech retention."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import lightgbm as lgb
import pandas as pd
from sklearn.metrics import average_precision_score, f1_score, roc_auc_score

from analytics.common import query_trino_df

FEATURE_COLS = [
    "orders_30d",
    "ecommerce_spend_30d",
    "promo_exposed_pit",
    "clicks_14d",
    "add_to_cart_14d",
    "searches_14d",
    "days_since_last_click",
    "points_balance_pit",
    "fintech_spend_30d",
    "fintech_txns_30d",
]


def run_churn_baseline(output_json: Path = Path("benchmarks/results/ml_results.json")) -> dict[str, Any]:
    df = query_trino_df("SELECT * FROM iceberg.gold.ml_features_pit")
    df["label_ts"] = pd.to_datetime(df["label_ts"], utc=True)
    df["max_feature_event_ts"] = pd.to_datetime(df["max_feature_event_ts"], utc=True)

    non_null = df.dropna(subset=["max_feature_event_ts"])
    leakage_violations = int((non_null["max_feature_event_ts"] > non_null["label_ts"]).sum())
    assert leakage_violations == 0, f"Detected {leakage_violations} temporal leakage violations!"

    split_ts = pd.Timestamp("2026-10-03 00:00:00", tz="UTC")
    train_df = df[df["label_ts"] < split_ts].copy()
    test_df = df[df["label_ts"] >= split_ts].copy()

    X_train, y_train = train_df[FEATURE_COLS], train_df["fintech_active_next_14d"].astype(int)
    X_test, y_test = test_df[FEATURE_COLS], test_df["fintech_active_next_14d"].astype(int)

    model = lgb.LGBMClassifier(
        n_estimators=200,
        learning_rate=0.05,
        num_leaves=31,
        random_state=42,
        verbose=-1,
    )
    model.fit(X_train, y_train)

    y_prob = model.predict_proba(X_test)[:, 1]
    y_pred = (y_prob >= 0.5).astype(int)

    importances = sorted(
        zip(FEATURE_COLS, [int(x) for x in model.feature_importances_]),
        key=lambda kv: kv[1],
        reverse=True,
    )

    metrics = {
        "total_rows": int(len(df)),
        "train_rows": int(len(train_df)),
        "test_rows": int(len(test_df)),
        "temporal_split_ts": str(split_ts),
        "leakage_violations": leakage_violations,
        "positive_rate_test": round(float(y_test.mean()), 4),
        "roc_auc": round(float(roc_auc_score(y_test, y_prob)), 4),
        "pr_auc": round(float(average_precision_score(y_test, y_prob)), 4),
        "f1_score": round(float(f1_score(y_test, y_pred)), 4),
        "top_feature_importances": [
            {"feature": name, "split_importance": imp} for name, imp in importances
        ],
    }

    output_json.parent.mkdir(parents=True, exist_ok=True)
    output_json.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(json.dumps(metrics, indent=2))
    return metrics


if __name__ == "__main__":
    run_churn_baseline()
