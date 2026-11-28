"""Generate synthetic multi-domain data (E-Commerce, Clickstream, FinTech/Loyalty)
with controlled causal DGP, late-arriving events, duplicates, malformed payloads,
and mid-stream schema drift.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import numpy as np
from botocore.client import Config
from dotenv import load_dotenv
from faker import Faker
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

load_dotenv()

MERCHANTS_PRODUCTS = [
    ("M001", "P001", 189.99, "electronics"),
    ("M001", "P002", 349.50, "electronics"),
    ("M002", "P003", 94.00, "fashion"),
    ("M002", "P004", 145.00, "fashion"),
    ("M003", "P005", 58.25, "groceries"),
    ("M003", "P006", 28.50, "groceries"),
    ("M004", "P007", 64.00, "home"),
    ("M004", "P008", 219.00, "home"),
    ("M005", "P009", 76.00, "beauty"),
    ("M006", "P010", 159.00, "sports"),
    ("M007", "P011", 49.99, "books"),
    ("M008", "P012", 129.00, "electronics"),
]

SEARCH_TERMS = [
    "wireless headphones",
    "running shoes",
    "air purifier",
    "coffee beans",
    "wool sweater",
    "mechanical keyboard",
    "desk lamp",
    "4k monitor",
    "data engineering book",
    "serum kit",
]

START_DATE = datetime(2026, 8, 1, 0, 0, 0, tzinfo=timezone.utc)
PROMO_DATE = datetime(2026, 9, 15, 0, 0, 0, tzinfo=timezone.utc)
END_DATE = datetime(2026, 10, 31, 23, 59, 59, tzinfo=timezone.utc)

TRUE_CAUSAL_LIFT_SPEND_USD = 18.0
TRUE_CAUSAL_LIFT_RETENTION = 0.08


def _sigmoid(x: np.ndarray | float) -> np.ndarray | float:
    return 1.0 / (1.0 + np.exp(-x))


def _s3_client():
    endpoint = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    if "minio:" in endpoint:
        endpoint = "http://localhost:9000"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "admin"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "password123"),
        region_name=os.getenv("AWS_REGION", "us-east-1"),
        config=Config(signature_version="s3v4"),
    )


def _ensure_bucket(s3, bucket: str) -> None:
    existing = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)


def _upload_jsonl(s3, bucket: str, key: str, lines: list[str]) -> int:
    payload = ("\n".join(lines) + "\n").encode("utf-8")
    s3.put_object(Bucket=bucket, Key=key, Body=io.BytesIO(payload))
    return len(payload)


def _ensure_kafka_topic(bootstrap_servers: str, topic: str, partitions: int = 3) -> None:
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers)
    try:
        admin.create_topics(
            [NewTopic(name=topic, num_partitions=partitions, replication_factor=1)]
        )
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def _synthetic_card(rng: random.Random) -> str:
    return f"4532-{rng.randint(1000,9999)}-{rng.randint(1000,9999)}-{rng.randint(1000,9999)}"


def _synthetic_ip(rng: random.Random) -> str:
    return f"10.{rng.randint(0,255)}.{rng.randint(0,255)}.{rng.randint(1,254)}"


def build_user_population(n_users: int, seed: int) -> list[dict]:
    np_rng = np.random.default_rng(seed)
    fake = Faker()
    Faker.seed(seed)

    eng = np_rng.normal(0.0, 1.0, size=n_users)
    prior_ft_prob = _sigmoid(-0.2 + 0.7 * eng)
    prior_fintech_active = np_rng.binomial(1, prior_ft_prob)
    device_tiers = np_rng.choice(["high", "mid", "low"], size=n_users, p=[0.35, 0.45, 0.20])
    tier_boost = np.where(device_tiers == "high", 0.35, np.where(device_tiers == "mid", 0.0, -0.35))

    # Selection bias: higher-engagement & prior FinTech users self-select into 2x loyalty promo
    treat_logit = -1.1 + 0.95 * eng + 0.85 * prior_fintech_active + 0.3 * tier_boost
    treated = np_rng.binomial(1, _sigmoid(treat_logit))

    users = []
    for idx in range(n_users):
        uid = f"U{idx + 1:05d}"
        uname = f"user_{idx + 1:05d}"
        users.append(
            {
                "ecosystem_user_id": uid,
                "email": f"{uname}@example-ocean.com",
                "phone": f"+1-555-{100 + (idx // 10000):03d}-{idx % 10000:04d}",
                "ip": _synthetic_ip(random.Random(seed + idx)),
                "card_number": _synthetic_card(random.Random(seed + idx * 7)),
                "device_tier": str(device_tiers[idx]),
                "device_type": "ios" if device_tiers[idx] == "high" else ("android" if idx % 2 == 0 else "web"),
                "eng_score": float(eng[idx]),
                "prior_fintech_active": int(prior_fintech_active[idx]),
                "treated": int(treated[idx]),
                "region": fake.state_abbr(),
            }
        )
    return users


def generate_ecommerce_orders(
    users: list[dict], seed: int, duplicate_rate: float = 0.02, malformed_rate: float = 0.02
) -> tuple[list[str], dict]:
    np_rng = np.random.default_rng(seed + 101)
    rng = random.Random(seed + 101)
    lines: list[str] = []
    valid_orders: list[dict] = []

    pre_days = (PROMO_DATE - START_DATE).days
    post_days = (END_DATE - PROMO_DATE).days + 1
    order_seq = 1

    for u in users:
        eng = u["eng_score"]
        # Pre-period orders
        n_pre = int(max(1, np_rng.poisson(np.exp(1.25 + 0.45 * eng))))
        for _ in range(n_pre):
            dt = START_DATE + timedelta(
                days=rng.randint(0, pre_days - 1),
                hours=rng.randint(0, 23),
                minutes=rng.randint(0, 59),
                seconds=rng.randint(0, 59),
            )
            m_id, p_id, price, _ = rng.choice(MERCHANTS_PRODUCTS)
            qty = rng.choices([1, 2, 3], weights=[0.75, 0.18, 0.07])[0]
            amount = round(price * qty * rng.uniform(0.92, 1.05), 2)
            rec = {
                "order_id": f"ORD-{order_seq:07d}",
                "ecosystem_user_id": u["ecosystem_user_id"],
                "merchant_id": m_id,
                "product_id": p_id,
                "quantity": qty,
                "order_amount": amount,
                "order_status": rng.choices(["delivered", "shipped", "cancelled"], weights=[0.86, 0.09, 0.05])[0],
                "promo_code": None,
                "customer_email": u["email"],
                "customer_phone": u["phone"],
                "order_ts": dt.isoformat(),
                "fulfillment_ts": (dt + timedelta(hours=rng.randint(6, 72))).isoformat(),
                "updated_at": (dt + timedelta(hours=1)).isoformat(),
            }
            valid_orders.append(rec)
            order_seq += 1

        # Post-period orders (treated users receive at least one CAMP_LOYALTY_2X order)
        n_post = int(max(1 if u["treated"] == 1 else 0, np_rng.poisson(np.exp(1.25 + 0.45 * eng))))
        for j in range(n_post):
            day_offset = rng.randint(0, 7) if (u["treated"] == 1 and j == 0) else rng.randint(0, post_days - 1)
            dt = PROMO_DATE + timedelta(
                days=day_offset,
                hours=rng.randint(0, 23),
                minutes=rng.randint(0, 59),
                seconds=rng.randint(0, 59),
            )
            m_id, p_id, price, _ = rng.choice(MERCHANTS_PRODUCTS)
            qty = rng.choices([1, 2, 3], weights=[0.75, 0.18, 0.07])[0]
            amount = round(max(55.0, price * qty) if (u["treated"] == 1 and j == 0) else price * qty * rng.uniform(0.92, 1.05), 2)
            promo_code = "CAMP_LOYALTY_2X" if (u["treated"] == 1 and (j == 0 or rng.random() < 0.6)) else None
            rec = {
                "order_id": f"ORD-{order_seq:07d}",
                "ecosystem_user_id": u["ecosystem_user_id"],
                "merchant_id": m_id,
                "product_id": p_id,
                "quantity": qty,
                "order_amount": amount,
                "order_status": "delivered" if j == 0 and u["treated"] == 1 else rng.choices(["delivered", "shipped", "cancelled"], weights=[0.86, 0.09, 0.05])[0],
                "promo_code": promo_code,
                "customer_email": u["email"],
                "customer_phone": u["phone"],
                "order_ts": dt.isoformat(),
                "fulfillment_ts": (dt + timedelta(hours=rng.randint(6, 72))).isoformat(),
                "updated_at": (dt + timedelta(hours=1)).isoformat(),
            }
            valid_orders.append(rec)
            order_seq += 1

    # Duplicate records with newer updated_at
    n_dups = int(len(valid_orders) * duplicate_rate)
    dup_records = []
    for sample in rng.sample(valid_orders, k=n_dups):
        dup = dict(sample)
        dt = datetime.fromisoformat(sample["updated_at"]) + timedelta(hours=4)
        dup["updated_at"] = dt.isoformat()
        dup["order_status"] = "delivered"
        dup_records.append(dup)

    # Malformed records
    n_malformed = int(len(valid_orders) * malformed_rate)
    malformed_lines: list[str] = []
    for k in range(n_malformed):
        kind = k % 3
        if kind == 0:
            malformed_lines.append('{"order_id": "BAD-JSON", "order_amount": ')
        elif kind == 1:
            malformed_lines.append(
                json.dumps(
                    {
                        "order_id": f"ORD-NEG-{k}",
                        "ecosystem_user_id": "U00001",
                        "merchant_id": "M001",
                        "product_id": "P001",
                        "quantity": 1,
                        "order_amount": -42.50,
                        "order_status": "delivered",
                        "promo_code": None,
                        "customer_email": "bad@example.com",
                        "customer_phone": "+1-555-000-0000",
                        "order_ts": "2026-09-10T10:00:00+00:00",
                        "fulfillment_ts": "2026-09-11T10:00:00+00:00",
                        "updated_at": "2026-09-10T11:00:00+00:00",
                    }
                )
            )
        else:
            malformed_lines.append(
                json.dumps(
                    {
                        "order_id": None,
                        "ecosystem_user_id": "U00002",
                        "merchant_id": "M002",
                        "product_id": "P003",
                        "quantity": 1,
                        "order_amount": 25.00,
                        "order_status": "delivered",
                        "promo_code": None,
                        "customer_email": "nullid@example.com",
                        "customer_phone": "+1-555-000-0001",
                        "order_ts": "2026-09-10T10:00:00+00:00",
                        "fulfillment_ts": "2026-09-11T10:00:00+00:00",
                        "updated_at": "2026-09-10T11:00:00+00:00",
                    }
                )
            )

    for rec in valid_orders + dup_records:
        lines.append(json.dumps(rec))
    lines.extend(malformed_lines)
    rng.shuffle(lines)

    stats = {
        "valid_unique": len(valid_orders),
        "duplicates_injected": n_dups,
        "malformed_injected": n_malformed,
        "total_emitted": len(lines),
    }
    return lines, stats


def generate_fintech_loyalty(
    users: list[dict], seed: int, duplicate_rate: float = 0.02, malformed_rate: float = 0.02
) -> tuple[list[str], dict]:
    """Generate FinTech & Loyalty CDC events with clean parallel trends + exact causal lift."""
    np_rng = np.random.default_rng(seed + 202)
    rng = random.Random(seed + 202)
    valid_records: list[dict] = []
    txn_seq = 1

    # 13 weeks total: weeks 0..5 = pre-period (Aug 1..Sep 14), weeks 6..12 = post-period (Sep 15..Oct 31)
    # Period level outcomes constructed cleanly per user so pre-trends are strictly parallel
    for u in users:
        eng = u["eng_score"]
        prior_ft = u["prior_fintech_active"]
        treated = u["treated"]

        # Pre & post retention probabilities (parallel in log-odds/probability except treatment lift)
        base_ret_prob = float(np.clip(0.36 + 0.14 * np.tanh(eng) + 0.24 * prior_ft, 0.08, 0.86))
        pre_active = int(np_rng.binomial(1, base_ret_prob))
        post_ret_prob = float(np.clip(base_ret_prob + 0.02 + (TRUE_CAUSAL_LIFT_RETENTION if treated else 0.0), 0.08, 0.96))
        post_active = int(np_rng.binomial(1, post_ret_prob))

        # Expected spend conditional on covariates (selection bias) + parallel time shift (+2.0) + treatment lift (+18.0)
        base_user_spend = max(12.0, 42.0 + 18.0 * eng + 28.0 * prior_ft)

        # Pre-period card spend distributed over weeks 0..5
        if pre_active:
            total_pre_spend = max(8.0, float(np_rng.normal(base_user_spend, 10.0)))
            n_pre_txns = rng.randint(2, 4)
            splits = np_rng.dirichlet(np.ones(n_pre_txns)) * total_pre_spend
            for amt in splits:
                wk = rng.randint(0, 5)
                dt = START_DATE + timedelta(
                    days=wk * 7 + rng.randint(0, 6),
                    hours=rng.randint(0, 23),
                    minutes=rng.randint(0, 59),
                )
                if dt >= PROMO_DATE:
                    dt = PROMO_DATE - timedelta(hours=rng.randint(1, 24))
                valid_records.append(
                    {
                        "txn_id": f"FTX-{txn_seq:07d}",
                        "ecosystem_user_id": u["ecosystem_user_id"],
                        "event_type": "card_payment",
                        "points_delta": int(round(amt * 0.5)),
                        "fintech_spend_usd": round(float(amt), 2),
                        "campaign_id": None,
                        "raw_card_number": u["card_number"],
                        "customer_email": u["email"],
                        "cdc_op": "INSERT",
                        "event_ts": dt.isoformat(),
                        "updated_at": (dt + timedelta(minutes=5)).isoformat(),
                    }
                )
                txn_seq += 1

        # Post-period card spend distributed over weeks 6..12
        # Add +$18.00 causal lift across the treated cohort unconditionally (delivered via card payments)
        if post_active:
            # Calibrate unconditional spend directly so E[Y_post|treated] - E[Y_post|control] - pre_diff == +18.0
            # Note: E[Y] = P(active)*E[Y|active]. We want E[Y_post(1) - Y_post(0)] = +18.0.
            # Set target conditional spend = (pre_expected_uncond + 2.0 + 18.0*treated) / post_ret_prob
            pre_expected_uncond = base_ret_prob * base_user_spend
            target_post_uncond = pre_expected_uncond + 2.0 + (TRUE_CAUSAL_LIFT_SPEND_USD if treated else 0.0)
            cond_mean = target_post_uncond / max(post_ret_prob, 0.15)
            total_post_spend = max(8.0, float(np_rng.normal(cond_mean, 10.0)))
            n_post_txns = rng.randint(2, 4)
            splits = np_rng.dirichlet(np.ones(n_post_txns)) * total_post_spend
            for amt in splits:
                wk = rng.randint(6, 12)
                dt = START_DATE + timedelta(
                    days=min(91, wk * 7 + rng.randint(0, 6)),
                    hours=rng.randint(0, 23),
                    minutes=rng.randint(0, 59),
                )
                if dt < PROMO_DATE:
                    dt = PROMO_DATE + timedelta(hours=rng.randint(1, 24))
                valid_records.append(
                    {
                        "txn_id": f"FTX-{txn_seq:07d}",
                        "ecosystem_user_id": u["ecosystem_user_id"],
                        "event_type": "card_payment",
                        "points_delta": int(round(amt * (1.0 if treated else 0.5))),
                        "fintech_spend_usd": round(float(amt), 2),
                        "campaign_id": "CAMP_FALL_FINTECH" if (treated and rng.random() < 0.5) else None,
                        "raw_card_number": u["card_number"],
                        "customer_email": u["email"],
                        "cdc_op": "INSERT",
                        "event_ts": dt.isoformat(),
                        "updated_at": (dt + timedelta(minutes=5)).isoformat(),
                    }
                )
                txn_seq += 1

        # Add baseline loyalty point accruals & redemptions (0 fintech_spend_usd)
        for _ in range(rng.randint(2, 5)):
            dt = START_DATE + timedelta(days=rng.randint(0, 91), hours=rng.randint(0, 23))
            is_redeem = rng.random() < 0.25
            valid_records.append(
                {
                    "txn_id": f"FTX-{txn_seq:07d}",
                    "ecosystem_user_id": u["ecosystem_user_id"],
                    "event_type": "points_redemption" if is_redeem else "points_accrual",
                    "points_delta": -rng.randint(100, 400) if is_redeem else rng.randint(50, 300),
                    "fintech_spend_usd": 0.0,
                    "campaign_id": "CAMP_LOYALTY_2X" if (treated and dt >= PROMO_DATE and not is_redeem) else None,
                    "raw_card_number": u["card_number"],
                    "customer_email": u["email"],
                    "cdc_op": "INSERT",
                    "event_ts": dt.isoformat(),
                    "updated_at": (dt + timedelta(minutes=2)).isoformat(),
                }
            )
            txn_seq += 1

        if treated:
            grant_dt = PROMO_DATE + timedelta(hours=rng.randint(1, 48))
            valid_records.append(
                {
                    "txn_id": f"FTX-{txn_seq:07d}",
                    "ecosystem_user_id": u["ecosystem_user_id"],
                    "event_type": "promo_grant",
                    "points_delta": 500,
                    "fintech_spend_usd": 0.0,
                    "campaign_id": "CAMP_LOYALTY_2X",
                    "raw_card_number": u["card_number"],
                    "customer_email": u["email"],
                    "cdc_op": "INSERT",
                    "event_ts": grant_dt.isoformat(),
                    "updated_at": (grant_dt + timedelta(minutes=1)).isoformat(),
                }
            )
            txn_seq += 1

    # CDC UPDATE duplicates
    n_dups = int(len(valid_records) * duplicate_rate)
    dup_records = []
    for sample in rng.sample(valid_records, k=n_dups):
        dup = dict(sample)
        dt = datetime.fromisoformat(sample["updated_at"]) + timedelta(hours=2)
        dup["cdc_op"] = "UPDATE"
        dup["updated_at"] = dt.isoformat()
        dup_records.append(dup)

    # Malformed records
    n_malformed = int(len(valid_records) * malformed_rate)
    malformed_lines: list[str] = []
    for k in range(n_malformed):
        if k % 2 == 0:
            malformed_lines.append('{"txn_id": "FTX-CORRUPT", "points_delta": ')
        else:
            malformed_lines.append(
                json.dumps(
                    {
                        "txn_id": None,
                        "ecosystem_user_id": "U00005",
                        "event_type": "unknown_op",
                        "points_delta": 10,
                        "fintech_spend_usd": -5.0,
                        "campaign_id": None,
                        "raw_card_number": "0000-0000-0000-0000",
                        "customer_email": "badftx@example.com",
                        "cdc_op": "INSERT",
                        "event_ts": "2026-09-20T12:00:00+00:00",
                        "updated_at": "2026-09-20T12:05:00+00:00",
                    }
                )
            )

    lines = [json.dumps(r) for r in valid_records + dup_records] + malformed_lines
    rng.shuffle(lines)
    stats = {
        "valid_unique": len(valid_records),
        "duplicates_injected": n_dups,
        "malformed_injected": n_malformed,
        "total_emitted": len(lines),
    }
    return lines, stats


def generate_clickstream_events(
    users: list[dict],
    seed: int,
    target_valid_events: int = 28500,
    malformed_rate: float = 0.05,
    late_event_rate: float = 0.08,
    schema_drift_after: float = 0.60,
) -> tuple[list[str], dict]:
    """Generate streaming clickstream payloads with configurable malformed rate,
    late arrivals, and unplanned mid-stream schema evolution.
    """
    rng = random.Random(seed + 303)
    np_rng = np.random.default_rng(seed + 303)

    # Weighted by user engagement so clickstream features correlate realistically
    weights = np.array([float(np.exp(0.4 * u["eng_score"])) for u in users])
    weights /= weights.sum()
    chosen_indices = np_rng.choice(len(users), size=target_valid_events, p=weights)

    valid_payloads: list[dict] = []
    drift_count = 0
    late_count = 0
    drift_start_idx = int(target_valid_events * schema_drift_after)
    total_days = (END_DATE - START_DATE).days

    for i, u_idx in enumerate(chosen_indices):
        u = users[int(u_idx)]
        dt = START_DATE + timedelta(
            days=rng.randint(0, total_days),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
            seconds=rng.randint(0, 59),
        )
        is_late = rng.random() < late_event_rate
        if is_late:
            late_count += 1
            dt = max(START_DATE, dt - timedelta(hours=rng.randint(4, 48)))

        ev_type = rng.choices(
            ["page_view", "search", "add_to_cart", "checkout_start"],
            weights=[0.55, 0.22, 0.16, 0.07],
        )[0]
        _, p_id, _, _ = rng.choice(MERCHANTS_PRODUCTS)
        sess_hash = hashlib.md5(f"{u['ecosystem_user_id']}-{dt.date()}".encode()).hexdigest()[:12]
        ev = {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
            "ecosystem_user_id": u["ecosystem_user_id"],
            "session_id": f"SES-{sess_hash}",
            "event_type": ev_type,
            "product_id": p_id if ev_type != "search" else None,
            "search_query": rng.choice(SEARCH_TERMS) if ev_type == "search" else None,
            "event_ts": dt.isoformat(),
            "customer_ip": u["ip"],
            "user_email": u["email"],
            "device_type": u["device_type"],
        }
        # Mid-stream unplanned schema evolution
        if i >= drift_start_idx:
            drift_count += 1
            ev["device_os_version"] = (
                rng.choice(["iOS 19.2", "iOS 19.3"])
                if u["device_type"] == "ios"
                else (rng.choice(["Android 15", "Android 16"]) if u["device_type"] == "android" else "ChromeOS/Web")
            )
            ev["app_build_number"] = rng.randint(4100, 4399)

        valid_payloads.append(ev)

    # Inject exact malformed rate of total stream
    # If malformed_rate = m, total = V / (1 - m) => M = round(V * m / (1 - m))
    n_malformed = int(round(target_valid_events * malformed_rate / max(1e-6, 1.0 - malformed_rate)))
    total_stream = target_valid_events + n_malformed
    malformed_positions = set(rng.sample(range(total_stream), k=n_malformed))

    stream_messages: list[str] = []
    v_iter = iter(valid_payloads)
    for pos in range(total_stream):
        if pos in malformed_positions:
            kind = pos % 3
            if kind == 0:
                stream_messages.append('{"event_id": "corrupt-json", "event_type": ')
            elif kind == 1:
                stream_messages.append(
                    json.dumps(
                        {
                            "event_id": None,
                            "ecosystem_user_id": "U00010",
                            "session_id": "SES-BAD",
                            "event_type": "page_view",
                            "event_ts": "2026-09-15T10:00:00+00:00",
                            "customer_ip": "10.0.0.1",
                            "user_email": "bad@example.com",
                            "device_type": "web",
                        }
                    )
                )
            else:
                stream_messages.append(
                    json.dumps(
                        {
                            "event_id": str(uuid.uuid4()),
                            "ecosystem_user_id": None,
                            "session_id": "SES-NOUSER",
                            "event_type": "page_view",
                            "event_ts": "not-a-timestamp",
                            "customer_ip": "10.0.0.2",
                            "user_email": "bad2@example.com",
                            "device_type": "web",
                        }
                    )
                )
        else:
            stream_messages.append(json.dumps(next(v_iter)))

    stats = {
        "valid_events": len(valid_payloads),
        "malformed_injected": n_malformed,
        "malformed_rate_actual": round(n_malformed / total_stream, 4),
        "late_events": late_count,
        "schema_drifted_events": drift_count,
        "total_emitted": len(stream_messages),
    }
    return stream_messages, stats


def publish_to_kafka(messages: list[str], bootstrap_servers: str, topic: str) -> None:
    _ensure_kafka_topic(bootstrap_servers, topic, partitions=3)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: v.encode("utf-8"),
        acks="all",
        linger_ms=5,
        batch_size=65536,
    )
    for msg in messages:
        producer.send(topic, value=msg)
    producer.flush()
    producer.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic multi-domain data for Mini Data Ocean")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--users", type=int, default=2000)
    parser.add_argument("--clickstream-valid", type=int, default=28500)
    parser.add_argument("--malformed-rate", type=float, default=0.05)
    parser.add_argument("--late-event-rate", type=float, default=0.08)
    parser.add_argument("--schema-drift-after", type=float, default=0.60)
    parser.add_argument("--skip-kafka", action="store_true")
    parser.add_argument("--skip-s3", action="store_true")
    args = parser.parse_args()

    users = build_user_population(args.users, args.seed)
    ecom_lines, ecom_stats = generate_ecommerce_orders(users, args.seed)
    fintech_lines, fintech_stats = generate_fintech_loyalty(users, args.seed)
    click_msgs, click_stats = generate_clickstream_events(
        users,
        args.seed,
        target_valid_events=args.clickstream_valid,
        malformed_rate=args.malformed_rate,
        late_event_rate=args.late_event_rate,
        schema_drift_after=args.schema_drift_after,
    )

    if not args.skip_s3:
        s3 = _s3_client()
        for bucket in ("landing", "warehouse", "checkpoints"):
            _ensure_bucket(s3, bucket)
        _upload_jsonl(s3, "landing", "ecommerce_orders/batch_001.jsonl", ecom_lines)
        _upload_jsonl(s3, "landing", "fintech_loyalty/batch_001.jsonl", fintech_lines)

    if not args.skip_kafka:
        kafka_addr = os.getenv("KAFKA_EXTERNAL_SERVERS", "localhost:19092")
        publish_to_kafka(click_msgs, kafka_addr, "clickstream.events")

    manifest = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "seed": args.seed,
        "users_count": len(users),
        "true_causal_lift_spend_usd": TRUE_CAUSAL_LIFT_SPEND_USD,
        "true_causal_lift_retention": TRUE_CAUSAL_LIFT_RETENTION,
        "ecommerce_orders": ecom_stats,
        "fintech_loyalty": fintech_stats,
        "clickstream_events": click_stats,
    }
    manifest_path = Path("data/generator_manifest.json")
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2))
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
