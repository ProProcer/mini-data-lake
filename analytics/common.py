"""Shared Trino query helpers for analytics, benchmarks, and services."""

from __future__ import annotations

import os

import pandas as pd
import trino
from dotenv import load_dotenv

load_dotenv()


def get_trino_connection(catalog: str = "iceberg", schema: str = "gold"):
    host = os.getenv("TRINO_HOST", "localhost")
    if host == "trino" and os.getenv("RUNNING_IN_DOCKER", "0") != "1":
        host = "localhost"
    port = int(os.getenv("TRINO_PORT_HOST", "8085"))
    return trino.dbapi.connect(
        host=host,
        port=port,
        user=os.getenv("TRINO_USER", "analyst"),
        catalog=catalog,
        schema=schema,
    )


def query_trino_df(sql: str, catalog: str = "iceberg", schema: str = "gold") -> pd.DataFrame:
    with get_trino_connection(catalog=catalog, schema=schema) as conn:
        cur = conn.cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description] if cur.description else []
    return pd.DataFrame(rows, columns=cols)
