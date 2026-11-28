"""Lightweight HTTP client for the Apache Iceberg REST Catalog."""

from __future__ import annotations

import os
from typing import Any

import httpx

DEFAULT_NAMESPACES = ["bronze", "silver", "gold", "quarantine"]


class IcebergRestClient:
    """Client wrapping Iceberg REST Catalog v1 endpoints."""

    def __init__(self, base_url: str | None = None, timeout: float = 10.0):
        raw_url = base_url or os.getenv("ICEBERG_REST_URI", "http://localhost:8181")
        if "iceberg-rest:" in raw_url and os.getenv("RUNNING_IN_DOCKER", "0") != "1":
            raw_url = "http://localhost:8181"
        self.base_url = raw_url.rstrip("/")
        self.timeout = timeout

    def health(self) -> dict[str, Any]:
        with httpx.Client(timeout=self.timeout) as client:
            resp = client.get(f"{self.base_url}/v1/config")
            resp.raise_for_status()
            return resp.json()

    def list_namespaces(self) -> list[str]:
        with httpx.Client(timeout=self.timeout) as client:
            resp = client.get(f"{self.base_url}/v1/namespaces")
            resp.raise_for_status()
            return [".".join(ns) for ns in resp.json().get("namespaces", [])]

    def ensure_namespace(self, namespace: str) -> dict[str, Any]:
        with httpx.Client(timeout=self.timeout) as client:
            resp = client.post(
                f"{self.base_url}/v1/namespaces",
                json={"namespace": [namespace], "properties": {"owner": "mini-data-ocean"}},
            )
            if resp.status_code == 409:
                return {"namespace": namespace, "status": "exists"}
            resp.raise_for_status()
            return {"namespace": namespace, "status": "created"}

    def ensure_default_namespaces(self) -> list[dict[str, Any]]:
        return [self.ensure_namespace(ns) for ns in DEFAULT_NAMESPACES]

    def list_tables(self, namespace: str) -> list[str]:
        with httpx.Client(timeout=self.timeout) as client:
            resp = client.get(f"{self.base_url}/v1/namespaces/{namespace}/tables")
            if resp.status_code == 404:
                return []
            resp.raise_for_status()
            return [f"{namespace}.{t['name']}" for t in resp.json().get("identifiers", [])]

    def list_all_tables(self) -> dict[str, list[str]]:
        result: dict[str, list[str]] = {}
        for ns in self.list_namespaces():
            result[ns] = self.list_tables(ns)
        return result
