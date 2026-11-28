"""Unidirectional HTTP client protocol & implementation for mock_supplier (guard/client.py).

Architectural boundary (SPEC.md §一):
- `guard` (Layer 3) must NEVER import `agent` (Layer 2) or `mock_supplier` (Layer 1).
- All communication from `guard` to `mock_supplier` strictly traverses HTTP via `SupplierClient`.
- Network timeouts and transport failures are mapped to structured error dicts so the
  idempotency/reconciliation FSM never leaks unhandled exceptions or strands `IN_FLIGHT` locks.
"""

from __future__ import annotations

import threading
from typing import Any, Protocol, runtime_checkable
from urllib.parse import quote

import httpx


@runtime_checkable
class SupplierClient(Protocol):
    """Minimal HTTP contract that all guard layers depend on (strictly unidirectional)."""

    run_id: str

    def list_items(self, q: str | None = None) -> dict[str, Any]: ...

    def preview_order(self, sku: str, qty: int) -> dict[str, Any]: ...

    def submit_order(
        self,
        sku: str,
        qty: int,
        client_ref: str,
        preview_token: str | None = None,
    ) -> dict[str, Any]: ...

    def lookup_order_by_ref(self, client_ref: str) -> dict[str, Any]: ...

    def release_preview(self, preview_token: str, *, run_id: str | None = None) -> dict[str, Any]: ...


class HttpSupplierClient:
    """Thread-safe httpx client for mock_supplier (port 8001).

    Features:
    - Monotonic thread-safe `X-Call-Seq` header for deterministic Chaos replay.
    - URL-encoding of path parameters (`client_ref`, `preview_token`).
    - Explicit `run_id` propagation on `release_preview` for sandbox isolation.
    - Converts `httpx.TimeoutException` and `httpx.RequestError` into structured
      uncertain-timeout responses instead of crashing the caller or stranding locks.
    """

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8001",
        run_id: str = "demo",
        task_id: str = "step2-demo",
        run_idx: int = 0,
        timeout: float = 10.0,
        client: httpx.Client | None = None,
    ) -> None:
        self.run_id = run_id
        self.task_id = task_id
        self.run_idx = run_idx
        self._call_seq = 0
        self._seq_lock = threading.Lock()
        self._owns_client = client is None
        self._client = client or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def _next_headers(self) -> dict[str, str]:
        with self._seq_lock:
            self._call_seq += 1
            seq = self._call_seq
        return {
            "X-Task-Id": self.task_id,
            "X-Run-Idx": str(self.run_idx),
            "X-Call-Seq": str(seq),
        }

    def _parse(self, resp: httpx.Response) -> dict[str, Any]:
        """Convert HTTP response into a normalized dictionary without leaking internal chaos tags."""
        if resp.status_code == 504:
            return {
                "ok": False,
                "status_code": 504,
                "error": "504 Gateway Timeout: upstream server did not respond in time",
            }
        if resp.status_code == 503:
            return {
                "ok": False,
                "status_code": 503,
                "error": "503 Service Unavailable: upstream service is temporarily unavailable",
            }
        if resp.content:
            try:
                body: Any = resp.json()
            except ValueError:
                body = {"raw": resp.text}
        else:
            body = {}
        if resp.is_success:
            return {"ok": True, "status_code": resp.status_code, "data": body}
        return {"ok": False, "status_code": resp.status_code, "error": body}

    def _request(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        headers = self._next_headers()
        if "headers" in kwargs and kwargs["headers"]:
            headers.update(kwargs.pop("headers"))
        try:
            resp = self._client.request(method, path, headers=headers, **kwargs)
        except httpx.TimeoutException as exc:
            return {
                "ok": False,
                "status_code": 504,
                "uncertain": True,
                "error": f"504 Network Timeout: {exc}",
            }
        except httpx.RequestError as exc:
            return {
                "ok": False,
                "status_code": 503,
                "uncertain": True,
                "error": f"503 Network RequestError: {exc}",
            }
        return self._parse(resp)

    def list_items(self, q: str | None = None) -> dict[str, Any]:
        """READ: query product catalog, live prices, and available stock."""
        params: dict[str, str] = {"run_id": self.run_id}
        if q is not None:
            params["q"] = q
        return self._request("GET", "/items", params=params)

    def preview_order(self, sku: str, qty: int) -> dict[str, Any]:
        """STAGING: reserve stock and obtain a quoted preview_token."""
        json_data = {"run_id": self.run_id, "sku": sku, "qty": qty}
        return self._request("POST", "/preview", json=json_data)

    def submit_order(
        self,
        sku: str,
        qty: int,
        client_ref: str,
        preview_token: str | None = None,
    ) -> dict[str, Any]:
        """COMMIT: submit order and charge wallet."""
        json_data = {
            "run_id": self.run_id,
            "client_ref": client_ref,
            "sku": sku,
            "qty": qty,
            "preview_token": preview_token,
        }
        return self._request("POST", "/orders", json=json_data)

    def lookup_order_by_ref(self, client_ref: str) -> dict[str, Any]:
        """READ (guard reconciliation): look up orders by client_ref under current run_id."""
        encoded_ref = quote(client_ref, safe="")
        return self._request("GET", f"/orders/by-ref/{encoded_ref}", params={"run_id": self.run_id})

    def release_preview(self, preview_token: str, *, run_id: str | None = None) -> dict[str, Any]:
        """COMPENSATION (guard Saga rollback): release locked preview stock."""
        encoded_token = quote(preview_token, safe="")
        target_run_id = run_id or self.run_id
        return self._request(
            "POST",
            f"/preview/{encoded_token}/release",
            params={"run_id": target_run_id},
        )
