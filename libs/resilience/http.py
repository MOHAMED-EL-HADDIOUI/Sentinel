"""Resilient httpx wrapper: request IDs, timeouts, safe retry, breaker, limiter.

- Every call gets an ``x-request-id`` header (uuid4 hex, unless the caller
  supplied one) for end-to-end tracing.
- Exactly 1 retry on :class:`httpx.TimeoutException`, and ONLY when the
  request is safe to replay: idempotent method (GET/HEAD/OPTIONS) or an
  explicit idempotency-key header. POST/PUT/PATCH/DELETE without that
  header fail fast after one attempt (see ``libs/resilience/retry.py``
  idempotency contract).
- Optional :class:`CircuitBreaker` (transport exceptions trip it) and
  :class:`RateLimiter` (denials raise 429-style ``RATE_LIMITED``).
- Failures surface as :class:`ResilientHTTPError` with a structured
  ``{code, message, retryable}`` dict via :meth:`to_dict`.
"""
from __future__ import annotations

import uuid

import httpx

try:  # package import style: libs.resilience.breaker
    from libs.resilience.breaker import CircuitOpen
except ImportError:  # pragma: no cover - direct package / file-load styles
    try:
        from .breaker import CircuitOpen
    except ImportError:
        import importlib.util as _ilu
        import pathlib as _pl

        _spec = _ilu.spec_from_file_location(
            "resilience_breaker_fallback",
            _pl.Path(__file__).with_name("breaker.py"),
        )
        _mod = _ilu.module_from_spec(_spec)
        _spec.loader.exec_module(_mod)
        CircuitOpen = _mod.CircuitOpen

IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})
DEFAULT_IDEMPOTENCY_HEADER = "idempotency-key"


class ResilientHTTPError(Exception):
    """Structured outbound-HTTP failure."""

    def __init__(self, code: str, message: str, retryable: bool, *,
                 retry_after_s: float | None = None,
                 request_id: str | None = None,
                 status_code: int | None = None):
        self.code = code
        self.message = message
        self.retryable = retryable
        self.retry_after_s = retry_after_s
        self.request_id = request_id
        self.status_code = status_code
        super().__init__(f"[{code}] {message}")

    def to_dict(self) -> dict:
        d: dict = {"code": self.code, "message": self.message,
                   "retryable": self.retryable}
        if self.retry_after_s is not None:
            d["retry_after_s"] = self.retry_after_s
            d["retry_after"] = self.retry_after_s
        if self.request_id is not None:
            d["request_id"] = self.request_id
        if self.status_code is not None:
            d["status_code"] = self.status_code
        return d


class ResilientClient:
    def __init__(self, base_url: str, timeout: float = 10.0, breaker=None,
                 limiter=None, client: httpx.Client | None = None,
                 limit_key: str = "http-outbound",
                 idempotency_key_header: str = DEFAULT_IDEMPOTENCY_HEADER):
        self.base_url = base_url
        self.timeout = timeout
        self._breaker = breaker
        self._limiter = limiter
        self._limit_key = limit_key
        self._idem_header = idempotency_key_header.lower()
        self._client = client or httpx.Client(base_url=base_url, timeout=timeout)
        self._owns_client = client is None

    def _headers(self, headers, request_id: str | None) -> tuple[dict, str]:
        hdrs = dict(headers or {})
        lowered = {k.lower() for k in hdrs}
        rid = request_id or hdrs.get("x-request-id") or hdrs.get("X-Request-Id") \
            or uuid.uuid4().hex
        if "x-request-id" not in lowered:
            hdrs["x-request-id"] = rid
        else:
            for k in list(hdrs):
                if k.lower() == "x-request-id":
                    rid = hdrs[k]
        return hdrs, rid

    def _is_replay_safe(self, method: str, headers: dict) -> bool:
        if method.upper() == "GET":
            return True
        return any(k.lower() == self._idem_header for k in headers)

    def request(self, method: str, path: str, *, json=None,
                idempotency_key: str | None = None, headers=None,
                limit_key: str | None = None, request_id: str | None = None,
                raise_for_status: bool = False, **kwargs) -> httpx.Response:
        headers = dict(headers or {})
        if idempotency_key is not None and not any(
                k.lower() == self._idem_header for k in headers):
            headers[self._idem_header] = idempotency_key
        if json is not None and "json" not in kwargs:
            kwargs["json"] = json
        hdrs, rid = self._headers(headers, request_id)
        if self._limiter is not None:
            ok, retry_after = self._limiter.allow(limit_key or self._limit_key)
            if not ok:
                raise ResilientHTTPError(
                    "RATE_LIMITED",
                    f"rate limit exceeded; retry after {retry_after:.3f}s",
                    True, retry_after_s=retry_after, request_id=rid,
                    status_code=429,
                )
        attempts = 2 if self._is_replay_safe(method, hdrs) else 1

        def do() -> httpx.Response:
            last: Exception | None = None
            for _ in range(attempts):
                try:
                    return self._client.request(method, path, headers=hdrs,
                                                timeout=self.timeout, **kwargs)
                except httpx.TimeoutException as exc:
                    last = exc
                    continue
            raise ResilientHTTPError(
                "TIMEOUT", f"{method.upper()} {path} timed out: {last}",
                True, request_id=rid,
            )

        try:
            resp = self._breaker.call(do) if self._breaker is not None else do()
        except ResilientHTTPError:
            raise
        except CircuitOpen as exc:
            raise ResilientHTTPError(
                "CIRCUIT_OPEN", f"circuit '{exc.name}' is {exc.state}",
                True, request_id=rid,
            ) from exc
        except httpx.ConnectError as exc:
            raise ResilientHTTPError(
                "CONNECT_ERROR", f"{method.upper()} {path} connect failed: {exc}",
                True, request_id=rid,
            ) from exc
        except httpx.HTTPError as exc:
            raise ResilientHTTPError(
                "HTTP_ERROR", f"{method.upper()} {path} failed: {exc}",
                True, request_id=rid,
            ) from exc
        if raise_for_status and resp.status_code >= 400:
            retryable = resp.status_code == 429 or resp.status_code >= 500
            raise ResilientHTTPError(
                "HTTP_STATUS", f"{method.upper()} {path} -> {resp.status_code}",
                retryable, request_id=rid, status_code=resp.status_code,
            )
        return resp

    def get(self, path: str, **kw) -> httpx.Response:
        return self.request("GET", path, **kw)

    def head(self, path: str, **kw) -> httpx.Response:
        return self.request("HEAD", path, **kw)

    def options(self, path: str, **kw) -> httpx.Response:
        return self.request("OPTIONS", path, **kw)

    def post(self, path: str, **kw) -> httpx.Response:
        return self.request("POST", path, **kw)

    def put(self, path: str, **kw) -> httpx.Response:
        return self.request("PUT", path, **kw)

    def patch(self, path: str, **kw) -> httpx.Response:
        return self.request("PATCH", path, **kw)

    def delete(self, path: str, **kw) -> httpx.Response:
        return self.request("DELETE", path, **kw)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()
