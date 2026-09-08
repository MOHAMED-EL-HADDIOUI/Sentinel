"""Cloud provider plugins: interface + AWS/Azure/GCP stubs with real auth structure.

- AWS signs requests with real SigV4 (hmac/sha256, stdlib only); no boto.
- Azure/GCP use bearer tokens from env and hit the real ARM/Compute endpoints.
- All HTTP clients are built lazily inside methods so importing this module
  never touches a live cloud account.
"""

from __future__ import annotations

import datetime
import hashlib
import hmac
import os
import urllib.parse
from abc import ABC, abstractmethod
from typing import Any


class AuthError(RuntimeError):
    """Raised when credentials for a provider are missing/invalid."""


class UnknownProvider(KeyError):
    """Raised by :func:`get_provider` for unregistered provider names."""


class CloudProvider(ABC):
    @abstractmethod
    def list_compute(self) -> list[dict[str, Any]]:
        raise NotImplementedError

    @abstractmethod
    def list_databases(self) -> list[dict[str, Any]]:
        raise NotImplementedError

    @abstractmethod
    def resource_health(self, resource_id: str) -> dict[str, Any]:
        raise NotImplementedError


# ---------------------------------------------------------------- SigV4 ---


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def sign_v4(
    *,
    method: str,
    url: str,
    headers: dict[str, str],
    payload_hash: str,
    access_key: str,
    secret_key: str,
    region: str,
    service: str,
    timestamp: datetime.datetime | None = None,
) -> dict[str, str]:
    """Sign a request with AWS Signature Version 4; returns headers incl. Authorization.

    The ``Authorization`` header has the form::

        AWS4-HMAC-SHA256 Credential=AKID/date/region/service/aws4_request,
        SignedHeaders=host;x-amz-date, Signature=<64 hex chars>
    """
    now = timestamp or datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = now.strftime("%Y%m%d")

    parsed = urllib.parse.urlparse(url)
    host = parsed.netloc
    canonical_uri = urllib.parse.quote(parsed.path or "/", safe="/~")
    query_pairs = sorted(
        (k, v) for k, v in urllib.parse.parse_qsl(parsed.query, keep_blank_values=True)
    )
    canonical_qs = "&".join(
        f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}"
        for k, v in query_pairs
    )

    signed = {k.lower(): v.strip() for k, v in headers.items()}
    signed["host"] = host
    signed["x-amz-date"] = amz_date
    signed_names = sorted(signed)
    canonical_headers = "".join(f"{k}:{signed[k]}\n" for k in signed_names)

    canonical_request = "\n".join(
        [method.upper(), canonical_uri, canonical_qs, canonical_headers,
         ";".join(signed_names), payload_hash]
    )
    scope = f"{date_stamp}/{region}/{service}/aws4_request"
    string_to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, _sha256_hex(canonical_request.encode())]
    )

    k_date = _hmac(("AWS4" + secret_key).encode(), date_stamp)
    k_region = hmac.new(k_date, region.encode(), hashlib.sha256).digest()
    k_service = hmac.new(k_region, service.encode(), hashlib.sha256).digest()
    k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
    signature = hmac.new(k_signing, string_to_sign.encode(), hashlib.sha256).hexdigest()

    out = dict(headers)
    out["x-amz-date"] = amz_date
    out["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={';'.join(signed_names)}, Signature={signature}"
    )
    return out


# ----------------------------------------------------------------- AWS ---


class AwsProvider(CloudProvider):
    """EC2 + RDS via signed HTTPS (SigV4). Credentials from the environment."""

    def __init__(self, region: str | None = None) -> None:
        self.region = (
            region or os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"
        )
        self.access_key = os.environ.get("AWS_ACCESS_KEY_ID", "")
        self.secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY", "")

    def _creds(self) -> tuple[str, str]:
        if not self.access_key or not self.secret_key:
            raise AuthError(
                "missing AWS credentials (set AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY)"
            )
        return self.access_key, self.secret_key

    def signed_headers(
        self, method: str, url: str, body: str = "", service: str = "ec2",
        timestamp: datetime.datetime | None = None,
    ) -> dict[str, str]:
        access, secret = self._creds()
        return sign_v4(
            method=method,
            url=url,
            headers={"Content-Type": "application/x-www-form-urlencoded; charset=utf-8"},
            payload_hash=_sha256_hex(body.encode()),
            access_key=access,
            secret_key=secret,
            region=self.region,
            service=service,
            timestamp=timestamp,
        )

    def _post_query(
        self, host: str, service: str, params: dict[str, str]
    ) -> dict[str, Any]:
        try:
            import httpx  # lazy: importable without cloud access
        except ImportError as exc:
            raise RuntimeError("httpx is required for live AWS calls") from exc
        body = urllib.parse.urlencode(params)
        url = f"https://{host}/"
        headers = self.signed_headers("POST", url, body=body, service=service)
        with httpx.Client(timeout=10.0) as client:
            resp = client.post(url, content=body, headers=headers)
        resp.raise_for_status()
        return {"status": resp.status_code, "body": resp.text}

    def list_compute(self) -> list[dict[str, Any]]:
        self._creds()
        host = f"ec2.{self.region}.amazonaws.com"
        raw = self._post_query(
            host, "ec2",
            {"Action": "DescribeInstances", "Version": "2016-11-15"},
        )
        return [{"provider": "aws", "raw": raw}]

    def list_databases(self) -> list[dict[str, Any]]:
        self._creds()
        host = f"rds.{self.region}.amazonaws.com"
        raw = self._post_query(
            host, "rds",
            {"Action": "DescribeDBInstances", "Version": "2014-10-31"},
        )
        return [{"provider": "aws", "raw": raw}]

    def resource_health(self, resource_id: str) -> dict[str, Any]:
        self._creds()
        return {"provider": "aws", "id": resource_id, "healthy": None, "detail": "unknown"}


# --------------------------------------------------------------- Azure ---


class AzureProvider(CloudProvider):
    """Azure ARM with bearer token from ``AZURE_TOKEN``."""

    def __init__(
        self,
        subscription_id: str | None = None,
        token: str | None = None,
    ) -> None:
        self.subscription_id = subscription_id or os.environ.get("AZURE_SUBSCRIPTION_ID", "")
        self.token = token if token is not None else os.environ.get("AZURE_TOKEN", "")

    def _auth(self) -> str:
        if not self.token:
            raise AuthError("missing Azure token (set AZURE_TOKEN)")
        return self.token

    def list_compute(self) -> list[dict[str, Any]]:
        token = self._auth()
        try:
            import httpx  # lazy
        except ImportError as exc:
            raise RuntimeError("httpx is required for live Azure calls") from exc
        url = (
            f"https://management.azure.com/subscriptions/{self.subscription_id}"
            "/providers/Microsoft.Compute/virtualMachines?api-version=2024-03-01"
        )
        with httpx.Client(timeout=10.0) as client:
            resp = client.get(url, headers={"Authorization": f"Bearer {token}"})
        resp.raise_for_status()
        return resp.json().get("value", [])

    def list_databases(self) -> list[dict[str, Any]]:
        token = self._auth()
        try:
            import httpx  # lazy
        except ImportError as exc:
            raise RuntimeError("httpx is required for live Azure calls") from exc
        url = (
            f"https://management.azure.com/subscriptions/{self.subscription_id}"
            "/providers/Microsoft.DBforPostgreSQL/servers?api-version=2017-12-01"
        )
        with httpx.Client(timeout=10.0) as client:
            resp = client.get(url, headers={"Authorization": f"Bearer {token}"})
        resp.raise_for_status()
        return resp.json().get("value", [])

    def resource_health(self, resource_id: str) -> dict[str, Any]:
        self._auth()
        return {"provider": "azure", "id": resource_id, "healthy": None, "detail": "unknown"}


# ----------------------------------------------------------------- GCP ---


class GcpProvider(CloudProvider):
    """GCP Compute with bearer token from ``GCP_TOKEN``."""

    def __init__(self, project: str | None = None, token: str | None = None) -> None:
        self.project = project or os.environ.get("GCP_PROJECT", "")
        self.token = token if token is not None else os.environ.get("GCP_TOKEN", "")

    def _auth(self) -> str:
        if not self.token:
            raise AuthError("missing GCP token (set GCP_TOKEN)")
        return self.token

    def list_compute(self) -> list[dict[str, Any]]:
        token = self._auth()
        try:
            import httpx  # lazy
        except ImportError as exc:
            raise RuntimeError("httpx is required for live GCP calls") from exc
        url = (
            f"https://compute.googleapis.com/compute/v1/projects/{self.project}"
            "/aggregated/instances"
        )
        with httpx.Client(timeout=10.0) as client:
            resp = client.get(url, headers={"Authorization": f"Bearer {token}"})
        resp.raise_for_status()
        return [resp.json()]

    def list_databases(self) -> list[dict[str, Any]]:
        token = self._auth()
        try:
            import httpx  # lazy
        except ImportError as exc:
            raise RuntimeError("httpx is required for live GCP calls") from exc
        url = f"https://sqladmin.googleapis.com/v1/projects/{self.project}/instances"
        with httpx.Client(timeout=10.0) as client:
            resp = client.get(url, headers={"Authorization": f"Bearer {token}"})
        resp.raise_for_status()
        return resp.json().get("items", [])

    def resource_health(self, resource_id: str) -> dict[str, Any]:
        self._auth()
        return {"provider": "gcp", "id": resource_id, "healthy": None, "detail": "unknown"}


_REGISTRY: dict[str, type[CloudProvider]] = {
    "aws": AwsProvider,
    "azure": AzureProvider,
    "gcp": GcpProvider,
}


def get_provider(name: str, **kwargs: Any) -> CloudProvider:
    """Return a provider instance; raises :class:`UnknownProvider` otherwise."""
    cls = _REGISTRY.get(name.lower())
    if cls is None:
        raise UnknownProvider(f"unknown cloud provider: {name!r}")
    return cls(**kwargs)  # type: ignore[call-arg]
