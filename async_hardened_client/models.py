"""Core data models for requests and responses."""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from dataclasses import dataclass, field
from typing import Any


# Lowercase names of headers that must never be written to disk.
SENSITIVE_HEADERS = frozenset(
    {"authorization", "proxy-authorization", "cookie", "x-api-key", "x-auth-token"}
)


def _stable_dump(value: Any) -> str:
    """JSON-encode a value with sorted keys so the same payload always hashes
    to the same string regardless of dict insertion order.
    """
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


@dataclass(frozen=True)
class Request:
    """An immutable description of an HTTP request.

    `idempotency_key` is the canonical hash used by the deduplication layer
    and as the persistent storage primary lookup key. Two requests with the
    same method, URL, params, headers, and body share an idempotency key and
    resolve once. Headers are included so that callers with different
    credentials never receive each other's response.

    Credential headers are never written to disk. A request loaded from
    storage lists the ones it lost in `redacted_headers`, and keeps its
    original key in `stored_key` because the key can't be recomputed.
    """

    method: str
    url: str
    headers: dict[str, str] = field(default_factory=dict)
    params: dict[str, Any] = field(default_factory=dict)
    body: Any | None = None
    priority: int = 0
    request_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    created_at: float = field(default_factory=time.time)
    redacted_headers: tuple[str, ...] = ()
    stored_key: str | None = None

    @property
    def idempotency_key(self) -> str:
        if self.stored_key is not None:
            return self.stored_key
        payload = {
            "method": self.method.upper(),
            "url": self.url,
            "params": self.params,
            "headers": sorted((k.lower(), v) for k, v in self.headers.items()),
            "body": self.body,
        }
        digest = hashlib.sha256(_stable_dump(payload).encode("utf-8")).hexdigest()
        return digest

    def to_storage(self, sensitive_headers: frozenset[str] = SENSITIVE_HEADERS) -> dict[str, Any]:
        """Serialize to a JSON-friendly dict, leaving out credential headers."""
        redacted = {k for k in self.headers if k.lower() in sensitive_headers}
        return {
            "method": self.method,
            "url": self.url,
            "headers": {k: v for k, v in self.headers.items() if k not in redacted},
            "redacted_headers": sorted(redacted | set(self.redacted_headers)),
            "params": self.params,
            "body": self.body,
            "priority": self.priority,
            "request_id": self.request_id,
            "created_at": self.created_at,
        }

    @classmethod
    def from_storage(cls, data: dict[str, Any], *, key: str | None = None) -> Request:
        return cls(
            method=data["method"],
            url=data["url"],
            headers=data.get("headers", {}) or {},
            params=data.get("params", {}) or {},
            body=data.get("body"),
            priority=data.get("priority", 0),
            request_id=data.get("request_id", uuid.uuid4().hex),
            created_at=data.get("created_at", time.time()),
            redacted_headers=tuple(data.get("redacted_headers", ())),
            stored_key=key,
        )


@dataclass(frozen=True)
class Response:
    """Result of an executed request.

    `error` is set only on terminal non-retryable failure. A successful
    response has `status_code` set and `error` empty; a request that landed
    in the dead-letter queue surfaces here as an exception, not a Response.
    """

    status_code: int
    data: Any
    headers: dict[str, str] = field(default_factory=dict)
    error: str | None = None
    retries: int = 0
    request_id: str = ""
