"""Pure types and canonical identity helpers for the experiment observation journal."""

import json
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from hashlib import sha256
from typing import Any
from uuid import NAMESPACE_URL, uuid5

type JsonObject = dict[str, Any]
type CookieMapping = dict[str, Any]


def canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def utc_now_iso() -> str:
    return format_timestamp(datetime.now(UTC))


def format_timestamp(value: datetime | str | float | None) -> str:
    if value is None:
        return utc_now_iso()
    if isinstance(value, (int, float)):
        dt = datetime.fromtimestamp(value, tz=UTC)
    elif isinstance(value, str):
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        dt = dt.astimezone(UTC)
    else:
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        dt = dt.astimezone(UTC)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f") + "Z"


def _uuid_for(kind: str, key: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"carl-experiment-journal:{kind}:{key}"))


def normalize_cookies(cookies: Any) -> list[JsonObject]:
    if isinstance(cookies, (str, bytes)) or not isinstance(cookies, (list, tuple)):
        raise TypeError("cookies must be a sequence of cookie objects")
    normalized: list[JsonObject] = []
    for cookie in cookies:
        if not isinstance(cookie, dict):
            raise TypeError("each cookie must be a mapping")
        normalized.append(dict(cookie))
    normalized.sort(key=canonical_json)
    return normalized


def jar_ids_for_cookies(cookies: Any) -> tuple[str, str]:
    normalized = normalize_cookies(cookies)
    digest = sha256(canonical_json(normalized).encode("utf-8")).hexdigest()
    return _uuid_for("jar", digest), digest


EMPTY_JAR_ID, EMPTY_JAR_SHA256 = jar_ids_for_cookies([])


def deterministic_id(kind: str, key: str) -> str:
    return _uuid_for(kind, key)


@dataclass(frozen=True, slots=True)
class ExitRecipe:
    """How to connect to one egress (group, gateway, sticky credentials), not its current IP."""

    group_name: str
    network_path: tuple[str, ...] = ()
    gateway_host: str | None = None
    gateway_port: int | None = None
    sticky_username: str | None = None
    session_token: str | None = None
    session_duration_minutes: int | None = None
    credential_id: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def key_dict(self) -> dict[str, Any]:
        return {
            "group_name": self.group_name,
            "network_path": list(self.network_path),
            "gateway_host": self.gateway_host,
            "gateway_port": self.gateway_port,
            "sticky_username": self.sticky_username,
        }

    def exit_key(self) -> str:
        return sha256(canonical_json(self.key_dict()).encode("utf-8")).hexdigest()

    def exit_id(self) -> str:
        return _uuid_for("exit", self.exit_key())

    def as_json(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True, slots=True)
class ClientProfile:
    client_kind: str = "unknown"
    product: str | None = None
    proxy_mechanism: str | None = None
    proxy_flag_present: bool | None = None
    display_mode: str | None = None
    automation_mode: str | None = None
    extension_mode: str | None = None
    cdp_used: bool | None = None
    transport_stack: str | None = None
    config: dict[str, Any] = field(default_factory=dict)

    def key_json(self) -> str:
        return canonical_json(asdict(self))

    def profile_id(self) -> str:
        return _uuid_for("client", sha256(self.key_json().encode("utf-8")).hexdigest())


@dataclass(frozen=True, slots=True)
class OutcomeObservation:
    """Raw observed result of an action; fields left None when not measured or not applicable."""

    classification: str | None = None
    raw_classification: str | None = None
    http_status: int | None = None
    listing_count: int | None = None
    worked: bool | None = None
    error_type: str | None = None
    error_message: str | None = None
    notes: str | None = None
    data: dict[str, Any] = field(default_factory=dict)
