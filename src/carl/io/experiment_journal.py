"""Durable standalone SQLite store for exit, cookie-jar, and activity observations.

Separate from Carl's pool DB (whose tables can be reset on pool schema bumps). Cookie values
are stored inside a private 0600 database file in a private 0700 directory. Proxy passwords
are never persisted; optional known secrets are redacted from text fields before writing.

Absence semantics (schema v4):
- Measured values never encode "unknown" as 0; NULL means unknown/not measured.
- activities.jar_tracking disambiguates output_jar_id IS NULL: 'full_snapshot' (in+out
  snapshots recorded), 'output_only', 'input_only_out_unrecorded' (input recorded, output
  not captured - change unknown), 'base_only_unexported_wreq' (legacy wreq rows whose
  in-memory jar mutated unexported and all rows point to base jar), 'not_applicable'
  (non-network/batch rows), 'none_recorded', or explicit caller labels such as
  'output_not_captured_by_design'.
- network_logs.http_status is origin HTTP status on http_response rows (backfilled from
  upstream_status; new rows write both http_status and legacy upstream_status mirror).
  upstream_status remains proxy CONNECT status on tunnel/connect_fail rows.
- network_logs.resource_type NULL is explained via v_network_logs_enriched.resource_type_meaning
  and network_log_profiles capability flags (not_captured_by_profile vs not_applicable_event
  vs captured_but_no_value_recorded vs present).
- noise_class is non-destructive: raw network_logs keeps every row; the
  v_network_logs_high_signal view filters noise_class IS NULL. NULL noise_class means not
  classified as a known noise pattern and has identical meaning pre/post v4 because the
  backfill uses an exact row predicate rather than a migration timestamp.
- ip_observations stores (ip, observed_at_utc, asn, as_org, ...) lookups with real observation
  times; views join ASOF (latest row <= activity start) so NULL exit_asn means no IP
  observation recorded at/before activity start, never a modern guess.
- assessments.supersedes_id stays NULL on pre-v4 rows (supersession not recorded, never
  inferred from prose); v_assessments_current lists non-superseded rows. New assessments
  written through record_assessment validate referenced IDs inside the transaction.
"""

from __future__ import annotations

import ipaddress
import json
import os
import sqlite3
import stat
import threading
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any, ClassVar
from uuid import uuid4

from carl.core.experiment_journal import (
    ClientProfile,
    ExitRecipe,
    JsonObject,
    OutcomeObservation,
    canonical_json,
    deterministic_id,
    format_timestamp,
    jar_ids_for_cookies,
    normalize_cookies,
    utc_now_iso,
)
from carl.io.paths import user_directories

_SCHEMA_VERSION = 5

_NETWORK_LOGS_SCHEMA = """
CREATE TABLE network_logs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    session_activity_id TEXT NOT NULL REFERENCES activities(id) ON DELETE CASCADE,
    activity_id TEXT REFERENCES activities(id) ON DELETE CASCADE,
    ts_utc TEXT NOT NULL,
    epoch REAL NOT NULL,
    source TEXT NOT NULL,
    event TEXT NOT NULL,
    transport TEXT,
    direction TEXT,
    src_ip TEXT,
    src_port INTEGER,
    dst_ip TEXT,
    dst_port INTEGER,
    hostname TEXT,
    dns_qtype INTEGER,
    dns_qtype_name TEXT,
    dns_ancount INTEGER,
    upstream_status INTEGER,
    uid INTEGER,
    outcome TEXT,
    packet_count INTEGER NOT NULL DEFAULT 1,
    bytes_sent INTEGER,
    bytes_recv INTEGER,
    duration_ms REAL,
    detail TEXT,
    data_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX network_logs_session_time ON network_logs(session_activity_id, epoch);
CREATE INDEX network_logs_activity ON network_logs(activity_id);
CREATE INDEX network_logs_host ON network_logs(hostname);
CREATE INDEX network_logs_outcome ON network_logs(event, outcome);
CREATE INDEX network_logs_dst ON network_logs(dst_port);
"""

_MIGRATION_4 = """
ALTER TABLE activities ADD COLUMN jar_tracking TEXT NOT NULL DEFAULT 'none_recorded';
UPDATE activities SET jar_tracking = CASE
    WHEN input_jar_id IS NOT NULL AND output_jar_id IS NOT NULL THEN 'full_snapshot'
    WHEN input_jar_id IS NULL AND output_jar_id IS NOT NULL THEN 'output_only'
    WHEN input_jar_id IS NOT NULL AND output_jar_id IS NULL AND action_type = 'jar_longevity_query' THEN 'base_only_unexported_wreq'
    WHEN input_jar_id IS NOT NULL AND output_jar_id IS NULL THEN 'input_only_out_unrecorded'
    WHEN is_network = 0 OR kind = 'batch' THEN 'not_applicable'
    ELSE 'none_recorded'
END;
CREATE INDEX activities_jar_tracking ON activities(jar_tracking);

ALTER TABLE network_logs ADD COLUMN http_status INTEGER;
ALTER TABLE network_logs ADD COLUMN resource_type TEXT;
ALTER TABLE network_logs ADD COLUMN noise_class TEXT;
UPDATE network_logs SET http_status = upstream_status WHERE event = 'http_response' AND http_status IS NULL;
UPDATE network_logs SET resource_type = json_extract(data_json, '$.resource_type') WHERE resource_type IS NULL AND json_extract(data_json, '$.resource_type') IS NOT NULL;
UPDATE network_logs SET noise_class = 'socketless_gateway_tail' WHERE event = 'packet_drop' AND outcome = 'dropped_policy' AND transport = 'tcp' AND uid IS NULL;
CREATE INDEX network_logs_http_status ON network_logs(http_status) WHERE http_status IS NOT NULL;

CREATE TABLE network_log_profiles (
    profile TEXT PRIMARY KEY,
    ingest_version INTEGER NOT NULL,
    captures_dns INTEGER NOT NULL,
    captures_relay_tcp INTEGER NOT NULL,
    captures_nflog INTEGER NOT NULL,
    captures_netlog_http INTEGER NOT NULL,
    captures_http_resource_type INTEGER NOT NULL,
    notes TEXT NOT NULL DEFAULT ''
);
INSERT INTO network_log_profiles (profile, ingest_version, captures_dns, captures_relay_tcp, captures_nflog, captures_netlog_http, captures_http_resource_type, notes) VALUES
    ('netns_full_v1', 1, 1, 1, 1, 0, 0, 'Fake-IP DNS, relay TCP, NFLOG loopback/egress - pre-NetLog ingest'),
    ('netns_full_v2', 2, 1, 1, 1, 1, 0, 'Added NetLog http_response/net_error rows - http_response resource_type not extracted'),
    ('ref_nat_full_v1', 2, 1, 0, 1, 1, 0, 'Reference NAT runs: DNS forwarder, NFLOG, NetLog - no inner relay'),
    ('tun_netlog_v1', 2, 0, 0, 0, 1, 0, 'TUN runs: NetLog HTTP/errors and Playwright requestfailed only - raw DNS/QUIC in chrome-netlog.json on disk');

CREATE TABLE ip_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ip TEXT NOT NULL,
    observed_at_utc TEXT NOT NULL,
    source TEXT NOT NULL,
    asn INTEGER,
    as_org TEXT,
    country TEXT,
    extra_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX ip_observations_ip_time ON ip_observations(ip, observed_at_utc);

ALTER TABLE assessments ADD COLUMN supersedes_id TEXT REFERENCES assessments(id);
ALTER TABLE assessments ADD COLUMN extra_json TEXT NOT NULL DEFAULT '{}';
CREATE INDEX assessments_supersedes ON assessments(supersedes_id);

CREATE VIEW v_network_logs_enriched AS
SELECT
    n.*,
    s.network_log_profile AS network_log_profile,
    s.kind AS session_kind,
    s.exit_ip AS session_exit_ip,
    s.started_at_utc AS session_started_at_utc,
    np.captures_dns AS profile_captures_dns,
    np.captures_relay_tcp AS profile_captures_relay_tcp,
    np.captures_nflog AS profile_captures_nflog,
    np.captures_netlog_http AS profile_captures_netlog_http,
    np.captures_http_resource_type AS profile_captures_http_resource_type,
    CASE
        WHEN n.event NOT IN ('http_response', 'chrome_request_failed') THEN 'not_applicable_event'
        WHEN n.resource_type IS NOT NULL THEN 'present'
        WHEN np.profile IS NULL THEN 'no_profile_capabilities_recorded'
        WHEN n.event = 'http_response' AND np.captures_http_resource_type = 0 THEN 'not_captured_by_profile'
        ELSE 'captured_but_no_value_recorded'
    END AS resource_type_meaning
FROM network_logs n
JOIN activities s ON s.id = n.session_activity_id
LEFT JOIN network_log_profiles np ON np.profile = s.network_log_profile;

CREATE VIEW v_network_logs_high_signal AS
SELECT * FROM v_network_logs_enriched WHERE noise_class IS NULL;

CREATE VIEW v_session_summary AS
SELECT
    s.id AS activity_id,
    s.action_type,
    s.parent_id,
    s.started_at_utc,
    s.ended_at_utc,
    s.duration_ms,
    s.site,
    s.exit_id,
    s.exit_ip,
    e.group_name AS exit_group_name,
    e.gateway_host,
    e.gateway_port,
    e.session_token,
    s.client_profile_id,
    c.client_kind,
    c.product AS client_product,
    c.proxy_mechanism,
    c.display_mode,
    c.automation_mode,
    json_extract(c.config_json, '$.pacing_profile') AS pacing_profile,
    json_extract(c.config_json, '$.net_tuning') AS net_tuning,
    s.network_log_profile,
    s.classification,
    s.http_status,
    s.listing_count,
    s.worked,
    s.input_jar_id,
    s.output_jar_id,
    s.cookie_count_end,
    s.jar_tracking,
    io.asn AS exit_asn,
    io.as_org AS exit_as_org,
    io.country AS exit_country,
    CASE
        WHEN s.exit_ip IS NULL THEN 'no_exit_ip'
        WHEN io.id IS NULL THEN 'no_ip_observation_at_or_before_activity'
        ELSE 'recorded'
    END AS exit_asn_meaning,
    COALESCE(ch.child_count, 0) AS child_count,
    COALESCE(ch.usable_children, 0) AS usable_children,
    COALESCE(nl.log_rows, 0) AS network_log_rows,
    COALESCE(nl.http_200_count, 0) AS http_200_count
FROM activities s
LEFT JOIN exits e ON e.id = s.exit_id
LEFT JOIN client_profiles c ON c.id = s.client_profile_id
LEFT JOIN ip_observations io ON io.id = (
    SELECT i.id FROM ip_observations i
    WHERE i.ip = s.exit_ip AND i.observed_at_utc <= s.started_at_utc
    ORDER BY i.observed_at_utc DESC LIMIT 1
)
LEFT JOIN (
    SELECT parent_id, COUNT(*) AS child_count,
           SUM(CASE WHEN classification = 'usable_results' THEN 1 ELSE 0 END) AS usable_children
    FROM activities WHERE parent_id IS NOT NULL GROUP BY parent_id
) ch ON ch.parent_id = s.id
LEFT JOIN (
    SELECT session_activity_id,
           COUNT(*) AS log_rows,
           SUM(CASE WHEN event = 'http_response' AND http_status = 200 THEN 1 ELSE 0 END) AS http_200_count
    FROM network_logs GROUP BY session_activity_id
) nl ON nl.session_activity_id = s.id
WHERE s.kind = 'session';

CREATE VIEW v_jar_summary AS
SELECT
    j.id AS jar_id,
    j.lineage_id,
    j.is_empty,
    j.cookie_count,
    j.first_seen_at_utc,
    l.origin_exit_id,
    l.origin_exit_ip,
    l.minted_at_utc,
    CASE WHEN EXISTS (SELECT 1 FROM json_each(j.cookie_names_json) je WHERE je.value = 'ns1') THEN 1 ELSE 0 END AS has_ns1,
    COALESCE(ag.input_activity_count, 0) AS input_activity_count,
    COALESCE(ag.measured_activity_count, 0) AS measured_activity_count,
    COALESCE(ag.worked_activity_count, 0) AS worked_activity_count,
    CASE WHEN COALESCE(ag.measured_activity_count, 0) > 0 THEN ROUND(CAST(ag.worked_activity_count AS REAL) / ag.measured_activity_count, 4) ELSE NULL END AS pass_rate,
    CASE WHEN COALESCE(ag.measured_activity_count, 0) = 0 THEN 'no_measured_activities' ELSE 'measured' END AS pass_rate_meaning,
    COALESCE(cj.cross_jobs, 0) AS cross_jobs,
    COALESCE(cj.cross_jobs_passed, 0) AS cross_jobs_passed
FROM cookie_jars j
LEFT JOIN jar_lineages l ON l.id = j.lineage_id
LEFT JOIN (
    SELECT input_jar_id,
           COUNT(*) AS input_activity_count,
           SUM(CASE WHEN worked IS NOT NULL THEN 1 ELSE 0 END) AS measured_activity_count,
           SUM(CASE WHEN worked = 1 THEN 1 ELSE 0 END) AS worked_activity_count
    FROM activities WHERE input_jar_id IS NOT NULL GROUP BY input_jar_id
) ag ON ag.input_jar_id = j.id
LEFT JOIN (
    SELECT input_jar_id, COUNT(*) AS cross_jobs,
           SUM(CASE WHEN worked = 1 THEN 1 ELSE 0 END) AS cross_jobs_passed
    FROM activities WHERE action_type = 'pr_netns_cross_check' AND input_jar_id IS NOT NULL GROUP BY input_jar_id
) cj ON cj.input_jar_id = j.id;

CREATE VIEW v_assessments_current AS
SELECT a.* FROM assessments a
WHERE a.id NOT IN (SELECT supersedes_id FROM assessments WHERE supersedes_id IS NOT NULL)
"""

_MIGRATION_5 = """
CREATE TABLE jar_cookie_attributes (
    jar_id TEXT NOT NULL REFERENCES cookie_jars(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    domain TEXT NOT NULL,
    path TEXT NOT NULL,
    same_site TEXT,
    same_site_lax INTEGER,
    same_site_strict INTEGER,
    partition_key TEXT,
    source TEXT NOT NULL,
    extra_json TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (jar_id, name, domain, path)
) WITHOUT ROWID;
CREATE INDEX jar_cookie_attributes_jar ON jar_cookie_attributes(jar_id);
CREATE INDEX jar_cookie_attributes_same_site ON jar_cookie_attributes(same_site) WHERE same_site IS NOT NULL;
DROP VIEW v_jar_summary;
CREATE VIEW v_jar_summary AS
SELECT
    j.id AS jar_id,
    j.lineage_id,
    j.is_empty,
    j.cookie_count,
    j.first_seen_at_utc,
    l.origin_exit_id,
    l.origin_exit_ip,
    l.minted_at_utc,
    CASE WHEN EXISTS (SELECT 1 FROM json_each(j.cookie_names_json) je WHERE je.value = 'ns1') THEN 1 ELSE 0 END AS has_ns1,
    COALESCE(ag.input_activity_count, 0) AS input_activity_count,
    COALESCE(ag.measured_activity_count, 0) AS measured_activity_count,
    COALESCE(ag.worked_activity_count, 0) AS worked_activity_count,
    CASE WHEN COALESCE(ag.measured_activity_count, 0) > 0 THEN ROUND(CAST(ag.worked_activity_count AS REAL) / ag.measured_activity_count, 4) ELSE NULL END AS pass_rate,
    CASE WHEN COALESCE(ag.measured_activity_count, 0) = 0 THEN 'no_measured_activities' ELSE 'measured' END AS pass_rate_meaning,
    COALESCE(cj.cross_jobs, 0) AS cross_jobs,
    COALESCE(cj.cross_jobs_passed, 0) AS cross_jobs_passed,
    COALESCE(ca.attr_rows, 0) AS cookie_attr_rows,
    COALESCE(ca.same_site_rows, 0) AS same_site_recorded_count,
    CASE
        WHEN j.cookie_count = 0 AND COALESCE(ca.attr_rows, 0) = 0 THEN 'empty_jar_no_attrs'
        WHEN COALESCE(ca.attr_rows, 0) = 0 THEN 'not_recorded'
        WHEN COALESCE(ca.attr_rows, 0) < j.cookie_count THEN 'partial'
        ELSE 'all_cookie_keys_present'
    END AS cookie_attrs_coverage_meaning
FROM cookie_jars j
LEFT JOIN jar_lineages l ON l.id = j.lineage_id
LEFT JOIN (
    SELECT input_jar_id,
           COUNT(*) AS input_activity_count,
           SUM(CASE WHEN worked IS NOT NULL THEN 1 ELSE 0 END) AS measured_activity_count,
           SUM(CASE WHEN worked = 1 THEN 1 ELSE 0 END) AS worked_activity_count
    FROM activities WHERE input_jar_id IS NOT NULL GROUP BY input_jar_id
) ag ON ag.input_jar_id = j.id
LEFT JOIN (
    SELECT input_jar_id, COUNT(*) AS cross_jobs,
           SUM(CASE WHEN worked = 1 THEN 1 ELSE 0 END) AS cross_jobs_passed
    FROM activities WHERE action_type = 'pr_netns_cross_check' AND input_jar_id IS NOT NULL GROUP BY input_jar_id
) cj ON cj.input_jar_id = j.id
LEFT JOIN (
    SELECT jar_id, COUNT(*) AS attr_rows,
           SUM(CASE WHEN same_site IS NOT NULL OR same_site_lax IS NOT NULL THEN 1 ELSE 0 END) AS same_site_rows
    FROM jar_cookie_attributes GROUP BY jar_id
) ca ON ca.jar_id = j.id
"""

_MIGRATIONS: dict[int, str] = {
    2: _NETWORK_LOGS_SCHEMA,
    3: "ALTER TABLE activities ADD COLUMN network_log_profile TEXT;\nCREATE INDEX activities_network_log_profile ON activities(network_log_profile);",
    4: _MIGRATION_4,
    5: _MIGRATION_5,
}

_SCHEMA = """
CREATE TABLE exits (
    id TEXT PRIMARY KEY,
    exit_key TEXT UNIQUE NOT NULL,
    group_name TEXT NOT NULL,
    network_path TEXT NOT NULL,
    gateway_host TEXT,
    gateway_port INTEGER,
    sticky_username TEXT,
    session_token TEXT,
    session_duration_minutes INTEGER,
    credential_id TEXT,
    extra_json TEXT NOT NULL DEFAULT '{}',
    created_at_utc TEXT NOT NULL,
    last_used_at_utc TEXT
);
CREATE INDEX exits_group ON exits(group_name);

CREATE TABLE client_profiles (
    id TEXT PRIMARY KEY,
    content_sha256 TEXT UNIQUE NOT NULL,
    client_kind TEXT NOT NULL,
    product TEXT,
    proxy_mechanism TEXT,
    proxy_flag_present INTEGER,
    display_mode TEXT,
    automation_mode TEXT,
    extension_mode TEXT,
    cdp_used INTEGER,
    transport_stack TEXT,
    config_json TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE jar_lineages (
    id TEXT PRIMARY KEY,
    origin_exit_id TEXT REFERENCES exits(id),
    origin_exit_ip TEXT,
    origin_activity_id TEXT,
    origin_site TEXT,
    origin_kind TEXT,
    first_jar_id TEXT REFERENCES cookie_jars(id),
    minted_at_utc TEXT NOT NULL,
    parent_lineage_id TEXT REFERENCES jar_lineages(id)
);
CREATE INDEX jar_lineages_origin_exit ON jar_lineages(origin_exit_id);

CREATE TABLE cookie_jars (
    id TEXT PRIMARY KEY,
    content_sha256 TEXT UNIQUE NOT NULL,
    is_empty INTEGER NOT NULL,
    lineage_id TEXT REFERENCES jar_lineages(id),
    cookie_count INTEGER NOT NULL,
    cookie_names_json TEXT NOT NULL,
    cookies_json TEXT NOT NULL,
    first_seen_at_utc TEXT NOT NULL
);
CREATE INDEX cookie_jars_lineage ON cookie_jars(lineage_id);

CREATE TABLE jar_domains (
    jar_id TEXT NOT NULL REFERENCES cookie_jars(id) ON DELETE CASCADE,
    domain TEXT NOT NULL,
    PRIMARY KEY (jar_id, domain)
) WITHOUT ROWID;
CREATE INDEX jar_domains_domain ON jar_domains(domain);

CREATE TABLE activities (
    id TEXT PRIMARY KEY,
    parent_id TEXT REFERENCES activities(id),
    kind TEXT NOT NULL,
    action_type TEXT NOT NULL,
    is_network INTEGER NOT NULL,
    ordinal INTEGER,
    started_at_utc TEXT NOT NULL,
    ended_at_utc TEXT,
    duration_ms REAL,
    exit_id TEXT REFERENCES exits(id),
    exit_ip TEXT,
    client_profile_id TEXT REFERENCES client_profiles(id),
    site TEXT,
    target_host TEXT,
    query TEXT,
    url TEXT,
    input_jar_id TEXT REFERENCES cookie_jars(id),
    output_jar_id TEXT REFERENCES cookie_jars(id),
    cookies_changed INTEGER,
    cookie_count_end INTEGER,
    classification TEXT,
    raw_classification TEXT,
    http_status INTEGER,
    listing_count INTEGER,
    worked INTEGER,
    error_type TEXT,
    error_message TEXT,
    notes TEXT,
    data_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX activities_parent ON activities(parent_id);
CREATE INDEX activities_kind_time ON activities(kind, started_at_utc);
CREATE INDEX activities_type_time ON activities(action_type, started_at_utc);
CREATE INDEX activities_exit_time ON activities(exit_id, started_at_utc);
CREATE INDEX activities_input_jar ON activities(input_jar_id);
CREATE INDEX activities_output_jar ON activities(output_jar_id);
CREATE INDEX activities_classification ON activities(classification);

CREATE TABLE activity_jar_inputs (
    activity_id TEXT NOT NULL REFERENCES activities(id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    jar_id TEXT NOT NULL REFERENCES cookie_jars(id),
    PRIMARY KEY (activity_id, position)
) WITHOUT ROWID;
CREATE INDEX activity_jar_inputs_jar ON activity_jar_inputs(jar_id);

CREATE TABLE observations (
    id TEXT PRIMARY KEY,
    happened_at TEXT NOT NULL,
    until_at TEXT,
    recorded_at TEXT NOT NULL,
    category TEXT,
    text TEXT NOT NULL,
    extra_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX observations_happened ON observations(happened_at);

CREATE TABLE observation_links (
    observation_id TEXT NOT NULL REFERENCES observations(id) ON DELETE CASCADE,
    entity_type TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    PRIMARY KEY (observation_id, entity_type, entity_id)
) WITHOUT ROWID;
CREATE INDEX observation_links_entity ON observation_links(entity_type, entity_id);

CREATE TABLE assessments (
    id TEXT PRIMARY KEY,
    created_at_utc TEXT NOT NULL,
    assessor TEXT NOT NULL,
    verdict TEXT NOT NULL,
    activity_id TEXT,
    jar_id TEXT,
    exit_id TEXT,
    notes TEXT
);

"""


def default_journal_path() -> Path:
    return user_directories().state / "experiment-journal" / "journal.sqlite3"


async def fetch_cdp_cookies(
    cdp_session: Any, urls: Sequence[str] | None = None
) -> list[JsonObject]:
    """Read cookies (including CHIPS partitionKey) from a page CDP session via Network.getCookies.

    With urls queries those URLs; without urls returns cookies for the session page's current
    URL. Storage.getCookies on a page CDP session returns [] in Chrome and is not used here.
    """
    params: dict[str, Any] = {} if urls is None else {"urls": list(urls)}
    result = await cdp_session.send("Network.getCookies", params)
    return [dict(cookie) for cookie in result.get("cookies", ())]


def _open_private_file(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    dir_info = path.parent.stat()
    if stat.S_IMODE(dir_info.st_mode) & 0o077:
        raise PermissionError(f"journal directory must be mode 0700: {path.parent}")
    flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW
    fd = os.open(path, flags, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
            raise PermissionError(f"journal path is not a regular owned file: {path}")
        os.fchmod(fd, 0o600)
    finally:
        os.close(fd)
    return sqlite3.connect(str(path), timeout=30.0, isolation_level=None, check_same_thread=False)


def open_journal_readonly(path: Path | str | None = None) -> sqlite3.Connection:
    target = Path(path) if path is not None else default_journal_path()
    uri = target.resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=10.0)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only = ON")
    return connection


def _bool_int(value: bool | None) -> int | None:
    if value is None:
        return None
    return 1 if value else 0


def _parse_iso(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)


class ActivityJournalStore:
    def __init__(
        self,
        path: Path | None = None,
        *,
        secrets_to_redact: Iterable[str] = (),
    ):
        self.path = path if path is not None else default_journal_path()
        self._lock = threading.RLock()
        self._closed = False
        self._secrets = sorted((s for s in secrets_to_redact if s), key=len, reverse=True)
        if str(self.path) == ":memory:":
            self._connection = sqlite3.connect(
                ":memory:", isolation_level=None, check_same_thread=False
            )
            self._init_connection(self._connection)
        else:
            self._connection = _open_private_file(self.path)
            self._init_connection(self._connection)

    def _init_connection(self, connection: sqlite3.Connection) -> None:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA secure_delete = ON")
        connection.execute("PRAGMA busy_timeout = 30000")
        if str(self.path) != ":memory:":
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = NORMAL")
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        if version > _SCHEMA_VERSION:
            raise RuntimeError(f"unsupported experiment journal schema version {version}")
        if version < _SCHEMA_VERSION:
            with self._transaction(connection) as tx:
                if version == 0:
                    for statement in _SCHEMA.split(";"):
                        if statement.strip():
                            tx.execute(statement)
                    tx.execute("PRAGMA user_version = 1")
                    version = 1
                for target in range(version + 1, _SCHEMA_VERSION + 1):
                    for statement in _MIGRATIONS[target].split(";"):
                        if statement.strip():
                            tx.execute(statement)
                    tx.execute(f"PRAGMA user_version = {target}")

    @contextmanager
    def _transaction(
        self, connection: sqlite3.Connection | None = None
    ) -> Iterator[sqlite3.Connection]:
        conn = connection or self._connection
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("PRAGMA defer_foreign_keys = ON")
        try:
            yield conn
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        else:
            conn.execute("COMMIT")

    def __enter__(self) -> ActivityJournalStore:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._connection.close()
                self._closed = True

    def _redact(self, text: str | None) -> str | None:
        if text is None:
            return None
        for secret in self._secrets:
            text = text.replace(secret, "***")
        return text

    def _upsert_exit(self, tx: sqlite3.Connection, recipe: ExitRecipe, used_at: str) -> str:
        exit_id = recipe.exit_id()
        tx.execute(
            """
            INSERT INTO exits (
                id, exit_key, group_name, network_path, gateway_host, gateway_port,
                sticky_username, session_token, session_duration_minutes, credential_id,
                extra_json, created_at_utc, last_used_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                last_used_at_utc = CASE
                    WHEN last_used_at_utc IS NULL OR excluded.last_used_at_utc > last_used_at_utc
                    THEN excluded.last_used_at_utc ELSE last_used_at_utc END
            """,
            (
                exit_id,
                recipe.exit_key(),
                recipe.group_name,
                canonical_json(list(recipe.network_path)),
                recipe.gateway_host,
                recipe.gateway_port,
                recipe.sticky_username,
                recipe.session_token,
                recipe.session_duration_minutes,
                recipe.credential_id,
                canonical_json(recipe.extra),
                used_at,
                used_at,
            ),
        )
        return exit_id

    def _upsert_client(self, tx: sqlite3.Connection, client: ClientProfile) -> str:
        profile_id = client.profile_id()
        digest = sha256(client.key_json().encode("utf-8")).hexdigest()
        tx.execute(
            """
            INSERT OR IGNORE INTO client_profiles (
                id, content_sha256, client_kind, product, proxy_mechanism, proxy_flag_present,
                display_mode, automation_mode, extension_mode, cdp_used, transport_stack, config_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                profile_id,
                digest,
                client.client_kind,
                client.product,
                client.proxy_mechanism,
                _bool_int(client.proxy_flag_present),
                client.display_mode,
                client.automation_mode,
                client.extension_mode,
                _bool_int(client.cdp_used),
                client.transport_stack,
                canonical_json(client.config),
            ),
        )
        return profile_id

    def _create_lineage(
        self,
        tx: sqlite3.Connection,
        *,
        first_jar_id: str,
        minted_at: str,
        origin_exit_id: str | None,
        origin_exit_ip: str | None,
        origin_activity_id: str | None,
        origin_site: str | None,
        origin_kind: str,
        parent_lineage_id: str | None = None,
    ) -> str:
        lineage_id = str(uuid4())
        tx.execute(
            """
            INSERT INTO jar_lineages (
                id, origin_exit_id, origin_exit_ip, origin_activity_id, origin_site,
                origin_kind, first_jar_id, minted_at_utc, parent_lineage_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                lineage_id,
                origin_exit_id,
                origin_exit_ip,
                origin_activity_id,
                origin_site,
                origin_kind,
                first_jar_id,
                minted_at,
                parent_lineage_id,
            ),
        )
        return lineage_id

    def _existing_jar(self, tx: sqlite3.Connection, jar_id: str) -> sqlite3.Row:
        row = tx.execute(
            "SELECT id, lineage_id, cookie_count FROM cookie_jars WHERE id = ?", (jar_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"unknown cookie jar id {jar_id}")
        return row

    def _insert_jar_node(
        self,
        tx: sqlite3.Connection,
        cookies: list[dict[str, Any]],
        jar_id: str,
        digest: str,
        timestamp: str,
        lineage_id: str | None,
    ) -> None:
        names = sorted({str(c.get("name", "")) for c in cookies if c.get("name") is not None})
        domains = sorted({str(c["domain"]) for c in cookies if c.get("domain")})
        tx.execute(
            """
            INSERT INTO cookie_jars (
                id, content_sha256, is_empty, lineage_id, cookie_count,
                cookie_names_json, cookies_json, first_seen_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                jar_id,
                digest,
                1 if not cookies else 0,
                lineage_id,
                len(cookies),
                json.dumps(names, ensure_ascii=False),
                json.dumps(cookies, ensure_ascii=False),
                timestamp,
            ),
        )
        for domain in domains:
            tx.execute(
                "INSERT OR IGNORE INTO jar_domains (jar_id, domain) VALUES (?, ?)", (jar_id, domain)
            )

    def _resolve_jar_input(
        self,
        tx: sqlite3.Connection,
        value: Sequence[Mapping[str, Any]] | str,
        timestamp: str,
        *,
        exit_id: str | None,
        exit_ip: str | None,
        activity_id: str,
        site: str | None,
    ) -> tuple[str, str | None]:
        if isinstance(value, str):
            row = self._existing_jar(tx, value)
            return row["id"], row["lineage_id"]
        normalized = normalize_cookies(value)
        jar_id, digest = jar_ids_for_cookies(normalized)
        existing = tx.execute(
            "SELECT lineage_id FROM cookie_jars WHERE id = ?", (jar_id,)
        ).fetchone()
        if existing is not None:
            return jar_id, existing["lineage_id"]
        if not normalized:
            self._insert_jar_node(tx, normalized, jar_id, digest, timestamp, None)
            return jar_id, None
        lineage_id = self._create_lineage(
            tx,
            first_jar_id=jar_id,
            minted_at=timestamp,
            origin_exit_id=exit_id,
            origin_exit_ip=exit_ip,
            origin_activity_id=activity_id,
            origin_site=site,
            origin_kind="imported_input",
        )
        self._insert_jar_node(tx, normalized, jar_id, digest, timestamp, lineage_id)
        return jar_id, lineage_id

    @staticmethod
    def _resolve_jar_tracking(
        explicit: str | None,
        input_jar_id: str | None,
        output_jar_id: str | None,
        action_type: str,
        kind: str,
        is_network: bool,
    ) -> str:
        if explicit is not None:
            return explicit
        if input_jar_id is not None and output_jar_id is not None:
            return "full_snapshot"
        if input_jar_id is None and output_jar_id is not None:
            return "output_only"
        if input_jar_id is not None and output_jar_id is None:
            return (
                "base_only_unexported_wreq"
                if action_type == "jar_longevity_query"
                else "input_only_out_unrecorded"
            )
        if not is_network or kind == "batch":
            return "not_applicable"
        return "none_recorded"

    def record_activity(
        self,
        action_type: str,
        *,
        exit: ExitRecipe | None = None,
        client: ClientProfile | None = None,
        input_jars: Sequence[Sequence[Mapping[str, Any]] | str] | None = None,
        output_jar: Sequence[Mapping[str, Any]] | str | None = None,
        kind: str = "action",
        parent_id: str | None = None,
        ordinal: int | None = None,
        is_network: bool = True,
        started_at: datetime | str | float | None = None,
        ended_at: datetime | str | float | None = None,
        exit_ip: str | None = None,
        site: str | None = None,
        target_host: str | None = None,
        query: str | None = None,
        url: str | None = None,
        outcome: OutcomeObservation | None = None,
        network_log_profile: str | None = None,
        jar_tracking: str | None = None,
        notes: str | None = None,
        data: Mapping[str, Any] | None = None,
        lineage_origin_kind: str = "minted",
    ) -> str:
        started_iso = format_timestamp(started_at)
        ended_iso = format_timestamp(ended_at) if ended_at is not None else None
        duration_ms: float | None = None
        if ended_iso is not None:
            duration_ms = round(
                (_parse_iso(ended_iso) - _parse_iso(started_iso)).total_seconds() * 1000, 3
            )
        activity_id = str(uuid4())
        outcome = outcome or OutcomeObservation()
        notes_text = self._redact(notes if notes is not None else outcome.notes)
        error_message = self._redact(outcome.error_message)
        merged_data = {**outcome.data, **(dict(data) if data is not None else {})}

        with self._lock, self._transaction() as tx:
            exit_id = self._upsert_exit(tx, exit, started_iso) if exit is not None else None
            client_id = self._upsert_client(tx, client) if client is not None else None

            input_jar_ids: list[str] = []
            input_lineages: list[str | None] = []
            if input_jars is not None:
                for jar_in in input_jars:
                    jid, lid = self._resolve_jar_input(
                        tx,
                        jar_in,
                        started_iso,
                        exit_id=exit_id,
                        exit_ip=exit_ip,
                        activity_id=activity_id,
                        site=site,
                    )
                    input_jar_ids.append(jid)
                    input_lineages.append(lid)

            out_jar_id: str | None = None
            out_count: int | None = None
            if output_jar is not None:
                if isinstance(output_jar, str):
                    row = self._existing_jar(tx, output_jar)
                    out_jar_id = row["id"]
                    out_count = row["cookie_count"]
                else:
                    normalized_out = normalize_cookies(output_jar)
                    candidate_id, digest = jar_ids_for_cookies(normalized_out)
                    existing = tx.execute(
                        "SELECT id FROM cookie_jars WHERE id = ?", (candidate_id,)
                    ).fetchone()
                    if existing is not None:
                        out_jar_id = candidate_id
                        out_count = len(normalized_out)
                    elif not normalized_out:
                        self._insert_jar_node(
                            tx, normalized_out, candidate_id, digest, started_iso, None
                        )
                        out_jar_id = candidate_id
                        out_count = 0
                    else:
                        inherited = next((lid for lid in input_lineages if lid is not None), None)
                        lineage_id = inherited or self._create_lineage(
                            tx,
                            first_jar_id=candidate_id,
                            minted_at=started_iso,
                            origin_exit_id=exit_id,
                            origin_exit_ip=exit_ip,
                            origin_activity_id=activity_id,
                            origin_site=site,
                            origin_kind=lineage_origin_kind,
                        )
                        self._insert_jar_node(
                            tx, normalized_out, candidate_id, digest, started_iso, lineage_id
                        )
                        out_jar_id = candidate_id
                        out_count = len(normalized_out)

            primary_in = input_jar_ids[0] if input_jar_ids else None
            cookies_changed: int | None = None
            if out_jar_id is not None and primary_in is not None:
                cookies_changed = 0 if out_jar_id == primary_in else 1

            tx.execute(
                """
                INSERT INTO activities (
                    id, parent_id, kind, action_type, is_network, ordinal, started_at_utc, ended_at_utc,
                    duration_ms, exit_id, exit_ip, client_profile_id, site, target_host, query, url,
                    input_jar_id, output_jar_id, cookies_changed, cookie_count_end, classification,
                    raw_classification, http_status, listing_count, worked, error_type, error_message,
                    notes, data_json, network_log_profile, jar_tracking
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    activity_id,
                    parent_id,
                    kind,
                    action_type,
                    1 if is_network else 0,
                    ordinal,
                    started_iso,
                    ended_iso,
                    duration_ms,
                    exit_id,
                    exit_ip,
                    client_id,
                    site,
                    target_host,
                    query,
                    url,
                    primary_in,
                    out_jar_id,
                    cookies_changed,
                    out_count,
                    outcome.classification,
                    outcome.raw_classification,
                    outcome.http_status,
                    outcome.listing_count,
                    _bool_int(outcome.worked),
                    outcome.error_type,
                    error_message,
                    notes_text,
                    canonical_json(merged_data),
                    network_log_profile,
                    self._resolve_jar_tracking(
                        jar_tracking, primary_in, out_jar_id, action_type, kind, is_network
                    ),
                ),
            )
            for position, jid in enumerate(input_jar_ids):
                tx.execute(
                    "INSERT INTO activity_jar_inputs (activity_id, position, jar_id) VALUES (?, ?, ?)",
                    (activity_id, position, jid),
                )
        return activity_id

    def finish_activity(
        self, activity_id: str, ended_at: datetime | str | float | None = None
    ) -> None:
        ended_iso = format_timestamp(ended_at)
        with self._lock, self._transaction() as tx:
            row = tx.execute(
                "SELECT started_at_utc FROM activities WHERE id = ?", (activity_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown activity {activity_id}")
            duration_ms = round(
                (_parse_iso(ended_iso) - _parse_iso(row["started_at_utc"])).total_seconds() * 1000,
                3,
            )
            tx.execute(
                "UPDATE activities SET ended_at_utc = ?, duration_ms = ? WHERE id = ?",
                (ended_iso, duration_ms, activity_id),
            )

    def record_network_logs(
        self,
        session_activity_id: str,
        rows: Iterable[Mapping[str, Any]],
        *,
        network_log_profile: str = "netns_full_v1",
    ) -> int:
        with self._lock, self._transaction() as tx:
            tx.execute(
                "UPDATE activities SET network_log_profile = COALESCE(network_log_profile, ?) WHERE id = ?",
                (network_log_profile, session_activity_id),
            )
            sess = tx.execute(
                "SELECT id, started_at_utc FROM activities WHERE id = ?",
                (session_activity_id,),
            ).fetchone()
            if sess is None:
                raise KeyError(f"unknown session activity {session_activity_id}")
            children = tx.execute(
                """
                SELECT id, started_at_utc, ended_at_utc FROM activities
                WHERE parent_id = ? AND ended_at_utc IS NOT NULL
                ORDER BY started_at_utc ASC, ordinal ASC
                """,
                (session_activity_id,),
            ).fetchall()
            windows: list[tuple[float, float, str]] = []
            for c in children:
                st = _parse_iso(c["started_at_utc"]).timestamp()
                en = _parse_iso(c["ended_at_utc"]).timestamp()
                windows.append((st, en, c["id"]))

            payloads: list[tuple[Any, ...]] = []
            count = 0
            for row in rows:
                epoch = float(row["epoch"])
                act_id = row.get("activity_id")
                if act_id is None:
                    candidates = [
                        (st, en, aid)
                        for st, en, aid in windows
                        if (st - 0.25) <= epoch <= (en + 0.25)
                    ]
                    if candidates:
                        candidates.sort(key=lambda w: w[0], reverse=True)
                        act_id = candidates[0][2]
                    else:
                        act_id = session_activity_id
                http_status_val = row.get("http_status")
                if http_status_val is None and row["event"] == "http_response":
                    http_status_val = row.get("upstream_status")
                resource_type_val = row.get("resource_type")
                if resource_type_val is None and row.get("data"):
                    resource_type_val = (row.get("data") or {}).get("resource_type")
                noise_class_val = row.get("noise_class")
                if (
                    noise_class_val is None
                    and row.get("event") == "packet_drop"
                    and row.get("outcome") == "dropped_policy"
                    and row.get("transport") == "tcp"
                    and row.get("uid") is None
                ):
                    noise_class_val = "socketless_gateway_tail"
                data_json = self._redact(canonical_json(row.get("data") or {})) or "{}"
                detail = self._redact(row.get("detail"))
                payloads.append(
                    (
                        session_activity_id,
                        act_id,
                        format_timestamp(epoch),
                        epoch,
                        row.get("source") or "netns",
                        row["event"],
                        row.get("transport"),
                        row.get("direction"),
                        row.get("src_ip"),
                        row.get("src_port"),
                        row.get("dst_ip"),
                        row.get("dst_port"),
                        self._redact(row.get("hostname")),
                        row.get("dns_qtype"),
                        row.get("dns_qtype_name"),
                        row.get("dns_ancount"),
                        row.get("upstream_status"),
                        row.get("uid"),
                        row.get("outcome"),
                        int(row.get("packet_count") or 1),
                        row.get("bytes_sent"),
                        row.get("bytes_recv"),
                        row.get("duration_ms"),
                        detail,
                        data_json,
                        http_status_val,
                        resource_type_val,
                        noise_class_val,
                    )
                )
                count += 1
            _ = tx.executemany(
                """
                INSERT INTO network_logs (
                    session_activity_id, activity_id, ts_utc, epoch, source, event,
                    transport, direction, src_ip, src_port, dst_ip, dst_port, hostname,
                    dns_qtype, dns_qtype_name, dns_ancount, upstream_status, uid,
                    outcome, packet_count, bytes_sent, bytes_recv, duration_ms, detail, data_json,
                    http_status, resource_type, noise_class
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                payloads,
            )
        return count

    def get_jar_cookies(self, jar_id: str) -> list[dict[str, Any]]:
        with self._lock:
            row = self._connection.execute(
                "SELECT cookies_json FROM cookie_jars WHERE id = ?", (jar_id,)
            ).fetchone()
            if row is None:
                raise KeyError(f"unknown cookie jar {jar_id}")
            return json.loads(row["cookies_json"])

    def record_observation(
        self,
        text: str,
        *,
        happened_at: datetime | str | float | None = None,
        until_at: datetime | str | float | None = None,
        category: str | None = None,
        links: Iterable[tuple[str, str]] = (),
        extra: Mapping[str, Any] | None = None,
    ) -> str:
        observation_id = str(uuid4())
        links_list = list(links)
        redacted = self._redact(text) or ""
        with self._lock, self._transaction() as tx:
            _ = tx.execute(
                "INSERT INTO observations (id, happened_at, until_at, recorded_at, category, text, extra_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    observation_id,
                    format_timestamp(happened_at),
                    format_timestamp(until_at) if until_at is not None else None,
                    utc_now_iso(),
                    category,
                    redacted,
                    canonical_json(dict(extra) if extra is not None else {}),
                ),
            )
            self._validate_observation_links(tx, links_list)
            for entity_type, entity_id in links_list:
                _ = tx.execute(
                    "INSERT OR IGNORE INTO observation_links (observation_id, entity_type, entity_id) VALUES (?, ?, ?)",
                    (observation_id, entity_type, entity_id),
                )
        return observation_id

    _LINK_TARGET_TABLES: ClassVar[dict[str, str]] = {
        "activity": "activities",
        "jar": "cookie_jars",
        "exit": "exits",
        "observation": "observations",
    }

    @classmethod
    def _validate_observation_links(
        cls, tx: sqlite3.Connection, links: list[tuple[str, str]]
    ) -> None:
        for entity_type, entity_id in links:
            table = cls._LINK_TARGET_TABLES.get(entity_type)
            if table is None:
                continue
            row = tx.execute(f"SELECT 1 FROM {table} WHERE id = ?", (entity_id,)).fetchone()
            if row is None:
                raise ValueError(f"observation link target not found: {entity_type}={entity_id}")

    def link_observation(self, observation_id: str, entity_type: str, entity_id: str) -> None:
        with self._lock, self._transaction() as tx:
            self._validate_observation_links(tx, [(entity_type, entity_id)])
            obs_row = tx.execute(
                "SELECT 1 FROM observations WHERE id = ?", (observation_id,)
            ).fetchone()
            if obs_row is None:
                raise ValueError(f"unknown observation_id {observation_id}")
            _ = tx.execute(
                "INSERT OR IGNORE INTO observation_links (observation_id, entity_type, entity_id) VALUES (?, ?, ?)",
                (observation_id, entity_type, entity_id),
            )

    def record_assessment(
        self,
        *,
        assessor: str,
        verdict: str,
        activity_id: str | None = None,
        jar_id: str | None = None,
        exit_id: str | None = None,
        notes: str | None = None,
        supersedes_id: str | None = None,
        extra: Mapping[str, Any] | None = None,
        created_at: datetime | str | float | None = None,
    ) -> str:
        assessment_id = deterministic_id("assessment", str(uuid4()))
        extra_json = self._redact(canonical_json(dict(extra) if extra is not None else {})) or "{}"
        with self._lock, self._transaction() as tx:
            for col, val, table in (
                ("activity_id", activity_id, "activities"),
                ("jar_id", jar_id, "cookie_jars"),
                ("exit_id", exit_id, "exits"),
                ("supersedes_id", supersedes_id, "assessments"),
            ):
                if val is not None:
                    row = tx.execute(f"SELECT 1 FROM {table} WHERE id = ?", (val,)).fetchone()
                    if row is None:
                        raise ValueError(f"assessment reference {col}={val} not found in {table}")
            _ = tx.execute(
                "INSERT INTO assessments (id, created_at_utc, assessor, verdict, activity_id, jar_id, exit_id, notes, supersedes_id, extra_json) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    assessment_id,
                    format_timestamp(created_at),
                    assessor,
                    verdict,
                    activity_id,
                    jar_id,
                    exit_id,
                    self._redact(notes),
                    supersedes_id,
                    extra_json,
                ),
            )
        return assessment_id

    def register_network_log_profile(
        self,
        profile: str,
        *,
        ingest_version: int,
        captures_dns: bool = False,
        captures_relay_tcp: bool = False,
        captures_nflog: bool = False,
        captures_netlog_http: bool = False,
        captures_http_resource_type: bool = False,
        notes: str = "",
    ) -> None:
        with self._lock, self._transaction() as tx:
            _ = tx.execute(
                """
                INSERT INTO network_log_profiles (
                    profile, ingest_version, captures_dns, captures_relay_tcp, captures_nflog,
                    captures_netlog_http, captures_http_resource_type, notes
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(profile) DO UPDATE SET
                    ingest_version = excluded.ingest_version,
                    captures_dns = excluded.captures_dns,
                    captures_relay_tcp = excluded.captures_relay_tcp,
                    captures_nflog = excluded.captures_nflog,
                    captures_netlog_http = excluded.captures_netlog_http,
                    captures_http_resource_type = excluded.captures_http_resource_type,
                    notes = excluded.notes
                """,
                (
                    profile,
                    int(ingest_version),
                    1 if captures_dns else 0,
                    1 if captures_relay_tcp else 0,
                    1 if captures_nflog else 0,
                    1 if captures_netlog_http else 0,
                    1 if captures_http_resource_type else 0,
                    notes,
                ),
            )

    def record_ip_observation(
        self,
        ip: str,
        *,
        source: str,
        asn: int | None = None,
        as_org: str | None = None,
        country: str | None = None,
        observed_at: datetime | str | float | None = None,
        extra: Mapping[str, Any] | None = None,
    ) -> int:
        ip_norm = str(ipaddress.ip_address(ip))
        extra_json = self._redact(canonical_json(dict(extra) if extra is not None else {})) or "{}"
        with self._lock, self._transaction() as tx:
            cur = tx.execute(
                """
                INSERT INTO ip_observations (ip, observed_at_utc, source, asn, as_org, country, extra_json)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (ip_norm, format_timestamp(observed_at), source, asn, as_org, country, extra_json),
            )
            rowid = cur.lastrowid
        return int(rowid or 0)

    def record_cookie_attributes(
        self,
        jar_id: str,
        cookies: Iterable[Mapping[str, Any]],
        *,
        source: str,
    ) -> int:
        """Attach same_site / wreq same_site flags / partition_key metadata without changing jar hash IDs.

        Never overwrites an existing non-null attribute with NULL. domain/path keys are
        aligned to exact strings stored in cookie_jars.cookies_json so PK lookups match.
        """
        cookie_list = list(cookies)
        with self._lock, self._transaction() as tx:
            row = tx.execute(
                "SELECT cookies_json FROM cookie_jars WHERE id = ?", (jar_id,)
            ).fetchone()
            if row is None:
                raise ValueError(f"unknown cookie jar {jar_id}")
            stored = json.loads(row["cookies_json"])
            lookup: dict[tuple[str, str, str], tuple[str, str]] = {}
            for sc in stored:
                sd = str(sc.get("domain") or "")
                sp = str(sc.get("path") or "/")
                key = (str(sc["name"]), sd.lower().lstrip("."), sp)
                lookup[key] = (sd, sp)

            payloads: list[tuple[Any, ...]] = []
            for c in cookie_list:
                name = str(c["name"])
                in_d = str(c.get("domain") or "")
                in_p = str(c.get("path") or "/")
                hit = lookup.get((name, in_d.lower().lstrip("."), in_p))
                if hit is None:
                    raise ValueError(
                        f"cookie {name} domain={in_d} path={in_p} not found in jar {jar_id}"
                    )
                sd, sp = hit
                ss_raw = c.get("same_site") if c.get("same_site") is not None else c.get("sameSite")
                ss = None
                if isinstance(ss_raw, str) and ss_raw.strip():
                    low = ss_raw.strip().lower()
                    ss = {"lax": "Lax", "strict": "Strict", "none": "None"}.get(low, ss_raw.strip())
                lax_raw = c.get("same_site_lax")
                strict_raw = c.get("same_site_strict")
                lax_i = (
                    _bool_int(lax_raw)
                    if isinstance(lax_raw, bool)
                    else (int(lax_raw) if lax_raw in (0, 1) else None)
                )
                strict_i = (
                    _bool_int(strict_raw)
                    if isinstance(strict_raw, bool)
                    else (int(strict_raw) if strict_raw in (0, 1) else None)
                )
                if ss is None:
                    if lax_i == 1:
                        ss = "Lax"
                    elif strict_i == 1:
                        ss = "Strict"
                pk = (
                    c.get("partition_key")
                    if c.get("partition_key") is not None
                    else c.get("partitionKey")
                )
                pk_s = (
                    pk if isinstance(pk, str) else (canonical_json(pk) if pk is not None else None)
                )
                extra_j = self._redact(canonical_json(dict(c.get("extra") or {}))) or "{}"
                payloads.append((jar_id, name, sd, sp, ss, lax_i, strict_i, pk_s, source, extra_j))

            _ = tx.executemany(
                """
                INSERT INTO jar_cookie_attributes (
                    jar_id, name, domain, path, same_site, same_site_lax, same_site_strict,
                    partition_key, source, extra_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(jar_id, name, domain, path) DO UPDATE SET
                    same_site = COALESCE(excluded.same_site, jar_cookie_attributes.same_site),
                    same_site_lax = COALESCE(excluded.same_site_lax, jar_cookie_attributes.same_site_lax),
                    same_site_strict = COALESCE(excluded.same_site_strict, jar_cookie_attributes.same_site_strict),
                    partition_key = COALESCE(excluded.partition_key, jar_cookie_attributes.partition_key),
                    source = excluded.source,
                    extra_json = excluded.extra_json
                """,
                payloads,
            )
        return len(payloads)
