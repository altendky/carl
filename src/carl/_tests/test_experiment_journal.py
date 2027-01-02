"""Tests for the standalone experiment observation journal."""

import asyncio
import json
import os
import sqlite3
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

from carl.core.experiment_journal import (
    EMPTY_JAR_ID,
    ClientProfile,
    ExitRecipe,
    OutcomeObservation,
    merge_cdp_cookie_metadata,
)
from carl.io.experiment_journal import (
    _SCHEMA_VERSION,
    ActivityJournalStore,
    fetch_cdp_cookies,
    open_journal_readonly,
)


def make_recipe(port: int = 18628, token: str = "Tok1234567890abcdefg1") -> ExitRecipe:
    return ExitRecipe(
        group_name="decodo_mobile",
        network_path=("decodo", "personal", "carl"),
        gateway_host="gate.decodo.com",
        gateway_port=port,
        sticky_username=f"user-testproxyuser-country-us-session-{token}-sessionduration-60",
        session_token=token,
        session_duration_minutes=60,
        credential_id="testproxyuser",
    )


def make_client() -> ClientProfile:
    return ClientProfile(
        client_kind="carl_wreq",
        product="wreq-chrome154",
        proxy_mechanism="decodo_direct",
        transport_stack="ebay_anonymous",
    )


def cookie(name: str, value: str, domain: str = ".ebay.com", **extra: object) -> dict[str, object]:
    base: dict[str, object] = {"name": name, "value": value, "domain": domain, "path": "/"}
    base.update(extra)
    return base


def private_dir(tmp_path: Path) -> Path:
    d = tmp_path / "private-journal"
    d.mkdir(mode=0o700)
    return d


def test_private_permissions_and_symlink_rejection(tmp_path: Path) -> None:
    d = tmp_path / "created-journal-dir"
    db_file = d / "journal.sqlite3"
    with ActivityJournalStore(db_file):
        pass
    assert stat.S_IMODE(d.stat().st_mode) == 0o700
    assert stat.S_IMODE(db_file.stat().st_mode) == 0o600

    link_path = d / "link.sqlite3"
    link_path.symlink_to(db_file)
    with pytest.raises(OSError):
        ActivityJournalStore(link_path)

    loose_dir = tmp_path / "loose"
    loose_dir.mkdir(mode=0o755)
    os.chmod(loose_dir, 0o755)
    with pytest.raises(PermissionError):
        ActivityJournalStore(loose_dir / "journal.sqlite3")


def test_jar_graph_empty_root_dedupe_and_lineage(tmp_path: Path) -> None:
    db = private_dir(tmp_path) / "journal.sqlite3"
    recipe = make_recipe()
    client = make_client()

    with ActivityJournalStore(db) as store:
        act1 = store.record_activity(
            "wreq_search",
            exit=recipe,
            client=client,
            input_jars=[[]],
            output_jar=[cookie("s", "v1"), cookie("_abck", "a1")],
            exit_ip="99.130.242.100",
            site="ebay",
            query="coffee maker",
            outcome=OutcomeObservation(
                classification="usable_results", http_status=200, listing_count=60, worked=True
            ),
        )
        row = (
            open_journal_readonly(db)
            .execute("SELECT * FROM activities WHERE id = ?", (act1,))
            .fetchone()
        )
        assert row is not None
        assert row["input_jar_id"] == EMPTY_JAR_ID
        assert row["output_jar_id"] != EMPTY_JAR_ID
        assert row["cookies_changed"] == 1
        assert row["worked"] == 1
        jar_out_1 = row["output_jar_id"]

        ro = open_journal_readonly(db)
        try:
            jar_row = ro.execute("SELECT * FROM cookie_jars WHERE id = ?", (jar_out_1,)).fetchone()
            lineage_row = ro.execute(
                "SELECT * FROM jar_lineages WHERE id = ?", (jar_row["lineage_id"],)
            ).fetchone()
            assert lineage_row["origin_exit_id"] == recipe.exit_id()
            assert lineage_row["origin_exit_ip"] == "99.130.242.100"
            assert lineage_row["first_jar_id"] == jar_out_1
            lineage_count_before = ro.execute("SELECT COUNT(*) FROM jar_lineages").fetchone()[0]
        finally:
            ro.close()

        act2 = store.record_activity(
            "wreq_search",
            exit=recipe,
            client=client,
            input_jars=[jar_out_1],
            output_jar=[cookie("_abck", "a1"), cookie("s", "v1")],
            outcome=OutcomeObservation(
                classification="usable_results", http_status=200, worked=True
            ),
        )
        ro = open_journal_readonly(db)
        try:
            row2 = ro.execute("SELECT * FROM activities WHERE id = ?", (act2,)).fetchone()
            assert row2["input_jar_id"] == jar_out_1
            assert row2["output_jar_id"] == jar_out_1
            assert row2["cookies_changed"] == 0
            assert (
                ro.execute("SELECT COUNT(*) FROM jar_lineages").fetchone()[0]
                == lineage_count_before
            )
        finally:
            ro.close()

        act3 = store.record_activity(
            "wreq_search",
            exit=recipe,
            client=client,
            input_jars=[jar_out_1],
            output_jar=[cookie("s", "v1"), cookie("bm_sv", "b9")],
        )
        ro = open_journal_readonly(db)
        try:
            row3 = ro.execute("SELECT * FROM activities WHERE id = ?", (act3,)).fetchone()
            jar3 = ro.execute(
                "SELECT * FROM cookie_jars WHERE id = ?", (row3["output_jar_id"],)
            ).fetchone()
            assert row3["output_jar_id"] != jar_out_1
            assert jar3["lineage_id"] == jar_row["lineage_id"]
            domains = {
                r["domain"]
                for r in ro.execute(
                    "SELECT domain FROM jar_domains WHERE jar_id = ?", (jar3["id"],)
                )
            }
            assert domains == {".ebay.com"}
        finally:
            ro.close()


def test_multi_input_merge_is_local_and_ordered(tmp_path: Path) -> None:
    db = private_dir(tmp_path) / "journal.sqlite3"
    recipe = make_recipe()

    with ActivityJournalStore(db) as store:
        a1 = store.record_activity(
            "navigate",
            exit=recipe,
            input_jars=[[]],
            output_jar=[
                cookie("s", "ebay-val", ".ebay.com"),
                cookie("IDE", "trackA", ".doubleclick.net"),
            ],
        )
        jar_e = store_activity_output(db, a1)
        a2 = store.record_activity(
            "navigate",
            exit=recipe,
            input_jars=[[]],
            output_jar=[
                cookie("fr", "fb-val", ".facebook.com"),
                cookie("IDE", "trackB", ".doubleclick.net"),
            ],
        )
        jar_f = store_activity_output(db, a2)

        merged_output = [
            cookie("s", "ebay-val", ".ebay.com"),
            cookie("IDE", "trackA", ".doubleclick.net"),
            cookie("fr", "fb-val", ".facebook.com"),
        ]
        merge_id = store.record_activity(
            "merge_jars",
            is_network=False,
            input_jars=[jar_e, jar_f],
            output_jar=merged_output,
            notes="left_wins base ebay",
        )
        ro = open_journal_readonly(db)
        try:
            mrow = ro.execute("SELECT * FROM activities WHERE id = ?", (merge_id,)).fetchone()
            assert mrow["is_network"] == 0
            assert mrow["worked"] is None
            assert mrow["http_status"] is None
            assert mrow["input_jar_id"] == jar_e
            assert mrow["exit_id"] is None
            inputs = list(
                ro.execute(
                    "SELECT position, jar_id FROM activity_jar_inputs WHERE activity_id = ? ORDER BY position",
                    (merge_id,),
                )
            )
            assert [(r["position"], r["jar_id"]) for r in inputs] == [(0, jar_e), (1, jar_f)]
        finally:
            ro.close()

        got = store.get_jar_cookies(mrow["output_jar_id"])
        assert sorted(got, key=lambda c: (c["domain"], c["name"])) == sorted(
            merged_output, key=lambda c: (c["domain"], c["name"])
        )


def store_activity_output(db: Path, activity_id: str) -> str:
    ro = open_journal_readonly(db)
    try:
        row = ro.execute(
            "SELECT output_jar_id FROM activities WHERE id = ?", (activity_id,)
        ).fetchone()
        assert row is not None and row["output_jar_id"] is not None
        return str(row["output_jar_id"])
    finally:
        ro.close()


def test_partitioned_cookies_and_cross_site_domains(tmp_path: Path) -> None:
    db = private_dir(tmp_path) / "journal.sqlite3"
    with ActivityJournalStore(db) as store:
        aid = store.record_activity(
            "filter_cookies",
            is_network=False,
            input_jars=[[]],
            output_jar=[
                cookie(
                    "IDE",
                    "same",
                    ".doubleclick.net",
                    partitionKey={"topLevelSite": "https://ebay.com"},
                ),
                cookie(
                    "IDE",
                    "same",
                    ".doubleclick.net",
                    partitionKey={"topLevelSite": "https://facebook.com"},
                ),
            ],
            notes="test partition scoping",
        )
        jid = store_activity_output(db, aid)
        assert len(store.get_jar_cookies(jid)) == 2
        ro = open_journal_readonly(db)
        try:
            n = ro.execute(
                "SELECT COUNT(*) FROM jar_domains WHERE domain = ?", (".doubleclick.net",)
            ).fetchone()[0]
            assert n == 1
        finally:
            ro.close()


def test_tiered_activities_persistence_and_readonly(tmp_path: Path) -> None:
    db = private_dir(tmp_path) / "journal.sqlite3"
    with ActivityJournalStore(db) as store:
        batch_id = store.record_activity(
            "batch", kind="batch", is_network=False, input_jars=None, output_jar=None
        )
        run_id = store.record_activity(
            "capture_session",
            kind="session",
            is_network=True,
            parent_id=batch_id,
            exit=make_recipe(),
            input_jars=[[]],
            output_jar=None,
        )
        store.record_activity(
            "navigate",
            parent_id=run_id,
            exit=make_recipe(),
            input_jars=[[]],
            output_jar=[cookie("bm_s", "x")],
        )
        store.finish_activity(run_id)
        store.finish_activity(batch_id)

    ro = open_journal_readonly(db)
    try:
        brow = ro.execute("SELECT * FROM activities WHERE id = ?", (batch_id,)).fetchone()
        assert brow["ended_at_utc"] is not None
        assert brow["duration_ms"] is not None and brow["duration_ms"] >= 0
        assert brow["input_jar_id"] is None and brow["output_jar_id"] is None
        children = list(ro.execute("SELECT id FROM activities WHERE parent_id = ?", (batch_id,)))
        assert len(children) == 1
        with pytest.raises(sqlite3.OperationalError):
            ro.execute(
                "INSERT INTO observations (id, happened_at, recorded_at, text, extra_json) VALUES ('x','x','x','x','{}')"
            )
    finally:
        ro.close()


def test_observations_intervals_links_and_secret_redaction(tmp_path: Path) -> None:
    db = private_dir(tmp_path) / "journal.sqlite3"
    with ActivityJournalStore(db, secrets_to_redact=["supersecretpw"]) as store:
        aid = store.record_activity(
            "wreq_search",
            exit=make_recipe(),
            outcome=OutcomeObservation(
                error_type="ProxyError",
                error_message="auth failed with supersecretpw",
                worked=False,
            ),
        )
        exit_id = make_recipe().exit_id()
        oid = store.record_observation(
            "Decodo mobile credits exhausted",
            happened_at="2026-12-30T23:48:00Z",
            until_at="2026-12-31T00:05:00Z",
            category="proxy_credits",
            links=[("group", "decodo_mobile")],
        )
        store.link_observation(oid, "activity", aid)
        store.record_assessment(
            assessor="human",
            verdict="suspect_external_quota",
            activity_id=aid,
            notes="matches credit window",
        )
        rid = store.record_assessment(
            assessor="agent",
            verdict="speculative_note",
            exit_id=exit_id,
            notes="password must not leak: supersecretpw",
        )
        assert rid

        ro = open_journal_readonly(db)
        try:
            arow = ro.execute(
                "SELECT error_message FROM activities WHERE id = ?", (aid,)
            ).fetchone()
            assert arow["error_message"] == "auth failed with ***"
            assert "supersecretpw" not in arow["error_message"]
            obs = ro.execute("SELECT * FROM observations WHERE id = ?", (oid,)).fetchone()
            assert obs["until_at"].startswith("2026-12-31T00:05:00")
            assert obs["happened_at"].startswith("2026-12-30T23:48:00")
            links = {
                r["entity_type"]
                for r in ro.execute(
                    "SELECT entity_type FROM observation_links WHERE observation_id = ?", (oid,)
                )
            }
            assert links == {"group", "activity"}
            reverse_links = list(
                ro.execute(
                    "SELECT observation_id FROM observation_links WHERE entity_type = 'activity' AND entity_id = ?",
                    (aid,),
                )
            )
            assert len(reverse_links) == 1
            arow_assess = ro.execute(
                "SELECT notes FROM assessments WHERE assessor = 'agent'"
            ).fetchone()
            assert "supersecretpw" not in arow_assess["notes"]
        finally:
            ro.close()


def test_cli_observe_query_summary(tmp_path: Path) -> None:
    db = str(private_dir(tmp_path) / "cli.sqlite3")
    r1 = subprocess.run(
        [
            sys.executable,
            "-m",
            "carl.experiment_journal_cli",
            "observe",
            "credits back",
            "--group",
            "decodo_mobile",
            "--db",
            db,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert r1.returncode == 0, r1.stderr
    obs_id = json.loads(r1.stdout)["observation_id"]

    r2 = subprocess.run(
        [
            sys.executable,
            "-m",
            "carl.experiment_journal_cli",
            "query",
            f"SELECT text FROM observations WHERE id = '{obs_id}'",
            "--db",
            db,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert r2.returncode == 0, r2.stderr
    rows = json.loads(r2.stdout)
    assert rows == [{"text": "credits back"}]

    r3 = subprocess.run(
        [
            sys.executable,
            "-m",
            "carl.experiment_journal_cli",
            "query",
            f"DELETE FROM observations WHERE id = '{obs_id}'",
            "--db",
            db,
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert r3.returncode != 0

    r4 = subprocess.run(
        [sys.executable, "-m", "carl.experiment_journal_cli", "summary", "--db", db],
        capture_output=True,
        text=True,
        check=False,
    )
    assert r4.returncode == 0, r4.stderr
    assert json.loads(r4.stdout)["observations"] == 1


def test_network_logs_v1_migration_and_activity_linkage(tmp_path: Path) -> None:
    from carl.io.experiment_journal import _SCHEMA

    d = private_dir(tmp_path)
    db_file = d / "journal.sqlite3"
    conn = sqlite3.connect(db_file)
    os.chmod(db_file, 0o600)
    v1_schema = _SCHEMA.replace(",\n    network_log_profile TEXT", "")
    for stmt in v1_schema.split(";"):
        if (
            stmt.strip()
            and "network_logs" not in stmt
            and "activities_network_log_profile" not in stmt
        ):
            conn.execute(stmt)
    conn.execute("PRAGMA user_version = 1")
    conn.execute(
        "INSERT INTO observations (id, happened_at, recorded_at, text) VALUES ('o1', '2026-01-01', '2026-01-01', 'pre')",
    )
    conn.commit()
    conn.close()

    base = 1700000000.0
    with ActivityJournalStore(db_file, secrets_to_redact=["proxySecret99"]) as journal:
        version = journal._connection.execute("PRAGMA user_version").fetchone()[0]
        assert version == _SCHEMA_VERSION
        obs = journal._connection.execute(
            "SELECT text FROM observations WHERE id = 'o1'"
        ).fetchone()
        assert obs["text"] == "pre"

        sess_id = journal.record_activity(
            "pr_netns_session",
            kind="session",
            started_at=base,
            ended_at=base + 100.0,
            site="ebay",
        )
        home_id = journal.record_activity(
            "home_initial",
            parent_id=sess_id,
            started_at=base + 10.0,
            ended_at=base + 20.0,
        )
        search_id = journal.record_activity(
            "search_1",
            parent_id=sess_id,
            started_at=base + 40.0,
            ended_at=base + 60.0,
        )
        n = journal.record_network_logs(
            sess_id,
            [
                {
                    "epoch": base + 15.0,
                    "event": "dns_query",
                    "transport": "udp",
                    "dst_ip": "127.0.0.1",
                    "dst_port": 53,
                    "hostname": "www.ebay.com",
                    "outcome": "answered_fake",
                },
                {
                    "epoch": base + 50.0,
                    "event": "packet",
                    "transport": "udp",
                    "dst_ip": "1.2.3.4",
                    "dst_port": 19302,
                    "outcome": "dropped_policy",
                    "packet_count": 12,
                    "detail": "auth proxySecret99 failed",
                    "data": {"note": "proxySecret99"},
                },
                {
                    "epoch": base + 80.0,
                    "event": "connect_open",
                    "dst_ip": "198.18.0.1",
                    "dst_port": 443,
                    "outcome": "opened",
                },
                {
                    "epoch": base + 99.0,
                    "event": "chrome_request_failed",
                    "outcome": "chrome_failed",
                    "activity_id": search_id,
                },
            ],
        )
        assert n == 4

    ro = open_journal_readonly(db_file)
    try:
        rows = {
            r["epoch"]: dict(r)
            for r in ro.execute(
                "SELECT * FROM network_logs WHERE session_activity_id = ?", (sess_id,)
            )
        }
        assert rows[base + 15.0]["activity_id"] == home_id
        assert rows[base + 15.0]["ts_utc"] is not None
        r2 = rows[base + 50.0]
        assert r2["activity_id"] == search_id
        assert r2["packet_count"] == 12
        assert r2["detail"] == "auth *** failed"
        assert "proxySecret99" not in r2["data_json"]
        assert rows[base + 80.0]["activity_id"] == sess_id
        assert rows[base + 99.0]["activity_id"] == search_id
    finally:
        ro.close()

    cli = subprocess.run(
        [
            sys.executable,
            "-m",
            "carl.experiment_journal_cli",
            "query",
            f"SELECT outcome, SUM(packet_count) AS pkts FROM network_logs WHERE session_activity_id = '{sess_id}' AND outcome = 'dropped_policy' GROUP BY outcome",
            "--db",
            str(db_file),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert cli.returncode == 0, cli.stderr
    assert json.loads(cli.stdout) == [{"outcome": "dropped_policy", "pkts": 12}]


def test_network_log_profile_distinguishes_unrecorded_from_zero_rows(tmp_path: Path) -> None:
    db_file = private_dir(tmp_path) / "journal.sqlite3"
    with ActivityJournalStore(db_file) as journal:
        uninstrumented = journal.record_activity(
            "carl_search", started_at=1700000000.0, ended_at=1700000005.0
        )
        instrumented = journal.record_activity(
            "pw_headless_netlog_session",
            kind="session",
            started_at=1700000100.0,
            ended_at=1700000200.0,
            network_log_profile="netns_full_v1",
        )
        zero_observed = journal.record_activity(
            "pw_headless_netlog_session",
            kind="session",
            started_at=1700000300.0,
            ended_at=1700000400.0,
        )
        n = journal.record_network_logs(zero_observed, [])
        assert n == 0
        assert (
            journal._connection.execute(
                "SELECT network_log_profile FROM activities WHERE id = ?", (uninstrumented,)
            ).fetchone()["network_log_profile"]
            is None
        )
        assert (
            journal._connection.execute(
                "SELECT network_log_profile FROM activities WHERE id = ?", (instrumented,)
            ).fetchone()["network_log_profile"]
            == "netns_full_v1"
        )
        assert (
            journal._connection.execute(
                "SELECT network_log_profile FROM activities WHERE id = ?", (zero_observed,)
            ).fetchone()["network_log_profile"]
            == "netns_full_v1"
        )
        # Uninstrumented session count of logs = 0, but profile is NULL -> not recorded, not observed zero.
        for sid in (uninstrumented, zero_observed):
            assert (
                journal._connection.execute(
                    "SELECT COUNT(*) AS n FROM network_logs WHERE session_activity_id = ?", (sid,)
                ).fetchone()["n"]
                == 0
            )

    # Also verify pure v2 DB migrates to v3 via ALTER TABLE
    import sqlite3 as _s

    c = _s.connect(str(db_file))
    c.close()
    with ActivityJournalStore(db_file) as journal:
        cols = [
            r["name"]
            for r in journal._connection.execute("PRAGMA table_info(activities)").fetchall()
        ]
        assert "network_log_profile" in cols
        assert journal._connection.execute("PRAGMA user_version").fetchone()[0] == _SCHEMA_VERSION


def test_v4_migration_absence_semantics_and_schema_parity(tmp_path: Path) -> None:
    import sqlite3 as _s

    from carl.core.experiment_journal import format_timestamp
    from carl.io.experiment_journal import _MIGRATIONS, _SCHEMA

    d = private_dir(tmp_path)
    db_file = d / "journal.sqlite3"
    raw = _s.connect(str(db_file))
    os.chmod(db_file, 0o600)
    for stmt in _SCHEMA.split(";"):
        if stmt.strip():
            raw.execute(stmt)
    for ver in (2, 3):
        for stmt in _MIGRATIONS[ver].split(";"):
            if stmt.strip():
                raw.execute(stmt)
        raw.execute(f"PRAGMA user_version = {ver}")
    assert raw.execute("PRAGMA user_version").fetchone()[0] == 3

    ts0 = format_timestamp(1700000000.0)
    raw.execute(
        "INSERT INTO cookie_jars (id, content_sha256, is_empty, cookie_count, cookie_names_json, cookies_json, first_seen_at_utc) VALUES (?, ?, 0, 1, ?, ?, ?)",
        ("j1", "h1", '["ns1"]', '[{"name":"ns1"}]', ts0),
    )
    raw.execute(
        "INSERT INTO cookie_jars (id, content_sha256, is_empty, cookie_count, cookie_names_json, cookies_json, first_seen_at_utc) VALUES (?, ?, 0, 2, ?, ?, ?)",
        ("j2", "h2", '["ns1","bm_sv"]', '[{"name":"ns1"}]', ts0),
    )
    acts = [
        ("s_old", "session", "old_sess", 1, None, None, None, "netns_full_v1"),
        ("q_wreq", "action", "jar_longevity_query", 1, "j1", None, "s_old", None),
        ("q_cross", "action", "pr_netns_cross_check", 1, "j1", None, None, None),
        ("q_full", "action", "wreq_search", 1, "j1", "j1", None, None),
        ("b1", "batch", "meta_batch", 0, None, None, None, None),
    ]
    for aid, kind, atype, is_net, ij, oj, parent, nlp in acts:
        raw.execute(
            "INSERT INTO activities (id, parent_id, kind, action_type, is_network, started_at_utc, exit_ip, input_jar_id, output_jar_id, data_json, network_log_profile) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '{}', ?)",
            (aid, parent, kind, atype, is_net, ts0, "198.51.100.10", ij, oj, nlp),
        )
    nlog_rows = [
        (1, "http_response", None, None, 202, None, "{}", "network_logs_http"),
        (2, "http_response", None, None, 200, None, '{"resource_type":"xhr"}', "network_logs_http"),
        (
            3,
            "chrome_request_failed",
            None,
            None,
            None,
            None,
            '{"resource_type":"script"}',
            "network_logs_http",
        ),
        (4, "packet_drop", "dropped_policy", "tcp", None, None, "{}", "network_logs_drop_uid_null"),
        (5, "packet_drop", "dropped_policy", "tcp", None, 1000, "{}", "network_logs_drop_uid_1000"),
    ]
    for i, ev, outcome, tr, st, uid, dj, _ in nlog_rows:
        raw.execute(
            "INSERT INTO network_logs (session_activity_id, activity_id, ts_utc, epoch, source, event, transport, dst_port, upstream_status, uid, outcome, packet_count, data_json) VALUES (?, ?, ?, ?, 'netns', ?, ?, 443, ?, ?, ?, 1, ?)",
            ("s_old", None, ts0, 1700000001.0 + i, ev, tr, st, uid, outcome, dj),
        )
    raw.commit()
    raw.close()

    with ActivityJournalStore(db_file) as store:
        ver = store._connection.execute("PRAGMA user_version").fetchone()[0]
        assert ver == _SCHEMA_VERSION
        assert store._connection.execute("PRAGMA foreign_key_check").fetchall() == []

        jt = {
            r[0]: r[1]
            for r in store._connection.execute(
                "SELECT id, jar_tracking FROM activities WHERE id IN ('q_wreq','q_cross','q_full','b1','s_old')"
            )
        }
        assert jt == {
            "q_wreq": "base_only_unexported_wreq",
            "q_cross": "input_only_out_unrecorded",
            "q_full": "full_snapshot",
            "b1": "not_applicable",
            "s_old": "none_recorded",
        }

        nrows = {
            (r[0], r[1]): (r[2], r[3], r[4])
            for r in store._connection.execute(
                "SELECT epoch, event, http_status, resource_type, noise_class FROM network_logs"
            )
        }
        base_ep = 1700000001.0
        r1 = next(v for (ep, ev), v in nrows.items() if abs(ep - (base_ep + 1)) < 1e-6)
        r2 = next(v for (ep, ev), v in nrows.items() if abs(ep - (base_ep + 2)) < 1e-6)
        r4 = next(v for (ep, ev), v in nrows.items() if abs(ep - (base_ep + 4)) < 1e-6)
        r5 = next(v for (ep, ev), v in nrows.items() if abs(ep - (base_ep + 5)) < 1e-6)
        assert r1[0] == 202 and r1[1] is None and r1[2] is None
        assert r2[0] == 200 and r2[1] == "xhr"
        assert r4[2] == "socketless_gateway_tail"
        assert r5[2] is None

        enriched = {
            (round(r[0] - base_ep), r[1], r[2]): r[3]
            for r in store._connection.execute(
                "SELECT epoch, http_status, event, resource_type_meaning FROM v_network_logs_enriched"
            )
        }
        assert enriched[(1, 202, "http_response")] == "not_captured_by_profile"
        assert enriched[(2, 200, "http_response")] == "present"
        assert enriched[(4, None, "packet_drop")] == "not_applicable_event"
        raw_n = store._connection.execute("SELECT COUNT(*) FROM network_logs").fetchone()[0]
        hs_n = store._connection.execute(
            "SELECT COUNT(*) FROM v_network_logs_high_signal"
        ).fetchone()[0]
        assert raw_n == 5 and hs_n == 4

        srow = store._connection.execute(
            "SELECT exit_asn, exit_asn_meaning FROM v_session_summary WHERE activity_id = 's_old'"
        ).fetchone()
        assert srow[0] is None and srow[1] == "no_ip_observation_at_or_before_activity"
        store.record_ip_observation(
            "198.51.100.10", source="ipinfo", asn=111, observed_at=1700000100.0
        )
        srow_after_only = store._connection.execute(
            "SELECT exit_asn, exit_asn_meaning FROM v_session_summary WHERE activity_id = 's_old'"
        ).fetchone()
        assert srow_after_only[0] is None
        store.record_ip_observation(
            "198.51.100.10",
            source="ipinfo",
            asn=222,
            as_org="ExampleCarrier",
            observed_at=1699999990.0,
        )
        srow_before = store._connection.execute(
            "SELECT exit_asn, exit_asn_meaning FROM v_session_summary WHERE activity_id = 's_old'"
        ).fetchone()
        assert srow_before[0] == 222 and srow_before[1] == "recorded"

        jrow0 = store._connection.execute(
            "SELECT measured_activity_count, pass_rate, pass_rate_meaning, has_ns1 FROM v_jar_summary WHERE jar_id = 'j1'"
        ).fetchone()
        assert (
            jrow0[0] == 0
            and jrow0[1] is None
            and jrow0[2] == "no_measured_activities"
            and jrow0[3] == 1
        )
        store.record_activity(
            "wreq_search",
            input_jars=["j1"],
            outcome=OutcomeObservation(worked=True, classification="usable_results"),
        )
        jrow1 = store._connection.execute(
            "SELECT pass_rate, pass_rate_meaning FROM v_jar_summary WHERE jar_id = 'j1'"
        ).fetchone()
        assert jrow1[0] == 1.0 and jrow1[1] == "measured"

        with pytest.raises(ValueError):
            store.record_assessment(
                assessor="analysis_rule_v1", verdict="test", jar_id="missing-jar"
            )
        a1 = store.record_assessment(
            assessor="analysis_rule_v1", verdict="early_guess", activity_id="s_old"
        )
        assert a1
        assert (
            store._connection.execute(
                "SELECT COUNT(*) FROM v_assessments_current WHERE id = ?", (a1,)
            ).fetchone()[0]
            == 1
        )
        a2 = store.record_assessment(
            assessor="analysis_rule_v1",
            verdict="revised",
            activity_id="s_old",
            supersedes_id=a1,
            extra={"reason": "new measurement"},
        )
        assert (
            store._connection.execute(
                "SELECT COUNT(*) FROM v_assessments_current WHERE id = ?", (a1,)
            ).fetchone()[0]
            == 0
        )
        assert (
            store._connection.execute(
                "SELECT COUNT(*) FROM v_assessments_current WHERE id = ?", (a2,)
            ).fetchone()[0]
            == 1
        )
        with pytest.raises(ValueError):
            store.record_observation("bad link", links=[("activity", "does-not-exist")])
        store.record_observation("group link ok", links=[("group", "some_group")], extra={"k": 1})
        assert store._connection.execute("PRAGMA foreign_key_check").fetchall() == []

    fresh_parent = tmp_path / "fresh-v4-private"
    fresh_parent.mkdir(mode=0o700)
    fresh_file = fresh_parent / "journal.sqlite3"
    with ActivityJournalStore(fresh_file):
        pass
    ro_m = sqlite3.connect(f"file:{db_file}?mode=ro", uri=True)
    ro_f = sqlite3.connect(f"file:{fresh_file}?mode=ro", uri=True)
    qm = ro_m.execute(
        "SELECT type, name, sql FROM sqlite_master WHERE type IN ('table','view') ORDER BY type, name"
    ).fetchall()
    qf = ro_f.execute(
        "SELECT type, name, sql FROM sqlite_master WHERE type IN ('table','view') ORDER BY type, name"
    ).fetchall()
    assert qm == qf
    ro_m.close()
    ro_f.close()


def test_v5_cookie_attributes_hash_continuity_and_null_meaning(tmp_path: Path) -> None:
    db = private_dir(tmp_path) / "journal.sqlite3"
    with ActivityJournalStore(db) as store:
        assert store._connection.execute("PRAGMA user_version").fetchone()[0] == _SCHEMA_VERSION
        a1 = store.record_activity(
            "mint",
            input_jars=[[]],
            output_jar=[cookie("ns1", "v1"), cookie("bm_sv", "b1")],
        )
        row_a1 = store._connection.execute(
            "SELECT output_jar_id FROM activities WHERE id=?", (a1,)
        ).fetchone()
        jar_id = row_a1["output_jar_id"]
        jar_row_before = store._connection.execute(
            "SELECT content_sha256, cookies_json FROM cookie_jars WHERE id=?", (jar_id,)
        ).fetchone()

        cov_before = store._connection.execute(
            "SELECT cookie_attr_rows, cookie_attrs_coverage_meaning FROM v_jar_summary WHERE jar_id=?",
            (jar_id,),
        ).fetchone()
        assert cov_before[0] == 0 and cov_before[1] == "not_recorded"

        empty_id_row = store._connection.execute(
            "SELECT jar_id, cookie_attrs_coverage_meaning FROM v_jar_summary WHERE is_empty=1"
        ).fetchone()
        assert empty_id_row["cookie_attrs_coverage_meaning"] == "empty_jar_no_attrs"

        n = store.record_cookie_attributes(
            jar_id,
            [cookie("ns1", "v1", sameSite="None")],
            source="test_playwright",
        )
        assert n == 1
        jar_row_after = store._connection.execute(
            "SELECT content_sha256, cookies_json FROM cookie_jars WHERE id=?", (jar_id,)
        ).fetchone()
        assert tuple(jar_row_before) == tuple(jar_row_after)

        partial = store._connection.execute(
            "SELECT cookie_attr_rows, cookie_attrs_coverage_meaning FROM v_jar_summary WHERE jar_id=?",
            (jar_id,),
        ).fetchone()
        assert partial[0] == 1 and partial[1] == "partial"

        # Pure NULL in a later partial update must not erase known same_site
        store.record_cookie_attributes(
            jar_id, [cookie("ns1", "v1", sameSite=None)], source="test_pure_null"
        )
        after_null = store._connection.execute(
            "SELECT same_site FROM jar_cookie_attributes WHERE jar_id=? AND name='ns1'",
            (jar_id,),
        ).fetchone()
        assert after_null[0] == "None"
        store.record_cookie_attributes(
            jar_id,
            [
                cookie("ns1", "v1", same_site_lax=True, same_site_strict=False),
                cookie("bm_sv", "b1", sameSite="Strict", partitionKey="https://top.example"),
            ],
            source="test_wreq",
        )
        attrs = {
            r[0]: tuple(r[1:])
            for r in store._connection.execute(
                "SELECT name, same_site, same_site_lax, partition_key, source FROM jar_cookie_attributes WHERE jar_id=? ORDER BY name",
                (jar_id,),
            )
        }
        assert attrs["bm_sv"][0] == "Strict" and attrs["bm_sv"][2] == "https://top.example"
        assert attrs["ns1"][0] == "Lax"
        assert attrs["ns1"][2] is None

        full = store._connection.execute(
            "SELECT cookie_attr_rows, cookie_attrs_coverage_meaning FROM v_jar_summary WHERE jar_id=?",
            (jar_id,),
        ).fetchone()
        assert full[0] == 2 and full[1] == "all_cookie_keys_present"

        with pytest.raises(ValueError):
            store.record_cookie_attributes(jar_id, [cookie("not_in_jar", "x")], source="bad")
        with pytest.raises(ValueError):
            store.record_cookie_attributes("missing-jar", [], source="bad")
        assert store._connection.execute("PRAGMA foreign_key_check").fetchall() == []


class _FakeCdpSession:
    def __init__(self, cookies: list[dict[str, Any]]) -> None:
        self._cookies = cookies
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def send(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((method, params))
        return {"cookies": self._cookies}


def test_cdp_partition_key_metadata_into_journal(tmp_path: Path) -> None:
    base_cookies = [
        cookie("s1", "v1", domain=".ebay.com", sameSite="Lax"),
        cookie("s2", "v2", domain="ebay.com"),
        cookie("s3", "v3", domain="www.ebay.com"),
    ]
    cdp_cookies = [
        {
            "name": "s1",
            "domain": ".ebay.com",
            "path": "/",
            "partitionKey": {"topLevelSite": "https://www.ebay.com", "hasCrossSiteAncestor": False},
            "sameSite": "None",
        },
        {
            "name": "s2",
            "domain": ".ebay.com",
            "path": "/",
            "partitionKey": {"topLevelSite": "https://other.example", "hasCrossSiteAncestor": True},
            "sameSite": "None",
        },
        {
            "name": "s3",
            "domain": ".ebay.com",
            "path": "/",
            "partitionKey": {"topLevelSite": "https://other.example", "hasCrossSiteAncestor": True},
        },
    ]
    fake = _FakeCdpSession(cdp_cookies)
    all_cookies = asyncio.run(fetch_cdp_cookies(fake))
    url_cookies = asyncio.run(fetch_cdp_cookies(fake, urls=["https://www.ebay.com/"]))
    assert all_cookies == cdp_cookies and url_cookies == cdp_cookies
    assert fake.calls == [
        ("Network.getCookies", {}),
        ("Network.getCookies", {"urls": ["https://www.ebay.com/"]}),
    ]

    merged = merge_cdp_cookie_metadata(base_cookies, all_cookies)
    assert all("partitionKey" not in original for original in base_cookies)
    assert merged[0]["partitionKey"] == cdp_cookies[0]["partitionKey"]
    assert merged[0]["sameSite"] == "Lax"
    assert merged[1]["partitionKey"] == cdp_cookies[1]["partitionKey"]
    assert merged[1]["sameSite"] == "None"
    assert "partitionKey" not in merged[2]

    db = private_dir(tmp_path) / "journal.sqlite3"
    with ActivityJournalStore(db) as store:
        act_id = store.record_activity(
            "wreq_search",
            exit=make_recipe(),
            client=make_client(),
            input_jars=[[]],
            output_jar=base_cookies,
            exit_ip="99.130.242.100",
            outcome=OutcomeObservation(
                classification="usable_results", http_status=200, worked=True
            ),
        )
        row = store._connection.execute(
            "SELECT output_jar_id FROM activities WHERE id=?", (act_id,)
        ).fetchone()
        jar_id = row["output_jar_id"]
        sha_before = store._connection.execute(
            "SELECT content_sha256 FROM cookie_jars WHERE id=?", (jar_id,)
        ).fetchone()[0]

        assert store.record_cookie_attributes(jar_id, merged, source="cdp-test") == 3
        attrs = {
            r["name"]: r
            for r in store._connection.execute(
                "SELECT name, same_site, partition_key FROM jar_cookie_attributes WHERE jar_id=?",
                (jar_id,),
            ).fetchall()
        }
        sha_after = store._connection.execute(
            "SELECT content_sha256 FROM cookie_jars WHERE id=?", (jar_id,)
        ).fetchone()[0]

    assert sha_after == sha_before
    assert attrs["s1"]["same_site"] == "Lax"
    assert json.loads(attrs["s1"]["partition_key"]) == cdp_cookies[0]["partitionKey"]
    assert attrs["s2"]["same_site"] == "None"
    assert json.loads(attrs["s2"]["partition_key"]) == cdp_cookies[1]["partitionKey"]
    assert attrs["s3"]["partition_key"] is None
