"""Command-line interface for the standalone experiment observation journal.

Run with: python -m carl.experiment_journal_cli --help
"""

import json
import sqlite3
from pathlib import Path

from cyclopts import App

from carl.io.experiment_journal import (
    ActivityJournalStore,
    open_journal_readonly,
)

app = App(
    name="experiment-journal",
    help="Record standalone observations and inspect the experiment journal DB.",
)


def _parse_links(raw_links: list[str] | None) -> list[tuple[str, str]]:
    links = []
    for item in raw_links or []:
        if ":" not in item:
            raise ValueError(f"--link must be entity_type:entity_id, got {item!r}")
        entity_type, entity_id = item.split(":", 1)
        links.append((entity_type, entity_id))
    return links


@app.command
def observe(
    text: str,
    *,
    category: str | None = None,
    group: str | None = None,
    happened_at: str | None = None,
    until: str | None = None,
    link: list[str] | None = None,
    db: Path | None = None,
) -> None:
    """Record a free-standing timestamped observation (optionally over an interval)."""
    links = _parse_links(link)
    if group:
        links.append(("group", group))
    with ActivityJournalStore(db) as store:
        observation_id = store.record_observation(
            text,
            happened_at=happened_at,
            until_at=until,
            category=category,
            links=links,
        )
    print(json.dumps({"observation_id": observation_id}))


@app.command
def query(sql: str, *, db: Path | None = None, limit: int = 1000) -> None:
    """Run a read-only SQL SELECT/WITH query against the journal DB and print JSON rows."""
    stripped = sql.lstrip()
    if not (stripped.upper().startswith("SELECT") or stripped.upper().startswith("WITH")):
        raise ValueError("Only SELECT or WITH queries are allowed.")
    conn = open_journal_readonly(db)
    try:
        cursor = conn.execute(sql)
        rows = [dict(row) for row in cursor.fetchmany(limit)]
    finally:
        conn.close()
    print(json.dumps(rows, indent=2, default=str))


@app.command
def summary(*, db: Path | None = None) -> None:
    """Print basic journal counts."""
    conn = open_journal_readonly(db)
    try:
        tables = (
            "exits",
            "client_profiles",
            "cookie_jars",
            "jar_lineages",
            "activities",
            "observations",
            "assessments",
            "network_logs",
            "network_log_profiles",
            "ip_observations",
            "jar_cookie_attributes",
        )
        counts = {}
        for table in tables:
            try:
                row = conn.execute(f"SELECT COUNT(*) AS n FROM {table}").fetchone()
            except sqlite3.OperationalError:
                counts[table] = None
                continue
            counts[table] = row["n"] if row else 0
    finally:
        conn.close()
    print(json.dumps(counts, indent=2))


def main() -> None:
    app()


if __name__ == "__main__":
    main()
