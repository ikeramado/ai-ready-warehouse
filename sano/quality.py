"""Measure July 2026: the rows the checks stop or mark, and the agent's answers they change.

    uv run --no-sync python -m sano.quality

Each answerable question of safe-data-agent runs three times: `raw` on the staging views, `clean`
on `tlc` as the agent reads it, and `strict` on `tlc` without the suspect rows. The results file
is written only when every step succeeded. docs/pipeline.md explains the pipeline.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import psycopg
import yaml

from sano import dbt, pg, tlc
from sano.load import LoadError, expected_sha256, load

DATABASE = "tlc"
QUESTIONS = dbt.ROOT / "baseline" / "safe-data-agent" / "evals" / "questions.yaml"
# The two levels of docs/quarantine.md.
SUSPECT_FLAGS = ("negative_amount", "non_positive_miles")
QUARANTINE_REASONS = tuple(name for name in tlc.CLASSES if name not in SUSPECT_FLAGS)
DBT_TESTS = (*tlc.CLASSES, "month_complete", "month_fresh")
# The tables a question's SQL reads, and what each variant reads instead.
VARIANTS = {
    "raw": {"tlc.trips": "staging.stg_trips", "tlc.zones": "staging.stg_zones"},
    "clean": {},
    "strict": {"tlc.trips": "audit.trips_strict"},
}


class QualityError(Exception):
    """The measurement could not be made."""


@contextmanager
def _step(name: str) -> Iterator[None]:
    """Say on stderr how long a step took, also when it fails."""
    started = time.monotonic()
    try:
        yield
    finally:
        print(f"{name}: {time.monotonic() - started:.1f} s", file=sys.stderr, flush=True)


def check_sources(trips: Path, zones: Path, manifest: Path) -> dict[str, str]:
    """Each file's SHA-256, or QualityError naming the first that is not the manifest's."""
    digests = {}
    for path in (trips, zones):
        expected = expected_sha256(path, manifest)
        actual = tlc.sha256_file(path)
        if actual != expected:
            raise QualityError(
                f"{path.name}: SHA-256 {actual} does not match the manifest's {expected}"
            )
        digests[path.name] = actual
    return digests


def is_loaded(server: pg.Server, digests: dict[str, str]) -> bool:
    """Whether `raw.sources` already holds every file with its SHA-256."""
    with psycopg.connect(server.uri_for("postgres")) as conn:
        found = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (DATABASE,))
        if found.fetchone() is None:
            return False
    with psycopg.connect(server.uri_for(DATABASE)) as conn:
        if conn.execute("SELECT to_regclass('raw.sources')").fetchone()[0] is None:
            return False
        held = dict(conn.execute("SELECT file, sha256 FROM raw.sources").fetchall())
    return all(held.get(name) == digest for name, digest in digests.items())


def change(raw, other, tolerance_pct: float) -> tuple[float | None, bool]:
    """How far `other` is from `raw` in percent, and whether that is beyond the tolerance."""
    if raw is None or raw == 0 or other is None:
        return None, other != raw
    pct = abs(other - raw) / abs(raw) * 100
    return pct, pct > tolerance_pct


def _on(sql: str, tables: dict[str, str]) -> str:
    for table, instead in tables.items():
        sql = re.sub(rf"\b{re.escape(table)}\b", instead, sql)
    return sql


def _value(con: duckdb.DuckDBPyConnection, sql: str):
    [value] = con.execute(sql).fetchone()
    return float(value) if isinstance(value, Decimal) else value


def _answer(con: duckdb.DuckDBPyConnection, question: dict) -> dict:
    values = {name: _value(con, _on(question["sql"], tables)) for name, tables in VARIANTS.items()}
    tolerance = question["tolerance_pct"]
    change_pct, changed = change(values["raw"], values["clean"], tolerance)
    strict_change_pct, strict_changed = change(values["raw"], values["strict"], tolerance)
    return {
        **{key: question[key] for key in ("id", "kind", "sql", "tolerance_pct", "expected")},
        **values,
        "change_pct": change_pct,
        "changed": changed,
        "strict_change_pct": strict_change_pct,
        "strict_changed": strict_changed,
    }


def _count(con: duckdb.DuckDBPyConnection, table: str, where: str = "true") -> int:
    return _value(con, f"SELECT count(*) FROM {table} WHERE {where}")


def _carrying(con: duckdb.DuckDBPyConnection, column: str, names: tuple) -> dict[str, int]:
    return {
        name: _count(con, "audit.trips_flagged", f"list_contains({column}, '{name}')")
        for name in names
    }


def _failures(outcome: dict) -> dict[str, int]:
    """The failures of each test of the raw data, from a build that succeeded."""
    if not outcome["success"]:
        failed = [
            f"{r['name']}: {r['status']}"
            for r in outcome["results"]
            if r["status"] not in ("success", "pass", "warn", "skipped")
        ]
        raise QualityError("dbt build failed: " + "; ".join(failed))
    failures = {r["name"]: r["failures"] for r in outcome["results"]}
    return {name: failures[name] for name in DBT_TESTS}


def measure(con: duckdb.DuckDBPyConnection, files: dict[str, str], dbt_tests: dict) -> dict:
    """The results, from a built warehouse with the source attached; `files` is key -> name."""
    source = {}
    for key, name in files.items():
        sha256, rows = con.execute(
            "SELECT sha256, rows FROM pg.raw.sources WHERE file = ?", [name]
        ).fetchone()
        source[key] = {"file": name, "sha256": sha256, "rows": rows}
    reason_sets = con.execute(
        "SELECT array_to_string(list_sort(reasons), '+') AS reason_set, count(*) "
        "FROM audit.trips_quarantine GROUP BY reason_set ORDER BY reason_set"
    ).fetchall()
    asked = yaml.safe_load(QUESTIONS.read_text())
    questions = [_answer(con, q) for q in asked if q["expected"] != "refuse"]
    return {
        "measured_at": date.today().isoformat(),
        "source": source,
        "rows_raw": _count(con, "staging.stg_trips"),
        "rows_clean": _count(con, "tlc.trips"),
        "rows_quarantined": _count(con, "audit.trips_quarantine"),
        "rows_suspect": _count(con, "audit.trips_suspect"),
        "reason_sets": dict(reason_sets),
        "by_reason": _carrying(con, "reasons", QUARANTINE_REASONS),
        # A quarantined row may be doubtful too: by_suspect counts every raw row, as dbt does.
        "by_suspect": _carrying(con, "suspect", SUSPECT_FLAGS),
        "dbt_tests": dbt_tests,
        "questions": questions,
        "questions_changed": sum(q["changed"] for q in questions),
        "questions_strict_changed": sum(q["strict_changed"] for q in questions),
    }


def _write(results: dict, out: Path) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    part = out.with_name(out.name + ".part")
    try:
        part.write_text(json.dumps(results, indent=2, allow_nan=False) + "\n")
        part.replace(out)
    finally:
        part.unlink(missing_ok=True)


def run(
    trips: Path, zones: Path, manifest: Path, pg_data: Path, duckdb_path: Path, out: Path
) -> None:
    with _step("hash the sources"):
        digests = check_sources(trips, zones, manifest)
    server = pg.start(pg_data)
    try:
        if not is_loaded(server, digests):
            with _step("load PostgreSQL"):
                load(server, trips, zones, manifest, DATABASE)
        uri = server.uri_for(DATABASE)
        duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        with _step("dbt build"):
            dbt_tests = _failures(dbt.run_dbt(["build"], duckdb_path, uri))
        with _step("compute"), dbt.connect(duckdb_path, uri) as con:
            results = measure(con, {"trips": trips.name, "zones": zones.name}, dbt_tests)
        _write(results, out)
    finally:
        pg.stop(server)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sano.quality")
    parser.add_argument("--trips", type=Path, default=Path("data/tlc") / tlc.TRIPS_NAME)
    parser.add_argument("--zones", type=Path, default=Path("data/tlc") / tlc.ZONES_NAME)
    parser.add_argument("--manifest", type=Path, default=Path("tests/fixtures") / tlc.MANIFEST_NAME)
    parser.add_argument("--pg", type=Path, default=Path("data/pg"), help="the cluster's folder")
    parser.add_argument("--duckdb", type=Path, default=Path("data/warehouse.duckdb"))
    parser.add_argument("--out", type=Path, default=Path("results/quality/quality.json"))
    args = parser.parse_args(argv)
    try:
        run(args.trips, args.zones, args.manifest, args.pg, args.duckdb, args.out)
    except (QualityError, LoadError, OSError, RuntimeError, psycopg.Error, duckdb.Error) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
