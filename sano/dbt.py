"""Run the dbt project in `dbt/` on a DuckDB file, with the PostgreSQL source attached.

The profile reads three environment variables; they are set only while dbt or DuckDB runs here.
DuckDB's `postgres` extension must already be in `.duckdb/extensions`
(scripts/duckdb_extensions.sh): nothing here installs it.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import jinja2
import yaml
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.environments import Environment
from dbt.cli.main import dbtRunner

ROOT = Path(__file__).resolve().parent.parent
PROJECT = ROOT / "dbt"
EXTENSIONS = ROOT / ".duckdb" / "extensions"
_SKIPPED_REFS = "dbt was unable to infer all dependencies"


@contextmanager
def _variables(duckdb_path: Path, pg_uri: str) -> Iterator[None]:
    """The profile's three environment variables, put back as they were on the way out."""
    values = {
        "SANO_DUCKDB": str(Path(duckdb_path).resolve()),
        "SANO_PG_URI": pg_uri,
        "SANO_DUCKDB_EXTENSIONS": str(EXTENSIONS),
    }
    before = {name: os.environ.get(name) for name in values}
    os.environ.update(values)
    try:
        yield
    finally:
        for name, value in before.items():
            if value is None:
                del os.environ[name]
            else:
                os.environ[name] = value


def _render(value):
    """A profile value with its `env_var` calls filled in, as dbt does."""
    if isinstance(value, dict):
        return {key: _render(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_render(item) for item in value]
    if isinstance(value, str):
        return jinja2.Template(value).render(env_var=os.environ.__getitem__)
    return value


@contextmanager
def connect(duckdb_path: Path, pg_uri: str) -> Iterator[duckdb.DuckDBPyConnection]:
    """A DuckDB connection opened by dbt-duckdb from the profile's target, `pg` attached."""
    with _variables(duckdb_path, pg_uri):
        profile = yaml.safe_load((PROJECT / "profiles.yml").read_text())["sano"]
        target = _render(profile["outputs"][profile["target"]])
        del target["type"]
        credentials = DuckDBCredentials.from_dict(target)
        connection = Environment.initialize_db(credentials)
    try:
        yield connection
    finally:
        connection.close()


def _close_dbt_connection() -> None:
    """dbt-duckdb keeps its DuckDB open after a run, which holds the file's lock."""
    environment = DuckDBConnectionManager._ENV
    if environment is not None:
        environment.close()
        DuckDBConnectionManager._ENV = None


def _invoke(args: list[str]):
    """One dbt invocation; its DuckDB connection is closed on the way out."""
    try:
        return dbtRunner().invoke(args)
    finally:
        _close_dbt_connection()


def _skipped_refs(outcome) -> bool:
    """Whether the run failed on a node whose refs dbt never resolved.

    The cause: dbt's parser resolves the refs only of nodes whose `created_at` is not before the
    loader's `started_at` (dbt/parser/manifest.py), both read from `time.time`. When the machine's
    clock steps back while dbt parses, new nodes look older than the loader and are skipped.
    """
    return not outcome.success and any(
        _SKIPPED_REFS in (r.message or "") for r in getattr(outcome.result, "results", [])
    )


def run_dbt(args: list[str], duckdb_path: Path, pg_uri: str) -> dict:
    """Run `dbt <args>`; return {"success", "results": [{"name", "status", "failures"}]}.

    An error before any node runs (a bad project, no connection) is one result named `dbt`,
    whose status holds the error.

    A run that failed because refs were skipped (see `_skipped_refs`) is run once more, and only
    once; the second run's outcome is returned. It parses from scratch: dbt saved the first
    run's manifest, without those refs, for partial parsing.
    """
    command = [*args, "--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT)]
    with _variables(duckdb_path, pg_uri):
        outcome = _invoke(command)
        if _skipped_refs(outcome):
            print(
                f"sano: running dbt again: {_SKIPPED_REFS}; "
                "the machine's clock may have stepped back while dbt parsed",
                file=sys.stderr,
            )
            outcome = _invoke([*command, "--no-partial-parse"])
    results = [
        {"name": r.node.name, "status": str(r.status), "failures": r.failures}
        for r in getattr(outcome.result, "results", [])
    ]
    if outcome.exception is not None:
        results.append({"name": "dbt", "status": f"error: {outcome.exception}", "failures": None})
    return {"success": outcome.success, "results": results}
