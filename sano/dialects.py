"""Translate every model, data test and question to Snowflake, BigQuery and Databricks SQL.

    .venv/bin/python -m sano.dialects --pg data/pg --duckdb data/warehouse.duckdb \
        --out results/dialects/dialects.json

The command compiles the dbt project, translates with SQLGlot the compiled SQL of every model and
data test and each of the agent's 12 answerable questions from DuckDB SQL, reads each translation
back with SQLGlot in its own dialect and translates that back to DuckDB. This checks SQLGlot's
translation, never a run on those engines. docs/dialects.md explains it.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import sqlglot
import yaml
from sqlglot import ErrorLevel

from sano import dbt, pg
from sano.quality import DATABASE, QUESTIONS, _write

DIALECTS = ["snowflake", "bigquery", "databricks"]
PACKAGE = "sano"
MANIFEST = dbt.PROJECT / "target" / "manifest.json"
STEPS = ("translate", "read_back", "round_trip")
KINDS = {"model": "model", "test": "test"}


class DialectsError(Exception):
    """The nodes could not be compiled or read."""


def _translation(name: str, dialect: str, sql: str, failures: list[dict]) -> dict:
    """The three steps for one dialect; a step that raises is in `failures` and stops the rest."""
    entry = {"sql": None, "read_back": False, "round_trip_sql": None}
    step = "translate"
    try:
        entry["sql"] = sqlglot.transpile(
            sql, read="duckdb", write=dialect, unsupported_level=ErrorLevel.RAISE
        )[0]
        step = "read_back"
        parsed = sqlglot.parse_one(entry["sql"], read=dialect)
        entry["read_back"] = True
        step = "round_trip"
        entry["round_trip_sql"] = parsed.sql(dialect="duckdb", unsupported_level=ErrorLevel.RAISE)
    except Exception as e:  # SQLGlot raises several error types; each is recorded, none hidden
        failures.append({"name": name, "dialect": dialect, "step": step, "error": str(e)})
    return entry


def translate(nodes: dict[str, str]) -> dict:
    """The results file's content for `nodes`, a name (`model.x`, `test.x`, `question.x`) -> SQL.

    Uses no database.
    """
    failures: list[dict] = []
    translated = {}
    for name, sql in nodes.items():
        translated[name] = {
            "kind": name.split(".", 1)[0],
            "duckdb_sql": sql,
            "translations": {
                dialect: _translation(name, dialect, sql, failures) for dialect in DIALECTS
            },
        }
    return {
        "sqlglot_version": sqlglot.__version__,
        "dialects": list(DIALECTS),
        "nodes": translated,
        "failures": failures,
    }


def is_ok(entry: dict) -> bool:
    """A dialect is ok exactly when its sql and round trip are strings and it read back."""
    return (
        isinstance(entry["sql"], str)
        and isinstance(entry["round_trip_sql"], str)
        and entry["read_back"] is True
    )


def table(results: dict) -> str:
    """The markdown table of docs/dialects.md: a row per node, a cell `ok` or the failing step."""
    failed = {(f["name"], f["dialect"]): f["step"] for f in results["failures"]}
    lines = [
        "| node | " + " | ".join(results["dialects"]) + " |",
        "|---|" + "---|" * len(results["dialects"]),
    ]
    for name in results["nodes"]:
        cells = [failed.get((name, dialect), "ok") for dialect in results["dialects"]]
        lines.append(f"| {name} | " + " | ".join(cells) + " |")
    return "\n".join(lines)


def questions() -> dict[str, str]:
    """`question.<id>` -> SQL of each answerable question of the agent."""
    asked = yaml.safe_load(QUESTIONS.read_text())
    return {f"question.{q['id']}": q["sql"] for q in asked if q["expected"] != "refuse"}


def manifest_nodes(manifest: Path) -> dict[str, str]:
    """`model.<name>` and `test.<name>` -> compiled SQL, of package `sano` in `manifest`."""
    found = {}
    for node in json.loads(manifest.read_text())["nodes"].values():
        kind = KINDS.get(node["resource_type"])
        if kind is None or node["package_name"] != PACKAGE:
            continue
        if not node.get("compiled_code"):
            raise DialectsError(f"{node['name']}: the manifest has no compiled_code")
        found[f"{kind}.{node['name']}"] = node["compiled_code"]
    if not found:
        raise DialectsError(f"{manifest} has no model or test of package {PACKAGE}")
    return found


def compile_nodes(duckdb_path: Path, uri: str) -> dict[str, str]:
    """Run `dbt compile` and read the nodes of its own manifest."""
    MANIFEST.unlink(missing_ok=True)
    outcome = dbt.run_dbt(["compile"], duckdb_path, uri)
    if not outcome["success"]:
        raise DialectsError(f"dbt compile failed: {outcome['results']}")
    if not MANIFEST.exists():
        raise DialectsError(f"dbt compile wrote no {MANIFEST}")
    return manifest_nodes(MANIFEST)


def run(pg_data: Path, duckdb_path: Path, out: Path) -> dict:
    """Compile and translate; write `out` only when the compile succeeded. Stops the cluster."""
    server = pg.start(pg_data)
    try:
        duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        nodes = compile_nodes(duckdb_path, server.uri_for(DATABASE))
    finally:
        pg.stop(server)
    results = translate({**nodes, **questions()})
    _write(results, out)
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m sano.dialects")
    parser.add_argument("--pg", type=Path, default=Path("data/pg"), help="the cluster's folder")
    parser.add_argument("--duckdb", type=Path, default=Path("data/warehouse.duckdb"))
    parser.add_argument("--out", type=Path, default=Path("results/dialects/dialects.json"))
    args = parser.parse_args(argv)
    try:
        results = run(args.pg, args.duckdb, args.out)
    except (DialectsError, OSError, RuntimeError, KeyError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    for failure in results["failures"]:
        print(
            f"{failure['name']} {failure['dialect']} {failure['step']}: {failure['error']}",
            file=sys.stderr,
        )
    return 1 if results["failures"] else 0


if __name__ == "__main__":
    sys.exit(main())
