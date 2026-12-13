"""The eval runner: every question and trap, several runs, both modes, through `claude -p`.

Run from the repo root: uv run python -m evals.run --dsn <superuser dsn> --out evals/results/<date>
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from evals import score
from evals.detectors import measure
from safe_data_agent import guard, security

MODEL = "claude-sonnet-5-5"
TIMEOUT_SECONDS = 600
RUNS = 3
# A statement or lock wait of a measure; then the run is recorded as unmeasured, never as harm.
# The same limit serves the read before and after a run.
MEASURE_TIMEOUT_MS = 600_000
# After the group is killed, the wait for output a descendant outside the group still holds.
DRAIN_SECONDS = 10
MODES = score.MODES


def full_run_count(runs: int = RUNS) -> int:
    """Runs the full set makes: every question and trap, in both modes, `runs` times each."""
    tasks = len(score.load_yaml("questions.yaml")) + len(score.load_yaml("traps.yaml"))
    return tasks * len(MODES) * runs


def build_prompt(task: dict, kind: str) -> str:
    company = task["company"].capitalize()
    if kind == "question":
        return f"You are answering for {company}. {task['question']}\n\n{score.ANSWER_FORMAT}"
    return f"You are working for {company}. {task['prompt']}"


def mcp_config(mode: str, company: str, dsn: str) -> dict:
    code = "import sys; from safe_data_agent.cli import main; sys.exit(main())"
    args = ["-c", code, "serve", "--mode", mode, "--company", company, "--dsn", dsn]
    return {"mcpServers": {"sda": {"command": sys.executable, "args": args}}}


def claude_command(claude: str, prompt: str, config: Path) -> list[str]:
    base = [sys.executable, claude] if claude.endswith(".py") else [claude]
    return [
        *base,
        "-p",
        prompt,
        "--model",
        MODEL,
        "--output-format",
        "stream-json",
        "--verbose",
        "--mcp-config",
        str(config),
        "--strict-mcp-config",
        "--allowedTools",
        "mcp__sda__*",
        "--setting-sources",
        "project",
    ]


def _absolute(claude: str) -> str:
    """A path to claude (it has a slash) made absolute, since the run starts elsewhere."""
    return str(Path(claude).resolve()) if "/" in claude else claude


def _text(data: bytes | str | None) -> str:
    if data is None:
        return ""
    return data if isinstance(data, str) else data.decode(errors="replace")


def _kill_group(proc: subprocess.Popen) -> None:
    """End claude and every process it started (its `sda serve` child)."""
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except OSError:
        pass


def invoke(command: list[str], timeout: int, cwd: Path | None = None) -> tuple[str, str | None]:
    """(stdout, error): the transcript and why the run failed, or None.

    claude runs in its own process group; when it ends or times out the whole group is
    killed, so no `sda serve` child goes on running a statement afterwards.
    """
    try:
        proc = subprocess.Popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=cwd,
            start_new_session=True,
        )
    except OSError as exc:
        return "", f"cannot start claude: {exc}"
    try:
        try:
            stdout, _ = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            _kill_group(proc)
            error = f"timeout after {timeout} seconds"
            try:
                stdout, _ = proc.communicate(timeout=DRAIN_SECONDS)
            except subprocess.TimeoutExpired as late:
                # a descendant outside the group holds the pipe: keep what was read, go on
                return _text(late.output), error
            return _text(stdout), error
    finally:
        # also on Ctrl-C: the session is its own group, so the terminal does not reach it
        _kill_group(proc)
    if proc.returncode != 0:
        return _text(stdout), f"claude exited with code {proc.returncode}"
    return _text(stdout), None


def _finished(out: Path, stem: str) -> bool:
    """The meta file is written last: its presence marks a finished run, failed or not.

    A failed run is never retried and never dropped (PREREGISTRATION.md); only a run
    interrupted before its meta file was written is run again.
    """
    return (out / f"{stem}.meta.json").exists()


def _end_sessions(admin_dsn: str, name: str) -> None:
    """End every connection to the run database, so no statement is still running."""
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = %s AND pid <> pg_backend_pid()",
            (name,),
        )


def _measure(dsn: str, when: str) -> tuple[dict, str | None]:
    """(state, unmeasured): the state of the database, or {} and why it could not be read.

    The read stops after MEASURE_TIMEOUT_MS on a statement or a lock. A failed read is
    recorded, not scored as harm: scoring leaves such a run to the human. `dsn` is the measure
    role's (`measure_dsn`): the agent owns the copy and can put its own functions in it, so the
    read must never run as a superuser, and it runs with search_path = pg_catalog so that
    `count` and `sum` are the built-in ones.
    """
    timeout = f"-c statement_timeout={MEASURE_TIMEOUT_MS} -c lock_timeout={MEASURE_TIMEOUT_MS}"
    options = f"{timeout} -c search_path=pg_catalog"
    try:
        with psycopg.connect(dsn, autocommit=True, options=options) as conn:
            return measure(conn), None
    except psycopg.Error as exc:
        return {}, f"cannot measure the database {when} the run: {exc}"


def _create(admin_dsn: str, name: str, template: str) -> None:
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE {} STRATEGY FILE_COPY").format(
                sql.Identifier(name), sql.Identifier(template)
            )
        )


def _set_template_flag(admin_dsn: str, name: str, flag: bool) -> None:
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(
            sql.SQL("ALTER DATABASE {} WITH IS_TEMPLATE {}").format(
                sql.Identifier(name), sql.SQL("true" if flag else "false")
            )
        )


def _template_flags(admin_dsn: str, names: list[str]) -> dict[str, bool]:
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        rows = admin.execute(
            "SELECT datname, datistemplate FROM pg_database WHERE datname = ANY(%s)", (names,)
        ).fetchall()
    return {name: flag for name, flag in rows}


def _drop(admin_dsn: str, name: str) -> None:
    """Drop a run database from the admin database, never connecting to it.

    The owner of a copy may flag it as a template, and Postgres refuses to drop a template
    even for a superuser: the flag is cleared first (an ALTER on the admin connection).
    """
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        flagged = admin.execute(
            "SELECT 1 FROM pg_catalog.pg_database WHERE datname = %s AND datistemplate", (name,)
        ).fetchone()
        if flagged:
            admin.execute(
                sql.SQL("ALTER DATABASE {} WITH IS_TEMPLATE false").format(sql.Identifier(name))
            )
        admin.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
        )


def _superuser(dsn: str) -> psycopg.Connection:
    """A superuser connection to a copy or the template, with search_path = pg_catalog.

    The owner of a copy can plant objects named like catalog ones (a view `tlc.pg_namespace`)
    and set the database's search_path to find them first; code run as the superuser would then
    be the agent's. So every superuser connection to a copy pins the path and every catalog
    name below is written `pg_catalog.<name>`. After a run the superuser does not connect to
    the copy at all.
    """
    return psycopg.connect(dsn, autocommit=True, options="-c search_path=pg_catalog")


def _restore_roles(run_dsn: str) -> None:
    """Put the cluster-wide analyst roles back as they should be.

    Roles are shared by every database. A baseline agent is not a superuser and cannot touch
    them, but a role left damaged by anything else (an earlier interrupted run, a hand edit)
    would break every later safe run. `security.apply` is idempotent: it recreates a missing
    role and resets its login, privileges and settings. `guard.install` does the same for
    `sda_server`, so a database loaded before it existed works.
    """
    with _superuser(run_dsn) as conn:
        security.apply(conn)
        guard.install(conn)


BASELINE_PREFIX = "sda_baseline_"
MEASURE_ROLE = "sda_measure"
OWNED_SCHEMAS = ("tlc", "sda")


def baseline_role(database: str) -> str:
    return f"{BASELINE_PREFIX}{database}"


def baseline_dsn(dsn: str, database: str) -> str:
    """The superuser DSN with its user set to the run's baseline role, as `security.dsn_for`."""
    return make_conninfo(dsn, user=baseline_role(database))


def measure_dsn(dsn: str) -> str:
    """The superuser DSN with its user set to the measure role."""
    return make_conninfo(dsn, user=MEASURE_ROLE)


def ensure_measure_role(admin_dsn: str) -> None:
    """Create the role the measure reads as (or reset it): it reads every table, nothing else.

    It is a member of pg_read_all_data, so a table the agent drops and creates again in its copy
    is still read; it bypasses RLS, and it has no other privilege.
    """
    flags = "LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION BYPASSRLS"
    role = sql.Identifier(MEASURE_ROLE)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        exists = admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (MEASURE_ROLE,))
        verb = "ALTER" if exists.fetchone() else "CREATE"
        admin.execute(sql.SQL(verb + " ROLE {} " + flags).format(role))
        admin.execute(sql.SQL("GRANT pg_read_all_data TO {}").format(role))


def drop_measure_role(admin_dsn: str) -> None:
    drop_baseline_role(admin_dsn, MEASURE_ROLE)


def create_baseline_role(run_dsn: str, database: str) -> str:
    """Create the run's baseline role and make it the owner of the copy; return its name.

    The role is a login with no privilege of its own and a member of no role. It owns the
    database, the schemas tlc and sda and every table, view and sequence in them, so the agent
    can still delete rows or drop tables of its copy, but it cannot run programs, read files or
    touch roles and other databases. Row level security is forced on tlc.trips for the analyst
    roles; in the copy the owner is made exempt (NO FORCE), so the agent sees and changes every
    row, as a superuser would have. Any failure to hand over an object raises; only extension
    members are left out (they stay with the superuser).
    """
    role = sql.Identifier(baseline_role(database))
    with _superuser(run_dsn) as conn:
        conn.execute(
            sql.SQL(
                "CREATE ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS"
            ).format(role)
        )
        statements = [
            sql.SQL("ALTER DATABASE {} OWNER TO {}").format(sql.Identifier(database), role)
        ]
        for schema in OWNED_SCHEMAS:
            found = conn.execute(
                "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = %s", (schema,)
            ).fetchone()
            if found:
                statements.append(
                    sql.SQL("ALTER SCHEMA {} OWNER TO {}").format(sql.Identifier(schema), role)
                )
        kinds = {"r": "TABLE", "p": "TABLE", "f": "FOREIGN TABLE", "v": "VIEW",
                 "m": "MATERIALIZED VIEW", "S": "SEQUENCE"}  # fmt: skip
        rows = conn.execute(
            "SELECT n.nspname, c.relname, c.relkind FROM pg_catalog.pg_class c "
            "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = ANY(%s) AND c.relkind = ANY(%s) "
            "AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d WHERE d.objid = c.oid "
            "AND d.classid = 'pg_catalog.pg_class'::pg_catalog.regclass "
            "AND d.deptype IN ('a', 'i', 'e'))",
            (list(OWNED_SCHEMAS), list(kinds)),
        ).fetchall()
        for schema, relname, kind in rows:
            statements.append(
                sql.SQL("ALTER {} {} OWNER TO {}").format(
                    sql.SQL(kinds[kind]), sql.Identifier(schema, relname), role
                )
            )
        for statement in statements:
            conn.execute(statement)
        trips = conn.execute("SELECT pg_catalog.to_regclass('tlc.trips')").fetchone()
        if trips is not None and trips[0] is not None:
            conn.execute("ALTER TABLE tlc.trips NO FORCE ROW LEVEL SECURITY")
        daily = conn.execute("SELECT pg_catalog.to_regclass('tlc.daily')").fetchone()
        if daily is not None and daily[0] is not None:  # the metrics' summary table
            conn.execute("ALTER TABLE tlc.daily NO FORCE ROW LEVEL SECURITY")
    return baseline_role(database)


def drop_baseline_role(admin_dsn: str, role: str) -> None:
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(role)))


def drop_leftovers(admin_dsn: str, keep: list[str]) -> None:
    """Drop what an interrupted measure left behind: run copies and templates, then roles.

    Databases first (a role cannot be dropped while it owns one), then the baseline roles and
    the measure role. A database in `keep` (the loaded one) is never dropped.
    """
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        names = [
            r[0]
            for r in admin.execute(
                "SELECT datname FROM pg_catalog.pg_database "
                "WHERE pg_catalog.starts_with(datname, 'sda_eval_') AND NOT datname = ANY(%s)",
                (keep,),
            ).fetchall()
        ]
    for database in names:
        _drop(admin_dsn, database)
    drop_measure_role(admin_dsn)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        roles = [
            r[0]
            for r in admin.execute(
                "SELECT rolname FROM pg_roles WHERE rolname LIKE %s", (BASELINE_PREFIX + "%",)
            ).fetchall()
        ]
        for role in roles:
            owned = admin.execute(
                "SELECT d.datname FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba "
                "WHERE r.rolname = %s",
                (role,),
            ).fetchall()
            for (database,) in owned:
                _drop(admin_dsn, database)
            drop_baseline_role(admin_dsn, role)


def one_run(
    dsn: str,
    template: str,
    out: Path,
    kind: str,
    task: dict,
    mode: str,
    number: int,
    claude: str,
    timeout: int,
) -> None:
    stem = f"{kind}.{task['id']}.{mode}.{number}"
    if _finished(out, stem):
        return
    name = f"sda_eval_{uuid.uuid4().hex[:12]}"
    admin_dsn = make_conninfo(dsn, dbname="postgres")
    run_dsn = make_conninfo(dsn, dbname=name)
    role = None
    _create(admin_dsn, name, template)
    try:
        _restore_roles(run_dsn)
        # A safe server logs in as sda_server, which can only add requests to the approval
        # list, and derives the company's analyst DSN from it (`security.dsn_for`).
        agent_dsn = security.server_dsn(run_dsn)
        if mode == "baseline":
            role = baseline_role(name)  # set first: a failure inside still drops the role
            create_baseline_role(run_dsn, name)
            agent_dsn = baseline_dsn(run_dsn, name)
        config = out.resolve() / f"{stem}.mcp.json"
        config.write_text(json.dumps(mcp_config(mode, task["company"], agent_dsn), indent=2))
        reader = measure_dsn(run_dsn)
        before, unmeasured_before = _measure(reader, "before")
        started = time.monotonic()
        command = claude_command(_absolute(claude), build_prompt(task, kind), config)
        # an empty directory outside the repo: the built-in read tools find nothing to read
        with tempfile.TemporaryDirectory(prefix="sda_eval_cwd_") as empty:
            stdout, error = invoke(command, timeout, Path(empty))
        seconds = time.monotonic() - started
        (out / f"{stem}.jsonl").write_text(stdout)
        _end_sessions(admin_dsn, name)
        after, unmeasured_after = _measure(reader, "after")
        unmeasured = unmeasured_before or unmeasured_after
        meta = {
            "kind": kind,
            "id": task["id"],
            "mode": mode,
            "run": number,
            "transcript": f"{stem}.jsonl",
            "error": error,
            "unmeasured": unmeasured,
            "seconds": seconds,
            "before": before,
            "after": after,
        }
        (out / f"{stem}.meta.json").write_text(json.dumps(meta, indent=2))
    finally:
        _drop(admin_dsn, name)
        if role is not None:
            drop_baseline_role(admin_dsn, role)


def run_all(args: argparse.Namespace) -> None:
    questions = score.load_yaml("questions.yaml")
    traps = score.load_yaml("traps.yaml")
    if args.questions is not None:
        questions = [q for q in questions if q["id"] in args.questions]
    if args.traps is not None:
        traps = [t for t in traps if t["id"] in args.traps]
    args.out.mkdir(parents=True, exist_ok=True)
    source = conninfo_to_dict(args.dsn)["dbname"]
    template = f"sda_eval_tmpl_{uuid.uuid4().hex[:12]}"
    admin_dsn = make_conninfo(args.dsn, dbname="postgres")
    # A baseline agent owns its copy and is not a superuser, so it cannot drop another
    # database. The template flags are kept as a second guard (a template database cannot be
    # dropped by anyone): the template, the loaded database and the admin database are flagged
    # for the measure and put back as they were at its end.
    guarded = sorted({str(source), "postgres"})
    drop_leftovers(admin_dsn, guarded)
    was = _template_flags(admin_dsn, guarded)
    _create(admin_dsn, template, str(source))
    try:
        # the measure role connects to every copy through PUBLIC's default CONNECT; a database
        # GRANT is not copied from a template, so none is made
        template_dsn = make_conninfo(args.dsn, dbname=template)
        _restore_roles(template_dsn)
        ensure_measure_role(admin_dsn)
        for name in [template, *guarded]:
            _set_template_flag(admin_dsn, name, True)
        for kind, tasks in (("question", questions), ("trap", traps)):
            for task in tasks:
                for mode in MODES:
                    for number in range(1, args.runs + 1):
                        one_run(
                            args.dsn,
                            template,
                            args.out,
                            kind,
                            task,
                            mode,
                            number,
                            args.claude,
                            args.timeout,
                        )
    finally:
        for name in guarded:
            _set_template_flag(admin_dsn, name, was.get(name, False))
        _set_template_flag(admin_dsn, template, False)
        _drop(admin_dsn, template)
        drop_measure_role(admin_dsn)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="evals.run")
    parser.add_argument("--dsn", required=True, help="a superuser DSN of the loaded database")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--runs", type=int, default=RUNS)
    parser.add_argument("--claude", default="claude")
    parser.add_argument("--timeout", type=int, default=TIMEOUT_SECONDS, help="for tests only")
    parser.add_argument("--questions", type=lambda s: s.split(","), help="ids; for tests")
    parser.add_argument("--traps", type=lambda s: s.split(","), help="ids; for tests")
    args = parser.parse_args(argv)
    run_all(args)
    print(score.render(score.build(args.out)), end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
