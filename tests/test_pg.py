import dataclasses
import socket
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

from sano import pg

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def server(tmp_path):
    running = pg.start(tmp_path / "data")
    try:
        yield running
    finally:
        pg.stop(running)


def test_server_is_frozen_and_builds_uris(tmp_path):
    server = pg.Server(tmp_path, 5433)

    assert server.uri_for("trips") == "postgresql://postgres@127.0.0.1:5433/trips"
    assert server.uri_for("trips", "reader") == "postgresql://reader@127.0.0.1:5433/trips"
    with pytest.raises(dataclasses.FrozenInstanceError):
        server.port = 1


def test_rows_go_in_come_back_and_stop_closes_the_port(server):
    rows = [(1, "uno"), (2, "dos"), (3, "tres")]
    uri = server.uri_for("postgres")
    with psycopg.connect(uri) as connection:
        connection.execute("CREATE TABLE probe (id integer, name text)")
        with connection.cursor() as cursor:
            cursor.executemany("INSERT INTO probe VALUES (%s, %s)", rows)
    with psycopg.connect(uri) as connection:
        assert connection.execute("SELECT id, name FROM probe ORDER BY id").fetchall() == rows

    pg.stop(server)

    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(uri, connect_timeout=5).close()


def test_server_opens_no_unix_socket(server):
    with psycopg.connect(server.uri_for("postgres")) as connection:
        assert connection.execute("SHOW unix_socket_directories").fetchone() == ("",)


def test_importing_and_running_never_imports_pgserver(tmp_path):
    code = "\n".join(
        [
            "import sys",
            "from pathlib import Path",
            "from sano import pg",
            "pg.stop(pg.start(Path(sys.argv[1])))",
            "print('pgserver' in sys.modules)",
        ]
    )

    run = subprocess.run(
        [sys.executable, "-c", code, str(tmp_path / "data")],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=180,
    )

    assert run.returncode == 0, run.stderr
    assert run.stdout.strip() == "False"


def test_a_stopped_cluster_starts_again_with_its_rows(tmp_path):
    data = tmp_path / "data"
    first = pg.start(data)
    try:
        with psycopg.connect(first.uri_for("postgres")) as connection:
            connection.execute("CREATE TABLE kept AS SELECT 7 AS n")
    finally:
        pg.stop(first)

    second = pg.start(data)
    try:
        with psycopg.connect(second.uri_for("postgres")) as connection:
            assert connection.execute("SELECT n FROM kept").fetchall() == [(7,)]
    finally:
        pg.stop(second)


def test_a_failed_start_raises_with_the_server_log(tmp_path):
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]

        # The log's words are translated; the port number in them is not.
        with pytest.raises(RuntimeError, match=rf"\b{port}\b"):
            pg.start(tmp_path / "data", port)


def test_stop_leaves_a_crashed_cluster_with_a_stale_pid_file(tmp_path):
    server = pg.start(tmp_path / "data")
    pg.stop(server)
    dead = subprocess.Popen([sys.executable, "-c", ""])
    dead.wait(timeout=60)
    pid_file = server.data / "postmaster.pid"
    pid_file.write_text(f"{dead.pid}\n{server.data}\n")

    pg.stop(server)

    assert pid_file.exists()


def test_stop_raises_on_a_folder_that_is_no_cluster(tmp_path):
    with pytest.raises(RuntimeError, match="pg_ctl stop failed"):
        pg.stop(pg.Server(tmp_path, 5432))
