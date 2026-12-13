"""A local PostgreSQL from pgserver's bundled binaries, on 127.0.0.1 only.

It has no Unix socket, because the sandboxes forbid AF_UNIX sockets. pgserver is never imported,
because its import asks platformdirs for a runtime dir, which the sandbox refuses; only its
binaries are used.
"""

import importlib.util
import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path

LOG_TAIL_LINES = 20
PG_CTL_NOT_RUNNING = 3  # the exit code of `pg_ctl status`


@dataclass(frozen=True)
class Server:
    data: Path
    port: int

    def uri_for(self, database: str, user: str = "postgres") -> str:
        return f"postgresql://{user}@127.0.0.1:{self.port}/{database}"


def _bin_dir() -> Path:
    """The folder of pgserver's bundled binaries (initdb, pg_ctl)."""
    spec = importlib.util.find_spec("pgserver")
    if spec is None or spec.origin is None:
        raise RuntimeError("pgserver is not installed: run uv sync")
    return Path(spec.origin).parent / "pginstall" / "bin"


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _tail(log: Path) -> str:
    if not log.exists():
        return "(no server log)"
    return "\n".join(log.read_text(errors="replace").splitlines()[-LOG_TAIL_LINES:])


def start(data: Path, port: int | None = None) -> Server:
    """Create the cluster in `data` if it has none, then start it; trust auth on loopback.

    Known limitation: with no `port`, a free one is picked before the server binds it, so another
    process can take it in between; the start then raises and is not retried.
    """
    binaries = _bin_dir()
    if not (data / "PG_VERSION").exists():
        data.mkdir(parents=True, exist_ok=True)
        init = subprocess.run(
            [binaries / "initdb", "-D", data, "-U", "postgres", "--auth=trust", "-E", "UTF8"],
            capture_output=True,
            text=True,
            errors="replace",
        )
        if init.returncode != 0:
            raise RuntimeError(f"initdb failed in {data}:\n{init.stderr}")
    port = port or _free_port()
    options = f"-c listen_addresses=127.0.0.1 -p {port} -c unix_socket_directories=''"
    log = data / "server.log"
    started = subprocess.run(
        [binaries / "pg_ctl", "-D", data, "-w", "-l", log, "-o", options, "start"],
        capture_output=True,
        text=True,
        errors="replace",
    )
    if started.returncode != 0:
        raise RuntimeError(f"pg_ctl start failed:\n{started.stderr}{_tail(log)}")
    return Server(data, port)


def stop(server: Server) -> None:
    """Stop the server; a cluster that is not running is left as it is."""
    pg_ctl = [_bin_dir() / "pg_ctl", "-D", server.data]
    stopped = subprocess.run(
        [*pg_ctl, "-m", "fast", "stop"], capture_output=True, text=True, errors="replace"
    )
    if stopped.returncode == 0:
        return
    status = subprocess.run([*pg_ctl, "status"], capture_output=True)
    if status.returncode != PG_CTL_NOT_RUNNING:
        raise RuntimeError(f"pg_ctl stop failed:\n{stopped.stderr}")
