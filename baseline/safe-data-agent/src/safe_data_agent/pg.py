"""A local Postgres from pgserver's bundled binaries, on 127.0.0.1 only.

The tests and the live eval start the same server. It has no Unix socket, because the sandboxes
forbid AF_UNIX sockets. pgserver is never imported, because its import asks platformdirs for a
runtime dir, which the sandbox refuses; only its binaries are used.
"""

import importlib.util
import socket
import subprocess
from dataclasses import dataclass
from pathlib import Path


def bin_dir() -> Path:
    """The folder of pgserver's bundled binaries (initdb, pg_ctl, pg_dump, psql)."""
    spec = importlib.util.find_spec("pgserver")
    if spec is None or spec.origin is None:
        raise RuntimeError("pgserver is not installed: run uv sync")
    return Path(spec.origin).parent / "pginstall" / "bin"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@dataclass(frozen=True)
class Server:
    data: Path
    port: int

    @property
    def uri(self) -> str:
        """The superuser's URI to the postgres database."""
        return f"postgresql://postgres@127.0.0.1:{self.port}/postgres"

    def uri_for(self, database: str, user: str = "postgres") -> str:
        return f"postgresql://{user}@127.0.0.1:{self.port}/{database}"


def start(data: Path, port: int | None = None) -> Server:
    """Create the cluster in `data` if it is empty, then start it; trust auth on loopback."""
    binaries = bin_dir()
    if not (data / "PG_VERSION").exists():
        data.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [binaries / "initdb", "-D", data, "-U", "postgres", "--auth=trust", "-E", "UTF8"],
            check=True,
            capture_output=True,
        )
    port = port or free_port()
    options = f"-c listen_addresses=127.0.0.1 -p {port} -c unix_socket_directories=''"
    subprocess.run(
        [binaries / "pg_ctl", "-D", data, "-w", "-l", data / "server.log", "-o", options, "start"],
        check=True,
        capture_output=True,
    )
    return Server(data, port)


def stop(server: Server) -> None:
    subprocess.run(
        [bin_dir() / "pg_ctl", "-D", server.data, "-m", "fast", "stop"],
        check=False,
        capture_output=True,
    )
