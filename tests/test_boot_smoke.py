"""Boot smoke tests: every entry point of the product boots and serves.

Covers the four boot surfaces the rest of the suite assumes:

1. file_hunter.app (the server) — the module builds with its full route
   table and static UI, and the session TestClient (conftest) serves the
   static UI, a public JSON endpoint and an authed JSON endpoint.
2. file_hunter_agent.app — builds and boots under uvicorn on a real
   ephemeral 127.0.0.1 port (the tests/test_e2e_scan_consolidate.py
   pattern, local copy — not imported) and serves /list-dir and
   /disk-stats on a tmp location, refusing missing/wrong tokens and
   paths outside its configured location.
3. the CLI — ./venv/bin/python -m file_hunter --help parses and exits 0.
   The real entry contract (file_hunter/__main__.py) runs argparse before
   load_config(), so --help exits before any config or database access.
4. heavy modules import cleanly in a bare interpreter, without any
   conftest patching: file_hunter.seed (pulls the whole db/service
   import chain) and scripts/migrate_stats.py (loaded from its file
   path, main() guarded by __name__).

Isolation: the agent config is set in memory (agent_cfg._config, the
e2e pattern — no config.json is ever written), the served location is a
pytest tmp dir, and every subprocess exits before touching config or
data. Nothing here writes ./data.
"""

import subprocess
from pathlib import Path

import httpx
import pytest
from starlette.testclient import TestClient

import file_hunter.app as server_app_module

pytestmark = pytest.mark.smoke

REPO_ROOT = Path(__file__).resolve().parent.parent
VENV_PYTHON = REPO_ROOT / "venv" / "bin" / "python"


# ---------------------------------------------------------------------------
# Server (file_hunter.app)
# ---------------------------------------------------------------------------

def _inner_starlette_app():
    """Unwrap AuthMiddleware (and any extension middlewares) down to the
    Starlette instance that carries .routes."""
    inner = server_app_module.app
    while not hasattr(inner, "routes"):
        inner = inner.app
    return inner


def test_server_app_builds_with_expected_routes_and_static():
    paths = {route.path for route in _inner_starlette_app().routes}
    # Mount("/") reports path '' (Mount strips the prefix it consumes)
    for expected in (
        "", "/ws", "/ws/agent",
        "/api/auth/status", "/api/version", "/api/locations", "/api/stats",
    ):
        assert expected in paths, f"route {expected!r} missing from app build"
    assert (REPO_ROOT / "static" / "index.html").is_file()


def test_server_serves_static_ui(server):
    resp = server.get("/")
    assert resp.status_code == 200
    assert "File Hunter" in resp.text


def test_server_serves_public_api_json(server):
    resp = server.get("/api/auth/status")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert isinstance(body["data"]["needsSetup"], bool)
    assert isinstance(body["data"]["serverName"], str)


def test_server_serves_authed_api_json(auth_client):
    resp = auth_client.get("/api/version")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert isinstance(body["data"]["version"], str) and body["data"]["version"]
    assert isinstance(body["data"]["pro"], bool)


# ---------------------------------------------------------------------------
# Agent (file_hunter_agent.app) on a real port — local copy of the verified
# _AgentServer pattern from tests/test_e2e_scan_consolidate.py
# ---------------------------------------------------------------------------

def _free_port() -> int:
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _AgentServer:
    """uvicorn runs the agent ASGI app in a daemon thread."""

    def __init__(self, app, port: int):
        import threading

        import uvicorn

        cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        self._srv = uvicorn.Server(cfg)
        self._thread = threading.Thread(target=self._srv.run, daemon=True)

    def start(self, timeout: float = 15.0) -> None:
        import time

        self._thread.start()
        deadline = time.monotonic() + timeout
        while not self._srv.started:
            if time.monotonic() > deadline:
                raise RuntimeError("Agent server did not start within 15 s")
            time.sleep(0.05)

    def stop(self) -> None:
        self._srv.should_exit = True
        self._thread.join(timeout=5.0)


@pytest.fixture(scope="module")
def agent_srv(tmp_path_factory):
    """Boot the real agent app on an ephemeral port serving a tmp location.

    Config is set in memory (agent_cfg._config) and restored afterwards —
    the agent's config.json in the repo working directory is never read
    or written by this module.
    """
    root = tmp_path_factory.mktemp("boot-agent-root")
    (root / "note.txt").write_text("hello from boot smoke\n")
    (root / "sub").mkdir()
    (root / "sub" / "inner.txt").write_text("inner\n")

    from file_hunter_agent import config as agent_cfg
    from file_hunter_agent.app import create_app

    token = "boot-smoke-agent-token-1337"
    saved_config = agent_cfg._config
    agent_cfg._config = {
        "token": token,
        "server_url": "",
        "locations": [{"name": "boot-root", "path": str(root)}],
    }
    port = _free_port()
    srv = _AgentServer(create_app(), port)
    srv.start()
    try:
        yield token, port, root
    finally:
        srv.stop()
        agent_cfg._config = saved_config


def test_agent_rejects_missing_and_wrong_tokens(agent_srv):
    _, port, root = agent_srv
    url = f"http://127.0.0.1:{port}/list-dir"

    r = httpx.post(url, json={"path": str(root)}, timeout=10)
    assert r.status_code == 401
    assert r.json()["ok"] is False

    r = httpx.post(
        url,
        json={"path": str(root)},
        headers={"Authorization": "Bearer wrong-token"},
        timeout=10,
    )
    assert r.status_code == 401
    assert r.json()["ok"] is False


def test_agent_serves_list_dir_on_tmp_location(agent_srv):
    token, port, root = agent_srv
    r = httpx.post(
        f"http://127.0.0.1:{port}/list-dir",
        json={"path": str(root)},
        headers={"Authorization": f"Bearer {token}"},
        timeout=10,
    )
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is True
    assert body["data"]["path"] == str(root)
    assert "note.txt" in [f["name"] for f in body["data"]["files"]]
    assert "sub" in [f["name"] for f in body["data"]["folders"]]


def test_agent_serves_disk_stats_on_tmp_location(agent_srv):
    token, port, root = agent_srv
    r = httpx.post(
        f"http://127.0.0.1:{port}/disk-stats",
        json={"path": str(root)},
        headers={"Authorization": f"Bearer {token}"},
        timeout=10,
    )
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is True
    assert body["data"]["mount"] is False  # a pytest tmp dir is not a mount point


def test_agent_refuses_paths_outside_configured_location(agent_srv):
    token, port, _ = agent_srv
    r = httpx.post(
        f"http://127.0.0.1:{port}/list-dir",
        json={"path": "/etc"},
        headers={"Authorization": f"Bearer {token}"},
        timeout=10,
    )
    assert r.status_code == 403
    assert r.json()["ok"] is False


def test_agent_lifespan_resets_shutdown_flags(monkeypatch):
    """Regression: on_shutdown sets files._shutdown and client._shutting_down
    but nothing cleared them on the next boot, so a second in-process
    lifespan (test suites, reload) silently disabled hashing and the
    outbound client. on_startup must reset both."""
    from file_hunter_agent import app as agent_app_module
    from file_hunter_agent import client as agent_client
    from file_hunter_agent import config as agent_cfg
    from file_hunter_agent.routes import files as agent_files

    monkeypatch.setattr(
        agent_cfg, "_config", {"token": "", "server_url": "", "locations": []}
    )

    for _cycle in range(2):
        # simulate the state a previous shutdown left behind
        agent_files._shutdown.set()
        agent_client._shutting_down = True

        with TestClient(agent_app_module.create_app()):
            assert not agent_files._shutdown.is_set()
            assert agent_client._shutting_down is False


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def test_cli_help_exits_zero_before_touching_config():
    assert VENV_PYTHON.exists(), "missing venv python — the suite runner contract"
    proc = subprocess.run(
        [str(VENV_PYTHON), "-m", "file_hunter", "--help"],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=REPO_ROOT,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "File Hunter" in proc.stdout
    for flag in ("--demo", "--host", "--port", "--reload"):
        assert flag in proc.stdout


# ---------------------------------------------------------------------------
# Heavy imports in a bare interpreter (no conftest patching)
# ---------------------------------------------------------------------------

def test_import_seed_in_bare_interpreter():
    code = "import file_hunter.seed as s; print('seed-ok', callable(s.seed_db))"
    proc = subprocess.run(
        [str(VENV_PYTHON), "-c", code],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=REPO_ROOT,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "seed-ok True" in proc.stdout


def test_import_migrate_stats_script_in_bare_interpreter():
    script = REPO_ROOT / "scripts" / "migrate_stats.py"
    code = (
        "import importlib.util as u; "
        f"s = u.spec_from_file_location('migrate_stats', {str(script)!r}); "
        "m = u.module_from_spec(s); s.loader.exec_module(m); "
        "print('migrate-ok', callable(m.main))"
    )
    proc = subprocess.run(
        [str(VENV_PYTHON), "-c", code],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=REPO_ROOT,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    assert "migrate-ok True" in proc.stdout
