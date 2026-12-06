"""Isolation machinery for the File Hunter test suite.

Real user data lives in ./data and the root config.json — tests must never
touch it. Every DB path resolves through file_hunter.sqlite_store.catalog_path(),
which calls load_config() through a module-level import, so redirecting
config.DEFAULT_CONFIG_PATH does nothing: we monkeypatch
file_hunter.sqlite_store.load_config to read a temp config.json whose
"database" key points into a per-session tmp data dir.

This module is imported by pytest at collection time (it is the conftest),
so the monkeypatch is applied at import time and stays for the whole
session — any module that later calls catalog_path() resolves into the tmp
dir. A collection-time canary double-checks that.
"""

import json
from pathlib import Path

import asyncio
import pytest

import file_hunter.config as real_config_module
from file_hunter.sqlite_store import catalog_path

REPO_ROOT = Path(__file__).resolve().parent.parent
REAL_DATA_DIR = REPO_ROOT / "data"
REAL_CONFIG_PATH = REPO_ROOT / "config.json"


# ---------------------------------------------------------------------------
# Temp config: every database resolves inside here.
# ---------------------------------------------------------------------------

class TmpSession:
    """Session-scoped holder for the tmp data dir + temp config.json."""

    def __init__(self, tmp_dir: Path):
        self.dir = tmp_dir
        self.data_dir = tmp_dir / "data"
        self.config_path = tmp_dir / "config.json"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.config_path.write_text(
            json.dumps({"database": str(self.data_dir / "file_hunter.db")})
        )


@pytest.fixture(scope="session")
def tmp_session(tmp_path_factory):
    return TmpSession(tmp_path_factory.mktemp("fh-test"))


def _load_test_config():
    """Load the config.json written at conftest import time.

    If the session fixtures haven't run yet, fall back to a throwaway tmp
    dir so no import-time DB touch can leak into ./data.
    """
    return json.loads(_SESSION.config_path.read_text())


# The single instance backing the whole test session. Created at conftest
# import time — before any file_hunter module that resolves a DB path.
_SESSION = TmpSession(
    Path(__import__("tempfile").mkdtemp(prefix="fh-conftest-"))
)

# THE load-bearing patch: sqlite_store imported load_config directly, so it
# must be patched where it is bound, not in file_hunter.config.
import file_hunter.sqlite_store as _sqlite_store  # noqa: E402

_sqlite_store.load_config = _load_test_config

# Also redirect the config module itself for any code that calls
# file_hunter.config.load_config() directly (it re-reads config.json on
# every call, so patching is not strictly needed there, but redirecting
# keeps everything consistent in one place).
real_config_module.DEFAULT_CONFIG_PATH = _SESSION.config_path


def switch_to_session(tmp_session):
    """Point the monkeypatched loader at the fixture's tmp dir."""
    global _SESSION
    _SESSION = tmp_session


@pytest.fixture(scope="session", autouse=True)
def _bind_session(tmp_session):
    switch_to_session(tmp_session)
    yield


# Collection-time canary: catalog_path() must resolve inside the tmp dir.
_canary_path = catalog_path("data/file_hunter.db")
try:
    _canary_path.relative_to(_SESSION.dir)
except ValueError:
    raise SystemExit(
        f"ISOLATION FAILURE: catalog_path() resolved to {_canary_path}, "
        f"outside the test tmp dir {_SESSION.dir}. Refusing to run tests "
        "against the real database."
    )


# ---------------------------------------------------------------------------
# Singleton resets — module state that survives between test sessions.
# ---------------------------------------------------------------------------

async def _close_quietly(conn):
    """Close an aiosqlite connection from the running test loop."""
    try:
        await conn.close()
    except Exception:
        pass


@pytest.fixture(autouse=True)
async def reset_singletons():
    """Reset in-memory singletons after each test.

    aiosqlite connections are bound to the loop that created them; closing
    from the same (pytest-asyncio provided) loop keeps the worker threads
    from leaking across tests. Write connections are dropped without a
    graceful close mid-session — they point at the tmp DBs and are reopened
    on demand; ws/agent caches are cleared so no test inherits another's
    connections or broadcast state.
    """
    yield
    import file_hunter.ws.scan as ws_scan
    import file_hunter.ws.agent as ws_agent
    from file_hunter import hashes_db, stats_db, text_db
    import file_hunter.db as db_module
    from file_hunter.services import online_check, stats as stats_svc, agent_ops

    conn = db_module.shared_connection
    if conn is not None:
        db_module.shared_connection = None
        await _close_quietly(conn)
    for mod in (hashes_db, stats_db, text_db):
        if mod.store.write_conn is not None:
            conn = mod.store.write_conn
            mod.store.write_conn = None
            await _close_quietly(conn)
    ws_scan.clients.clear()
    ws_scan.current_scan_state = None
    ws_scan.current_finalizing_state = None
    ws_scan.current_backfill_state = None
    for d in (
        ws_agent.agent_connections,
        ws_agent.agent_tokens,
        ws_agent.agent_info,
        ws_agent.agent_location_ids,
        ws_agent.agent_capabilities,
    ):
        d.clear()
    online_check.all_agent_loc_ids.clear()
    online_check.label_prefix_cache.clear()
    online_check.agent_location_path_status.clear()
    stats_svc.stats_cache.clear()
    stats_svc.refresh_task = None
    agent_ops.agent_clients.clear()
    _reset_store_locks()


def _init_catalog():
    """Create the tmp catalog schema before the server starts.

    on_startup only opens a reader and assumes preflight.py already ran
    (get_db builds the schema); without this, a fresh data dir makes
    on_startup die on "no such table: agents".
    """
    import asyncio

    from file_hunter.db import close_db, get_db
    from file_hunter.services.agents import ensure_local_agent

    async def _run():
        db = await get_db()
        await ensure_local_agent(db)
        await close_db()

    asyncio.run(_run())


@pytest.fixture(scope="session")
def server(tmp_session):
    """The real Starlette app with a real lifespan.

    TestClient drives on_startup/on_shutdown for the whole session, so
    all DB init, housekeeping, scheduler and queue-manager state is real.
    """
    from starlette.testclient import TestClient

    import file_hunter.app as app_module

    _init_catalog()
    _reset_store_locks()
    with TestClient(app_module.app) as client:
        yield client


@pytest.fixture(scope="session")
def auth_token(server):
    """Setup + login once; the bearer token for the whole session."""
    resp = server.post("/api/auth/setup", json={
        "username": "tester",
        "password": "hunter2!",
        "displayName": "Tester",
    })
    if resp.status_code == 403:  # setup already done (e.g. rerun)
        resp = server.post("/api/auth/login", json={
            "username": "tester",
            "password": "hunter2!",
        })
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["ok"] is True
    return data["data"]["token"]


@pytest.fixture(scope="session")
def auth_client(server, auth_token):
    """The session client with the Authorization header pre-set."""
    server.headers.update({"Authorization": f"Bearer {auth_token}"})
    return server


@pytest.fixture(scope="session")
def seeded_catalog(server):
    """A catalog seeded with test locations and rows, via seed_db.

    seed_db inserts locations/files with fixed IDs; running it once is
    enough. Uses the already-running server (real lifespan, tmp DBs).
    """
    import asyncio

    from file_hunter.db import db_writer
    from file_hunter.seed import seed_db

    import file_hunter.db as db_module

    async def _seed():
        async with db_writer() as wdb:
            await wdb.execute("DELETE FROM file_tags")
            await wdb.execute("DELETE FROM tags")
            await wdb.execute("DELETE FROM files")
            await wdb.execute("DELETE FROM folders")
            await wdb.execute("DELETE FROM scans")
            await wdb.execute("DELETE FROM locations")
            await wdb.commit()
            await seed_db(wdb)
        # The writer connection outlives the context manager; drop it on
        # this loop so the server's loop reopens it instead of awaiting a
        # future on a dead loop.
        await db_module.store.close()

    asyncio.run(_seed())
    return server



def _reset_store_locks():
    """Recreate each SqliteStore write_lock.  asyncio.Lock binds to the first
    loop that acquires it; _init_catalog() and TestClient's lifespan run on
    different loops, so a lock reused across them raises 'bound to a different
    event loop'.  A fresh Lock() defers binding until next acquire."""
    import file_hunter.db as db_module
    from file_hunter import hashes_db, stats_db, text_db
    for m in (db_module, hashes_db, stats_db, text_db):
        m.store.write_lock = asyncio.Lock()
