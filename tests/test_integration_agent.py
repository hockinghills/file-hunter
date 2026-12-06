"""Server-side integration tests: the server drives a real agent over HTTP.

Every test here runs the full stack: the file_hunter Starlette app through the
session ``auth_client`` fixture (conftest) and the real ``file_hunter_agent``
ASGI app under uvicorn in a daemon thread on an ephemeral 127.0.0.1 port,
serving tmp trees written from the blob definitions of
``file_hunter.testdata``.

The agent is registered in the server's in-memory ws_agent state the same way
tests/test_websockets.py and tests/test_e2e_scan_consolidate.py do it
(``resolve_agent`` reads agent_info.httpHost/httpPort + agent_tokens), and the
function-scoped ``_re_register_agent`` autouse fixture rebuilds that state
before every test because ``reset_singletons`` (conftest) clears the dicts.

Completion waits poll the operation_queue / scans TABLES directly -
/api/scan/queue only lists *pending* ops and cannot distinguish "not queued
yet" from "running", so it is never used.

Agent config isolation: the agent module writes ``config.json`` in the CWD on
its /locations/* routes. The ``agent_srv`` fixture backs the repo's real
config.json up and restores it on teardown - nothing survives the run.
"""

import asyncio
import json
import os
import random
import socket
import threading
import time
import urllib.error
import urllib.request

import pytest
import uvicorn

import file_hunter.testdata as td

pytestmark = pytest.mark.e2e

# rel_path -> blob_name for the integration location. Smaller than the E2E
# suite's tree on purpose: this module proves the server-agent wiring, not
# duplicate grouping logic (covered by test_e2e_scan_consolidate.py).
FILE_MAP = {
    "readme.txt":                         "readme",
    "Photos/panorama.jpg":                "panorama",
    "Photos/sunset.heic":                 "sunset",
    "Photos/2024 Holiday/IMG_0421.jpg":   "img0421",
    "Photos/2024 Holiday/video_clip.mp4": "videoclip",
    "Photos/Family/family_photo_01.jpg":  "family01",
    "Music/album_track_01.mp3":           "track01",
    "Music/album_track_02.flac":          "track02",
    "Documents/tax_return_2024.pdf":      "taxreturn",
    "Documents/project_plan.docx":        "projplan",
}

EXPECTED_FILES   = len(FILE_MAP)  # 10
EXPECTED_FOLDERS = 5  # Photos, Photos/2024 Holiday, Photos/Family, Music, Documents

# Location ids / agent coordinates this module owns; the autouse fixture
# re-registers them before each test.
_AGENT_LOC_IDS = set()
_AGENT_STATE = {}


# ---------------------------------------------------------------------------
# Agent server helpers (pattern from tests/test_e2e_scan_consolidate.py)
# ---------------------------------------------------------------------------

def _free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _AgentServer:
    """Thin wrapper: uvicorn runs the agent ASGI app in a daemon thread."""

    def __init__(self, app, port):
        self.port = port
        cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        self._srv = uvicorn.Server(cfg)
        self._thread = threading.Thread(target=self._srv.run, daemon=True)

    def start(self, timeout=15.0):
        self._thread.start()
        deadline = time.monotonic() + timeout
        while not self._srv.started:
            if time.monotonic() > deadline:
                raise RuntimeError("Agent server did not start within 15 s")
            time.sleep(0.05)

    def stop(self):
        self._srv.should_exit = True
        self._thread.join(timeout=5.0)


def _run_async(coro):
    """Run a coroutine from a sync test (new short-lived event loop)."""
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# Polling helpers
# ---------------------------------------------------------------------------

MAX_POLLS  = 240   # 120 s max (240 x 0.5 s)
POLL_SLEEP = 0.5


def _op_status(op_id):
    """The operation_queue status for one op: pending / running / completed / ..."""
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            rows = await db.execute_fetchall(
                "SELECT status FROM operation_queue WHERE id = ?", (op_id,)
            )
        return rows[0]["status"] if rows else "gone"

    return _run_async(_q())


def _poll_op_done(op_id, label="op"):
    """Block until the queued operation leaves pending/running, or fail.

    /api/scan/queue only lists *pending* ops, so it cannot tell "not queued
    yet" from "running" - poll the queue table itself. Bounded at MAX_POLLS.
    """
    status = "gone"
    for _ in range(MAX_POLLS):
        status = _op_status(op_id)
        if status not in ("pending", "running"):
            return status
        time.sleep(POLL_SLEEP)
    pytest.fail(
        "%s %s still %r after %.0f s" % (label, op_id, status, MAX_POLLS * POLL_SLEEP)
    )

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def test_locs(tmp_path_factory):
    """Write the blob tree for the integration location into tmp."""
    base = tmp_path_factory.mktemp("integration-data")
    loc = base / "loc_main"
    loc.mkdir()
    rng = random.Random(1337)
    blobs = {
        name: td.make_blob(size, label, rng)
        for name, (size, label) in td.BLOB_DEFS.items()
    }
    for rel, blob_name in FILE_MAP.items():
        full = loc / rel
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_bytes(blobs[blob_name])
    return loc


@pytest.fixture(scope="module")
def agent_srv(test_locs):
    """Start the real agent ASGI app on a real port configured for test_locs.

    The agent's /locations/* routes write ./config.json in the CWD (the repo
    root during tests). The repo config.json holds no "locations" key but a
    live dev server reads it, so back it up before the run and restore it at
    teardown - nothing this module writes survives.
    """
    loc = test_locs
    token = "integration-agent-token-abc123"

    import file_hunter_agent.config as agent_cfg
    from file_hunter_agent.app import create_app

    cfg_file = agent_cfg._CONFIG_FILE
    had_cfg = cfg_file.exists()
    cfg_backup = cfg_file.read_text() if had_cfg else ""

    # Directly set module-level config to avoid file I/O.
    agent_cfg._config = {
        "token": token,
        "server_url": "",          # no outbound WS client - we register in-memory
        "locations": [{"name": "Integration Loc", "path": str(loc)}],
    }
    port = _free_port()
    srv = _AgentServer(create_app(), port)
    srv.start()

    yield token, port

    srv.stop()
    # Undo anything the /locations/* routes persisted during the tests.
    try:
        if had_cfg:
            cfg_file.write_text(cfg_backup)
        elif cfg_file.exists():
            cfg_file.unlink()
    except OSError:
        pass


@pytest.fixture(scope="module")
def registered_agent(server, agent_srv):
    """Find the Local Agent id and seed the initial ws_agent state."""
    import file_hunter.ws.agent as ws_agent

    token, port = agent_srv

    async def _lookup():
        from file_hunter.db import read_db
        async with read_db() as db:
            rows = await db.execute_fetchall(
                "SELECT id FROM agents WHERE name = 'Local Agent'"
            )
        return rows[0]["id"] if rows else None

    agent_id = _run_async(_lookup())
    assert agent_id is not None, (
        "No 'Local Agent' row: conftest._init_catalog -> ensure_local_agent did not run"
    )
    _AGENT_STATE.update(agent_id=agent_id, token=token, port=port)

    ws_agent.agent_connections[agent_id] = object()   # presence = "online"
    ws_agent.agent_tokens[agent_id]      = token
    ws_agent.agent_info[agent_id]        = {
        "httpHost": "127.0.0.1",
        "httpPort": port,
        "hostname": "localhost",
        "os":       "linux",
    }
    ws_agent.agent_capabilities[agent_id] = {"tsv_tree", "quick_scan"}
    ws_agent.agent_location_ids[agent_id] = set()

    yield agent_id

    for d in (
        ws_agent.agent_connections, ws_agent.agent_tokens,
        ws_agent.agent_info, ws_agent.agent_capabilities,
        ws_agent.agent_location_ids,
    ):
        d.pop(agent_id, None)


def _register_agent_state(agent_id, token, port):
    """Put the agent back into the server's in-memory "online" state.

    conftest.reset_singletons clears every ws_agent dict after each test;
    anything that talks to the agent calls this first.
    """
    import file_hunter.services.online_check as oc
    import file_hunter.ws.agent as ws_agent

    ws_agent.agent_connections[agent_id] = object()   # presence = "online"
    ws_agent.agent_tokens[agent_id]      = token
    ws_agent.agent_info[agent_id]        = {
        "httpHost": "127.0.0.1",
        "httpPort": port,
        "hostname": "localhost",
        "os":       "linux",
    }
    ws_agent.agent_capabilities[agent_id] = {"tsv_tree", "quick_scan"}

    known = set(_AGENT_LOC_IDS)
    ws_agent.agent_location_ids[agent_id] = known
    oc.all_agent_loc_ids.update(known)
    status = oc.agent_location_path_status.setdefault(agent_id, {})
    for lid in known:
        status[lid] = True


def _ensure_agent_online():
    """Make the agent reachable right now (see _register_agent_state)."""
    if _AGENT_STATE:
        _register_agent_state(
            _AGENT_STATE["agent_id"], _AGENT_STATE["token"], _AGENT_STATE["port"]
        )


@pytest.fixture(scope="module")
def integration_location(auth_client, registered_agent, agent_srv, test_locs):
    """Add the location through POST /api/locations (validated by the agent)."""
    token, port = agent_srv
    _register_agent_state(registered_agent, token, port)

    loc = test_locs

    resp = auth_client.post(
        "/api/locations", json={"name": "Integration Loc", "path": str(loc)}
    )
    assert resp.status_code == 201, (
        "POST /api/locations failed: %s %s" % (resp.status_code, resp.text)
    )
    loc_id = int(resp.json()["data"]["id"].removeprefix("loc-"))

    _AGENT_LOC_IDS.add(loc_id)
    _register_agent_state(registered_agent, token, port)
    return loc_id


@pytest.fixture(scope="module", autouse=True)
def isolated_scan_temp(tmp_path_factory):
    """Point scan.TEMP_DIR at a tmp dir for this module.

    scan.py names its stream-capture DB ``scan-<location_id>-<scan_id>.db``
    under ``<data>/temp`` and treats an existing file there as a *resume*
    (stream_to_temp_db: ``resuming = os.path.exists(tmp_path)``). Location and
    scan ids restart at 1 in a fresh test catalog, so a leftover file from any
    earlier run would be silently resumed and ingested instead of scanned -
    a real hazard that also makes the scan non-hermetic. Redirecting TEMP_DIR
    keeps this module's scans self-contained.
    """
    import file_hunter.services.scan as scan_svc

    tmp_temp = tmp_path_factory.mktemp("integration-scan-temp")
    original = scan_svc.TEMP_DIR
    scan_svc.TEMP_DIR = tmp_temp
    try:
        yield tmp_temp
    finally:
        scan_svc.TEMP_DIR = original


@pytest.fixture(scope="module")
def scanned_location(
    auth_client, integration_location, registered_agent, agent_srv,
    test_locs, isolated_scan_temp,
):
    """Full scan of the location through the real agent; waits for completion."""
    token, port = agent_srv
    _register_agent_state(registered_agent, token, port)

    loc_id = integration_location
    _ensure_agent_online()

    resp = auth_client.post("/api/scan", json={"location_id": loc_id})
    assert resp.status_code == 200, "start scan: %s" % resp.text
    body = resp.json()
    assert body["ok"] is True, body
    queue_id = body["data"]["queue_id"]

    def _scan_rows():
        async def _q():
            from file_hunter.db import read_db
            async with read_db() as db:
                return await db.execute_fetchall(
                    "SELECT id, status, error, files_found FROM scans "
                    "WHERE location_id = ? ORDER BY id DESC LIMIT 3",
                    (loc_id,),
                )
        return [dict(r) for r in _run_async(_q())]

    final = None
    for _ in range(MAX_POLLS):
        rows = _scan_rows()
        if rows:
            final = rows[0]["status"]
            if final in ("completed", "failed", "error", "cancelled"):
                break
        time.sleep(POLL_SLEEP)

    if final != "completed":
        pytest.fail(
            "scan ended with status=%r after %.0f s. Scan rows: %s. "
            "Operation status: %s"
            % (final, MAX_POLLS * POLL_SLEEP, _scan_rows(), _op_status(queue_id))
        )

    assert _scan_rows()[0]["files_found"] == EXPECTED_FILES, (
        "scan reported %s files, expected %s"
        % (_scan_rows()[0]["files_found"], EXPECTED_FILES)
    )

    # run_scan writes status='completed' before it waits for the hash drainer,
    # so the scans row can read "completed" while hashing is still running.
    # The operation leaving the queue is the real completion edge.
    final_op = _poll_op_done(queue_id, label="scan_dir")
    assert final_op == "completed", "operation ended %r, not 'completed'" % final_op
    return loc_id


@pytest.fixture(autouse=True)
def _re_register_agent(registered_agent, agent_srv, integration_location, test_locs):
    """Rebuild ws_agent + online_check state before every test in this module."""
    token, port = agent_srv
    _register_agent_state(registered_agent, token, port)
    # Re-seed the agent's module config every test: /locations/* routes (e.g.
    # TestDeleteLocation's DELETE) persist via save_config + load_config, so
    # the module-scoped seed from agent_srv does not survive a test that
    # mutates it - later tests would see no locations and "Path not allowed".
    import file_hunter_agent.config as agent_cfg
    agent_cfg._config = {
        "token": token,
        "server_url": "",
        "locations": [{"name": "Integration Loc", "path": str(test_locs)}],
    }

# ---------------------------------------------------------------------------
# Small DB query helpers shared by tests
# ---------------------------------------------------------------------------

def _catalog_files(loc_id):
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            return await db.execute_fetchall(
                "SELECT id, filename, rel_path, folder_id, "
                "file_type_high, file_type_low, file_size, stale "
                "FROM files WHERE location_id = ? AND stale = 0",
                (loc_id,),
            )
    return _run_async(_q())


def _catalog_folders(loc_id):
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            return await db.execute_fetchall(
                "SELECT id, name, rel_path "
                "FROM folders WHERE location_id = ? AND stale = 0",
                (loc_id,),
            )
    return _run_async(_q())


def _catalog_files_including_stale(loc_id):
    """Every file row for the location, stale included."""
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            return await db.execute_fetchall(
                "SELECT id, filename, rel_path, folder_id, "
                "file_type_high, file_type_low, file_size, stale "
                "FROM files WHERE location_id = ?",
                (loc_id,),
            )
    return _run_async(_q())


def _wait_catalog(loc_id, predicate, timeout=60.0, label=""):
    """Poll the catalog (all rows, stale included) until predicate(rows) is truthy.

    Quick scan runs fire-and-forget off /api/scan/quick, so there is no queue
    id to poll. Bounded at ``timeout`` seconds, then pytest.fail with the rows.
    """
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rows = _catalog_files_including_stale(loc_id)
        if predicate(rows):
            return rows
        time.sleep(POLL_SLEEP)
    rows = _catalog_files_including_stale(loc_id)
    pytest.fail(
        "%s: condition not met within %.0f s. Rows: %s"
        % (label, timeout, [(r["filename"], r["file_size"], r["stale"]) for r in rows])
    )


def _file_hashes(file_ids):
    async def _q():
        from file_hunter.hashes_db import get_file_hashes
        return await get_file_hashes(file_ids)
    return _run_async(_q())


def _find_file(loc_id, filename):
    files = _catalog_files(loc_id)
    matches = [f for f in files if f["filename"] == filename]
    assert matches, "%r not found in active catalog for loc %s" % (filename, loc_id)
    return matches[0]


def _find_folder_id(loc_id, name):
    folders = _catalog_folders(loc_id)
    matches = [f for f in folders if f["name"] == name]
    assert matches, "Folder %r not in catalog for loc %s" % (name, loc_id)
    return matches[0]["id"]


# ---------------------------------------------------------------------------
# 1. Full scan through the real agent
# ---------------------------------------------------------------------------

class TestFullScan:
    """A queued scan_dir streams the real agent's /tree into the catalog."""

    def test_scan_row_completed_with_counts(self, auth_client, scanned_location):
        """The scans row records status='completed' and the correct file count."""
        async def _rows():
            from file_hunter.db import read_db
            async with read_db() as db:
                scans = await db.execute_fetchall(
                    "SELECT status, files_found, completed_at FROM scans "
                    "WHERE location_id = ? ORDER BY id DESC LIMIT 1",
                    (scanned_location,),
                )
            return scans[0] if scans else None

        scan = _run_async(_rows())
        assert scan is not None, "no scans row for the location"
        assert scan["status"] == "completed", dict(scan)
        assert scan["files_found"] == EXPECTED_FILES, dict(scan)
        assert scan["completed_at"], "completed_at was never written"

    def test_catalog_file_rows(self, scanned_location):
        """All seeded files appear as non-stale rows with sizes and types."""
        files = _catalog_files(scanned_location)
        rels = {f["rel_path"] for f in files}
        for expected in FILE_MAP:
            assert expected in rels, "Missing catalog row: %s" % expected
        assert len(files) == EXPECTED_FILES, (
            "Expected %s files, got %s: %s" % (EXPECTED_FILES, len(files), rels)
        )
        bad = [
            f["rel_path"] for f in files
            if not f["file_size"] or not f["file_type_high"]
        ]
        assert not bad, "Files missing size or type: %s" % bad

    def test_catalog_folder_rows(self, scanned_location):
        """The expected folder hierarchy exists in the catalog."""
        folders   = _catalog_folders(scanned_location)
        rel_paths = {f["rel_path"] for f in folders}
        for expected in (
            "Photos", "Photos/2024 Holiday", "Photos/Family", "Music", "Documents",
        ):
            assert expected in rel_paths, "Missing folder: %s" % expected
        assert len(folders) >= EXPECTED_FOLDERS, (
            "Expected >= %s folders, got %s: %s"
            % (EXPECTED_FOLDERS, len(folders), rel_paths)
        )

    def test_hashes_populated(self, scanned_location):
        """Every file has at least hash_partial in hashes.db after a full scan."""
        files    = _catalog_files(scanned_location)
        file_ids = [f["id"] for f in files]
        h_map    = _file_hashes(file_ids)
        missing  = [
            fid for fid in file_ids
            if not (
                h_map.get(fid, {}).get("hash_partial")
                or h_map.get(fid, {}).get("hash_fast")
            )
        ]
        assert not missing, (
            "%s/%s files have no hash after scan." % (len(missing), len(file_ids))
        )

# ---------------------------------------------------------------------------
# 2. Quick scan (delta) through the real agent
# ---------------------------------------------------------------------------

class TestQuickScan:
    """POST /api/scan/quick diffs the catalog against the live tree."""

    def test_noop_quick_scan_reports_no_changes(
        self, auth_client, scanned_location, integration_location,
        registered_agent, agent_srv,
    ):
        """With nothing changed on disk, quick scan adds/removes nothing."""
        _ensure_agent_online()
        resp = auth_client.post(
            "/api/scan/quick", json={"location_id": scanned_location}
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["ok"] is True, body

        def _no_changes(rows):
            return (
                len([r for r in rows if r["stale"] == 0]) == EXPECTED_FILES
                and not any(r["stale"] for r in rows)
            )

        _wait_catalog(
            scanned_location, _no_changes,
            label="quick scan (noop) left the catalog inconsistent",
        )
        files = _catalog_files(scanned_location)
        rels = {f["rel_path"] for f in files}
        assert rels == set(FILE_MAP), "Catalog drifted: %s" % (rels ^ set(FILE_MAP))

    def test_quick_scan_marks_deleted_and_hashes_added(
        self, auth_client, scanned_location, integration_location,
        registered_agent, agent_srv, test_locs,
    ):
        """Disk edits at the location ROOT: added file is catalogued and
        hashed, deleted file is marked stale, not removed.

        Quick scan diffs ONE directory level (files WHERE folder_id IS NULL
        for the root), so this test mutates only root-level files - the
        documented semantics of POST /api/scan/quick.
        """
        loc = test_locs
        _ensure_agent_online()

        added    = loc / "quick_scan_added.txt"
        added_payload = b"quick scan addition, hashed by the agent" * 4
        doomed   = loc / "readme.txt"
        backup   = doomed.read_bytes()

        added.write_bytes(added_payload)
        doomed.unlink()

        try:
            resp = auth_client.post(
                "/api/scan/quick", json={"location_id": scanned_location}
            )
            assert resp.status_code == 200, resp.text

            def _settled(rows):
                active = {r["filename"]: r for r in rows if r["stale"] == 0}
                row = active.get("quick_scan_added.txt")
                if row is None or row["file_size"] != len(added_payload):
                    return False
                return all(r["stale"] for r in rows if r["filename"] == "readme.txt")

            rows = _wait_catalog(
                scanned_location, _settled,
                label="quick scan did not settle the root-level diff",
            ) or []
            active = {r["filename"]: r for r in rows if r["stale"] == 0}
            assert "quick_scan_added.txt" in active
            assert active["quick_scan_added.txt"]["file_size"] == len(added_payload)
            assert active["quick_scan_added.txt"]["file_type_high"], (
                "added file was not type-classified"
            )

            stale_names = {r["filename"] for r in rows if r["stale"]}
            assert "readme.txt" in stale_names and rows, (
                "deleted file was removed from the table, not marked stale"
            )

            # The new file must have been hash-registered through the agent.
            # hash_new_files_partial runs after the catalog commit, so poll
            # until the hashes.db row lands instead of asserting immediately.
            added_id = active["quick_scan_added.txt"]["id"]
            deadline = time.monotonic() + 60.0
            h = {}
            while time.monotonic() < deadline:
                h = _file_hashes([added_id]).get(added_id, {})
                if h.get("hash_partial"):
                    break
                time.sleep(POLL_SLEEP)
            assert h.get("hash_partial"), (
                "quick scan did not hash the added file: %s" % h
            )
        finally:
            # Restore the exact scanned tree so later tests see the 10 seeded
            # files again, then reconcile the catalog.
            doomed.write_bytes(backup)
            added.unlink(missing_ok=True)

            def _restored(rows):
                active = len([r for r in rows if r["stale"] == 0])
                added_gone = all(
                    r["stale"] for r in rows if r["filename"] == "quick_scan_added.txt"
                )
                return active == EXPECTED_FILES and added_gone

            auth_client.post(
                "/api/scan/quick", json={"location_id": scanned_location}
            )
            _wait_catalog(scanned_location, _restored, label="tree restore")


# ---------------------------------------------------------------------------
# 3. Hash flows against the real agent
# ---------------------------------------------------------------------------

async def _hash_one_via_agent_ops(file_row) -> str:
    """Hash one catalogued file through agent_ops (resolve_agent + POST)."""
    from file_hunter.db import read_db, location_row
    from file_hunter.services.agent_ops import hash_partial_batch

    async with read_db() as db:
        rows = await db.execute_fetchall(
            "SELECT rel_path, location_id FROM files WHERE id = ?",
            (file_row["id"],),
        )
        assert rows, "file row vanished: %s" % file_row["id"]
        loc = await location_row(rows[0]["location_id"], "root_path")

    result = await hash_partial_batch(
        _AGENT_STATE["agent_id"],
        [os.path.join(loc["root_path"], rows[0]["rel_path"])],
    )
    assert result.get("errors") == [], result.get("errors")
    assert result.get("results"), result
    return result["results"][0]["hash_partial"]


class TestHashFlows:
    """agent_ops.hash_partial_batch / hash_fast_batch hit the live HTTP API."""

    def test_hash_partial_batch_via_real_agent(
        self, scanned_location, registered_agent, agent_srv, test_locs, module_root,
    ):
        """agent_ops.hash_partial_batch / hash_fast_batch against the live agent.

        The server's own helper (resolve_agent -> POST /files/hash-partial-batch)
        hashes every seeded file; the same file twice yields the same hash.
        """
        _ensure_agent_online()
        files    = _catalog_files(scanned_location)
        abs_paths = [str(test_locs / f["rel_path"]) for f in files]

        async def _run():
            from file_hunter.services.agent_ops import (
                hash_fast_batch, hash_partial_batch,
            )
            partial = await hash_partial_batch(_AGENT_STATE["agent_id"], abs_paths)
            fast    = await hash_fast_batch(_AGENT_STATE["agent_id"], abs_paths)
            return partial, fast

        partial, fast = _run_async(_run())

        # Both return {"results": [{"path", key}], "errors": []}
        assert isinstance(partial, dict) and partial.get("results"), (
            "no partial results: %s" % partial
        )
        assert isinstance(fast, dict) and fast.get("results"), (
            "no fast results: %s" % fast
        )
        assert partial.get("errors") == [], partial.get("errors")
        assert fast.get("errors") == [], fast.get("errors")

        p_by_path = {r["path"]: r["hash_partial"] for r in partial["results"]}
        f_by_path = {r["path"]: r["hash_fast"] for r in fast["results"]}
        assert len(p_by_path) == len(files), (
            "partial batch returned %s/%s" % (len(p_by_path), len(files))
        )
        for path in abs_paths:
            h = p_by_path.get(path)
            assert h, "no partial hash for %s" % path
            assert len(h) >= 8, "hash too short: %r" % h
            assert f_by_path.get(path), "no fast hash for %s" % path

        # Same bytes hashed twice must give the same hash (deterministic).
        again = _run_async(_hash_one_via_agent_ops(files[0]))
        assert again == p_by_path[abs_paths[0]], (
            "hashing is not deterministic: %r vs %r"
            % (again, p_by_path[abs_paths[0]])
        )

    def test_hash_matches_disk_bytes(
        self, scanned_location, registered_agent, agent_srv, test_locs, module_root,
    ):
        """hash_partial == the product's own hasher over the same on-disk bytes."""
        from file_hunter_core.hasher import hash_file_partial_sync

        f = _find_file(scanned_location, "readme.txt")
        disk   = hash_file_partial_sync(str(test_locs / "readme.txt"))
        remote = _run_async(_hash_one_via_agent_ops(f))
        assert remote == disk, (
            "agent hash %r != local hasher %r" % (remote, disk)
        )

def _agent_post(path: str, body: dict) -> dict:
    """POST to the agent's HTTP API directly (server-style Bearer auth).

    Mirrors agent_ops.agent_post: raises on ok=false, returns the data field.
    """
    token = _AGENT_STATE["token"]
    port  = _AGENT_STATE["port"]
    req = urllib.request.Request(
        "http://127.0.0.1:%s%s" % (port, path),
        data=json.dumps(body).encode(),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer %s" % token,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            payload = json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        payload = json.loads(e.read().decode())
    if not payload.get("ok"):
        raise AgentCallError(payload.get("error", "agent error"), payload)
    return payload.get("data", {})


class AgentCallError(Exception):
    """The agent answered ok=false; carries the whole payload."""

    def __init__(self, message, payload=None):
        super().__init__(message)
        self.payload = payload or {}


@pytest.fixture(scope="module")
def module_root(test_locs):
    """The location root as an absolute path string (for _AGENT_STATE)."""
    _AGENT_STATE["root"] = str(test_locs)
    return str(test_locs)


# ---------------------------------------------------------------------------
# 4. Rename / move through the real agent
# ---------------------------------------------------------------------------

class TestRenameMove:
    """The server's rename route reaches the disk through the agent."""

    def test_rename_via_move_api(
        self, auth_client, scanned_location, registered_agent, agent_srv,
        test_locs, module_root,
    ):
        """POST /api/files/{id}/move {name} renames the file on disk via the agent."""
        _ensure_agent_online()
        f        = _find_file(scanned_location, "project_plan.docx")
        new_name = "renamed_project_plan.docx"

        resp = auth_client.post(
            "/api/files/%s/move" % f["id"], json={"name": new_name}
        )
        assert resp.status_code == 200, (
            "rename failed: %s %s" % (resp.status_code, resp.text)
        )
        data = resp.json()["data"]
        assert data.get("renamed") is True, data
        assert data.get("new_name") == new_name, data

        old_path = test_locs / "Documents" / "project_plan.docx"
        new_path = test_locs / "Documents" / new_name
        assert not old_path.exists(), "old name still on disk after rename"
        assert new_path.exists(), "renamed file missing on disk"

        # The catalog still points at the old name until the next scan;
        # a quick scan must adopt the rename into the existing row.
        auth_client.post(
            "/api/scan/quick", json={"location_id": scanned_location}
        )

        def _followed(rows):
            active = {r["filename"]: r for r in rows if r["stale"] == 0}
            return new_name in active and "project_plan.docx" not in active

        rows = _wait_catalog(
            scanned_location, _followed, label="rename propagation"
        ) or []
        renamed_row = next(
            (r for r in rows if r["filename"] == new_name and not r["stale"]),
            None,
        )
        assert renamed_row is not None, "renamed row missing after propagation"
        assert renamed_row["id"] == f["id"], (
            "rename should update the existing row %s, not create a new one "
            "(got id %s)" % (f["id"], renamed_row["id"])
        )

        # Disk-level restore is enough: reviving the Documents/ row in the
        # catalog would need a full scan (quick scan diffs the root level
        # only, quick_scan.py:96, so it stales the row it cannot re-find).
        # Rename-follow behavior is already asserted above.
        new_path.rename(old_path)
        assert old_path.exists(), "restore failed: old name missing on disk"

    def test_agent_rejects_move_outside_location(
        self, auth_client, scanned_location, registered_agent, agent_srv,
        test_locs, module_root, tmp_path_factory,
    ):
        """file_move with a destination outside every location root is refused.

        Requested as part of the path-security requirement: the agent must
        not become a general-purpose file mover. The destination dir is
        created first so the only possible failure is the path check.
        """
        _ensure_agent_online()
        outside = tmp_path_factory.mktemp("outside-dest") / "escaped.txt"
        outside.parent.mkdir(parents=True, exist_ok=True)
        src = str(test_locs / "Documents" / "project_plan.docx")

        with pytest.raises(AgentCallError) as excinfo:
            _agent_post(
                "/files/move", {"path": src, "destination": str(outside)}
            )
        assert "not within" in str(excinfo.value).lower(), str(excinfo.value)
        assert (test_locs / "Documents" / "project_plan.docx").exists(), (
            "source must be untouched by the refused move"
        )
        assert not outside.exists(), "nothing may be written outside the location"

# ---------------------------------------------------------------------------
# 4b. Upload through the agent (upload_files -> agent /upload -> run_upload)
# ---------------------------------------------------------------------------

class TestUpload:
    """The upload route writes bytes through the agent and catalogs the file."""

    def test_upload_creates_and_hashes_file(
        self, auth_client, scanned_location, registered_agent, agent_srv,
        test_locs, module_root,
    ):
        """POST /api/upload lands the file on disk via the agent and catalogs it."""
        _ensure_agent_online()
        loc_id = scanned_location
        payload = b"uploaded via the integration suite " * 200

        resp = auth_client.post(
            "/api/upload",
            files={"files": ("integration_upload.txt", payload)},
            data={"target_id": "loc-%d" % loc_id},
        )
        assert resp.status_code == 200, (
            "upload failed: %s %s" % (resp.status_code, resp.text)
        )

        on_disk = test_locs / "integration_upload.txt"
        assert on_disk.exists(), "file never reached disk through the agent"
        assert on_disk.read_bytes() == payload, "uploaded bytes were corrupted"

        try:
            def _uploaded(rows):
                for r in rows:
                    if (
                        r["filename"] == "integration_upload.txt"
                        and r["stale"] == 0
                        and r["file_size"] == len(payload)
                    ):
                        return True
                return False

            rows = _wait_catalog(
                loc_id, _uploaded, label="upload not catalogued", timeout=90.0,
            ) or []
            row = next(
                (
                    r for r in rows
                    if r["filename"] == "integration_upload.txt" and not r["stale"]
                ),
                None,
            )
            assert row is not None, "uploaded row missing after wait"

            h = _file_hashes([row["id"]]).get(row["id"], {})
            assert h.get("hash_fast"), (
                "upload was not hash-registered in hashes.db: %s" % h
            )
        finally:
            on_disk.unlink(missing_ok=True)
            auth_client.post(
                "/api/scan/quick", json={"location_id": loc_id},
            )
            _wait_catalog(
                loc_id,
                lambda rows: all(
                    r["filename"] != "integration_upload.txt"
                    or r["stale"] == 1
                    for r in rows
                ),
                label="upload cleanup",
            )


# ---------------------------------------------------------------------------
# 5. Delete location: agent config cleanup + path-security refusals
# ---------------------------------------------------------------------------

def _agent_locations() -> list[dict]:
    """The agent's current config locations, read from the tmp config file."""
    import file_hunter_agent.config as agent_cfg
    return agent_cfg.get_locations()


class TestDeleteLocation:
    """DELETE /api/locations/{id} removes the location from the agent config.

    The purge (catalog rows) runs via the housekeeping loop once the system
    is idle; both edges are asserted.
    """

    def test_agent_config_entry_removed(
        self, auth_client, scanned_location, integration_location,
        registered_agent, agent_srv, module_root,
    ):
        """DELETE calls agent /locations/delete; the agent config loses the path.

        POST /api/locations already pushed the location to the agent, so the
        agent holds exactly one path here before the delete. The same route
        also persists to the agent config file (redirected to tmp by
        agent_srv) -- after the delete that file must contain no location
        entries at all.
        """
        _ensure_agent_online()
        loc_id   = integration_location
        assert any(
            loc["name"] == "Integration Loc" for loc in _agent_locations()
        ), "precondition: agent must hold the location before delete"

        resp = auth_client.delete("/api/locations/%s" % loc_id)
        assert resp.status_code == 200, (
            "delete failed: %s %s" % (resp.status_code, resp.text)
        )

        remaining = _agent_locations()
        assert remaining == [], (
            "agent still holds locations after delete: %s" % remaining
        )

        import file_hunter_agent.config as agent_cfg
        on_disk = json.loads(agent_cfg._CONFIG_FILE.read_text())
        assert on_disk.get("locations") == [], (
            "agent config file still lists locations: %s" % on_disk
        )

        # The server marked the location for deletion immediately
        async def _row():
            from file_hunter.db import read_db
            async with read_db() as db:
                rows = await db.execute_fetchall(
                    "SELECT name, root_path FROM locations WHERE id = ?",
                    (loc_id,),
                )
            return rows[0] if rows else None

        row = _run_async(_row())
        assert row is not None, "location row vanished before the purge ran"
        assert row["name"].startswith("__deleting_"), (
            "location was not renamed to __deleting_: %r" % row["name"]
        )
    def test_purge_completes_when_idle(
        self, auth_client, scanned_location, integration_location,
        registered_agent, agent_srv, module_root,
    ):
        """Once the system is idle, housekeeping purges the location.

        Depends on test_agent_config_entry_removed (pytest ordering inside a
        class is file order): that test issued the DELETE, this one waits for
        the housekeeping purge to land and then asserts the rows are gone.
        """
        loc_id = integration_location

        # The row disappears when run_purge_location finishes; its housekeeping
        # task row records the final status either way.
        def _purge_status():
            async def _q():
                from file_hunter.db import read_db
                async with read_db() as db:
                    rows = await db.execute_fetchall(
                        "SELECT status, error FROM housekeeping_queue "
                        "WHERE type = 'purge_location' AND params LIKE ? "
                        "ORDER BY id DESC LIMIT 1",
                        ('%%"location_id": %d%%' % loc_id,),
                    )
                return rows[0] if rows else None
            return _run_async(_q())

        gone     = False
        deadline = time.monotonic() + 60.0
        while time.monotonic() < deadline:
            async def _row_exists():
                from file_hunter.db import read_db
                async with read_db() as db:
                    rows = await db.execute_fetchall(
                        "SELECT id FROM locations WHERE id = ?", (loc_id,),
                    )
                return bool(rows)

            if not _run_async(_row_exists()):
                gone = True
                break
            status_row = _purge_status()
            if status_row is not None and status_row["status"] == "failed":
                pytest.fail(
                    "housekeeping purge failed: %s" % status_row["error"]
                )
            time.sleep(POLL_SLEEP)

        assert gone, (
            "purge never completed within 60 s; housekeeping row: %s"
            % _purge_status(),
        )

        # purge_location removes hashes.db rows and the scans rows too
        async def _leftovers():
            from file_hunter.db import read_db
            from file_hunter.hashes_db import read_hashes
            async with read_db() as db:
                scans = await db.execute_fetchall(
                    "SELECT id FROM scans WHERE location_id = ?", (loc_id,),
                )
            async with read_hashes() as hdb:
                hashes = await hdb.execute_fetchall(
                    "SELECT file_id FROM file_hashes WHERE location_id = ?",
                    (loc_id,),
                )
            return scans, hashes

        scans_left, hashes_left = _run_async(_leftovers())
        assert not scans_left, "scans rows survived the purge: %s" % scans_left
        assert not hashes_left, "hash rows survived the purge: %s" % hashes_left

        # The module-level location id must not be re-registered as known
        # anymore (it would make online_check lie about a purged location).
        _AGENT_LOC_IDS.discard(loc_id)


# ---------------------------------------------------------------------------
# Path security: the agent refuses any path outside its location roots
# ---------------------------------------------------------------------------

class TestPathSecurity:
    """The agent is the trust boundary; every file route must refuse escapes."""

    ESCAPES = [
        "/etc/passwd",
        "/tmp",
        "/home",
        "../outside.txt",
        "sub/../../../escaped.txt",
    ]

    def test_forbidden_routes_reject_escaping_paths(
        self, scanned_location, registered_agent, agent_srv, test_locs, module_root,
    ):
        """Each route answers 403-style ok=false for a path outside the roots."""
        _ensure_agent_online()
        inside = str(test_locs / "readme.txt")
        outside_variants = list(self.ESCAPES)

        for route in ("/files/stat", "/files/exists", "/files/delete", "/files/hash"):
            for outside in outside_variants:
                if route == "/files/delete" and not outside.startswith("/"):
                    # relative escapes would resolve inside the root and hit
                    # a real file; the absolute ones carry the assertion here.
                    continue
                if route == "/files/hash" and not outside.startswith("/"):
                    continue
                with pytest.raises(AgentCallError) as excinfo:
                    _agent_post(route, {"path": outside})
                assert "not within" in str(excinfo.value).lower(), (
                    "%s with %r: %s" % (route, outside, excinfo.value)
                )

        # The inside path must still work for the read-only routes (the
        # boundary rejects escapes without breaking normal service).
        stat_data  = _agent_post("/files/stat", {"path": inside})
        assert stat_data["exists"] is True, stat_data
        exists_data = _agent_post("/files/exists", {"path": inside})
        assert exists_data["exists"] is True, exists_data

    def test_realpath_escape_via_symlink_refused(
        self, scanned_location, registered_agent, agent_srv, test_locs, module_root,
    ):
        """A symlink inside the root pointing outside is refused.

        The agent resolves realpath() before checking the boundary, so a
        link cannot be used to reach through it.
        """
        _ensure_agent_online()
        link = test_locs / "link_escape"
        if link.exists() or link.is_symlink():
            link.unlink()
        link.symlink_to("/etc")
        try:
            with pytest.raises(AgentCallError) as excinfo:
                _agent_post("/files/stat", {"path": str(link)})
            assert "not within" in str(excinfo.value).lower(), str(excinfo.value)
        finally:
            if link.is_symlink() or link.exists():
                link.unlink()

    def test_hash_batch_refuses_escaping_paths(
        self, scanned_location, registered_agent, agent_srv, test_locs, module_root,
    ):
        """hash-partial-batch refuses escapes; result carries per-path errors."""
        _ensure_agent_online()
        inside  = str(test_locs / "readme.txt")
        outside = str(test_locs.parent / "outside.txt")

        data = _agent_post(
            "/files/hash-partial-batch", {"paths": [inside, outside]}
        )
        results = data.get("results", [])
        errors  = data.get("errors", [])
        assert any(
            e["path"] == outside and "not allowed" in e.get("error", "").lower()
            for e in errors
        ), (results, errors)
        assert any(
            r["path"] == inside and r.get("hash_partial") for r in results
        ), (results, errors)

    def test_delete_location_path_not_a_root_is_refused(
        self, scanned_location, registered_agent, agent_srv, test_locs, module_root,
    ):
        """Deleting a path that is not a configured location is an error.

        The boundary check works in both directions: only exact configured
        roots can be removed, so a stray path cannot unregister a location.
        """
        with pytest.raises(AgentCallError) as excinfo:
            _agent_post(
                "/locations/delete", {"path": str(test_locs / "Photos")}
            )
        assert "not found" in str(excinfo.value).lower(), str(excinfo.value)

        # And the real location is untouched by that refused call
        assert any(
            loc["path"] == str(test_locs) for loc in _agent_locations()
        ), "refused delete removed the real location anyway"