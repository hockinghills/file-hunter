"""E2E tests: scan -> stats -> quick-scan -> consolidate -> batch ops.

All tests are marked @pytest.mark.e2e and use module-scoped fixtures so the
expensive scan runs once per session.  Every HTTP call goes through the real
Starlette TestClient (the ``auth_client`` session fixture from conftest).

Architecture notes
------------------
scan_dir / quick_scan / consolidate / batch_delete and batch_move all reach
the agent HTTP server.  We spin the file_hunter_agent ASGI app on a real OS
port via uvicorn (background thread) and register the agent in the server's
in-memory ws_agent state so ``resolve_agent`` finds it.

``reset_singletons`` (conftest autouse) clears ws_agent dicts after every
test.  The function-scoped ``_re_register_agent`` autouse fixture rebuilds
the registrations before each test so the pipeline never loses its agent.

Coverage holes (genuine, not test gaps)
----------------------------------------
* Crash-recovery mid-scan -- needs process restart.
* Remote agent over real network -- needs two separate processes.
* Consolidation requires ``hash_fast`` in hashes.db; after the first scan
  only ``hash_partial`` is written.  The test triggers a targeted "hashes"
  repair if ``hash_fast`` is absent before attempting consolidation.
"""

import asyncio
import random
import socket
import threading
import time
from pathlib import Path

import pytest
import uvicorn

pytestmark = pytest.mark.e2e

# ---------------------------------------------------------------------------
# Blob definitions (mirrors file_hunter/testdata.py so we can write to tmp)
# ---------------------------------------------------------------------------

KB = 1024

BLOB_DEFS = {
    "panorama":  (150 * KB, "panorama.jpg"),
    "sunset":    (80  * KB, "sunset.heic"),
    "img0421":   (40  * KB, "IMG_0421.jpg"),
    "img0422":   (39  * KB, "IMG_0422.jpg"),
    "img0423":   (50  * KB, "IMG_0423.jpg"),
    "img0424":   (120 * KB, "IMG_0424.png"),
    "videoclip": (500 * KB, "video_clip.mp4"),
    "notes":     (1   * KB, "notes.txt"),
    "family01":  (36  * KB, "family_photo_01.jpg"),
    "family02":  (40  * KB, "family_photo_02.jpg"),
    "track01":   (85  * KB, "album_track_01.mp3"),
    "track02":   (350 * KB, "album_track_02.flac"),
    "podcast":   (450 * KB, "podcast_ep12.mp3"),
    "taxreturn": (20  * KB, "tax_return_2024.pdf"),
    "projplan":  (5   * KB, "project_plan.docx"),
    "budget":    (int(1.3 * KB), "budget.xlsx"),
    "readme":    (2   * KB, "readme.txt"),
}

# rel_path -> blob_name for Location A
FILE_MAP_A = {
    "readme.txt":                           "readme",
    "Photos/panorama.jpg":                  "panorama",
    "Photos/sunset.heic":                   "sunset",
    "Photos/2024 Holiday/IMG_0421.jpg":     "img0421",
    "Photos/2024 Holiday/IMG_0422.jpg":     "img0422",
    "Photos/2024 Holiday/IMG_0423.jpg":     "img0423",   # dup with copy below
    "Photos/2024 Holiday/IMG_0424.png":     "img0424",
    "Photos/2024 Holiday/video_clip.mp4":   "videoclip",
    "Photos/2024 Holiday/notes.txt":        "notes",
    "Photos/Family/family_photo_01.jpg":    "family01",
    "Photos/Family/family_photo_02.jpg":    "family02",
    "Photos/Family/IMG_0423_copy.jpg":      "img0423",   # dup with original above
    "Music/album_track_01.mp3":             "track01",
    "Music/album_track_02.flac":            "track02",
    "Music/podcast_ep12.mp3":               "podcast",
    "Documents/tax_return_2024.pdf":        "taxreturn",
    "Documents/project_plan.docx":          "projplan",
    "Documents/budget.xlsx":                "budget",
}

# rel_path -> blob_name for Location B (byte-identical blobs shared with A)
FILE_MAP_B = {
    "Projects/website/hero.jpg":            "panorama",   # same bytes as A/Photos/panorama.jpg
    "Projects/website/family_02.jpg":       "family02",
    "Projects/album/IMG_0421.jpg":          "img0421",
    "Videos/holiday_clip.mp4":              "videoclip",
    "Videos/thumbs/IMG_0423.jpg":           "img0423",
    "Documents/tax_return_2024.pdf":        "taxreturn",
}

_EXPECTED_FILES   = len(FILE_MAP_A)   # 18
_EXPECTED_FILES_B = len(FILE_MAP_B)   # 6
_EXPECTED_FOLDERS = 5                 # Photos, Photos/2024 Holiday, Photos/Family, Music, Documents
_EXPECTED_FOLDERS_B = 4               # Projects, Projects/website, Projects/album, Videos, Videos/thumbs -> 5

# Location ids this module owns; the autouse fixture re-registers all of them.
_AGENT_LOC_IDS: set[int] = set()

# agent_id / token / port, filled by the fixtures below so any helper can put
# the agent back into the server's in-memory state before it calls it.
_AGENT_STATE: dict = {}


def _make_blob(size: int, label: str, rng: random.Random) -> bytes:
    header = f"FILE:{label}\n".encode()
    return header + rng.randbytes(size - len(header))


def _write_location(base: Path, file_map: dict, blobs: dict) -> None:
    for rel, blob_name in file_map.items():
        full = base / rel
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_bytes(blobs[blob_name])


# ---------------------------------------------------------------------------
# Agent server helpers
# ---------------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class _AgentServer:
    """Thin wrapper: uvicorn runs the agent ASGI app in a daemon thread."""

    def __init__(self, app, port: int):
        self.port = port
        cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error")
        self._srv = uvicorn.Server(cfg)
        self._thread = threading.Thread(target=self._srv.run, daemon=True)

    def start(self, timeout: float = 15.0) -> None:
        self._thread.start()
        deadline = time.monotonic() + timeout
        while not self._srv.started:
            if time.monotonic() > deadline:
                raise RuntimeError("Agent server did not start within 15 s")
            time.sleep(0.05)

    def stop(self) -> None:
        self._srv.should_exit = True
        self._thread.join(timeout=5.0)


# ---------------------------------------------------------------------------
# Polling helpers
# ---------------------------------------------------------------------------

MAX_POLLS  = 240   # 120 s max (240 x 0.5 s)
POLL_SLEEP = 0.5


def _op_status(op_id: int) -> str:
    """The operation_queue status for one op: pending / running / completed / ..."""
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            rows = await db.execute_fetchall(
                "SELECT status FROM operation_queue WHERE id = ?", (op_id,)
            )
        return rows[0]["status"] if rows else "gone"

    return _run_async(_q())


def _poll_op_done(op_id: int, label: str = "op") -> str:
    """Block until the queued operation leaves pending/running, or fail.

    /api/scan/queue only lists *pending* ops (queue_manager.py:706-716), so it
    cannot tell "not queued yet" from "running" -- poll the queue table itself,
    which is what the frontend's queue badges are derived from.

    Bounded at MAX_POLLS; never an unbounded wait.
    """
    status = "gone"
    for _ in range(MAX_POLLS):
        status = _op_status(op_id)
        if status not in ("pending", "running"):
            return status
        time.sleep(POLL_SLEEP)
    pytest.fail(
        f"{label} {op_id} still {status!r} after {MAX_POLLS * POLL_SLEEP:.0f} s"
    )


def _poll_repair_done(auth_client, timeout: float = 120.0) -> dict:
    """Block until catalog repair completes. Returns final progress dict."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        resp = auth_client.get("/api/stats/repair-progress")
        if resp.status_code == 200:
            prog = resp.json()["data"]
            if prog.get("status") in ("complete", "error"):
                return prog
        time.sleep(POLL_SLEEP)
    pytest.fail(f"Catalog repair did not complete within {timeout:.0f} s")


def _run_async(coro):
    """Run a coroutine from a sync fixture (new short-lived event loop)."""
    return asyncio.run(coro)


# ---------------------------------------------------------------------------
# Module-scoped fixtures
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module", autouse=True)
def isolated_scan_temp(tmp_path_factory):
    """Point scan.TEMP_DIR at a tmp dir for this module.

    scan.py names its stream-capture DB ``scan-<location_id>-<scan_id>.db``
    under ``<repo>/data/temp`` and treats an existing file there as a *resume*
    (stream_to_temp_db: ``resuming = os.path.exists(tmp_path)``). Location and
    scan ids restart at 1 in a fresh test catalog, so a leftover file from any
    earlier real run is silently resumed and ingested instead of scanned --
    that is a real hazard, and it makes the e2e scan non-hermetic. Redirecting
    TEMP_DIR keeps this module's scans self-contained.
    """
    import file_hunter.services.scan as scan_svc

    tmp_temp = tmp_path_factory.mktemp("e2e-scan-temp")
    original = scan_svc.TEMP_DIR
    scan_svc.TEMP_DIR = tmp_temp
    try:
        yield tmp_temp
    finally:
        scan_svc.TEMP_DIR = original


@pytest.fixture(scope="module")
def test_locs(tmp_path_factory):
    """Write the blob trees for Locations A and B into tmp.

    Returns (loc_a, loc_b, blobs). Both locations share byte-identical blobs,
    which is what makes the cross-location duplicate groups real.
    """
    base  = tmp_path_factory.mktemp("e2e-data")
    loc_a = base / "loc_a"
    loc_b = base / "loc_b"
    loc_a.mkdir()
    loc_b.mkdir()
    rng   = random.Random(42)
    blobs = {
        name: _make_blob(size, label, rng)
        for name, (size, label) in BLOB_DEFS.items()
    }
    _write_location(loc_a, FILE_MAP_A, blobs)
    _write_location(loc_b, FILE_MAP_B, blobs)
    return loc_a, loc_b, blobs


@pytest.fixture(scope="module")
def agent_srv(test_locs):
    """Start the agent ASGI app on a real port configured for loc_a."""
    loc_a, loc_b, _ = test_locs
    token = "e2e-agent-token-xyzzy1337"

    from file_hunter_agent import config as agent_cfg
    from file_hunter_agent.app import create_app

    # Directly set module-level config to avoid file I/O.
    agent_cfg._config = {
        "token": token,
        "server_url": "",
        "locations": [
            {"name": "loc_a", "path": str(loc_a)},
            {"name": "loc_b", "path": str(loc_b)},
        ],
    }
    port = _free_port()
    srv  = _AgentServer(create_app(), port)
    srv.start()

    yield token, port

    srv.stop()


@pytest.fixture(scope="module")
def registered_agent(server, agent_srv):
    """Find the Local Agent id and seed the initial ws_agent state.

    Reads the catalog only (no writes): db_writer's lock is bound to whichever
    loop touched it first, and a fixture runs on a throwaway loop.  The token
    we hold in agent_tokens is the raw one the agent app was configured with,
    so server -> agent HTTP calls authenticate.
    """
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


def _register_agent_state(agent_id: int, token: str, port: int) -> None:
    """Put the agent back into the server's in-memory "online" state.

    conftest.reset_singletons clears every ws_agent dict after each test, and a
    module-scoped fixture may be built while they are empty (autouse fixtures
    run after higher-scoped ones). Anything that talks to the agent calls this
    first.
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


def _ensure_agent_online() -> None:
    """Make the agent reachable right now.

    conftest.reset_singletons clears the ws_agent dicts after every test, and a
    module-scoped fixture is built before any function-scoped autouse fixture
    runs -- so background work started from a module fixture (the scan's hash
    drainer) can find the agent "offline" and silently skip hashing.
    """
    if _AGENT_STATE:
        _register_agent_state(
            _AGENT_STATE["agent_id"], _AGENT_STATE["token"], _AGENT_STATE["port"]
        )


@pytest.fixture(scope="module")
def test_location(auth_client, registered_agent, agent_srv, test_locs):
    """Add Location A through POST /api/locations (validated by the agent)."""
    token, port = agent_srv
    _register_agent_state(registered_agent, token, port)

    loc_a, _, _ = test_locs

    resp = auth_client.post(
        "/api/locations", json={"name": "E2E Loc A", "path": str(loc_a)}
    )
    assert resp.status_code == 201, (
        f"POST /api/locations failed: {resp.status_code} {resp.text}"
    )
    loc_id = int(resp.json()["data"]["id"].removeprefix("loc-"))

    _AGENT_LOC_IDS.add(loc_id)
    _register_agent_state(registered_agent, token, port)
    return loc_id


@pytest.fixture(scope="module")
def second_location(auth_client, registered_agent, agent_srv, test_locs):
    """Add Location B through POST /api/locations. Returns its location_id."""
    token, port = agent_srv
    _register_agent_state(registered_agent, token, port)

    _, loc_b, _ = test_locs

    resp = auth_client.post(
        "/api/locations", json={"name": "E2E Loc B", "path": str(loc_b)}
    )
    assert resp.status_code == 201, (
        f"POST /api/locations failed for loc B: {resp.status_code} {resp.text}"
    )
    loc_id = int(resp.json()["data"]["id"].removeprefix("loc-"))

    _AGENT_LOC_IDS.add(loc_id)
    _register_agent_state(registered_agent, token, port)
    return loc_id


def _scan_and_wait(auth_client, loc_id: int, expected_files: int, label: str) -> int:
    """POST /api/scan and poll the scans row until it reaches a terminal state.

    The queue entry can disappear a moment before run_scan writes its final
    status, so the queue is only a secondary signal; the scans row is
    authoritative. Bounded at MAX_POLLS -- never an unbounded wait.
    """
    _ensure_agent_online()
    resp = auth_client.post("/api/scan", json={"location_id": loc_id})
    assert resp.status_code == 200, f"start_scan {label}: {resp.text}"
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
            f"{label}: scan ended with status={final!r} after "
            f"{MAX_POLLS * POLL_SLEEP:.0f} s. Scan rows: {_scan_rows()}. "
            f"Operation status: {_op_status(queue_id)}"
        )

    assert _scan_rows()[0]["files_found"] == expected_files, (
        f"{label}: scan reported {_scan_rows()[0]['files_found']} files, "
        f"expected {expected_files}"
    )

    # run_scan writes status='completed' at scan.py:322 *before* it waits for
    # the hash drainer (scan.py:347), so the scans row can read "completed"
    # while large-file duplicate confirmation is still running. The operation
    # leaving the queue is the real completion edge.
    final_op = _poll_op_done(queue_id, label=f"{label} scan_dir")
    assert final_op == "completed", (
        f"{label}: operation ended {final_op!r}, not 'completed'"
    )
    return loc_id


@pytest.fixture(scope="module")
def scanned_location(auth_client, test_location, registered_agent, isolated_scan_temp):
    """Scan Location A and wait for completion. Returns its location_id."""
    return _scan_and_wait(auth_client, test_location, _EXPECTED_FILES, "E2E Loc A")


@pytest.fixture(scope="module")
def scanned_second_location(
    auth_client, second_location, registered_agent, scanned_location,
    isolated_scan_temp,
):
    """Scan Location B (after A) and wait for completion. Returns its location_id."""
    return _scan_and_wait(
        auth_client, second_location, _EXPECTED_FILES_B, "E2E Loc B"
    )


# ---------------------------------------------------------------------------
# Per-test agent re-registration
# reset_singletons (conftest autouse) clears ws_agent dicts after each test;
# this function-scoped autouse rebuilds them before the next test.
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _re_register_agent(registered_agent, agent_srv, test_location):
    """Rebuild ws_agent + online_check state before every test in this module."""
    token, port = agent_srv
    _register_agent_state(registered_agent, token, port)


# ---------------------------------------------------------------------------
# Small DB query helpers shared by tests
# ---------------------------------------------------------------------------

def _catalog_files(loc_id: int) -> list:
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            return await db.execute_fetchall(
                "SELECT id, filename, rel_path, folder_id, "
                "file_type_high, file_type_low, file_size, dup_count, stale "
                "FROM files WHERE location_id = ? AND stale = 0",
                (loc_id,),
            )
    return _run_async(_q())


def _catalog_folders(loc_id: int) -> list:
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            return await db.execute_fetchall(
                "SELECT id, name, rel_path "
                "FROM folders WHERE location_id = ? AND stale = 0",
                (loc_id,),
            )
    return _run_async(_q())


def _catalog_files_including_stale(loc_id: int) -> list:
    """Every file row for the location, stale and stubbed included."""
    async def _q():
        from file_hunter.db import read_db
        async with read_db() as db:
            return await db.execute_fetchall(
                "SELECT id, filename, rel_path, folder_id, "
                "file_type_high, file_type_low, file_size, dup_count, stale "
                "FROM files WHERE location_id = ?",
                (loc_id,),
            )
    return _run_async(_q())


def _wait_catalog(loc_id: int, predicate, timeout: float = 60.0, label: str = ""):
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
        f"{label}: condition not met within {timeout:.0f} s. Rows: "
        + str([(r["filename"], r["file_size"], r["stale"], r["file_type_low"]) for r in rows])
    )


def _file_hashes(file_ids: list) -> dict:
    async def _q():
        from file_hunter.hashes_db import get_file_hashes
        return await get_file_hashes(file_ids)
    return _run_async(_q())


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestScan:
    """Verify the initial scan populated the catalog correctly."""

    def test_scan_completes(self, scanned_location):
        """The scans row records the file count and the location is marked scanned."""
        async def _rows():
            from file_hunter.db import read_db
            async with read_db() as db:
                scans = await db.execute_fetchall(
                    "SELECT status, files_found, completed_at FROM scans "
                    "WHERE location_id = ? ORDER BY id DESC LIMIT 1",
                    (scanned_location,),
                )
                locs = await db.execute_fetchall(
                    "SELECT date_last_scanned FROM locations WHERE id = ?",
                    (scanned_location,),
                )
            return (scans[0] if scans else None), (locs[0] if locs else None)

        scan, loc = _run_async(_rows())
        assert scan is not None, "no scans row for the location"
        assert scan["status"] == "completed", dict(scan)
        assert scan["files_found"] == _EXPECTED_FILES, dict(scan)
        assert scan["completed_at"], "completed_at was never written"
        assert loc["date_last_scanned"], "location.date_last_scanned was never set"

    def test_folder_rows_created(self, scanned_location):
        """Expected folder hierarchy exists in the catalog."""
        folders  = _catalog_folders(scanned_location)
        rel_paths = {f["rel_path"] for f in folders}
        assert len(folders) >= _EXPECTED_FOLDERS, (
            f"Expected >= {_EXPECTED_FOLDERS} folders, got {len(folders)}: {rel_paths}"
        )
        for expected in ("Photos", "Music", "Documents"):
            assert expected in rel_paths, f"Missing folder: {expected}"

    def test_file_rows_created(self, scanned_location):
        """All 18 files from FILE_MAP_A appear as non-stale rows."""
        files = _catalog_files(scanned_location)
        assert len(files) == _EXPECTED_FILES, (
            f"Expected {_EXPECTED_FILES} files, got {len(files)}: "
            + str([f["rel_path"] for f in files])
        )

    def test_file_sizes_stored(self, scanned_location):
        """Every file row has a non-zero file_size."""
        files      = _catalog_files(scanned_location)
        zero_sizes = [f["rel_path"] for f in files if not f["file_size"]]
        assert not zero_sizes, f"Files with zero/null size: {zero_sizes}"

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
            f"{len(missing)}/{len(file_ids)} files have no hash after scan."
        )

    def test_duplicate_group_detected(self, scanned_location):
        """The two byte-identical IMG_0423 copies are flagged as duplicates."""
        files    = _catalog_files(scanned_location)
        dup_rels = {
            f["rel_path"] for f in files
            if f["dup_count"] and int(f["dup_count"]) > 0
        }
        assert "Photos/2024 Holiday/IMG_0423.jpg" in dup_rels, (
            f"IMG_0423.jpg not flagged as dup. dup rows: {dup_rels}"
        )
        assert "Photos/Family/IMG_0423_copy.jpg" in dup_rels, (
            f"IMG_0423_copy.jpg not flagged as dup. dup rows: {dup_rels}"
        )

    def test_cross_location_duplicates(
        self, auth_client, scanned_second_location, scanned_location
    ):
        """Byte-identical blobs shared by A and B are dup-flagged in both."""
        rows_b = _catalog_files(scanned_second_location)
        assert len(rows_b) == _EXPECTED_FILES_B, (
            f"Loc B has {len(rows_b)} files, expected {_EXPECTED_FILES_B}: "
            + str([r["rel_path"] for r in rows_b])
        )
        rows_a = _catalog_files(scanned_location)

        _ensure_agent_online()
        r = auth_client.post("/api/stats/repair", json={"phases": ["duplicates"]})
        assert r.status_code == 200, r.text
        _poll_repair_done(auth_client)
        rows_b = _catalog_files(scanned_second_location)
        rows_a = _catalog_files(scanned_location)

        # panorama + img0423 + family02 + img0421 + videoclip + taxreturn are
        # all shared byte-for-byte between the two locations.
        dup_b = {r["rel_path"] for r in rows_b if int(r["dup_count"] or 0) > 0}
        assert "Projects/website/hero.jpg" in dup_b, (
            f"A/Photos/panorama.jpg == B/Projects/website/hero.jpg not detected. "
            f"dup rows in B: {dup_b}"
        )
        assert "Videos/thumbs/IMG_0423.jpg" in dup_b, (
            f"A/Photos/2024 Holiday/IMG_0423.jpg not linked to B. dup rows: {dup_b}"
        )

        # ... and the A-side counterpart carries the same dup_count
        a_side = {r["rel_path"]: int(r["dup_count"] or 0) for r in rows_a}
        assert a_side["Photos/panorama.jpg"] >= 1, (
            f"A/Photos/panorama.jpg not dup-flagged: {a_side}"
        )

    def test_file_types_classified(self, scanned_location):
        """file_type_high is populated for all catalogued files."""
        files   = _catalog_files(scanned_location)
        no_type = [f["rel_path"] for f in files if not f["file_type_high"]]
        assert not no_type, f"Files missing file_type_high: {no_type}"


class TestStats:
    """Stats counters must be consistent with the catalog after a scan."""

    def test_location_stats_file_count(self, auth_client, scanned_location):
        resp = auth_client.get(
            f"/api/locations/{scanned_location}/stats"
        )
        assert resp.status_code == 200, resp.text
        data = resp.json()["data"]
        assert data["fileCount"] == _EXPECTED_FILES, (
            f"stats fileCount={data['fileCount']} != catalog {_EXPECTED_FILES}"
        )

    def test_location_stats_duplicate_count(self, auth_client, scanned_location):
        resp = auth_client.get(
            f"/api/locations/{scanned_location}/stats"
        )
        data = resp.json()["data"]
        assert data["duplicateFiles"] >= 2, (
            f"duplicateFiles={data['duplicateFiles']}, expected >= 2"
        )

    def test_overall_stats_includes_location(self, auth_client, scanned_location):
        resp = auth_client.get("/api/stats")
        assert resp.status_code == 200, resp.text
        data = resp.json()["data"]
        assert data["totalFiles"] >= _EXPECTED_FILES


class TestQuickScan:
    """Quick-scan diff through the real agent: add, modify, then delete a file."""

    @staticmethod
    def _quick_scan(auth_client, loc_id: int) -> None:
        _ensure_agent_online()
        resp = auth_client.post("/api/scan/quick", json={"location_id": loc_id})
        assert resp.status_code == 200, resp.text
        assert resp.json()["ok"] is True

    @staticmethod
    def _root_row(rows, name="e2e_quick.txt"):
        return next((r for r in rows if r["filename"] == name), None)

    def test_quick_scan_detects_added_file(
        self, auth_client, scanned_location, test_locs
    ):
        """A new root-level file is catalogued and classified by quick scan."""
        loc_id   = scanned_location
        loc_a, _, _ = test_locs
        payload  = b"quick-scan payload, first revision"
        (loc_a / "e2e_quick.txt").write_bytes(payload)

        try:
            self._quick_scan(auth_client, loc_id)

            rows = _wait_catalog(
                loc_id,
                lambda rs: (
                    (r := self._root_row(rs)) is not None
                    and not r["stale"]
                    and r["file_size"] == len(payload)
                ),
                label="quick scan did not catalog e2e_quick.txt",
            )
            row = self._root_row(rows)
            assert row["file_type_high"], "new file was not type-classified"

            # The new file must have been hashed by the quick scan
            h = _file_hashes([row["id"]]).get(row["id"], {})
            assert h.get("hash_partial") or h.get("hash_fast"), (
                f"quick scan did not hash e2e_quick.txt: {h}"
            )
        finally:
            (loc_a / "e2e_quick.txt").unlink(missing_ok=True)

    def test_quick_scan_detects_modified_file(
        self, auth_client, scanned_location, test_locs
    ):
        """Changing a file's size is picked up by a re-scan and updates the row."""
        loc_id   = scanned_location
        loc_a, _, _ = test_locs
        target   = loc_a / "readme.txt"
        before   = _catalog_files(loc_id)
        before_row = next(r for r in before if r["filename"] == "readme.txt")

        backup = target.read_bytes()
        target.write_bytes(backup + b"\nappended by the E2E modify test\n")

        try:
            self._quick_scan(auth_client, loc_id)

            rows = _wait_catalog(
                loc_id,
                lambda rs: (
                    (r := next((x for x in rs if x["filename"] == "readme.txt"), None))
                    is not None
                    and r["file_size"] != before_row["file_size"]
                ),
                label="quick scan did not detect the modified readme.txt",
            )
            row = next(r for r in rows if r["filename"] == "readme.txt")
            assert row["file_size"] == len(backup) + len(
                b"\nappended by the E2E modify test\n"
            ), f"size not updated: {row['file_size']}"
            assert row["id"] == before_row["id"], "modify should not create a new row"
        finally:
            target.write_bytes(backup)

    def test_quick_scan_marks_deleted_file_stale(
        self, auth_client, scanned_location, test_locs
    ):
        """A file removed from disk is marked stale by a re-scan, not deleted."""
        loc_id   = scanned_location
        loc_a, _, _ = test_locs
        target   = loc_a / "readme.txt"
        backup   = target.read_bytes()
        target.unlink()

        try:
            self._quick_scan(auth_client, loc_id)

            rows = _wait_catalog(
                loc_id,
                lambda rs: (
                    (r := next((x for x in rs if x["filename"] == "readme.txt"), None))
                    is not None
                    and r["stale"] == 1
                ),
                label="readme.txt was not marked stale after deletion",
            )
            row = next(r for r in rows if r["filename"] == "readme.txt")
            assert row["stale"] == 1
            # Stale preserves the record: the row must still exist
            assert row["id"]
        finally:
            target.write_bytes(backup)


class TestConsolidate:
    """Consolidate a known duplicate pair; verify stub + .sources on disk and in catalog."""

    @staticmethod
    def _ensure_hash_fast(auth_client, file_ids: list) -> None:
        """Consolidation needs hash_fast; a first scan only writes hash_partial.

        If hash_fast is still missing, run the "hashes" repair phase and wait.
        """
        h_map        = _file_hashes(file_ids)
        needs_repair = any(
            not h_map.get(fid, {}).get("hash_fast") for fid in file_ids
        )
        if not needs_repair:
            return
        resp = auth_client.post("/api/stats/repair", json={"phases": ["hashes"]})
        assert resp.status_code == 200, f"repair start failed: {resp.text}"
        prog = _poll_repair_done(auth_client)
        assert prog.get("status") == "complete", (
            f"Repair ended with status={prog.get('status')!r}; hash_fast still missing."
        )
        h_map = _file_hashes(file_ids)
        assert all(h_map.get(fid, {}).get("hash_fast") for fid in file_ids), (
            f"hash_fast still absent after repair: {h_map}"
        )

    def test_consolidate_keep_here(
        self, auth_client, scanned_location, test_locs
    ):
        """keep_here: copy becomes a .moved stub on disk, canonical gets .sources."""
        loc_id   = scanned_location
        loc_a, _, _ = test_locs

        files = _catalog_files(loc_id)
        copies = [
            f for f in files
            if f["filename"] in ("IMG_0423.jpg", "IMG_0423_copy.jpg")
            and int(f["dup_count"] or 0) > 0
        ]
        assert len(copies) == 2, (
            "Expected the 2 byte-identical IMG_0423 copies to be dup-flagged, got: "
            + str([(f["filename"], f["dup_count"]) for f in files])
        )

        self._ensure_hash_fast(auth_client, [f["id"] for f in copies])

        canonical = next(f for f in copies if f["filename"] == "IMG_0423.jpg")
        victim    = next(f for f in copies if f["filename"] == "IMG_0423_copy.jpg")

        canonical_path = loc_a / canonical["rel_path"]
        victim_path    = loc_a / victim["rel_path"]
        assert canonical_path.exists() and victim_path.exists(), (
            "Precondition failed: both copies must exist on disk before consolidating"
        )

        resp = auth_client.post(
            "/api/consolidate",
            json={
                "file_id":         canonical["id"],
                "mode":            "keep_here",
                "consolidateMode": "move",
            },
        )
        assert resp.status_code == 200, f"consolidate failed: {resp.text}"
        assert resp.json()["ok"] is True, resp.text

        # --- catalog: the victim's record is rewritten as the stub ---
        _wait_catalog(
            loc_id,
            lambda rows: any(
                r["id"] == victim["id"] and r["file_type_low"] == "moved"
                for r in rows
            ),
            label=f"IMG_0423_copy.jpg (id={victim['id']}) was not stubbed",
        )

        # --- catalog: a .sources audit record was created ---
        _wait_catalog(
            loc_id,
            lambda rows: any(
                r["file_type_low"] == "sources" and not r["stale"] for r in rows
            ),
            label="no .sources audit record was catalogued",
        )

        # --- disk: stub written, original gone, canonical kept ---
        stub_path = Path(str(victim_path) + ".moved")
        assert stub_path.exists(), f"stub file not written: {stub_path}"
        stub_text = stub_path.read_text()
        assert "Consolidated by File Hunter" in stub_text, stub_text
        assert canonical["filename"] in stub_text, (
            f"stub does not name the canonical copy: {stub_text!r}"
        )
        assert not victim_path.exists(), "original duplicate was not deleted"

        sources_path = Path(str(canonical_path) + ".sources")
        assert sources_path.exists(), f".sources file not written: {sources_path}"
        sources_text = sources_path.read_text()
        assert victim["filename"] in sources_text, (
            f".sources does not list the stubbed copy: {sources_text!r}"
        )
        assert canonical_path.exists(), "canonical copy must survive consolidation"


class TestBatch:
    """Batch delete, move, and tag operations."""

    @staticmethod
    def _find_file(loc_id: int, filename: str) -> dict:
        files   = _catalog_files(loc_id)
        matches = [f for f in files if f["filename"] == filename]
        assert matches, f"{filename!r} not found in active catalog for loc {loc_id}"
        return matches[0]

    @staticmethod
    def _find_folder_id(loc_id: int, name: str) -> int:
        folders = _catalog_folders(loc_id)
        matches = [f for f in folders if f["name"] == name]
        assert matches, f"Folder {name!r} not in catalog for loc {loc_id}"
        return matches[0]["id"]

    def test_batch_tag(self, auth_client, scanned_location):
        """POST /api/batch/tag: tag is applied and readable via file detail."""
        loc_id  = scanned_location
        f       = self._find_file(loc_id, "panorama.jpg")
        file_id = f["id"]

        resp = auth_client.post(
            "/api/batch/tag",
            json={"file_ids": [file_id], "add_tags": ["e2e-tag-test"]},
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["ok"] is True
        assert _poll_op_done(body["data"]["op_id"], label="batch_tag") == "completed"

        resp2 = auth_client.get(f"/api/files/{file_id}")
        assert resp2.status_code == 200, resp2.text
        file_data = resp2.json()["data"]
        raw_tags  = file_data.get("tags") or []
        if isinstance(raw_tags, str):
            raw_tags = [t.strip() for t in raw_tags.split(",") if t.strip()]
        assert "e2e-tag-test" in raw_tags, (
            f"Tag 'e2e-tag-test' missing from file detail: {file_data}"
        )

    def test_batch_delete(self, auth_client, scanned_location):
        """POST /api/batch/delete removes a file from active catalog rows."""
        loc_id  = scanned_location
        f       = self._find_file(loc_id, "podcast_ep12.mp3")
        file_id = f["id"]

        resp = auth_client.post(
            "/api/batch/delete",
            json={"file_ids": [file_id], "folder_ids": []},
        )
        assert resp.status_code == 200, resp.text
        body  = resp.json()
        assert body["ok"] is True
        op_id = body["data"]["op_id"]

        assert _poll_op_done(op_id, label="batch_delete") == "completed"

        async def _gone():
            from file_hunter.db import read_db
            async with read_db() as db:
                rows = await db.execute_fetchall(
                    "SELECT id, stale FROM files WHERE id = ?", (file_id,)
                )
            return rows

        remaining = _run_async(_gone())
        assert not remaining or remaining[0]["stale"] == 1, (
            f"File {file_id} still active in catalog after batch delete"
        )

    def test_batch_move(self, auth_client, scanned_location):
        """POST /api/batch/move relocates a file to a different folder."""
        loc_id    = scanned_location
        f         = self._find_file(loc_id, "budget.xlsx")
        file_id   = f["id"]
        music_fid = self._find_folder_id(loc_id, "Music")

        resp = auth_client.post(
            "/api/batch/move",
            json={
                "file_ids":              [file_id],
                "folder_ids":            [],
                "destination_folder_id": f"fld-{music_fid}",
                "copy":                  False,
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["ok"] is True
        assert body["data"]["moved_files"] >= 1

        async def _new_folder():
            from file_hunter.db import read_db
            async with read_db() as db:
                rows = await db.execute_fetchall(
                    "SELECT folder_id FROM files WHERE id = ?", (file_id,)
                )
            return rows[0]["folder_id"] if rows else None

        new_fid = _run_async(_new_folder())
        assert new_fid == music_fid, (
            f"budget.xlsx is in folder_id={new_fid}, expected Music ({music_fid})"
        )
