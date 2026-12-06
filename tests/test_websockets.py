"""WebSocket channel tests.

/ws      — browser broadcast channel (scan state, broadcast delivery, late-join)
/ws/agent — agent registration, bad-token rejection, handshake + online status

Deadlock discipline
-------------------
ws_endpoint runs ``while True: await websocket.receive_text()`` and
agent_ws_endpoint runs ``async for raw in websocket.iter_text()``.  Both block
the endpoint coroutine waiting for the CLIENT to send a frame -- they do NOT
block the server sending frames to the client.

Rule: call ``ws.receive_text()`` only when you know the server already sent
(or is about to send) a frame; then call ``ws.close()`` to unblock the
server-side loop.  Use ``server.portal.call(coro_fn, *args)`` to run async
helpers in the TestClient event loop.

Auth: AuthMiddleware requires a valid session token for /ws (via ?token=).
/ws/agent bypasses middleware and handles its own auth.
"""
import json

import pytest
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

pytestmark = pytest.mark.ws


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _portal_call(server: TestClient, coro_fn, *args):
    """Run an async coroutine function in the TestClient event loop."""
    return server.portal.call(coro_fn, *args)


# ---------------------------------------------------------------------------
# 1. /ws -- broadcast reaches a connected client
# ---------------------------------------------------------------------------


def test_scan_ws_broadcast(server, auth_token):
    """`broadcast()` delivers a message to an authenticated /ws client."""
    import file_hunter.ws.scan as ws_scan

    msg = {"type": "scan_started", "locationId": 42}

    with server.websocket_connect(f"/ws?token={auth_token}") as ws:
        # broadcast() runs in the TestClient event loop via portal.call,
        # completing before we call receive_text(), so the message is
        # already in the queue and receive_text() does not block forever.
        _portal_call(server, ws_scan.broadcast, msg)
        received = json.loads(ws.receive_text())
        assert received == msg
        ws.close()


# ---------------------------------------------------------------------------
# 2. /ws -- late-join state replay
# ---------------------------------------------------------------------------


def test_scan_ws_late_join_replay(server, auth_token):
    """States set before connecting are replayed to the new client in order."""
    import file_hunter.ws.scan as ws_scan

    scan_msg = {"type": "scan_progress", "locationId": 7, "count": 100}
    final_msg = {"type": "scan_finalizing", "locationId": 7}

    ws_scan.current_scan_state = scan_msg
    ws_scan.current_finalizing_state = final_msg
    ws_scan.current_backfill_state = None

    with server.websocket_connect(f"/ws?token={auth_token}") as ws:
        m1 = json.loads(ws.receive_text())
        m2 = json.loads(ws.receive_text())
        ws.close()

    assert m1 == scan_msg
    assert m2 == final_msg


def test_scan_ws_backfill_state_replay(server, auth_token):
    """Only backfill state is set; exactly one message is replayed on connect."""
    import file_hunter.ws.scan as ws_scan

    bf_msg = {"type": "backfill_progress", "locationId": 3, "done": 20, "total": 100}
    ws_scan.current_backfill_state = bf_msg

    with server.websocket_connect(f"/ws?token={auth_token}") as ws:
        m = json.loads(ws.receive_text())
        ws.close()

    assert m == bf_msg


# ---------------------------------------------------------------------------
# 3. /ws -- broadcast() state-tracking (pure logic, no WS client needed)
# ---------------------------------------------------------------------------


async def test_broadcast_scan_state_tracking():
    """broadcast() tracks scan_state / finalizing_state through the lifecycle."""
    import file_hunter.ws.scan as ws_scan

    await ws_scan.broadcast({"type": "scan_started", "locationId": 1})
    assert ws_scan.current_scan_state == {"type": "scan_started", "locationId": 1}

    await ws_scan.broadcast({"type": "scan_finalizing", "locationId": 1})
    assert ws_scan.current_scan_state is None
    assert ws_scan.current_finalizing_state == {
        "type": "scan_finalizing",
        "locationId": 1,
    }

    await ws_scan.broadcast({"type": "scan_completed", "locationId": 1})
    assert ws_scan.current_finalizing_state is None


async def test_broadcast_backfill_state_tracking():
    """broadcast() sets and clears current_backfill_state correctly."""
    import file_hunter.ws.scan as ws_scan

    await ws_scan.broadcast({"type": "backfill_started", "locationId": 5})
    assert ws_scan.current_backfill_state is not None

    await ws_scan.broadcast({"type": "backfill_completed", "locationId": 5})
    assert ws_scan.current_backfill_state is None


# ---------------------------------------------------------------------------
# 4. /ws/agent -- missing / invalid token is rejected
# ---------------------------------------------------------------------------


def test_agent_ws_no_token(server):
    """Connection to /ws/agent without a token receives an error immediately."""
    err = None
    try:
        with server.websocket_connect("/ws/agent") as ws:
            err = json.loads(ws.receive_text())
    except WebSocketDisconnect:
        pass  # server closes 4001 right after the error frame
    assert err is not None
    assert err.get("type") == "error"
    assert "Token required" in err.get("error", "")


def test_agent_ws_bad_token(server):
    """A token not in the DB is rejected after the register frame."""
    err = None
    try:
        with server.websocket_connect("/ws/agent?token=not-a-real-token") as ws:
            ws.send_text(
                json.dumps(
                    {
                        "type": "register",
                        "hostname": "ghost",
                        "os": "linux",
                        "httpPort": 9999,
                        "httpHost": "127.0.0.1",
                        "locations": [],
                        "capabilities": [],
                    }
                )
            )
            err = json.loads(ws.receive_text())
    except WebSocketDisconnect:
        pass  # server closes 4001 right after the error frame
    assert err is not None
    assert err.get("type") == "error"
    assert "Invalid" in err.get("error", "")


# ---------------------------------------------------------------------------
# 5. /ws/agent -- valid handshake, online status
# ---------------------------------------------------------------------------


def test_agent_ws_valid_handshake(server):
    """Agent registers successfully and appears in the online-agent map."""
    import file_hunter.ws.agent as ws_agent

    async def _create():
        from file_hunter.db import db_writer
        from file_hunter.services.agents import create_agent

        async with db_writer() as db:
            return await create_agent(db, "WS-TestAgent")

    agent_data = _portal_call(server, _create)
    agent_id = agent_data["id"]
    token = agent_data["token"]

    with server.websocket_connect(f"/ws/agent?token={token}") as ws:
        ws.send_text(
            json.dumps(
                {
                    "type": "register",
                    "hostname": "testbox",
                    "os": "linux",
                    "httpPort": 9001,
                    "httpHost": "127.0.0.1",
                    "locations": [],
                    "capabilities": ["test_cap"],
                }
            )
        )
        resp = json.loads(ws.receive_text())

        assert resp.get("type") == "registered"
        assert resp.get("agentId") == agent_id

        # Agent is live in memory while connection is open
        assert agent_id in ws_agent.agent_connections
        assert ws_agent.agent_tokens.get(agent_id) == token
        assert "test_cap" in ws_agent.agent_capabilities.get(agent_id, set())

        ws.close()


# ---------------------------------------------------------------------------
# 6. /ws/agent -- location sync creates catalog records
# ---------------------------------------------------------------------------


def test_agent_ws_location_sync(server):
    """Locations in the register message are created in the catalog."""
    import file_hunter.ws.agent as ws_agent

    async def _create():
        from file_hunter.db import db_writer
        from file_hunter.services.agents import create_agent

        async with db_writer() as db:
            return await create_agent(db, "WS-LocationAgent")

    agent_data = _portal_call(server, _create)
    token = agent_data["token"]
    agent_id = agent_data["id"]

    with server.websocket_connect(f"/ws/agent?token={token}") as ws:
        ws.send_text(
            json.dumps(
                {
                    "type": "register",
                    "hostname": "syncbox",
                    "os": "linux",
                    "httpPort": 9002,
                    "httpHost": "127.0.0.1",
                    "locations": [
                        {"name": "Photos", "path": "/mnt/photos", "online": True}
                    ],
                    "capabilities": [],
                }
            )
        )
        resp = json.loads(ws.receive_text())
        assert resp.get("type") == "registered"

        # In-memory location IDs populated for this agent
        loc_ids = ws_agent.agent_location_ids.get(agent_id, set())
        assert len(loc_ids) > 0

        ws.close()

    # Verify catalog record via a DB query in the TestClient event loop
    async def _check(aid):
        from file_hunter.db import read_db

        async with read_db() as db:
            rows = await db.execute_fetchall(
                "SELECT name, root_path FROM locations WHERE agent_id = ?", (aid,)
            )
        return [dict(r) for r in rows]

    locs = _portal_call(server, _check, agent_id)
    names = {r["name"] for r in locs}
    paths = {r["root_path"] for r in locs}
    assert "Photos" in names
    assert "/mnt/photos" in paths


# ---------------------------------------------------------------------------
# 7. /ws -- queue and dup-recalc replay paths
# ---------------------------------------------------------------------------


def test_scan_ws_dup_recalc_replay(server, auth_token):
    """An active dup recalc is announced to a newly connected client."""
    import file_hunter.ws.scan as ws_scan
    from file_hunter.services import dup_counts

    ws_scan.current_scan_state = None
    ws_scan.current_finalizing_state = None
    ws_scan.current_backfill_state = None
    dup_counts.active_recalc_locations.add(77)

    try:
        with server.websocket_connect(f"/ws?token={auth_token}") as ws:
            m = json.loads(ws.receive_text())
            ws.close()
    finally:
        dup_counts.active_recalc_locations.clear()

    assert m["type"] == "dup_recalc_started"
    assert m["locationIds"] == [77]


def test_scan_ws_queue_replay(server, auth_token):
    """A pending operation in the queue table is replayed on connect."""

    async def _seed():
        from file_hunter.db import db_writer
        from file_hunter.helpers import utc_now

        async with db_writer() as db:
            await db.execute(
                "INSERT INTO operation_queue (type, status, agent_id, params, created_at) "
                "VALUES ('scan_dir', 'pending', NULL, ?, ?)",
                (json.dumps({"location_id": 9, "location_name": "Q"}), utc_now()),
            )
            await db.commit()

    async def _clear():
        from file_hunter.db import db_writer

        async with db_writer() as db:
            await db.execute("DELETE FROM operation_queue")
            await db.commit()

    _portal_call(server, _clear)
    _portal_call(server, _seed)
    try:
        with server.websocket_connect(f"/ws?token={auth_token}") as ws:
            m = json.loads(ws.receive_text())
            ws.close()
    finally:
        _portal_call(server, _clear)

    assert m["type"] == "scan_queue_updated"
    queue = m["queue"]
    assert queue["pending"], queue
    assert queue["pending"][0]["type"] == "scan_dir"
    assert queue["pending"][0]["location_id"] == 9


def test_scan_ws_no_replay_when_idle(server, auth_token):
    """No active scan/backfill/recalc/queue state: a connect sends no frame.

    A blocking receive_text() would hang, so the negative space is asserted
    via broadcast: a message type with no replay semantics reaches the client
    exactly once and sets no tracked state.
    """
    import file_hunter.ws.scan as ws_scan

    assert ws_scan.current_scan_state is None
    assert ws_scan.current_finalizing_state is None
    assert ws_scan.current_backfill_state is None
    msg = {"type": "location_changed", "action": "connected", "location": {}}
    with server.websocket_connect(f"/ws?token={auth_token}") as ws:
        _portal_call(server, ws_scan.broadcast, msg)
        received = json.loads(ws.receive_text())
        ws.close()
    assert received == msg


# ---------------------------------------------------------------------------
# 8. /ws/agent -- online status broadcast + orphan adoption
# ---------------------------------------------------------------------------


def test_agent_ws_online_status_and_adoption(server, auth_token):
    """Registration broadcasts agent online status and adopts orphaned
    locations (agent_id IS NULL) into the agent's care.

    A browser client on /ws sees the agent_status broadcast because
    broadcast() fans out to every connected client.
    """
    import file_hunter.ws.agent as ws_agent

    async def _setup():
        from file_hunter.db import db_writer
        from file_hunter.helpers import utc_now
        from file_hunter.services.agents import create_agent

        async with db_writer() as db:
            agent = await create_agent(db, "WS-AdoptAgent")
            await db.execute(
                "INSERT INTO locations (name, root_path, agent_id, date_added) "
                "VALUES ('Orphan', '/mnt/orphan', NULL, ?)",
                (utc_now(),),
            )
            await db.commit()
        return agent

    async def _find_orphan():
        from file_hunter.db import read_db

        async with read_db() as db:
            rows = await db.execute_fetchall(
                "SELECT id, agent_id FROM locations WHERE name = 'Orphan'"
            )
        return [dict(r) for r in rows]

    async def _cleanup(aid):
        from file_hunter.db import db_writer

        async with db_writer() as db:
            await db.execute("DELETE FROM locations WHERE name = 'Orphan'")
            await db.execute("DELETE FROM agents WHERE id = ?", (aid,))
            await db.commit()

    agent = _portal_call(server, _setup)
    agent_id, token = agent["id"], agent["token"]

    try:
        with server.websocket_connect(f"/ws?token={auth_token}") as browser:
            with server.websocket_connect(f"/ws/agent?token={token}") as agent_ws:
                agent_ws.send_text(
                    json.dumps(
                        {
                            "type": "register",
                            "hostname": "adoptbox",
                            "os": "linux",
                            # Closed port: the disk-stats HTTP probe fails fast
                            # (connection refused on localhost) instead of
                            # waiting on a 10s connect timeout.
                            "httpPort": 1,
                            "httpHost": "127.0.0.1",
                            "locations": [],
                            "capabilities": [],
                        }
                    )
                )
                resp = json.loads(agent_ws.receive_text())
                assert resp.get("type") == "registered"
                assert resp.get("agentId") == agent_id

                # Browser sees the online broadcasts for this agent
                got_status = False
                got_connected = False
                for _ in range(8):
                    m = json.loads(browser.receive_text())
                    if (
                        m.get("type") == "agent_status"
                        and m.get("agentId") == agent_id
                    ):
                        got_status = True
                        assert m["status"] == "online"
                        assert isinstance(m.get("locationIds"), list)
                    if (
                        m.get("type") == "location_changed"
                        and m.get("action") == "connected"
                    ):
                        got_connected = True
                    if got_status and got_connected:
                        break
                assert got_status, "browser never saw agent_status online"
                assert got_connected, "browser never saw location_changed"

                # In-memory state: connection tracked while the socket is open
                assert agent_id in ws_agent.agent_connections
                agent_ws.close()
            browser.close()

        # Orphan location was adopted: agent_id assigned in the DB. The HTTP
        # push to the agent config fails (closed port) but the DB assignment
        # still happens — that is the documented behavior.
        rows = _portal_call(server, _find_orphan)
        assert rows and rows[0]["agent_id"] == agent_id, rows

    finally:
        _portal_call(server, _cleanup, agent_id)
