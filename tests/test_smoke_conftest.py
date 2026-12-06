"""Smoke test for the conftest isolation machinery.

Exercises the full stack once: real lifespan, auth lifecycle, seeded
catalog. Marked smoke so `pytest -m smoke` is the fast patrol.
"""

import pytest

from file_hunter.sqlite_store import catalog_path


@pytest.mark.smoke
def test_server_lifespan_and_auth(server):
    resp = server.get("/api/auth/status")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert isinstance(body["data"]["needsSetup"], bool)


@pytest.mark.smoke
def test_catalog_path_inside_tmp_session(tmp_session):
    p = catalog_path("data/file_hunter.db")
    assert p == tmp_session.data_dir / "file_hunter.db"
    assert p.parent == tmp_session.data_dir


@pytest.mark.smoke
def test_authenticated_flow(auth_client):
    resp = auth_client.get("/api/auth/me")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert body["data"]["username"] == "tester"


@pytest.mark.smoke
def test_seeded_catalog(seeded_catalog, auth_client):
    resp = auth_client.get("/api/locations")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    tree = body["data"] if isinstance(body["data"], list) else body["data"].get("locations", [])
    names = {node["locationName"] for node in tree if node.get("type") == "location"}
    assert "Archive Disk A" in names, tree
    assert "Backup Drive B" in names, tree
