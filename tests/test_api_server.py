"""Server API tests: file_hunter/app.py driven over the session TestClient.

The session-scoped "server" fixture boots the real Starlette app with its
full lifespan. The lifespan starts background asyncio loops (scheduler,
queue manager, housekeeping) that run for the whole session; that is normal
and none of them are awaited or stopped here.

The catalog is seeded once per session by running seed_db on the server's own
event loop (server.portal.call), so the aiosqlite write connection stays bound
to the loop that the server uses. Tests never call asyncio.run() themselves;
doing so on a separate loop is what a prior attempt at this step did and it
hung the lane. Hashes live in hashes.db, which seed_db does not populate, so
hash/dup fields read back as None / 0 — assertions reflect that.

Two paths bypass the conftest's temp config because they are built off the
repository root: search result DBs (services/search.py:209) and user themes
(routes/settings.py:55). The autouse isolated_data_dirs fixture redirects
both into the pytest tmp dir, so a run leaves ./data alone. Anonymous
requests go through the anon fixture because auth_client sets a bearer header
on the shared client for the whole session.
"""

import pytest

import file_hunter.db as db_module
from file_hunter.middleware import PUBLIC_PATHS
from file_hunter.seed import seed_db

pytestmark = pytest.mark.api


_SEED_TABLES = ("file_tags", "tags", "files", "folders", "scans", "locations")


async def _seed():
    async with db_module.db_writer() as wdb:
        for table in _SEED_TABLES:
            await wdb.execute(f"DELETE FROM {table}")
        await wdb.commit()
        await seed_db(wdb)


def seed(server):
    server.portal.call(_seed)


@pytest.fixture(scope="session")
def seeded(server):
    seed(server)
    return server


def auth(token):
    return {"Authorization": f"Bearer {token}"}


def insert_location(server, name, root_path):
    """Insert a location row on the server's loop, for tests that need one
    without going through the agent-validated add route."""

    async def _run():
        async with db_module.db_writer() as wdb:
            cursor = await wdb.execute(
                "INSERT INTO locations (name, root_path, date_added) VALUES (?, ?, ?)",
                (name, root_path, "2024-01-01T00:00:00"),
            )
            await wdb.commit()
            return cursor.lastrowid

    return server.portal.call(_run)


@pytest.fixture
def anon(server):
    """The session client with no Authorization header, restored afterwards.

    auth_client sets a bearer header on the shared TestClient for the whole
    session, so anonymous requests strip it explicitly rather than relying
    on which module ran first.
    """
    saved = server.headers.pop("Authorization", None)
    yield server
    if saved is not None:
        server.headers["Authorization"] = saved


@pytest.fixture(autouse=True)
def isolated_data_dirs(tmp_path, monkeypatch):
    """Point the two repo-relative data paths at the pytest tmp dir.

    conftest redirects every database through a temp config.json, but two
    places build paths off the repository root instead: search_db_dir()
    (file_hunter/services/search.py:209) writes each search's result DB to
    <data_dir>/temp, and user_themes_dir() (file_hunter/routes/settings.py:55)
    reads and writes <repo>/data/themes. Both are redirected here so a run
    cannot write into ./data; every other part of them stays real.
    """
    import file_hunter.routes.settings as settings_routes
    import file_hunter.services.search as search_service

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    monkeypatch.setattr(
        search_service, "load_config", lambda: {"data_dir": str(data_dir)}
    )
    themes_dir = tmp_path / "themes"
    themes_dir.mkdir()
    monkeypatch.setattr(settings_routes, "user_themes_dir", lambda: themes_dir)
    return tmp_path



def test_auth_status_after_setup(server, auth_token):
    resp = server.get("/api/auth/status")
    assert resp.status_code == 200
    body = resp.json()
    assert body["ok"] is True
    assert body["data"]["needsSetup"] is False
    assert isinstance(body["data"]["serverName"], str)


def test_auth_setup_when_done_rejects(server, auth_token):
    resp = server.post(
        "/api/auth/setup",
        json={"username": "again", "password": "hunter2!", "displayName": "A"},
    )
    assert resp.status_code == 403
    assert resp.json() == {"ok": False, "error": "Setup already completed."}


def test_auth_login_wrong_password(server, auth_token):
    resp = server.post(
        "/api/auth/login", json={"username": "tester", "password": "wrong"}
    )
    assert resp.status_code == 401
    assert resp.json() == {"ok": False, "error": "Invalid username or password."}


def test_auth_login_requires_fields(server, auth_token):
    resp = server.post("/api/auth/login", json={})
    assert resp.status_code == 400
    assert resp.json() == {"ok": False, "error": "Username and password are required."}


def test_auth_lifecycle_login_me_logout(server, auth_token):
    resp = server.post(
        "/api/auth/login", json={"username": "tester", "password": "hunter2!"}
    )
    assert resp.status_code == 200
    token = resp.json()["data"]["token"]

    me = server.get("/api/auth/me", headers=auth(token))
    assert me.status_code == 200
    assert me.json()["data"]["username"] == "tester"

    out = server.post("/api/auth/logout", headers=auth(token))
    assert out.status_code == 200
    assert out.json()["data"]["loggedOut"] is True

    me_after = server.get("/api/auth/me", headers=auth(token))
    assert me_after.status_code == 401


def test_sessions_are_independent(anon, auth_token):
    """Two logins give two tokens; logging one out leaves the other alive."""
    login = anon.post(
        "/api/auth/login", json={"username": "tester", "password": "hunter2!"}
    )
    assert login.status_code == 200
    other = login.json()["data"]["token"]
    assert other != auth_token

    out = anon.post("/api/auth/logout", headers=auth(other))
    assert out.status_code == 200
    assert anon.get("/api/auth/me", headers=auth(other)).status_code == 401
    assert anon.get("/api/auth/me", headers=auth(auth_token)).status_code == 200


def test_me_requires_auth(anon):
    resp = anon.get("/api/auth/me")
    assert resp.status_code == 401
    assert resp.json() == {"ok": False, "error": "Authentication required."}


def test_protected_endpoints_401_without_token(anon):
    paths = [
        "/api/auth/me",
        "/api/version",
        "/api/locations",
        "/api/files",
        "/api/search",
        "/api/tags",
        "/api/searches",
        "/api/settings",
        "/api/ignore",
        "/api/favourites",
        "/api/auth/users",
    ]
    for path in paths:
        resp = anon.get(path)
        assert resp.status_code == 401, path
        assert resp.json() == {"ok": False, "error": "Authentication required."}, path


def test_protected_mutations_401_without_token(anon):
    for method, path in (
        ("POST", "/api/locations"),
        ("PATCH", "/api/settings"),
        ("DELETE", "/api/locations/1"),
        ("POST", "/api/search/similarity"),
        ("POST", "/api/scan"),
    ):
        resp = anon.request(method, path, json={})
        assert resp.status_code == 401, (method, path)
        assert resp.json() == {"ok": False, "error": "Authentication required."}


def test_invalid_token_401(anon):
    resp = anon.get("/api/auth/me", headers=auth("not-a-real-token"))
    assert resp.status_code == 401
    assert resp.json() == {"ok": False, "error": "Invalid or expired session."}


@pytest.mark.parametrize("path", sorted(PUBLIC_PATHS))
def test_public_path_matrix_not_gated(anon, path):
    """Every middleware PUBLIC_PATHS entry reaches the router without a token.

    The two POST-only endpoints answer 405 to a GET, which still proves the
    middleware passed the request through instead of answering 401.
    """
    resp = anon.get(path)
    assert resp.status_code != 401, path


def test_public_paths_bypass_auth(anon):
    for path in ("/api/auth/status", "/api/pro/status", "/api/themes"):
        resp = anon.get(path)
        assert resp.status_code == 200, path
        assert resp.json()["ok"] is True, path


def test_non_api_paths_bypass_auth(anon):
    resp = anon.get("/")
    assert resp.status_code == 200
    assert resp.headers["content-type"].startswith("text/html")


def test_query_parameter_token_accepted(anon, auth_token):
    """<img src> style requests carry the token in ?token= instead of a header."""
    resp = anon.get("/api/auth/me", params={"token": auth_token})
    assert resp.status_code == 200
    assert resp.json()["data"]["username"] == "tester"


def test_non_bearer_authorization_401(anon):
    resp = anon.get("/api/auth/me", headers={"Authorization": "Basic dGVzdGVy"})
    assert resp.status_code == 401
    assert resp.json() == {"ok": False, "error": "Authentication required."}



def test_users_crud(server, auth_token):
    h = auth(auth_token)

    listed = server.get("/api/auth/users", headers=h)
    assert listed.status_code == 200
    usernames = {u["username"] for u in listed.json()["data"]}
    assert "tester" in usernames

    created = server.post(
        "/api/auth/users",
        json={"username": "api_u", "password": "pw123", "displayName": "API U"},
        headers=h,
    )
    assert created.status_code == 200
    uid = created.json()["data"]["id"]
    assert created.json()["data"]["username"] == "api_u"

    dup = server.post(
        "/api/auth/users", json={"username": "api_u", "password": "pw123"}, headers=h
    )
    assert dup.status_code == 400
    assert dup.json() == {"ok": False, "error": "Username already exists."}

    missing = server.post("/api/auth/users", json={}, headers=h)
    assert missing.status_code == 400

    patched = server.patch(
        f"/api/auth/users/{uid}",
        json={"displayName": "API U2", "password": "newpw"},
        headers=h,
    )
    assert patched.status_code == 200
    assert patched.json()["data"] == {"updated": True}

    nothing = server.patch(f"/api/auth/users/{uid}", json={}, headers=h)
    assert nothing.status_code == 400
    assert nothing.json() == {"ok": False, "error": "Nothing to update."}

    me = server.get("/api/auth/me", headers=h).json()["data"]["id"]
    self_del = server.delete(f"/api/auth/users/{me}", headers=h)
    assert self_del.status_code == 400
    assert self_del.json() == {"ok": False, "error": "Cannot delete your own account."}

    deleted = server.delete(f"/api/auth/users/{uid}", headers=h)
    assert deleted.status_code == 200
    assert deleted.json()["data"] == {"deleted": True}



def test_locations_list(seeded, auth_token):
    resp = seeded.get("/api/locations", headers=auth(auth_token))
    assert resp.status_code == 200
    nodes = resp.json()["data"]
    assert isinstance(nodes, list)
    names = {n["locationName"] for n in nodes if n.get("locationName")}
    assert {"Archive Disk A", "Backup Drive B", "Old Archive (2019)", "Consolidated"} <= names


def test_location_add_requires_fields(seeded, auth_token):
    resp = seeded.post("/api/locations", json={}, headers=auth(auth_token))
    assert resp.status_code == 400
    assert resp.json() == {"ok": False, "error": "Name and path are required."}


def test_location_add_agent_offline(seeded, auth_token):
    resp = seeded.post(
        "/api/locations", json={"name": "X", "path": "/tmp/x"}, headers=auth(auth_token)
    )
    assert resp.status_code == 503
    assert resp.json() == {"ok": False, "error": "Local agent is offline."}


def test_location_add_against_tmp_path(seeded, auth_token, tmp_path, monkeypatch):
    """Add + list + duplicate + delete, with only the agent HTTP boundary stubbed.

    add_location validates the path through the local agent
    (file_hunter/routes/locations.py:47-73) and then inserts it; the two agent
    calls are stubbed so the route logic, the 201 body and the unique-path
    409 are the real thing.
    """
    import file_hunter.routes.locations as location_routes

    root = tmp_path / "new-location"
    root.mkdir()
    seen = []

    async def fake_agent_get(host, port, token, path, timeout=None, agent_id=None):
        seen.append(path)
        return {"path": str(root)}

    async def fake_agent_post(host, port, token, path, body, timeout=None, agent_id=None):
        return {"ok": True}

    monkeypatch.setattr(
        location_routes, "resolve_agent", lambda agent_id: ("127.0.0.1", 1, "token")
    )
    monkeypatch.setattr(location_routes, "agent_get", fake_agent_get)
    monkeypatch.setattr(location_routes, "agent_post", fake_agent_post)

    h = auth(auth_token)
    created = seeded.post(
        "/api/locations", json={"name": "Tmp Location", "path": str(root)}, headers=h
    )
    assert created.status_code == 201
    node = created.json()["data"]
    assert node["type"] == "location"
    assert node["label"] == "Tmp Location"
    assert node["id"].startswith("loc-")
    assert node["children"] == []
    assert len(seen) == 1
    assert seen[0].startswith("/browse-system?path=")

    listed = seeded.get("/api/locations", headers=h).json()["data"]
    assert "Tmp Location" in {n.get("locationName") for n in listed}

    dup = seeded.post(
        "/api/locations", json={"name": "Again", "path": str(root)}, headers=h
    )
    assert dup.status_code == 409
    assert dup.json() == {
        "ok": False,
        "error": "A location with that path already exists.",
    }

    removed = seeded.delete(f"/api/locations/{node['id']}", headers=h)
    assert removed.status_code == 200
    assert removed.json()["data"] == {"message": "Location 'Tmp Location' deleted."}


def test_location_add_rejects_path_the_agent_cannot_browse(
    seeded, auth_token, monkeypatch
):
    import file_hunter.routes.locations as location_routes

    async def fake_agent_get(host, port, token, path, timeout=None, agent_id=None):
        return {}

    monkeypatch.setattr(
        location_routes, "resolve_agent", lambda agent_id: ("127.0.0.1", 1, "token")
    )
    monkeypatch.setattr(location_routes, "agent_get", fake_agent_get)

    resp = seeded.post(
        "/api/locations",
        json={"name": "Bad", "path": "/no/such/dir"},
        headers=auth(auth_token),
    )
    assert resp.status_code == 400
    assert resp.json() == {
        "ok": False,
        "error": "Path does not exist or is not a directory: /no/such/dir",
    }


def test_location_patch_rename(seeded, auth_token):
    resp = seeded.patch("/api/locations/1", json={"name": "Renamed A"}, headers=auth(auth_token))
    assert resp.status_code == 200
    assert resp.json()["data"] == {"id": "loc-1", "label": "Renamed A", "online": False}
    seeded.patch("/api/locations/1", json={"name": "Archive Disk A"}, headers=auth(auth_token))


def test_location_patch_schedule(seeded, auth_token):
    resp = seeded.patch(
        "/api/locations/1",
        json={"scheduleEnabled": True, "scheduleDays": [1, 2], "scheduleTime": "03:00"},
        headers=auth(auth_token),
    )
    assert resp.status_code == 200
    assert resp.json()["data"] == {"updated": True}


def test_location_patch_schedule_bad_days(seeded, auth_token):
    resp = seeded.patch(
        "/api/locations/1",
        json={"scheduleEnabled": True, "scheduleDays": ["x"]},
        headers=auth(auth_token),
    )
    assert resp.status_code == 400
    assert resp.json() == {
        "ok": False,
        "error": "scheduleDays must be a list of integers 0-6.",
    }


def test_location_patch_missing_404(seeded, auth_token):
    resp = seeded.patch("/api/locations/9999", json={"name": "Y"}, headers=auth(auth_token))
    assert resp.status_code == 404
    assert resp.json() == {"ok": False, "error": "Location not found."}



def test_tree_children(seeded, auth_token):
    resp = seeded.get("/api/tree/children", params={"ids": "1,6"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert set(data.keys()) == {"fld-1", "fld-6"}
    child_labels_1 = {c["label"] for c in data["fld-1"]}
    assert child_labels_1 == {"2024 Holiday", "Family"}


def test_tree_children_requires_ids(seeded, auth_token):
    resp = seeded.get("/api/tree/children", headers=auth(auth_token))
    assert resp.status_code == 400
    assert resp.json() == {"ok": False, "error": "ids parameter is required."}


def test_tree_expand(seeded, auth_token):
    resp = seeded.get("/api/tree/expand", params={"target": "2"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["locationId"] == "loc-1"
    assert data["path"] == ["fld-1", "fld-2"]


def test_tree_expand_missing_404(seeded, auth_token):
    resp = seeded.get("/api/tree/expand", params={"target": "9999"}, headers=auth(auth_token))
    assert resp.status_code == 404
    assert resp.json() == {"ok": False, "error": "Folder not found."}



def test_favourite_toggle_and_list(seeded, auth_token):
    h = auth(auth_token)
    on = seeded.post("/api/favourite/toggle", json={"id": "loc-1"}, headers=h)
    assert on.status_code == 200
    assert on.json()["data"] == {"id": "loc-1", "favourite": True}

    favs = seeded.get("/api/favourites", headers=h)
    assert favs.status_code == 200
    ids = {f["id"] for f in favs.json()["data"]}
    assert "loc-1" in ids

    off = seeded.post("/api/favourite/toggle", json={"id": "loc-1"}, headers=h)
    assert off.json()["data"] == {"id": "loc-1", "favourite": False}


def test_favourite_toggle_not_found(seeded, auth_token):
    resp = seeded.post(
        "/api/favourite/toggle", json={"id": "loc-9999"}, headers=auth(auth_token)
    )
    assert resp.status_code == 404
    assert resp.json() == {"ok": False, "error": "Not found."}



def test_files_list_location_root(seeded, auth_token):
    resp = seeded.get("/api/files", params={"folder_id": "loc-1"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert [i["name"] for i in data["items"]] == ["readme.txt"]
    assert {f["name"] for f in data["folders"]} == {"Photos", "Music", "Documents"}
    assert data["total"] == 1
    assert data["page"] == 0
    assert data["pageSize"] == 120


def test_files_list_folder(seeded, auth_token):
    resp = seeded.get("/api/files", params={"folder_id": "fld-1"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert {i["name"] for i in data["items"]} == {"panorama.jpg", "sunset.heic"}
    assert data["total"] == 2
    crumb = data["breadcrumb"]
    assert crumb[0]["name"] == "Archive Disk A"
    assert crumb[-1]["name"] == "Photos"


def test_files_list_requires_folder_id(seeded, auth_token):
    resp = seeded.get("/api/files", headers=auth(auth_token))
    assert resp.status_code == 400
    assert resp.json() == {"ok": False, "error": "folder_id is required."}


def test_file_detail(seeded, auth_token):
    resp = seeded.get("/api/files/1", headers=auth(auth_token))
    assert resp.status_code == 200
    d = resp.json()["data"]
    assert d["name"] == "readme.txt"
    assert d["typeHigh"] == "text"
    assert d["size"] == 2048
    assert d["dupTotal"] == 0
    assert d["verified"] is False


def test_file_detail_missing_404(seeded, auth_token):
    resp = seeded.get("/api/files/9999", headers=auth(auth_token))
    assert resp.status_code == 404
    assert resp.json() == {"ok": False, "error": "File not found."}


def test_file_update_tags_and_description(seeded, auth_token):
    resp = seeded.patch(
        "/api/files/4",
        json={"description": "A holiday photo.", "tags": ["holiday", "photo"]},
        headers=auth(auth_token),
    )
    assert resp.status_code == 200
    d = resp.json()["data"]
    assert d["description"] == "A holiday photo."
    assert "holiday" in d["tags"]

    resp2 = seeded.patch(
        "/api/files/9999", json={"description": "x"}, headers=auth(auth_token)
    )
    assert resp2.status_code == 404



def test_tags_list(seeded, auth_token):
    resp = seeded.get("/api/tags", headers=auth(auth_token))
    assert resp.status_code == 200
    tags = resp.json()["data"]
    assert isinstance(tags, list)
    for t in ("holiday", "photo", "family", "music", "video", "2024"):
        assert t in tags


def test_tags_search(seeded, auth_token):
    resp = seeded.get("/api/tags/holiday", headers=auth(auth_token))
    assert resp.status_code == 200
    items = resp.json()["data"]
    assert {i["id"] for i in items} == {4, 6, 8}
    assert all(i["location"] == "Archive Disk A" for i in items)



def test_search_by_name(seeded, auth_token):
    resp = seeded.get("/api/search", params={"name": "IMG_0421"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["total"] == 2
    assert {i["id"] for i in data["items"]} == {4, 19}


def test_search_by_type(seeded, auth_token):
    resp = seeded.get("/api/search", params={"type": "image"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["total"] == 16
    assert all(i["typeHigh"] == "image" for i in data["items"])


def test_search_by_tags(seeded, auth_token):
    """search?tags= matches files carrying ANY listed tag.

    The two tag entry points differ on purpose: /api/tags/{tags} requires
    every tag (routes/files.py:207-216), while the search filter ORs them
    (services/tags.py:128-161). Both are checked against each other here.
    """
    h = auth(auth_token)
    holiday = {i["id"] for i in seeded.get("/api/tags/holiday", headers=h).json()["data"]}
    photo = {i["id"] for i in seeded.get("/api/tags/photo", headers=h).json()["data"]}
    assert holiday == {4, 6, 8}
    assert photo == {4, 6, 11}

    one = seeded.get("/api/search", params={"tags": "holiday"}, headers=h)
    assert one.status_code == 200
    data = one.json()["data"]
    assert data["total"] == 3
    assert {i["id"] for i in data["items"]} == holiday

    both = seeded.get("/api/search", params={"tags": "holiday,photo"}, headers=h)
    assert both.status_code == 200
    assert {i["id"] for i in both.json()["data"]["items"]} == holiday | photo


def test_search_include_folders(seeded, auth_token):
    """folders=true adds folder rows to the same result envelope."""
    resp = seeded.get(
        "/api/search",
        params={"name": "Photos", "folders": "true", "files": "false"},
        headers=auth(auth_token),
    )
    assert resp.status_code == 200
    data = resp.json()["data"]
    folder_items = [i for i in data["items"] if i["type"] == "folder"]
    assert folder_items
    assert {"Photos"} <= {i["name"] for i in folder_items}
    assert all(i["id"].startswith("fld-") for i in folder_items)
    assert data["folderTotal"] == len(folder_items)
    assert data["total"] == len(folder_items)


def test_search_by_size_min(seeded, auth_token):
    resp = seeded.get("/api/search", params={"sizeMin": "100KB"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["total"] >= 9
    assert all(i["size"] >= 102400 for i in data["items"])


def test_search_sort_and_pagination(seeded, auth_token):
    h = auth(auth_token)
    resp = seeded.get(
        "/api/search",
        params={"type": "image", "sort": "size", "sortDir": "desc"},
        headers=h,
    )
    assert resp.status_code == 200
    items = resp.json()["data"]["items"]
    sizes = [i["size"] for i in items]
    assert sizes == sorted(sizes, reverse=True)
    assert sizes[0] == 153600

    page1 = seeded.get("/api/search", params={"type": "image", "page": "1"}, headers=h)
    assert page1.status_code == 200
    data = page1.json()["data"]
    assert data["items"] == []
    assert data["total"] == 16
    assert data["page"] == 1


def test_search_scope_location(seeded, auth_token):
    resp = seeded.get(
        "/api/search",
        params={"scopeType": "location", "scopeId": "loc-2", "type": "image"},
        headers=auth(auth_token),
    )
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert all(i["locationId"] == 2 for i in data["items"])


def test_search_hash_fast_path(seeded, auth_token):
    resp = seeded.get("/api/search", params={"hash": "aa11bb22"}, headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["items"] == []
    assert data["pageSize"] == 120



def test_search_unknown_sort_falls_back_to_name(seeded, auth_token):
    resp = seeded.get(
        "/api/search",
        params={"type": "image", "sort": "not-a-column", "sortDir": "asc"},
        headers=auth(auth_token),
    )
    assert resp.status_code == 200
    data = resp.json()["data"]
    names = [i["name"] for i in data["items"]]
    assert data["total"] == 16
    # An unknown sort key falls back to plain "filename" (no COLLATE NOCASE),
    # so the order is binary rather than the case-insensitive order that
    # sort=name gives (file_hunter/services/search.py:333).
    assert names == sorted(names)


def test_saved_searches_crud(seeded, auth_token):
    h = auth(auth_token)
    listed = seeded.get("/api/searches", headers=h)
    assert listed.status_code == 200
    assert isinstance(listed.json()["data"], list)

    created = seeded.post(
        "/api/searches", json={"name": "my images", "params": {"type": "image"}}, headers=h
    )
    assert created.status_code == 200
    sid = created.json()["data"]["id"]

    after = seeded.get("/api/searches", headers=h)
    assert any(s["name"] == "my images" for s in after.json()["data"])

    bad = seeded.post("/api/searches", json={"name": "x"}, headers=h)
    assert bad.status_code == 400
    assert bad.json() == {"ok": False, "error": "name and params required"}

    deleted = seeded.delete(f"/api/searches/{sid}", headers=h)
    assert deleted.status_code == 200
    assert deleted.json()["data"] == {}



def test_settings_get_and_patch(seeded, auth_token):
    h = auth(auth_token)
    before = seeded.get("/api/settings", headers=h)
    assert before.status_code == 200
    assert before.json()["ok"] is True

    patched = seeded.patch(
        "/api/settings", json={"serverName": "Test Server", "showHiddenFiles": True}, headers=h
    )
    assert patched.status_code == 200
    data = patched.json()["data"]
    assert data["serverName"] == "Test Server"
    assert data["showHiddenFiles"] == "1"

    empty = seeded.patch("/api/settings", json={}, headers=h)
    assert empty.status_code == 200
    assert empty.json()["data"]["serverName"] == "Test Server"


def test_version(seeded, auth_token):
    resp = seeded.get("/api/version", headers=auth(auth_token))
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert isinstance(data["version"], str) and data["version"]
    assert data["pro"] is False


def test_pro_status_public(anon):
    resp = anon.get("/api/pro/status")
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["active"] is False
    assert data["features"] == []



def test_themes_list_and_save_delete(seeded, auth_token):
    h = auth(auth_token)
    listed = seeded.get("/api/themes")
    assert listed.status_code == 200
    themes = listed.json()["data"]
    assert {"name": "default", "builtIn": True} in themes
    assert {"name": "aqua", "builtIn": True} in themes

    saved = seeded.post("/api/themes", json={"name": "api-dark", "css": "body{}"}, headers=h)
    assert saved.status_code == 200
    assert saved.json()["data"] == {"saved": "api-dark"}

    after = seeded.get("/api/themes").json()["data"]
    assert {"name": "api-dark", "builtIn": False} in after

    dup = seeded.post("/api/themes", json={"name": "api-dark", "css": "body{}"}, headers=h)
    assert dup.status_code == 409
    assert dup.json() == {"ok": False, "error": 'Theme "api-dark" already exists.'}

    overwrite = seeded.post(
        "/api/themes",
        json={"name": "api-dark", "css": "body{color:red}", "overwrite": True},
        headers=h,
    )
    assert overwrite.status_code == 200

    badname = seeded.post("/api/themes", json={"name": "Bad Name", "css": "x"}, headers=h)
    assert badname.status_code == 400
    assert badname.json() == {
        "ok": False,
        "error": "Theme name must be lowercase letters, numbers, and hyphens only.",
    }

    as_default = seeded.post("/api/themes", json={"name": "default", "css": "x"}, headers=h)
    assert as_default.status_code == 400
    assert as_default.json() == {
        "ok": False,
        "error": "Cannot overwrite the default theme.",
    }

    builtin = seeded.post("/api/themes", json={"name": "aqua", "css": "x"}, headers=h)
    assert builtin.status_code == 400
    assert builtin.json() == {
        "ok": False,
        "error": "Cannot overwrite a built-in theme. Use Save As with a new name.",
    }

    builtin_del = seeded.delete("/api/themes/aqua", headers=h)
    assert builtin_del.status_code == 400
    assert builtin_del.json() == {
        "ok": False,
        "error": "Cannot delete a built-in theme.",
    }

    default_del = seeded.delete("/api/themes/default", headers=h)
    assert default_del.status_code == 400
    assert default_del.json() == {"ok": False, "error": "Cannot delete this theme."}

    deleted = seeded.delete("/api/themes/api-dark", headers=h)
    assert deleted.status_code == 200
    assert deleted.json()["data"] == {"deleted": "api-dark"}


def test_theme_serve_css(seeded, auth_token):
    """GET /css/themes/{name}: user theme wins, built-in served, bad name 400."""
    h = auth(auth_token)
    saved = seeded.post(
        "/api/themes", json={"name": "api-css", "css": "body{color:red}"}, headers=h
    )
    assert saved.status_code == 200

    user = seeded.get("/css/themes/api-css.css")
    assert user.status_code == 200
    assert user.headers["content-type"].startswith("text/css")
    assert user.text == "body{color:red}"

    builtin = seeded.get("/css/themes/aqua.css")
    assert builtin.status_code == 200
    assert builtin.headers["content-type"].startswith("text/css")

    missing = seeded.get("/css/themes/missing.css")
    assert missing.status_code == 404
    assert missing.json() == {"ok": False, "error": "Theme not found."}

    invalid = seeded.get("/css/themes/NOT-OK.css")
    assert invalid.status_code == 400
    assert invalid.json() == {"ok": False, "error": "Invalid theme name."}



def test_ignore_rules_crud(seeded, auth_token):
    h = auth(auth_token)
    listed = seeded.get("/api/ignore", headers=h)
    assert listed.status_code == 200
    assert listed.json()["data"] == []

    created = seeded.post(
        "/api/ignore", json={"filename": "foo.tmp", "file_size": 100}, headers=h
    )
    assert created.status_code == 200
    rule = created.json()["data"]
    rid = rule["id"]
    assert rule["filename"] == "foo.tmp"
    assert rule["file_size"] == 100

    dup = seeded.post("/api/ignore", json={"filename": "foo.tmp", "file_size": 100}, headers=h)
    assert dup.status_code == 409

    missing = seeded.post("/api/ignore", json={}, headers=h)
    assert missing.status_code == 400
    assert missing.json() == {"ok": False, "error": "filename and file_size are required"}

    check = seeded.get(
        "/api/ignore/check", params={"filename": "foo.tmp", "file_size": "100"}, headers=h
    )
    assert check.status_code == 200
    assert check.json()["data"]["ignored"] is True

    miss = seeded.get(
        "/api/ignore/check", params={"filename": "nope", "file_size": "1"}, headers=h
    )
    assert miss.json()["data"]["ignored"] is False

    bad_check = seeded.get("/api/ignore/check", headers=h)
    assert bad_check.status_code == 400

    count = seeded.get(
        "/api/ignore/count", params={"filename": "readme.txt", "file_size": "2048"}, headers=h
    )
    assert count.status_code == 200
    assert count.json()["data"]["count"] == 1

    deleted = seeded.delete(f"/api/ignore/{rid}", headers=h)
    assert deleted.status_code == 200
    assert deleted.json()["data"] == {}

    gone = seeded.delete("/api/ignore/99999", headers=h)
    assert gone.status_code == 404
    assert gone.json() == {"ok": False, "error": "Rule not found"}


def test_ignore_rule_location_scope(seeded, auth_token):
    """A location-scoped rule matches inside that location only."""
    h = auth(auth_token)
    created = seeded.post(
        "/api/ignore",
        json={"filename": "scoped.tmp", "file_size": 7, "location_id": 1},
        headers=h,
    )
    assert created.status_code == 200
    assert created.json()["data"]["location_id"] == 1

    inside = seeded.get(
        "/api/ignore/check",
        params={"filename": "scoped.tmp", "file_size": "7", "location_id": "1"},
        headers=h,
    )
    assert inside.status_code == 200
    assert inside.json()["data"]["ignored"] is True
    assert inside.json()["data"]["rule"]["location_id"] == 1

    outside = seeded.get(
        "/api/ignore/check",
        params={"filename": "scoped.tmp", "file_size": "7", "location_id": "2"},
        headers=h,
    )
    assert outside.status_code == 200
    assert outside.json()["data"] == {"ignored": False, "rule": None}

    listed = seeded.get("/api/ignore", headers=h).json()["data"]
    rule = next(r for r in listed if r["filename"] == "scoped.tmp")
    assert rule["location_name"] == "Archive Disk A"

    assert seeded.delete(f"/api/ignore/{rule['id']}", headers=h).status_code == 200
    assert seeded.get("/api/ignore", headers=h).json()["data"] == []



def test_dup_counts(seeded, auth_token):
    missing = seeded.post("/api/files/dup-counts", json={}, headers=auth(auth_token))
    assert missing.status_code == 400
    assert missing.json() == {"ok": False, "error": "hashes list is required."}

    resp = seeded.post(
        "/api/files/dup-counts", json={"hashes": ["aa11bb22"]}, headers=auth(auth_token)
    )
    assert resp.status_code == 200
    assert resp.json()["data"] == {"counts": {}}



def test_location_delete(seeded, auth_token):
    """Delete a throwaway location, so the seeded catalog stays intact."""
    h = auth(auth_token)
    loc_id = insert_location(seeded, "Throwaway", "/tmp/fh-throwaway")

    resp = seeded.delete(f"/api/locations/{loc_id}", headers=h)
    assert resp.status_code == 200
    assert resp.json()["data"] == {"message": "Location 'Throwaway' deleted."}

    names = {n.get("locationName") for n in seeded.get("/api/locations", headers=h).json()["data"]}
    assert "Throwaway" not in names
    assert "Old Archive (2019)" in names


def test_location_delete_missing(seeded, auth_token):
    resp = seeded.delete("/api/locations/9999", headers=auth(auth_token))
    assert resp.status_code == 404
    assert resp.json() == {"ok": False, "error": "Location not found."}
