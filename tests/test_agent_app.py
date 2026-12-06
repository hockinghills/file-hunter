"""Agent app front-door tests + path-security boundaries.

The agent (file_hunter_agent/app.py) is a real HTTP server that writes and
deletes real files, so these tests must prove the happy paths and prove that
is_path_allowed shuts the door on every escape route. Isolation is
config-level: file_hunter_agent/config.py reads ./config.json from the CWD's
module state, so each test loads a fresh temp config with a token and
locations pointing at temp dirs, then drives create_app() through
starlette's TestClient.
"""

import base64
import json
import os
from urllib.parse import quote

import pytest
import xxhash
from starlette.testclient import TestClient

from file_hunter_agent import config
from file_hunter_agent.app import create_app
from file_hunter_agent.config import is_path_allowed

TOKEN = "agent-test-token-1337"


def _auth():
    return {"Authorization": f"Bearer {TOKEN}"}


def _write_config(config_path, locations):
    config_path.write_text(
        json.dumps(
            {
                "token": TOKEN,
                "server_url": "",
                "locations": [
                    {"name": os.path.basename(p), "path": str(p)}
                    for p in locations
                ],
            }
        )
    )


@pytest.fixture
def agent_env(tmp_path):
    root_a = tmp_path / "root_a"
    root_b = tmp_path / "root_b"
    root_a.mkdir()
    root_b.mkdir()
    cfg = tmp_path / "config.json"
    _write_config(cfg, [root_a, root_b])
    config.load_config(str(cfg))
    client = TestClient(create_app())
    yield client, root_a, root_b


# ---------------------------------------------------------------------------
# Auth middleware
# ---------------------------------------------------------------------------


def test_auth_rejects_unauthenticated(agent_env):
    client, _, _ = agent_env
    resp = client.get("/status")
    assert resp.status_code == 401
    assert resp.json()["ok"] is False


def test_auth_rejects_wrong_token(agent_env):
    client, _, _ = agent_env
    resp = client.get("/status", headers={"Authorization": "Bearer nope"})
    assert resp.status_code == 401
    assert resp.json()["ok"] is False


def test_auth_accepts_correct_token(agent_env):
    client, _, _ = agent_env
    resp = client.get("/status", headers=_auth())
    assert resp.status_code == 200
    assert resp.json()["ok"] is True


def test_auth_missing_bearer_prefix(agent_env):
    client, _, _ = agent_env
    resp = client.get("/status", headers={"Authorization": TOKEN})
    assert resp.status_code == 401


# ---------------------------------------------------------------------------
# browse / listdir
# ---------------------------------------------------------------------------


def test_browse_roots(agent_env):
    client, root_a, root_b = agent_env
    resp = client.get("/browse", headers=_auth())
    assert resp.status_code == 200
    data = resp.json()["data"]
    paths = {e["name"]: e["path"] for e in data}
    assert paths == {"root_a": str(root_a), "root_b": str(root_b)}


def test_browse_children(agent_env):
    client, root_a, _ = agent_env
    sub = root_a / "sub"
    sub.mkdir()
    resp = client.get("/browse", params={"path": str(root_a)}, headers=_auth())
    assert resp.status_code == 200
    names = [e["name"] for e in resp.json()["data"]]
    assert "sub" in names


def test_browse_rejects_escape(agent_env):
    client, root_a, _ = agent_env
    resp = client.get("/browse", params={"path": str(root_a / "..")}, headers=_auth())
    assert resp.status_code == 403


def test_listdir(agent_env):
    client, root_a, _ = agent_env
    (root_a / "hello.txt").write_text("hi")
    (root_a / "adir").mkdir()
    resp = client.post("/list-dir", json={"path": str(root_a)}, headers=_auth())
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert [f["name"] for f in data["files"]] == ["hello.txt"]
    assert [d["name"] for d in data["folders"]] == ["adir"]


def test_listdir_missing_dir(agent_env):
    client, root_a, _ = agent_env
    resp = client.post(
        "/list-dir", json={"path": str(root_a / "nope")}, headers=_auth()
    )
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# file write / read / stat / hash / move / delete
# ---------------------------------------------------------------------------


def test_file_write_and_read(agent_env):
    client, root_a, _ = agent_env
    path = root_a / "file.txt"
    resp = client.post(
        "/files/write",
        json={"path": str(path), "content": "hello there"},
        headers=_auth(),
    )
    assert resp.status_code == 200
    assert resp.json()["data"]["written"] == str(path)
    assert path.read_text() == "hello there"

    resp = client.get("/files/content", params={"path": str(path)}, headers=_auth())
    assert resp.status_code == 200
    assert resp.content == b"hello there"


def test_file_write_base64_and_append(agent_env):
    client, root_a, _ = agent_env
    path = root_a / "bin.dat"
    payload = b"\x00\x01\x02binary"
    resp = client.post(
        "/files/write",
        json={
            "path": str(path),
            "content": base64.b64encode(payload).decode(),
            "encoding": "base64",
        },
        headers=_auth(),
    )
    assert resp.status_code == 200
    assert path.read_bytes() == payload

    client.post(
        "/files/write",
        json={"path": str(path), "content": "tail", "append": True},
        headers=_auth(),
    )
    assert path.read_bytes() == payload + b"tail"


def test_file_stat(agent_env):
    client, root_a, _ = agent_env
    path = root_a / "statme.txt"
    path.write_text("12345")
    resp = client.post("/files/stat", json={"path": str(path)}, headers=_auth())
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["exists"] is True
    assert data["size"] == 5

    resp = client.post(
        "/files/stat", json={"path": str(root_a / "nope")}, headers=_auth()
    )
    assert resp.json()["data"]["exists"] is False


def test_file_hash_matches_reference(agent_env):
    client, root_a, _ = agent_env
    path = root_a / "h.bin"
    content = b"hello world" * 100
    path.write_bytes(content)
    resp = client.post("/files/hash", json={"path": str(path)}, headers=_auth())
    assert resp.status_code == 200
    got = resp.json()["data"]["hash_fast"]
    assert got == xxhash.xxh64(content).hexdigest()


def test_file_hash_strong(agent_env):
    client, root_a, _ = agent_env
    path = root_a / "h.bin"
    content = b"strong hash content"
    path.write_bytes(content)
    resp = client.post(
        "/files/hash", json={"path": str(path), "strong": True}, headers=_auth()
    )
    assert resp.status_code == 200
    data = resp.json()["data"]
    assert data["hash_fast"] == xxhash.xxh64(content).hexdigest()
    assert data["hash_strong"] == __import__("hashlib").sha256(content).hexdigest()


def test_file_move(agent_env):
    client, root_a, _ = agent_env
    src = root_a / "a.txt"
    src.write_text("move me")
    dest = root_a / "b.txt"
    resp = client.post(
        "/files/move",
        json={"path": str(src), "destination": str(dest)},
        headers=_auth(),
    )
    assert resp.status_code == 200
    assert not src.exists()
    assert dest.read_text() == "move me"


def test_file_delete(agent_env):
    client, root_a, _ = agent_env
    path = root_a / "gone.txt"
    path.write_text("bye")
    resp = client.post("/files/delete", json={"path": str(path)}, headers=_auth())
    assert resp.status_code == 200
    assert not path.exists()

    resp = client.post("/files/delete", json={"path": str(path)}, headers=_auth())
    assert resp.status_code == 404


def test_stream_write(agent_env):
    client, root_a, _ = agent_env
    path = root_a / "streamed.bin"
    payload = bytes(range(256)) * 40
    url = "/files/stream-write?path=" + quote(str(path))
    resp = client.post(url, content=payload, headers=_auth())
    assert resp.status_code == 200
    assert resp.json()["data"]["size"] == len(payload)
    assert path.read_bytes() == payload


# ---------------------------------------------------------------------------
# folder create / delete / move / exists
# ---------------------------------------------------------------------------


def test_folder_lifecycle(agent_env):
    client, root_a, _ = agent_env
    d = root_a / "newdir"
    resp = client.post("/folders/create", json={"path": str(d)}, headers=_auth())
    assert resp.status_code == 200
    assert d.is_dir()

    resp = client.post("/folders/exists", json={"path": str(d)}, headers=_auth())
    assert resp.json()["data"]["exists"] is True

    d2 = root_a / "moved"
    resp = client.post(
        "/folders/move",
        json={"path": str(d), "destination": str(d2)},
        headers=_auth(),
    )
    assert resp.status_code == 200
    assert d2.is_dir()

    resp = client.post("/folders/delete", json={"path": str(d2)}, headers=_auth())
    assert resp.status_code == 200
    assert not d2.exists()


# ---------------------------------------------------------------------------
# disk_stats
# ---------------------------------------------------------------------------


def test_disk_stats_non_mount(agent_env):
    client, root_a, _ = agent_env
    resp = client.post("/disk-stats", json={"path": str(root_a)}, headers=_auth())
    assert resp.status_code == 200
    assert resp.json()["data"]["mount"] is False


def test_disk_stats_rejects_escape(agent_env):
    client, root_a, _ = agent_env
    resp = client.post(
        "/disk-stats", json={"path": str(root_a / "..")}, headers=_auth()
    )
    assert resp.status_code == 403


# ---------------------------------------------------------------------------
# is_path_allowed - mandatory boundary security
# ---------------------------------------------------------------------------


def test_is_path_allowed_legit_in_root(agent_env):
    _, root_a, root_b = agent_env
    assert is_path_allowed(str(root_a)) is True          # exactly the root
    assert is_path_allowed(str(root_a / "sub" / "f.txt")) is True
    assert is_path_allowed(str(root_b / "x")) is True    # second root


def test_is_path_allowed_exactly_root(agent_env):
    _, root_a, _ = agent_env
    assert is_path_allowed(str(root_a)) is True


def test_is_path_allowed_empty_path(agent_env):
    assert is_path_allowed("") is False
    assert is_path_allowed("   ") is False


def test_is_path_allowed_traversal(agent_env):
    _, root_a, _ = agent_env
    assert is_path_allowed(str(root_a / ".." / "escape.txt")) is False
    assert is_path_allowed(str(root_a / "sub" / ".." / ".." / "x")) is False


def test_is_path_allowed_absolute_outside(agent_env):
    assert is_path_allowed("/etc/passwd") is False
    assert is_path_allowed("/") is False


def test_is_path_allowed_symlink_escape(agent_env, tmp_path):
    _, root_a, _ = agent_env
    outside = tmp_path / "outside"
    outside.mkdir()
    secret = outside / "secret.txt"
    secret.write_text("secret")
    link = root_a / "link"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks unavailable")
    assert is_path_allowed(str(link)) is False
    assert is_path_allowed(str(link / "secret.txt")) is False
    assert is_path_allowed(str(root_a / "plain.txt")) is True


def test_is_path_allowed_prefix_not_confused(agent_env, tmp_path):
    _, root_a, _ = agent_env
    sibling = tmp_path / "root_ab"
    sibling.mkdir()
    assert is_path_allowed(str(sibling)) is False
