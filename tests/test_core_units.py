import hashlib
import os

import pytest
import xxhash

from file_hunter_core.browse import get_children
from file_hunter_core.classify import classify_file, format_size
from file_hunter_core.fileops import (
    unique_dest_path,
    write_moved_stub,
    write_or_append_sources,
    write_sources_file,
)
from file_hunter_core.hasher import (
    hash_fast_only_sync,
    hash_file_sync,
    hash_partial_and_fast_sync,
)
from file_hunter_core.paths import (
    TIMESTAMP_INVALID,
    norm_inode,
    safe_path,
    safe_str,
    safe_timestamp,
)
from file_hunter_core.reconcile import reconcile_directory
from file_hunter_core.walker import scan_directory

# --- hasher -----------------------------------------------------------------


def test_hash_file_sync_matches_hashlib_and_xxhash(tmp_path):
    data = os.urandom(200_000)  # spans multiple of nothing, exercises chunk loop
    p = tmp_path / "blob.bin"
    p.write_bytes(data)
    xx, sha = hash_file_sync(str(p))
    assert xx == xxhash.xxh64(data).hexdigest()
    assert sha == hashlib.sha256(data).hexdigest()


def test_hash_file_sync_empty_file(tmp_path):
    p = tmp_path / "empty"
    p.write_bytes(b"")
    xx, sha = hash_file_sync(str(p))
    assert xx == xxhash.xxh64(b"").hexdigest()
    assert sha == hashlib.sha256(b"").hexdigest()


def test_hash_fast_only_sync(tmp_path):
    data = b"x" * 1024 * 1024 + b"tail"
    p = tmp_path / "big"
    p.write_bytes(data)
    assert hash_fast_only_sync(str(p)) == xxhash.xxh64(data).hexdigest()


def test_hash_partial_and_fast_sync_small_file_identical(tmp_path):
    data = os.urandom(1000)  # <= 128KB: both hashes are the full-file xxh64
    p = tmp_path / "small"
    p.write_bytes(data)
    partial, fast = hash_partial_and_fast_sync(str(p))
    assert fast == xxhash.xxh64(data).hexdigest()
    assert partial == fast


def test_hash_partial_and_fast_sync_large_file(tmp_path):
    part = 64 * 1024
    data = os.urandom(3 * part + 1234)  # > 128KB
    p = tmp_path / "large"
    p.write_bytes(data)
    partial, fast = hash_partial_and_fast_sync(str(p))
    assert fast == xxhash.xxh64(data).hexdigest()
    expected = xxhash.xxh64(data[:part] + data[-part:]).hexdigest()
    assert partial == expected
    assert partial != fast


# --- classify ----------------------------------------------------------------


@pytest.mark.parametrize(
    "filename,expected",
    [
        ("photo.JPG", ("image", "jpg")),
        ("a.jpeg", ("image", "jpg")),
        ("clip.mp4", ("video", "mp4")),
        ("song.flac", ("audio", "flac")),
        ("doc.pdf", ("document", "pdf")),
        ("note.txt", ("text", "txt")),
        ("arc.tar.gz", ("compressed", "gz")),
        ("font.woff2", ("font", "woff2")),
        ("weird.zzz", ("other", "zzz")),
        ("noext", ("other", "unknown")),
        (".gitignore", ("text", "dotfile")),
    ],
)
def test_classify_file_pairs(filename, expected):
    assert classify_file(filename) == expected


def test_format_size():
    assert format_size(0) == "0 B"
    assert format_size(512) == "512 B"
    assert format_size(2048) == "2.0 KB"
    assert format_size(1048576) == "1.0 MB"
    assert format_size(3 * 1073741824) == "3.0 GB"
    assert format_size(1099511627776) == "1.0 TB"
    assert format_size(1125899906842624) == "1.0 PB"
    assert format_size(2 * 1125899906842624) == "2.0 PB"


# --- paths -------------------------------------------------------------------


def test_safe_str_passthrough():
    assert safe_str("plain/path.txt") == "plain/path.txt"
    assert safe_str("ünïcode") == "ünïcode"


def test_safe_str_replaces_surrogates():
    raw = os.fsdecode(b"bad\xff\xfename")
    assert raw.encode("utf-8", errors="surrogateescape") == b"bad\xff\xfename"
    fixed = safe_str(raw)
    fixed.encode("utf-8")  # must not raise
    assert "bad" in fixed and "name" in fixed
    assert "\udcff" not in fixed


def test_safe_path_roundtrip():
    p = "/tmp/some dir/filé.txt"
    b = safe_path(p)
    assert isinstance(b, bytes)
    assert os.fsdecode(b) == p


def test_safe_timestamp_valid():
    ts = 1700000000.0
    assert safe_timestamp(ts) == "2023-11-14T22:13:20+00:00"


def test_safe_timestamp_clamps_out_of_range():
    assert safe_timestamp(2**60) == TIMESTAMP_INVALID
    assert TIMESTAMP_INVALID.startswith("0001-01-01")


def test_norm_inode_wraps_unsigned():
    assert norm_inode(5) == 5
    assert norm_inode(2**63) == -(2**63)
    assert norm_inode(2**63 + 7) == -(2**63) + 7
    wrapped = norm_inode(2**64 + 3)  # wrap past 64 bits first
    assert wrapped == 3
    assert -(2**63) <= norm_inode(2**64 - 1) < 2**63


# --- walker ------------------------------------------------------------------


def _make_tree(root):
    (root / "sub" / "deeper").mkdir(parents=True)
    (root / ".hidden_dir").mkdir()
    (root / "a.txt").write_text("alpha")
    (root / "b.png").write_bytes(b"\x89PNG")
    (root / ".secret").write_text("hidden file")
    (root / "sub" / "c.md").write_text("gamma")
    (root / ".hidden_dir" / "d.log").write_text("nested hidden")
    os.symlink(root / "a.txt", root / "link.txt")
    os.symlink(root / "sub", root / "linkdir")
    fifo = root / "fifo"
    os.mkfifo(fifo)


def test_scan_directory(tmp_path):
    _make_tree(tmp_path)
    root = str(tmp_path)
    subdirs, file_infos = scan_directory(root, root)
    dirs = sorted(subdirs)
    files = {f["rel_path"]: f for f in file_infos}

    assert dirs == sorted([os.path.join(root, "sub"), os.path.join(root, ".hidden_dir")])
    # symlinks (file and dir) and the fifo are skipped
    # scan_directory is single-directory; the scanner recurses via the "dir" events
    assert set(files) == {"a.txt", "b.png", ".secret"}
    a = files["a.txt"]
    assert a["filename"] == "a.txt"
    assert a["rel_dir"] == ""
    assert a["file_size"] == len("alpha")
    assert a["file_type_high"] == "text"
    assert a["hidden"] == 0
    assert a["modified_date"].startswith(safe_timestamp(int(os.stat(a["full_path"]).st_mtime)))
    assert files[".secret"]["hidden"] == 1
    # files beneath a hidden parent inherit hidden status
    _, sub_infos = scan_directory(os.path.join(root, "sub"), root)
    sub_events = {f["rel_path"]: f for f in sub_infos}
    c = sub_events["sub/c.md"]
    assert c["rel_dir"] == "sub"
    assert c["file_type_low"] == "md"
    assert c["hidden"] == 0
    _, hidden_infos = scan_directory(
        os.path.join(root, ".hidden_dir"), root, parent_hidden=True
    )
    hidden_events = {f["rel_path"]: f for f in hidden_infos}
    assert hidden_events[".hidden_dir/d.log"]["hidden"] == 1


def test_scan_directory_subdir(tmp_path):
    _make_tree(tmp_path)
    root = str(tmp_path)
    subdirs, file_infos = scan_directory(os.path.join(root, "sub"), root)
    files = {f["rel_path"] for f in file_infos}
    assert files == {"sub/c.md"}
    assert [os.path.basename(d) for d in subdirs] == ["deeper"]

    _, hidden_infos = scan_directory(root, root, parent_hidden=False)
    hidden = {f["rel_path"]: f for f in hidden_infos}
    assert hidden["a.txt"]["hidden"] == 0


def test_scan_directory_missing_dir_yields_nothing(tmp_path):
    assert scan_directory(str(tmp_path / "nope"), str(tmp_path)) == ([], [])


# --- reconcile ----------------------------------------------------------------


def _write(root, rel, data):
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(data)
    return p


def test_reconcile_add_update_delete(tmp_path):
    root = str(tmp_path)
    _write(tmp_path, "keep.txt", b"stable content")
    _write(tmp_path, "gone.txt", b"deleted later")
    ch = _write(tmp_path, "changed.txt", b"version one")

    def expected_entry(rel, data):
        st = os.stat(root + "/" + rel)
        return {
            "rel_path": rel,
            "file_size": len(data),
            "modified_date": safe_timestamp(st.st_mtime),
            "hash_fast": "irrelevant",
        }

    expected = [
        expected_entry("keep.txt", b"stable content"),
        expected_entry("gone.txt", b"deleted later"),
        expected_entry("changed.txt", b"version one"),
    ]

    # First reconcile: everything known, nothing new
    r = reconcile_directory(root, root, expected)
    assert r["unchanged"] == ["keep.txt", "gone.txt", "changed.txt"]
    assert r["changed"] == [] and r["new"] == [] and r["gone"] == []

    # Disk changes: gone.txt removed, changed.txt rewritten, new.txt added,
    # plus a .moved stub and a .sources file that must be ignored.
    os.remove(tmp_path / "gone.txt")
    with open(ch, "wb") as f:  # rewrite via new handle -> new mtime
        f.write(b"version two")
        f.flush()
        os.fsync(f.fileno())
    import time

    time.sleep(1.1)
    with open(ch, "wb") as f:
        f.write(b"version two")
    _write(tmp_path, "new.txt", b"brand new")
    _write(tmp_path, "stub.txt.moved", b"stub")
    _write(tmp_path, "canon.sources", b"sources")

    r = reconcile_directory(root, root, expected)
    assert r["unchanged"] == ["keep.txt"]
    assert r["gone"] == ["gone.txt"]
    assert [e["rel_path"] for e in r["changed"]] == ["changed.txt"]
    assert [e["rel_path"] for e in r["new"]] == ["new.txt"]
    changed = r["changed"][0]
    assert changed["file_size"] == len(b"version two")
    assert changed["hash_partial"] == xxhash.xxh64(b"version two").hexdigest()
    assert r["subdirs"] == []


def test_reconcile_subdirs_and_hidden(tmp_path):
    root = str(tmp_path)
    _write(tmp_path, "sub/inner.txt", b"inner")
    _write(tmp_path, ".dotfile", b"dot")
    r = reconcile_directory(root, root, [])
    assert r["subdirs"] == ["sub"]
    assert [e["rel_path"] for e in r["new"]] == [".dotfile"]
    assert r["new"][0]["hidden"] == 1
    # subdirs aren't recursed by reconcile itself
    assert not any(e["rel_path"] == "sub/inner.txt" for e in r["new"])


def test_reconcile_paginated_cursor(tmp_path, monkeypatch):
    import file_hunter_core.reconcile as rec

    root = str(tmp_path)
    for i in range(5):
        _write(tmp_path, f"f{i}.txt", b"data %d" % i)
    monkeypatch.setattr(rec, "RECONCILE_PAGE_SIZE", 2)

    r = reconcile_directory(root, root, [], cursor=0)
    assert r["cursor"] == 2
    assert len(r["new"]) == 2
    assert r["total_new"] == 5
    r = reconcile_directory(root, root, [], cursor=r["cursor"])
    assert r["cursor"] == 4
    assert r["unchanged"] == [] and r["gone"] == [] and r["subdirs"] == []
    r = reconcile_directory(root, root, [], cursor=r["cursor"])
    assert r["cursor"] is None
    assert len(r["new"]) == 1


def test_reconcile_unreadable_dir_marks_all_gone(tmp_path, monkeypatch):
    root = str(tmp_path)
    _write(tmp_path, "x.txt", b"x")

    def fail(_):
        raise PermissionError

    monkeypatch.setattr(os, "listdir", fail)
    r = reconcile_directory(root, root, [{"rel_path": "x.txt"}])
    assert r["gone"] == ["x.txt"]


# --- fileops ------------------------------------------------------------------


def test_write_moved_stub(tmp_path):
    orig = tmp_path / "photo.jpg"
    orig.write_bytes(b"data")
    write_moved_stub(str(orig), "photo.jpg", "/dest/photo.jpg", "2026-01-01")
    assert not orig.exists()
    stub = tmp_path / "photo.jpg.moved"
    text = stub.read_text()
    assert "Original: photo.jpg" in text
    assert "Moved to: /dest/photo.jpg" in text
    assert "Date: 2026-01-01" in text
    assert text.startswith("Consolidated by File Hunter")


def test_write_sources_file_create_then_append(tmp_path):
    canon = tmp_path / "canon.jpg"
    canon.write_bytes(b"")
    copies = [
        {"location_name": "Loc A", "rel_path": "a/x.jpg"},
        {"location_name": "Loc B", "rel_path": "b/y.jpg"},
    ]
    write_sources_file(str(canon), copies, "2026-02-02")
    sp = tmp_path / "canon.jpg.sources"
    text1 = sp.read_text()
    assert "Sources:" in text1
    assert "- Loc A: a/x.jpg" in text1
    assert "- Loc B: b/y.jpg" in text1

    write_sources_file(str(canon), [{"location_name": "Loc C", "rel_path": "c/z.jpg"}], "2026-03-03")
    text2 = sp.read_text()
    assert text2.startswith(text1)  # appended, not rewritten
    assert "- Loc C: c/z.jpg" in text2


def test_write_or_append_sources(tmp_path):
    canon = tmp_path / "c.bin"
    canon.write_bytes(b"")
    write_or_append_sources(str(canon), "Loc A", "a/r.bin", "2026-01-01")
    write_or_append_sources(str(canon), "Loc B", "b/r.bin", "2026-01-01")
    text = (tmp_path / "c.bin.sources").read_text()
    assert "- Loc A: a/r.bin" in text
    assert "- Loc B: b/r.bin" in text
    assert text.count("Sources:") == 1


def test_unique_dest_path_no_collision(tmp_path):
    p = str(tmp_path / "free.txt")
    assert unique_dest_path(p) == p


def test_unique_dest_path_collision_chain(tmp_path):
    (tmp_path / "file.jpg").write_bytes(b"1")
    (tmp_path / "file (2).jpg").write_bytes(b"2")
    (tmp_path / "file (3).jpg").write_bytes(b"3")
    got = unique_dest_path(str(tmp_path / "file.jpg"))
    assert got == str(tmp_path / "file (4).jpg")


def test_unique_dest_path_splitext(tmp_path):
    (tmp_path / "archive.tar.gz").write_bytes(b"1")
    got = unique_dest_path(str(tmp_path / "archive.tar.gz"))
    assert got == str(tmp_path / "archive.tar (2).gz")


# --- browse -------------------------------------------------------------------


def test_get_children_sorted_dirs_only(tmp_path):
    for name in ("zebra", "apple", ".hidden", "mango"):
        (tmp_path / name).mkdir()
    (tmp_path / "zebra" / "kid").mkdir()
    (tmp_path / "apple" / ".hiddendir").mkdir()
    (tmp_path / "plain.txt").write_text("file")
    os.symlink(tmp_path / "apple", tmp_path / "link")

    entries = get_children(str(tmp_path))
    assert [e["name"] for e in entries] == ["apple", "mango", "zebra"]
    zebra = entries[2]
    assert zebra["path"] == str(tmp_path / "zebra")
    assert zebra["hasChildren"] is True
    apple = entries[0]
    assert apple["hasChildren"] is False  # only a hidden subdir


def test_get_children_permission_error_returns_empty(tmp_path, monkeypatch):
    def fail(_):
        raise PermissionError

    monkeypatch.setattr(os, "listdir", fail)
    assert get_children(str(tmp_path)) == []
