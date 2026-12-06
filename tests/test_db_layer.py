"""DB-layer tests: file_hunter/db.py and file_hunter/sqlite_store.py.

Everything runs against private DB files in tmp_path or the session tmp
catalog — the conftest monkeypatches load_config so catalog_path() resolves
inside the tmp dir, and a collection-time canary refuses to run otherwise.
The real ./data is never opened.
"""

import asyncio
import sqlite3

import aiosqlite
import pytest

from file_hunter import db as db_module
from file_hunter.db import (
    FOLDER_TREE,
    execute_write,
    folder_path,
    folder_tree_ids,
    id_batches,
    in_folder_tree,
    init_db,
    migrate_tags,
)
from file_hunter.services.settings import get_setting
from file_hunter.sqlite_store import SqliteStore, catalog_path, create_database

LEGACY_LOCATIONS = """
CREATE TABLE locations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    root_path TEXT NOT NULL UNIQUE,
    date_added TEXT NOT NULL,
    date_last_scanned TEXT
)
"""


async def _open(path):
    conn = await aiosqlite.connect(path)
    conn.row_factory = aiosqlite.Row
    await conn.execute("PRAGMA foreign_keys=ON")
    return conn


async def _private_db(tmp_path, name="catalog.db"):
    """A private catalog DB with the full schema applied once."""
    conn = await _open(tmp_path / name)
    fresh = await init_db(conn)
    return conn, fresh


async def _columns(conn, table):
    rows = await conn.execute_fetchall(f"PRAGMA table_info({table})")
    return {row["name"] for row in rows}


async def _table_names(conn):
    rows = await conn.execute_fetchall(
        "SELECT name FROM sqlite_master WHERE type='table'"
    )
    return {row["name"] for row in rows}


# ---------------------------------------------------------------------------
# init_db: idempotence + migrations
# ---------------------------------------------------------------------------


async def test_init_db_fresh_detection_and_idempotence(tmp_path):
    conn, fresh = await _private_db(tmp_path)
    try:
        assert fresh is True, "first init on an empty file must report fresh"

        await conn.execute(
            "INSERT INTO locations (name, root_path, date_added) "
            "VALUES ('loc', '/loc', '2024-01-01T00:00:00')"
        )
        await conn.commit()

        again = await init_db(conn)
        assert again is False, "second init must not report fresh"

        rows = await conn.execute_fetchall("SELECT name FROM locations")
        assert [row["name"] for row in rows] == ["loc"], "data lost on re-init"
    finally:
        await conn.close()


async def test_init_db_applies_all_migration_columns(tmp_path):
    conn, _ = await _private_db(tmp_path)
    try:
        files = await _columns(conn, "files")
        assert {"hash_partial", "stale", "dup_count", "hidden", "dup_exclude",
                "inode", "pending_op", "embedded"} <= files
        folders = await _columns(conn, "folders")
        assert {"total_size", "file_count", "hidden", "dup_exclude", "stale",
                "is_favourite", "duplicate_count", "type_counts",
                "hidden_count"} <= folders
        locations = await _columns(conn, "locations")
        assert {"scan_schedule_enabled", "scan_schedule_days",
                "scan_schedule_time", "scan_schedule_last_run", "total_size",
                "file_count", "agent_id", "backfill_needed", "duplicate_count",
                "type_counts", "hidden_count", "is_favourite"} <= locations
        scans = await _columns(conn, "scans")
        assert {"files_skipped", "stale_files", "scan_prefix", "incremental",
                "deleted_json"} <= scans

        tables = await _table_names(conn)
        assert {"operation_queue", "pending_hashes",
                "pending_agent_deletes"} <= tables

        indexes = {
            row["name"]
            for row in await conn.execute_fetchall(
                "SELECT name FROM sqlite_master WHERE type='index'"
            )
        }
        assert {"idx_locations_root_agent", "idx_files_hash_fast"} <= indexes
    finally:
        await conn.close()


async def test_migrations_tolerate_duplicate_columns(tmp_path):
    """MIGRATIONS are ALTER-first and not individually idempotent; init_db
    swallows exactly the "duplicate column" errors and leaves the reusable
    CREATE INDEX statements to run again. Re-running the whole list must be
    silent and must not disturb the schema."""
    conn, _ = await _private_db(tmp_path)
    try:
        from file_hunter.db import MIGRATIONS

        duplicates = 0
        for sql in MIGRATIONS:
            try:
                await conn.execute(sql)
            except sqlite3.OperationalError as exc:
                assert "duplicate column" in str(exc), (sql, exc)
                duplicates += 1
        await conn.commit()

        alter_statements = [s for s in MIGRATIONS if s.upper().startswith("ALTER")]
        assert alter_statements, "no ALTER statements left to tolerate"
        assert duplicates == len(alter_statements), (
            f"expected every ALTER to report a duplicate column, got {duplicates} "
            f"of {len(alter_statements)}"
        )

        rows = await conn.execute_fetchall("SELECT COUNT(*) AS n FROM files")
        assert rows[0]["n"] == 0, "schema corrupted by re-run migrations"

        # A write through the re-run schema still lands.
        await conn.execute(
            "INSERT INTO locations (name, root_path, date_added) "
            "VALUES ('loc', '/loc', '2024-01-01T00:00:00')"
        )
        await conn.commit()

        third = await init_db(conn)
        assert third is False
    finally:
        await conn.close()


async def test_init_db_rebuilds_legacy_locations_unique(tmp_path):
    """An old catalog whose locations.root_path was UNIQUE gets rebuilt
    in place, keeping its rows, so (root_path, agent_id) can be unique
    instead."""
    path = tmp_path / "legacy.db"
    conn = await _open(path)
    try:
        await conn.execute(LEGACY_LOCATIONS)
        await conn.execute(
            "INSERT INTO locations (name, root_path, date_added) "
            "VALUES ('old', '/old', '2024-01-01T00:00:00')"
        )
        await conn.commit()
    finally:
        await conn.close()

    conn = await _open(path)
    try:
        await init_db(conn)
        rows = await conn.execute_fetchall(
            "SELECT id, name, root_path, agent_id FROM locations"
        )
        assert len(rows) == 1
        assert rows[0]["name"] == "old"
        assert rows[0]["root_path"] == "/old"
        assert rows[0]["agent_id"] is None

        sql_rows = await conn.execute_fetchall(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='locations'"
        )
        assert "root_path TEXT NOT NULL UNIQUE" not in sql_rows[0]["sql"]

        await conn.execute(
            "INSERT INTO locations (name, root_path, date_added) "
            "VALUES ('twin', '/old', '2024-01-02T00:00:00')"
        )
        await conn.commit()
        rows = await conn.execute_fetchall(
            "SELECT COUNT(*) AS n FROM locations WHERE root_path = '/old'"
        )
        assert rows[0]["n"] == 2, "duplicate root_path with NULL agent rejected"
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# migrate_tags: legacy files.tags backfill, gated on tags_migrated
# ---------------------------------------------------------------------------


async def _insert_file(conn, rel_path, tags):
    cursor = await conn.execute(
        "INSERT INTO files (filename, full_path, rel_path, location_id, tags) "
        "VALUES (?, ?, ?, 1, ?)",
        (rel_path, f"/loc/{rel_path}", rel_path, tags),
    )
    return cursor.lastrowid


async def _file_tag_names(conn, file_id):
    rows = await conn.execute_fetchall(
        "SELECT t.name FROM file_tags ft JOIN tags t ON t.id = ft.tag_id "
        "WHERE ft.file_id = ? ORDER BY t.name",
        (file_id,),
    )
    return [row["name"] for row in rows]


async def test_migrate_tags_backfill_sets_flag_once(tmp_path):
    conn, _ = await _private_db(tmp_path)
    try:
        await conn.execute(
            "INSERT INTO locations (name, root_path, date_added) "
            "VALUES ('loc', '/loc', '2024-01-01T00:00:00')"
        )
        f_tagged = await _insert_file(conn, "a.txt", "Alpha, beta")
        f_single = await _insert_file(conn, "b.txt", "Gamma")
        f_empty = await _insert_file(conn, "c.txt", "")
        await conn.commit()

        # init_db already ran migrate_tags on the empty catalog and set the
        # flag; clear it to simulate a pre-migration catalog.
        await conn.execute("DELETE FROM settings WHERE key = 'tags_migrated'")
        await conn.commit()
        assert await get_setting(conn, "tags_migrated") is None

        await migrate_tags(conn)

        assert await _file_tag_names(conn, f_tagged) == ["alpha", "beta"]
        assert await _file_tag_names(conn, f_single) == ["gamma"]
        assert await _file_tag_names(conn, f_empty) == []
        vocab = {
            row["name"]
            for row in await conn.execute_fetchall("SELECT name FROM tags")
        }
        assert vocab == {"alpha", "beta", "gamma"}
        assert await get_setting(conn, "tags_migrated") == "1"

        # Flag set once: a later legacy-tagged file is NOT backfilled.
        f_late = await _insert_file(conn, "d.txt", "Delta")
        await conn.commit()
        await migrate_tags(conn)
        assert await _file_tag_names(conn, f_late) == []
        assert "delta" not in {
            row["name"]
            for row in await conn.execute_fetchall("SELECT name FROM tags")
        }
        assert await get_setting(conn, "tags_migrated") == "1"
    finally:
        await conn.close()


async def test_migrate_tags_empty_catalog_sets_flag(tmp_path):
    conn, _ = await _private_db(tmp_path)
    try:
        # init_db already migrated (nothing to do) and set the flag.
        assert await get_setting(conn, "tags_migrated") == "1"
        await conn.execute("DELETE FROM settings WHERE key = 'tags_migrated'")
        await conn.commit()
        await migrate_tags(conn)
        assert await get_setting(conn, "tags_migrated") == "1"
        rows = await conn.execute_fetchall("SELECT COUNT(*) AS n FROM file_tags")
        assert rows[0]["n"] == 0
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# id_batches
# ---------------------------------------------------------------------------


def test_id_batches_sizing():
    batches = list(id_batches(list(range(1201)), size=500))
    assert [len(b) for b, _ in batches] == [500, 500, 201]
    assert batches[0][0] == list(range(500))
    assert batches[1][0] == list(range(500, 1000))
    assert batches[2][0] == list(range(1000, 1201))
    assert batches[0][1] == ",".join("?" * 500)
    assert batches[2][1] == ",".join("?" * 201)


def test_id_batches_edges():
    assert list(id_batches([], size=500)) == []
    assert list(id_batches([7], size=500)) == [([7], "?")]
    exact = list(id_batches(list(range(10)), size=5))
    assert [len(b) for b, _ in exact] == [5, 5]


# ---------------------------------------------------------------------------
# Folder-tree SQL
# ---------------------------------------------------------------------------


async def _nested_fixture(conn):
    """location 1 with root -> c1 -> gc and root -> c2; location 2 with a
    separate root o. Returns a dict of folder ids."""
    await conn.execute(
        "INSERT INTO locations (id, name, root_path, date_added) "
        "VALUES (1, 'one', '/one', '2024-01-01T00:00:00')"
    )
    await conn.execute(
        "INSERT INTO locations (id, name, root_path, date_added) "
        "VALUES (2, 'two', '/two', '2024-01-01T00:00:00')"
    )
    ids = {}
    for fid, parent, name, rel in [
        (10, None, "root", "root"),
        (11, 10, "c1", "root/c1"),
        (12, 11, "gc", "root/c1/gc"),
        (13, 10, "c2", "root/c2"),
        (90, None, "other", "other"),
    ]:
        await conn.execute(
            "INSERT INTO folders (id, location_id, parent_id, name, rel_path) "
            "VALUES (?, ?, ?, ?, ?)",
            (fid, 1 if fid != 90 else 2, parent, name, rel),
        )
        ids[name] = fid
    for fid, folder in [(210, 10), (211, 11), (212, 12), (213, 13), (290, 90)]:
        await conn.execute(
            "INSERT INTO files (id, filename, full_path, rel_path, location_id, folder_id) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (fid, f"f{fid}", f"/x/f{fid}", f"r/f{fid}", 1 if fid != 290 else 2, folder),
        )
    await conn.commit()
    return ids


async def test_folder_tree_ids_recursive(tmp_path):
    conn, _ = await _private_db(tmp_path)
    try:
        ids = await _nested_fixture(conn)

        assert set(await folder_tree_ids(conn, ids["root"])) == {
            ids["root"], ids["c1"], ids["gc"], ids["c2"]
        }
        assert await folder_tree_ids(conn, ids["c1"]) == [ids["c1"], ids["gc"]]
        assert await folder_tree_ids(conn, ids["gc"]) == [ids["gc"]]
        assert await folder_tree_ids(conn, ids["c2"]) == [ids["c2"]]
    finally:
        await conn.close()


async def test_in_folder_tree_condition(tmp_path):
    conn, _ = await _private_db(tmp_path)
    try:
        ids = await _nested_fixture(conn)
        rows = await conn.execute_fetchall(
            f"SELECT id FROM folders WHERE {in_folder_tree('id')}", (ids["root"],)
        )
        assert {row["id"] for row in rows} == {
            ids["root"], ids["c1"], ids["gc"], ids["c2"]
        }

        rows = await conn.execute_fetchall(
            f"SELECT id FROM files WHERE {in_folder_tree('folder_id')}",
            (ids["root"],),
        )
        assert {row["id"] for row in rows} == {210, 211, 212, 213}

        rows = await conn.execute_fetchall(
            f"SELECT id FROM files WHERE {in_folder_tree('folder_id')}",
            (ids["gc"],),
        )
        assert {row["id"] for row in rows} == {212}

        assert in_folder_tree("f.folder_id") == (
            f"f.folder_id IN ({FOLDER_TREE}SELECT id FROM folder_tree)"
        )
    finally:
        await conn.close()


async def test_folder_path_ancestry(tmp_path):
    conn, _ = await _private_db(tmp_path)
    try:
        ids = await _nested_fixture(conn)
        rows = await folder_path(conn, ids["gc"])
        assert [(row["name"], row["depth"]) for row in rows] == [
            ("root", 2), ("c1", 1), ("gc", 0)
        ]
        rows = await folder_path(conn, ids["c2"])
        assert [(row["name"], row["depth"]) for row in rows] == [("root", 1), ("c2", 0)]
        rows = await folder_path(conn, ids["root"])
        assert [(row["name"], row["depth"]) for row in rows] == [("root", 0)]
        assert await folder_path(conn, 999999) == []
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# execute_write: single-writer serialization on the catalog store
# ---------------------------------------------------------------------------


async def test_execute_write_serializes_concurrent_writes():
    conn = await _open(catalog_path("file_hunter.db"))
    try:
        await init_db(conn)
    finally:
        await conn.close()

    key = "db_layer_exec_counter"
    async with db_module.db_writer() as wdb:
        await wdb.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES (?, '0')", (key,)
        )

    async def bump(wdb):
        cursor = await wdb.execute("SELECT value FROM settings WHERE key = ?", (key,))
        current = int((await cursor.fetchone())["value"])
        await asyncio.sleep(0.005)  # give any unserialized rival a window
        value = current + 1
        await wdb.execute(
            "UPDATE settings SET value = ? WHERE key = ?", (str(value), key)
        )
        return value

    results = await asyncio.gather(
        *[execute_write(bump) for _ in range(25)]
    )
    assert sorted(results) == list(range(1, 26)), "writes interleaved or lost"

    async with db_module.read_db() as rdb:
        rows = await rdb.execute_fetchall(
            "SELECT value FROM settings WHERE key = ?", (key,)
        )
    assert int(rows[0]["value"]) == 25

    async with db_module.db_writer() as wdb:
        await wdb.execute("DELETE FROM settings WHERE key = ?", (key,))
    # db_writer opens the catalog store's persistent write connection, which
    # the reset_singletons fixture does not close — drop it so the process
    # can shut down its aiosqlite worker thread at test-session exit.
    await db_module.store.close()


# ---------------------------------------------------------------------------
# sqlite_store: create_database + SqliteStore
# ---------------------------------------------------------------------------


async def test_create_database_wal_and_migration_skip(tmp_path):
    path = tmp_path / "x.db"
    schema = "CREATE TABLE IF NOT EXISTS t (a INTEGER);"
    migrations = [
        "ALTER TABLE t ADD COLUMN b INTEGER",
        "ALTER TABLE t ADD COLUMN b INTEGER",  # duplicate: must be skipped
    ]
    await create_database(path, schema, migrations)
    await create_database(path, schema, migrations)  # fully idempotent

    conn = await aiosqlite.connect(path)
    try:
        mode = await (await conn.execute("PRAGMA journal_mode")).fetchall()
        cols = [row[1] for row in await (await conn.execute("PRAGMA table_info(t)")).fetchall()]
        assert mode[0][0].lower() == "wal"
        assert cols.count("b") == 1, "duplicate-column migration was applied twice"
        assert cols == ["a", "b"]
    finally:
        await conn.close()


async def test_create_database_makes_parent_dirs(tmp_path):
    path = tmp_path / "nested" / "deeper" / "x.db"
    await create_database(path, "CREATE TABLE IF NOT EXISTS t (a INTEGER);")
    assert path.exists()


async def test_store_writer_serializes_concurrent_writes(tmp_path):
    path = tmp_path / "store.db"
    await create_database(path, "CREATE TABLE IF NOT EXISTS rows (n INTEGER);")
    store = SqliteStore(
        lambda: path,
        read_pragmas=("PRAGMA journal_mode=WAL",),
        write_pragmas=("PRAGMA journal_mode=WAL",),
    )

    active = 0
    peak = 0

    async def insert(i):
        nonlocal active, peak
        async with store.writer() as wdb:
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.01)
            await wdb.execute("INSERT INTO rows (n) VALUES (?)", (i,))
            active -= 1

    await asyncio.gather(*[insert(i) for i in range(10)])

    async with store.reader() as rdb:
        rows = await rdb.execute_fetchall("SELECT COUNT(*) AS n FROM rows")
    assert rows[0]["n"] == 10
    assert peak == 1, "writer contexts overlapped — writes are not serialized"

    # The write connection is opened once and reused.
    first = store.write_conn
    async with store.writer() as wdb:
        await wdb.execute("INSERT INTO rows (n) VALUES (99)")
    assert store.write_conn is first

    await store.close()
    assert store.write_conn is None


async def test_store_writer_rollback_on_exception(tmp_path):
    path = tmp_path / "store.db"
    await create_database(path, "CREATE TABLE IF NOT EXISTS rows (n INTEGER);")
    store = SqliteStore(
        lambda: path,
        read_pragmas=("PRAGMA journal_mode=WAL",),
        write_pragmas=("PRAGMA journal_mode=WAL",),
    )

    with pytest.raises(RuntimeError):
        async with store.writer() as wdb:
            await wdb.execute("INSERT INTO rows (n) VALUES (1)")
            raise RuntimeError("boom")

    async with store.reader() as rdb:
        rows = await rdb.execute_fetchall("SELECT COUNT(*) AS n FROM rows")
    assert rows[0]["n"] == 0, "failed writer context left its write behind"

    # The store survives the failure and still writes.
    async with store.writer() as wdb:
        await wdb.execute("INSERT INTO rows (n) VALUES (2)")
    async with store.reader() as rdb:
        rows = await rdb.execute_fetchall("SELECT n FROM rows")
    assert [row["n"] for row in rows] == [2]
    await store.close()
