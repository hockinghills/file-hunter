"""Hashes DB tests: file_hunter/hashes_db.py.

Runs against the tmp hashes.db (conftest-isolated). Each test uses its own
location id and removes its rows again so the shared tmp database stays clean.
"""

from file_hunter.hashes_db import (
    clear_hashes_stale,
    get_file_hashes,
    hashes_of_files,
    init_hashes_db,
    mark_hashes_stale,
    read_hashes,
    register_file_sizes,
    remove_file_hashes,
    remove_location_hashes,
    set_file_hashes,
    update_file_hash,
    hashes_writer,
)


async def _active_ids():
    async with read_hashes() as hdb:
        rows = await hdb.execute_fetchall("SELECT file_id FROM active_hashes")
    return {row["file_id"] for row in rows}


async def _raw_rows(file_ids):
    async with read_hashes() as hdb:
        placeholders = ",".join("?" for _ in file_ids)
        rows = await hdb.execute_fetchall(
            f"SELECT * FROM file_hashes WHERE file_id IN ({placeholders})",
            list(file_ids),
        )
    return {row["file_id"]: dict(row) for row in rows}


class _Locator:
    """Unique ids per test; removal on the way out."""

    def __init__(self, location_id, first_file_id):
        self.location_id = location_id
        self.next_file_id = first_file_id

    def file_id(self):
        fid = self.next_file_id
        self.next_file_id += 1
        return fid

    async def cleanup(self):
        await remove_location_hashes(self.location_id)


async def test_init_hashes_db_idempotent():
    await init_hashes_db()
    await init_hashes_db()
    async with read_hashes() as hdb:
        tables = {
            row["name"]
            for row in await hdb.execute_fetchall(
                "SELECT name FROM sqlite_master WHERE type IN ('table', 'view')"
            )
        }
    assert {"file_hashes", "active_hashes"} <= tables


async def test_set_and_get_file_hashes_round_trip():
    loc = _Locator(910100, 9101000)
    try:
        f1 = loc.file_id()
        f2 = loc.file_id()
        await set_file_hashes(f1, loc.location_id, 123, "p1", "fast1", "strong1")
        await set_file_hashes(f2, loc.location_id, 456, "p2", "fast2", None)

        got = await get_file_hashes([f1, f2, 987654321])
        assert set(got) == {f1, f2}, "missing ids must be omitted"
        assert got[f1] == {
            "hash_partial": "p1",
            "hash_fast": "fast1",
            "hash_strong": "strong1",
            "dup_count": 0,
        }
        assert got[f2]["hash_strong"] is None

        # set_file_hashes replaces existing hashes
        await set_file_hashes(f1, loc.location_id, 123, "p1b", "fast1b", "strong1b")
        got = await get_file_hashes([f1])
        assert got[f1]["hash_fast"] == "fast1b"
        assert got[f1]["hash_strong"] == "strong1b"
        assert got[f1]["hash_partial"] == "p1b"

        assert await get_file_hashes([]) == {}
    finally:
        await loc.cleanup()


async def test_register_file_sizes():
    loc = _Locator(910200, 9102000)
    try:
        f1 = loc.file_id()
        f2 = loc.file_id()
        await register_file_sizes(loc.location_id, [(f1, 100), (f2, 200)])

        rows = await _raw_rows([f1, f2])
        assert rows[f1]["file_size"] == 100
        assert rows[f1]["hash_partial"] is None
        assert rows[f1]["hash_fast"] is None
        assert rows[f1]["hash_strong"] is None
        assert rows[f2]["file_size"] == 200

        # re-registering only updates the size
        await register_file_sizes(loc.location_id, [(f1, 999)])
        rows = await _raw_rows([f1])
        assert rows[f1]["file_size"] == 999

        # a file that already has hashes keeps them
        await set_file_hashes(f2, loc.location_id, 200, "pp", "ff", "ss")
        await register_file_sizes(loc.location_id, [(f2, 201)])
        rows = await _raw_rows([f2])
        assert rows[f2]["file_size"] == 201
        assert rows[f2]["hash_strong"] == "ss"

        assert await register_file_sizes(loc.location_id, []) is None
    finally:
        await loc.cleanup()


async def test_stale_mark_and_clear():
    loc = _Locator(910300, 9103000)
    try:
        f1 = loc.file_id()
        f2 = loc.file_id()
        await set_file_hashes(f1, loc.location_id, 1, "p1", "f1", "s1")
        await set_file_hashes(f2, loc.location_id, 2, "p2", "f2", "s2")

        assert await _active_ids() >= {f1, f2}

        await mark_hashes_stale([f1])
        assert f1 not in await _active_ids()
        assert f2 in await _active_ids()

        # stale keeps the data for recovery
        got = await get_file_hashes([f1])
        assert got[f1]["hash_strong"] == "s1"

        await clear_hashes_stale([f1])
        assert f1 in await _active_ids()

        await mark_hashes_stale([])  # no-op, no error
        await clear_hashes_stale([])
    finally:
        await loc.cleanup()


async def test_excluded_filtered_from_active_view():
    loc = _Locator(910400, 9104000)
    try:
        f1 = loc.file_id()
        f2 = loc.file_id()
        await set_file_hashes(f1, loc.location_id, 1, "p1", "f1", "s1")
        await set_file_hashes(f2, loc.location_id, 2, "p2", "f2", "s2")

        async with hashes_writer() as wdb:
            await wdb.execute(
                "UPDATE file_hashes SET excluded = 1 WHERE file_id = ?", (f1,)
            )

        assert f1 not in await _active_ids()
        assert f2 in await _active_ids()

        # excluded rows keep their data and are still fetchable by id
        got = await get_file_hashes([f1])
        assert got[f1]["hash_strong"] == "s1"

        async with hashes_writer() as wdb:
            await wdb.execute(
                "UPDATE file_hashes SET excluded = 0 WHERE file_id = ?", (f1,)
            )
        assert f1 in await _active_ids()

        # excluded AND stale both filter
        async with hashes_writer() as wdb:
            await wdb.execute(
                "UPDATE file_hashes SET excluded = 1, stale = 1 WHERE file_id = ?",
                (f2,),
            )
        assert f2 not in await _active_ids()
    finally:
        await loc.cleanup()


async def test_remove_file_hashes():
    loc = _Locator(910500, 9105000)
    try:
        f1 = loc.file_id()
        f2 = loc.file_id()
        await set_file_hashes(f1, loc.location_id, 1, "p1", "f1", "s1")
        await set_file_hashes(f2, loc.location_id, 2, "p2", "f2", "s2")

        await remove_file_hashes([f1])
        got = await get_file_hashes([f1, f2])
        assert set(got) == {f2}
        rows = await _raw_rows([f1])
        assert rows == {}

        await remove_file_hashes([])  # no-op
        await remove_file_hashes([987654321])  # missing id is fine
        assert set(await get_file_hashes([f2])) == {f2}
    finally:
        await loc.cleanup()


async def test_remove_location_hashes():
    loc_a = _Locator(910600, 9106000)
    loc_b = _Locator(910700, 9107000)
    try:
        fa = loc_a.file_id()
        fb = loc_b.file_id()
        await set_file_hashes(fa, loc_a.location_id, 1, "pa", "fa", "sa")
        await set_file_hashes(fb, loc_b.location_id, 2, "pb", "fb", "sb")

        await remove_location_hashes(loc_a.location_id)
        got = await get_file_hashes([fa, fb])
        assert set(got) == {fb}

        rows = await _raw_rows([fa])
        assert rows == {}
    finally:
        await loc_a.cleanup()
        await loc_b.cleanup()


async def test_hashes_of_files():
    loc = _Locator(910800, 9108000)
    try:
        f_both = loc.file_id()   # strong and fast
        f_fast = loc.file_id()   # fast only
        f_dup = loc.file_id()    # strong + dup_count > 0
        await set_file_hashes(f_both, loc.location_id, 1, "p", "fastB", "strongB")
        await set_file_hashes(f_fast, loc.location_id, 2, "p", "fastF", None)
        await set_file_hashes(f_dup, loc.location_id, 3, "p", "fastD", "strongD")
        async with hashes_writer() as wdb:
            await wdb.execute(
                "UPDATE file_hashes SET dup_count = 2 WHERE file_id = ?", (f_dup,)
            )

        strong, fast, dup_ids = await hashes_of_files([f_both, f_fast, f_dup])
        # a file contributes its strong hash when it has one, else its fast
        assert strong == {"strongB", "strongD"}
        assert fast == {"fastF"}
        assert dup_ids == {f_dup}

        assert await hashes_of_files([]) == (set(), set(), set())
    finally:
        await loc.cleanup()


async def test_update_file_hash():
    loc = _Locator(910900, 9109000)
    try:
        f1 = loc.file_id()
        await set_file_hashes(f1, loc.location_id, 10, "p0", "f0", "s0")

        await update_file_hash(f1, hash_fast="f1", hash_strong="s1")
        got = await get_file_hashes([f1])
        assert got[f1]["hash_fast"] == "f1"
        assert got[f1]["hash_strong"] == "s1"
        assert got[f1]["hash_partial"] == "p0"

        await update_file_hash(f1)  # no columns: no-op
        await update_file_hash(f1, dup_count=5)  # not a hash column: no-op
        got = await get_file_hashes([f1])
        assert got[f1]["hash_fast"] == "f1"

        # current behaviour: no row is created for an unknown file id
        f_missing = 987654321
        await update_file_hash(f_missing, hash_fast="x")
        assert await get_file_hashes([f_missing]) == {}
    finally:
        await loc.cleanup()
