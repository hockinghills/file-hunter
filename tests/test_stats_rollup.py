import json
import operator

from file_hunter.stats_rollup import (
    dup_folders_sql,
    folder_tree,
    location_counters,
    location_dup_counts,
    merge_type_counts,
    rollup,
    split_root,
)


def _rows(pairs):
    return [{"id": fid, "parent_id": pid} for fid, pid in pairs]


# --- folder_tree ---------------------------------------------------------------


def test_folder_tree():
    rows = _rows([(1, None), (2, 1), (3, 1), (4, 2), (5, None)])
    children_of, all_ids = folder_tree(rows)
    assert children_of == {None: [1, 5], 1: [2, 3], 2: [4]}
    assert all_ids == [1, 2, 3, 4, 5]


def test_split_root():
    direct, root = split_root([(1, 10), (None, 5), (2, 7)])
    assert direct == {1: 10, 2: 7}
    assert root == 5
    assert split_root([]) == ({}, 0)


# --- rollup --------------------------------------------------------------------


def test_rollup_sums_bottom_up():
    children_of = {None: [1], 1: [2, 3], 2: [4]}
    direct = {1: 1, 2: 2, 3: 3, 4: 4}
    cum = rollup(children_of, direct, 0, operator.add)
    assert cum == {4: 4, 2: 6, 3: 3, 1: 10}


def test_rollup_missing_folder_defaults_to_zero():
    children_of = {None: [1], 1: [2]}
    cum = rollup(children_of, {}, 0, operator.add)
    assert cum == {1: 0, 2: 0}


def test_rollup_type_counts_merge():
    children_of = {None: [1], 1: [2]}
    direct = {1: {"image": 2}, 2: {"image": 1, "text": 3}}
    cum = rollup(children_of, direct, {}, merge_type_counts)
    assert cum[2] == {"image": 1, "text": 3}
    assert cum[1] == {"image": 3, "text": 3}


def test_rollup_orphan_folder_not_reached():
    # a folder whose parent never appears as a child of None is skipped
    children_of = {None: [1], 99: [100]}
    cum = rollup(children_of, {99: 5, 100: 5}, 0, operator.add)
    assert 100 not in cum


# --- merge_type_counts ----------------------------------------------------------


def test_merge_type_counts():
    assert merge_type_counts({}, {"a": 1}) == {"a": 1}
    assert merge_type_counts({"a": 1, "b": 2}, {"a": 3, "c": 4}) == {
        "a": 4,
        "b": 2,
        "c": 4,
    }
    # inputs not mutated
    a = {"a": 1}
    merge_type_counts(a, {"a": 9})
    assert a == {"a": 1}


# --- dup_folders_sql -------------------------------------------------------------


def test_dup_folders_sql():
    assert dup_folders_sql(3) == "SELECT folder_id FROM files WHERE id IN (?,?,?)"


# --- location_dup_counts ----------------------------------------------------------


def test_location_dup_counts():
    rows = _rows([(1, None), (2, 1), (3, None)])
    dup_counts = {1: 2, 2: 3, None: 4, 3: 1}
    cum_dup, loc_dup, all_ids = location_dup_counts(dup_counts, rows)
    assert cum_dup == {2: 3, 1: 5, 3: 1}
    assert loc_dup == 4 + 2 + 3 + 1
    assert all_ids == [1, 2, 3]


# --- location_counters ---------------------------------------------------------------


def test_location_counters_full():
    folder_rows = _rows([(1, None), (2, 1)])
    direct_rows = [
        {"folder_id": 1, "total": 100, "cnt": 2},
        {"folder_id": 2, "total": 50, "cnt": 1},
        {"folder_id": None, "total": 10, "cnt": 1},
    ]
    dup_folder_counts = {2: 1, None: 1}
    hidden_rows = [{"folder_id": 2, "cnt": 1}, {"folder_id": None, "cnt": 2}]
    type_rows = [
        {"folder_id": 1, "file_type_high": "image", "cnt": 2},
        {"folder_id": 2, "file_type_high": "image", "cnt": 1},
        {"folder_id": 2, "file_type_high": "text", "cnt": 1},
        {"folder_id": None, "file_type_high": "text", "cnt": 1},
    ]

    folder_params, location_params, cum_dup, loc_dup = location_counters(
        7, direct_rows, dup_folder_counts, hidden_rows, type_rows, folder_rows
    )

    by_fid = {p[0]: p for p in folder_params}
    f2, f1 = by_fid[2], by_fid[1]
    assert f2[1:6] == (7, 1, 50, 1, 1)
    assert f1[1:6] == (7, 3, 150, 1, 1)
    assert json.loads(f1[6]) == {"image": 3, "text": 1}
    assert json.loads(f2[6]) == {"image": 1, "text": 1}

    assert location_params[0] == 7
    assert location_params[1] == 4  # 1+2+1 files
    assert location_params[2] == 160
    assert location_params[3] == 2  # dup at root + dup in folder 2
    assert location_params[4] == 3  # 2 hidden at root + 1 in folder 2
    assert json.loads(location_params[5]) == {"image": 3, "text": 2}

    assert cum_dup == {2: 1, 1: 1}
    assert loc_dup == 2


def test_location_counters_empty_location():
    folder_params, location_params, cum_dup, loc_dup = location_counters(
        3, [], {}, [], [], []
    )
    assert folder_params == []
    assert location_params == (3, 0, 0, 0, 0, "{}")
    assert cum_dup == {} and loc_dup == 0
