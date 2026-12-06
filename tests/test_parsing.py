import pytest

from file_hunter.core import (
    BadRequest,
    NotFound,
    ProgressTracker,
    parse_bool,
    parse_float,
    parse_int,
    parse_int_array,
    parse_node_id,
    parse_str,
    parse_str_array,
    parse_tag_input,
    read_body,
)

# --- parse_int ---------------------------------------------------------------


def test_parse_int_basic():
    assert parse_int("42", "n") == 42
    assert parse_int(" 7 ", "n") == 7
    assert parse_int(9, "n") == 9


def test_parse_int_missing():
    with pytest.raises(BadRequest):
        parse_int(None, "n")
    with pytest.raises(BadRequest):
        parse_int("", "n")
    with pytest.raises(BadRequest):
        parse_int("  ", "n")


def test_parse_int_default():
    assert parse_int(None, "n", 5) == 5
    assert parse_int("", "n", 5) == 5


def test_parse_int_rejects_non_whole():
    for bad in ("3.5", "abc", "1e3", "12px"):
        with pytest.raises(BadRequest):
            parse_int(bad, "n")


def test_parse_int_prefix_stripped():
    assert parse_int("loc-12", "n", prefix="loc-") == 12
    assert parse_int("12", "n", prefix="loc-") == 12


def test_parse_int_minimum():
    assert parse_int("3", "n", minimum=3) == 3
    with pytest.raises(BadRequest):
        parse_int("2", "n", minimum=3)


# --- parse_float -------------------------------------------------------------


def test_parse_float():
    assert parse_float("1.5", "n") == 1.5
    assert parse_float(" 2 ", "n") == 2.0
    assert parse_float(-0.25, "n") == -0.25


def test_parse_float_missing_and_default():
    with pytest.raises(BadRequest):
        parse_float(None, "n")
    assert parse_float(None, "n", 1.25) == 1.25
    assert parse_float("", "n", 1.25) == 1.25


def test_parse_float_rejects_bad_and_non_finite():
    with pytest.raises(BadRequest):
        parse_float("abc", "n")
    with pytest.raises(BadRequest):
        parse_float(float("inf"), "n")
    with pytest.raises(BadRequest):
        parse_float(float("nan"), "n")


# --- parse_str ---------------------------------------------------------------


def test_parse_str():
    assert parse_str("hi", "n") == "hi"
    assert parse_str(None, "n") == ""
    assert parse_str(None, "n", "fallback") == "fallback"
    with pytest.raises(BadRequest):
        parse_str(123, "n")


# --- parse_bool ---------------------------------------------------------------


def test_parse_bool():
    assert parse_bool(True, "n") is True
    assert parse_bool(False, "n") is False
    assert parse_bool(None, "n") is False
    assert parse_bool(None, "n", True) is True
    for bad in ("true", 1, 0):
        with pytest.raises(BadRequest):
            parse_bool(bad, "n")


# --- parse_node_id ------------------------------------------------------------


def test_parse_node_id():
    assert parse_node_id("loc-3", "n") == "loc-3"
    assert parse_node_id(" fld-42 ", "n") == "fld-42"
    assert parse_node_id(None, "n", "loc-1") == "loc-1"
    assert parse_node_id("", "n", "loc-1") == "loc-1"


def test_parse_node_id_rejects():
    with pytest.raises(BadRequest):
        parse_node_id(None, "n")
    for bad in ("3", "loc-", "user-4", "loc-abc", "LOC-1", "loc-1x"):
        with pytest.raises(BadRequest):
            parse_node_id(bad, "n")
    with pytest.raises(BadRequest):
        parse_node_id(7, "n")


# --- arrays -------------------------------------------------------------------


def test_parse_int_array():
    assert parse_int_array([1, "2", 3], "n") == [1, 2, 3]
    assert parse_int_array(None, "n") == []
    assert parse_int_array(None, "n", [7]) == [7]
    with pytest.raises(BadRequest):
        parse_int_array("1,2", "n")
    with pytest.raises(BadRequest):
        parse_int_array([1, True], "n")  # bools rejected
    with pytest.raises(BadRequest):
        parse_int_array([1, "x"], "n")


def test_parse_str_array():
    assert parse_str_array(["a", "b"], "n") == ["a", "b"]
    assert parse_str_array(None, "n") == []
    assert parse_str_array(None, "n", ["z"]) == ["z"]
    with pytest.raises(BadRequest):
        parse_str_array("a,b", "n")
    with pytest.raises(BadRequest):
        parse_str_array(["a", 1], "n")


def test_parse_tag_input():
    assert parse_tag_input("a, b", "n") == "a, b"
    assert parse_tag_input(["a", "b"], "n") == ["a", "b"]
    assert parse_tag_input(None, "n") is None


# --- read_body ----------------------------------------------------------------


class _FakeRequest:
    def __init__(self, payload):
        self._payload = payload

    async def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


async def test_read_body_ok():
    assert await read_body(_FakeRequest({"a": 1})) == {"a": 1}


async def test_read_body_rejects_non_json_and_non_object():
    with pytest.raises(BadRequest):
        await read_body(_FakeRequest(ValueError("nope")))
    with pytest.raises(BadRequest):
        await read_body(_FakeRequest([1, 2]))


# --- error classes ------------------------------------------------------------


def test_error_status_codes():
    assert BadRequest("x").status == 400
    assert NotFound("x").status == 404


# --- ProgressTracker -----------------------------------------------------------


def test_progress_tracker_defaults_and_reset():
    t = ProgressTracker(done=0, total=10)
    assert t["status"] == "idle"
    assert t["error"] is None
    assert t["done"] == 0 and t["total"] == 10
    t.update(status="running", done=5, error="boom")
    t.reset()
    assert t["status"] == "idle"
    assert t["error"] is None
    assert t["done"] == 0
    assert t["total"] == 10


def test_progress_tracker_snapshot_and_is_running():
    t = ProgressTracker()
    snap = t.snapshot()
    assert isinstance(snap, dict) and snap is not t
    t["status"] = "running"
    assert t.is_running is True
    for status in ("idle", "complete", "error"):
        t["status"] = status
        assert t.is_running is False
