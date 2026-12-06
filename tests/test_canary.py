"""Canary for the conftest isolation machinery.

Proves the suite resolves its databases inside the tmp dir and never
touches the real ./data.
"""

from pathlib import Path

from file_hunter.sqlite_store import catalog_path


def test_catalog_path_inside_tmp():
    p = catalog_path("data/file_hunter.db")
    assert "fh-conftest-" in str(p) or "fh-test" in str(p), (
        f"catalog_path() leaked outside tmp: {p}"
    )
    assert Path("/filehunter/data") not in p.parents


def test_real_db_untouched():
    real = Path(__file__).resolve().parent.parent / "data" / "file_hunter.db"
    assert real.exists(), "real ./data/file_hunter.db vanished — do not recreate it"

