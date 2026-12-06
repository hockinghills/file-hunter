"""Path utilities for filesystem string handling.

On Linux, filenames are raw bytes. Python's os.scandir() decodes them
using the surrogateescape error handler — bytes that aren't valid UTF-8
become surrogate code points (U+DC80..U+DCFF). These look like normal
strings but cannot be encoded to UTF-8, which breaks JSON serialisation,
HTTP response encoding, and SQLite TEXT storage.

safe_str() replaces surrogates with U+FFFD (replacement character) so
the string is safe for any output boundary. Use it on every path or
filename that leaves the process. Keep the raw path for actual file
operations (open, stat, hash).
"""

import logging
import os
from datetime import datetime, timezone

# Sentinel timestamps for filesystem mtimes that are out of range for
# SQLite/datetime (pre-1970 epoch negatives, huge values from corrupt
# clocks). Everything downstream stores and sorts strings, so a stable
# floor value keeps those files visible without crashing a scan.
TIMESTAMP_MIN = datetime.min.replace(tzinfo=timezone.utc)
TIMESTAMP_INVALID = "0001-01-01T00:00:00+00:00"


def safe_timestamp(value, label: str = "") -> str:
    """Return an ISO-8601 UTC string for a filesystem timestamp.

    Values outside datetime's representable range clamp to
    TIMESTAMP_INVALID instead of raising OverflowError/OSError.
    """
    try:
        return datetime.fromtimestamp(value, tz=timezone.utc).isoformat()
    except (OverflowError, OSError, ValueError):
        if label:
            logger = logging.getLogger("file_hunter_core")
            logger.warning("safe_timestamp: invalid mtime %r for %s", value, label)
        return TIMESTAMP_INVALID


def safe_str(s: str) -> str:
    """Return a UTF-8 safe copy of a filesystem string."""
    try:
        s.encode("utf-8")
        return s
    except UnicodeEncodeError:
        return s.encode("utf-8", errors="surrogateescape").decode(
            "utf-8", errors="replace"
        )


def safe_path(path: str) -> bytes:
    """Encode a filesystem path to bytes for safe SQLite BLOB storage.

    The raw bytes survive the round-trip through SQLite and can be
    decoded back with os.fsdecode() for file operations.
    """
    return os.fsencode(path)


def norm_inode(ino: int) -> int:
    """Wrap an inode number into the signed 64-bit range SQLite accepts.

    Some filesystems (exFAT via fskit on macOS, several FUSE drivers)
    hand out unsigned 64-bit inode numbers. Anything at or above 2**63
    raises OverflowError on insert, which kills a scan for one file.
    Wrapping is lossless within a filesystem: values stay unique and
    keep their order, which is all the column is used for (file
    identity and inode-ordered reads).
    """
    ino &= (1 << 64) - 1
    return ino - (1 << 64) if ino >= (1 << 63) else ino
