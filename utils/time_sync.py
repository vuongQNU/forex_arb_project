"""Time helpers. All timestamps in the system are UTC seconds (float) unless suffixed _ns."""
import time
from datetime import datetime, timezone
from typing import Optional


def now_utc_seconds() -> float:
    return time.time()


def now_utc_ns() -> int:
    return time.time_ns()


def to_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="milliseconds")


def check_ntp(
    server: str = "pool.ntp.org",
    tolerance_sec: float = 0.5,
) -> tuple[bool, Optional[float]]:
    """Returns (ok, offset_seconds).

    offset_seconds is how far our clock is from NTP (positive = clock ahead).
    Returns (False, None) when the NTP server is unreachable — caller should
    warn but not block, since we cannot confirm the actual offset.
    Returns (False, offset) when reachable but offset > tolerance_sec — caller
    should block startup because measurements will be wrong.
    """
    try:
        import ntplib
        c = ntplib.NTPClient()
        r = c.request(server, version=3, timeout=2.0)
        offset: float = r.offset
        return (abs(offset) <= tolerance_sec, offset)
    except Exception:
        return (False, None)
