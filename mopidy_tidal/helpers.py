import datetime

from tidalapi.exceptions import AbuseDetected, TidalBackoffError, TooManyRequests

#: Raised while TIDAL rate limits or holds off requests. They pass after a while, so
#: callers log them and return an empty result instead of failing the whole operation.
RATE_LIMIT_ERRORS = (TooManyRequests, TidalBackoffError, AbuseDetected)


def to_timestamp(dt):
    if not dt:
        return 0
    if isinstance(dt, str):
        dt = datetime.datetime.fromisoformat(dt)
    if isinstance(dt, datetime.datetime):
        dt = dt.timestamp()
    return int(dt)


def is_available(tidal_item) -> bool:
    """Whether a TIDAL item can be played back.

    Items that don't expose the flag are considered available.
    """
    return bool(getattr(tidal_item, "available", True))
