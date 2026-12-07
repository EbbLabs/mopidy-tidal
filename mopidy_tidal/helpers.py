import datetime

from tidalapi.exceptions import AbuseDetected, TidalBackoffError, TooManyRequests

#: Raised while TIDAL rate limits or holds off requests. They pass after a while, so
#: callers log them and return an empty result instead of failing the whole operation.
RATE_LIMIT_ERRORS = (TooManyRequests, TidalBackoffError, AbuseDetected)

#: Artist id used in the URI of a track that TIDAL returns without any artist. Only
#: the album and track ids of a track URI are ever read back.
UNKNOWN_ARTIST_ID = "0"


def track_uri(tidal_track) -> str:
    artist_id = tidal_track.artist.id if tidal_track.artist else UNKNOWN_ARTIST_ID
    return f"tidal:track:{artist_id}:{tidal_track.album.id}:{tidal_track.id}"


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
