from datetime import datetime, timedelta, timezone
import os
try:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
except Exception:
    ZoneInfo = None
    ZoneInfoNotFoundError = Exception

_DEF_TZ = os.getenv("API_TIMEZONE", "America/Guayaquil")

def _get_tz():
    if ZoneInfo:
        try:
            return ZoneInfo(_DEF_TZ)
        except ZoneInfoNotFoundError:
            pass
    # Fallback Ecuador -05:00 sin DST
    return timezone(-timedelta(hours=5))

_TZ = _get_tz()

def now_local_iso() -> str:
    """
    Devuelve fecha/hora local en ISO-8601 con milisegundos.
    """
    return datetime.now(_TZ).isoformat(timespec="milliseconds")
