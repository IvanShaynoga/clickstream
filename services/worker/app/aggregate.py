import json
import logging
from collections import Counter
from datetime import date, datetime, timezone

log = logging.getLogger("worker.aggregate")


def aggregate(raw_events: list[bytes]) -> tuple[Counter, int]:
    """Сворачивает пачку событий в счётчики (code, day) -> count.

    Возвращает счётчики и число битых событий, которые были пропущены.
    """
    counts: Counter[tuple[str, date]] = Counter()
    bad = 0
    for raw in raw_events:
        try:
            event = json.loads(raw)
            day = datetime.fromtimestamp(float(event["ts"]), tz=timezone.utc).date()
            counts[(str(event["code"]), day)] += 1
        except (ValueError, KeyError, TypeError):
            bad += 1
            log.warning("skipping malformed event: %r", raw[:200])
    return counts, bad
