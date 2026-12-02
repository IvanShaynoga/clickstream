import json
from datetime import date

from app.aggregate import aggregate


def ev(code: str, ts: float) -> bytes:
    return json.dumps({"code": code, "ts": ts}).encode()


def test_aggregate_groups_by_code_and_day():
    day1 = 1_700_000_000  # 2023-11-14 UTC
    day2 = day1 + 86_400
    counts, bad = aggregate([ev("a", day1), ev("a", day1 + 5), ev("a", day2), ev("b", day1)])
    assert bad == 0
    assert counts[("a", date(2023, 11, 14))] == 2
    assert counts[("a", date(2023, 11, 15))] == 1
    assert counts[("b", date(2023, 11, 14))] == 1


def test_aggregate_skips_malformed():
    counts, bad = aggregate([b"not json", json.dumps({"code": "a"}).encode(), ev("a", 1_700_000_000)])
    assert bad == 2
    assert sum(counts.values()) == 1
