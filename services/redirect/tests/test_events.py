import json

from app.events import build_click_event


def test_build_click_event():
    event = json.loads(build_click_event("abc", "curl/8", "10.0.0.1"))
    assert event["code"] == "abc"
    assert event["user_agent"] == "curl/8"
    assert event["ip"] == "10.0.0.1"
    assert event["ts"] > 0


def test_build_click_event_handles_missing_headers():
    event = json.loads(build_click_event("abc", None, None))
    assert event["user_agent"] == ""
    assert event["ip"] == ""
