import json
import time


def build_click_event(code: str, user_agent: str | None, client_ip: str | None) -> bytes:
    event = {
        "code": code,
        "ts": time.time(),
        "user_agent": user_agent or "",
        "ip": client_ip or "",
    }
    return json.dumps(event).encode()
