import secrets
import string

ALPHABET = string.ascii_letters + string.digits


def generate_code(length: int) -> str:
    return "".join(secrets.choice(ALPHABET) for _ in range(length))


def is_valid_code(code: str) -> bool:
    return 1 <= len(code) <= 32 and all(c in ALPHABET for c in code)
