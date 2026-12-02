from app.codes import ALPHABET, generate_code, is_valid_code


def test_generate_code_length_and_alphabet():
    code = generate_code(7)
    assert len(code) == 7
    assert all(c in ALPHABET for c in code)


def test_codes_are_random():
    assert len({generate_code(7) for _ in range(1000)}) == 1000


def test_is_valid_code():
    assert is_valid_code("abc123X")
    assert not is_valid_code("")
    assert not is_valid_code("bad/code")
    assert not is_valid_code("x" * 33)
