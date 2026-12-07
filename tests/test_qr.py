"""The terminal QR code used by ``ifetch serve --phone``.

Whether a code actually scans was established outside this suite, by decoding
generated images with an independent reader. These tests pin the structure
that reader depends on and one known-good encoding, so a change that would
break scanning fails here.
"""
import hashlib

from ifetch import qr

LINK = "http://192.168.1.211:8765/?t=kEUyzAmEJJXhJD9BhuESBjqzxSO6GMG2ya6HMP0za9s"


def test_size_grows_with_the_text_and_stops_at_version_5():
    assert len(qr.encode("hi")) == 21
    assert len(qr.encode("x" * 17)) == 21
    assert len(qr.encode("x" * 18)) == 25
    assert len(qr.encode(LINK)) == 33
    assert len(qr.encode("x" * 106)) == 37
    assert qr.encode("x" * 107) is None


def test_length_is_counted_in_bytes_not_characters():
    assert qr.encode("é" * 53) is not None
    assert qr.encode("é" * 54) is None


def test_finder_patterns_and_timing_are_where_readers_look():
    m = qr.encode(LINK)
    n = len(m)
    finder = ["1111111", "1000001", "1011101", "1011101", "1011101", "1000001", "1111111"]
    for top, left in ((0, 0), (0, n - 7), (n - 7, 0)):
        rows = ["".join("1" if m[top + y][left + x] else "0" for x in range(7)) for y in range(7)]
        assert rows == finder
    assert [m[6][x] for x in range(8, n - 8)] == [x % 2 == 0 for x in range(8, n - 8)]
    assert [m[y][6] for y in range(8, n - 8)] == [y % 2 == 0 for y in range(8, n - 8)]
    assert m[n - 8][8] is True


def test_known_good_encoding_does_not_drift():
    m = qr.encode(LINK)
    flat = "".join("1" if cell else "0" for row in m for cell in row)
    assert hashlib.sha256(flat.encode()).hexdigest() == "ed8f6ffb4fa9659effbbbb1cd365a41922c3c9a3a5fb8a4aa54c4fb5f8f874ca"


def test_reed_solomon_matches_the_published_example():
    # ISO/IEC 18004 Annex I: "01234567" at 1-M.
    data = [0x10, 0x20, 0x0C, 0x56, 0x61, 0x80, 0xEC, 0x11, 0xEC, 0x11, 0xEC, 0x11, 0xEC, 0x11, 0xEC, 0x11]
    assert qr._reed_solomon(data, 10) == [0xA5, 0x24, 0xD4, 0xC1, 0xED, 0x36, 0xC7, 0x87, 0x2C, 0x55]


def test_render_has_a_quiet_border_and_optional_colour():
    m = qr.encode("hi")
    plain = qr.render(m, colour=False).split("\n")
    assert len(plain) == (21 + 4 + 1) // 2
    assert all(len(line) == 25 for line in plain)
    assert plain[0].strip() == ""
    assert "\x1b[" not in "".join(plain)
    coloured = qr.render(m, colour=True)
    assert coloured.startswith("\x1b[40;97m") and coloured.endswith("\x1b[0m")
