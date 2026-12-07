"""A QR code small enough to print in a terminal, with no dependency.

``ifetch serve --phone`` prints a link that has to get from a computer screen
into a phone. Typing forty random characters is not a reasonable thing to ask,
and adding a package just to draw a square is not either, so this encodes the
one case that is needed: a short URL, byte mode, error-correction level L,
QR versions 1 to 5 (up to 106 bytes). Anything longer returns ``None`` and the
caller prints the link on its own.
"""

from __future__ import annotations

from typing import List, Optional

#: version -> (data codewords, error-correction codewords), level L, one block.
_CAPACITY = {1: (19, 7), 2: (34, 10), 3: (55, 15), 4: (80, 20), 5: (108, 26)}

Matrix = List[List[bool]]


def _gf_multiply(x: int, y: int) -> int:
    z = 0
    for i in range(7, -1, -1):
        z = (z << 1) ^ ((z >> 7) * 0x11D)
        z ^= ((y >> i) & 1) * x
    return z


def _reed_solomon(data: List[int], degree: int) -> List[int]:
    divisor = [0] * (degree - 1) + [1]
    root = 1
    for _ in range(degree):
        for j in range(degree):
            divisor[j] = _gf_multiply(divisor[j], root)
            if j + 1 < degree:
                divisor[j] ^= divisor[j + 1]
        root = _gf_multiply(root, 0x02)
    remainder = [0] * degree
    for byte in data:
        factor = byte ^ remainder.pop(0)
        remainder.append(0)
        remainder = [r ^ _gf_multiply(d, factor) for r, d in zip(remainder, divisor)]
    return remainder


def _codewords(payload: bytes, version: int) -> List[int]:
    data_count, ec_count = _CAPACITY[version]
    bits: List[int] = [0, 1, 0, 0]  # byte mode
    bits += [(len(payload) >> i) & 1 for i in range(7, -1, -1)]
    for byte in payload:
        bits += [(byte >> i) & 1 for i in range(7, -1, -1)]
    bits += [0] * min(4, data_count * 8 - len(bits))
    bits += [0] * (-len(bits) % 8)
    data = [int("".join(map(str, bits[i:i + 8])), 2) for i in range(0, len(bits), 8)]
    for pad in (0xEC, 0x11) * data_count:
        if len(data) >= data_count:
            break
        data.append(pad)
    return data + _reed_solomon(data, ec_count)


class _Grid:
    def __init__(self, version: int) -> None:
        self.size = 17 + 4 * version
        self.dark: Matrix = [[False] * self.size for _ in range(self.size)]
        self.fixed: Matrix = [[False] * self.size for _ in range(self.size)]

    def set(self, x: int, y: int, dark: bool) -> None:
        self.dark[y][x] = dark
        self.fixed[y][x] = True

    def draw_fixed_patterns(self, version: int) -> None:
        size = self.size
        for i in range(size):
            self.set(6, i, i % 2 == 0)
            self.set(i, 6, i % 2 == 0)
        for cx, cy in ((3, 3), (size - 4, 3), (3, size - 4)):
            for dy in range(-4, 5):
                for dx in range(-4, 5):
                    x, y = cx + dx, cy + dy
                    if 0 <= x < size and 0 <= y < size:
                        self.set(x, y, max(abs(dx), abs(dy)) not in (2, 4))
        if version >= 2:
            centre = size - 7
            for dy in range(-2, 3):
                for dx in range(-2, 3):
                    self.set(centre + dx, centre + dy, max(abs(dx), abs(dy)) != 1)
        self.draw_format(0)  # reserves the format area before data is placed

    def draw_format(self, mask: int) -> None:
        data = (0b01 << 3) | mask  # 01 = error-correction level L
        remainder = data
        for _ in range(10):
            remainder = (remainder << 1) ^ ((remainder >> 9) * 0x537)
        bits = ((data << 10) | remainder) ^ 0x5412
        size = self.size

        def bit(i: int) -> bool:
            return (bits >> i) & 1 == 1

        for i in range(6):
            self.set(8, i, bit(i))
        self.set(8, 7, bit(6))
        self.set(8, 8, bit(7))
        self.set(7, 8, bit(8))
        for i in range(9, 15):
            self.set(14 - i, 8, bit(i))
        for i in range(8):
            self.set(size - 1 - i, 8, bit(i))
        for i in range(8, 15):
            self.set(8, size - 15 + i, bit(i))
        self.set(8, size - 8, True)

    def place(self, codewords: List[int]) -> None:
        size = self.size
        total = len(codewords) * 8
        i = 0
        right = size - 1
        while right >= 1:
            if right == 6:
                right = 5
            upward = ((right + 1) & 2) == 0
            for vertical in range(size):
                y = size - 1 - vertical if upward else vertical
                for x in (right, right - 1):
                    if not self.fixed[y][x] and i < total:
                        self.dark[y][x] = (codewords[i >> 3] >> (7 - (i & 7))) & 1 == 1
                        i += 1
            right -= 2

    def apply_mask(self, mask: int) -> None:
        rules = (
            lambda x, y: (x + y) % 2 == 0,
            lambda x, y: y % 2 == 0,
            lambda x, y: x % 3 == 0,
            lambda x, y: (x + y) % 3 == 0,
            lambda x, y: (x // 3 + y // 2) % 2 == 0,
            lambda x, y: x * y % 2 + x * y % 3 == 0,
            lambda x, y: (x * y % 2 + x * y % 3) % 2 == 0,
            lambda x, y: ((x + y) % 2 + x * y % 3) % 2 == 0,
        )
        rule = rules[mask]
        for y in range(self.size):
            for x in range(self.size):
                if not self.fixed[y][x] and rule(x, y):
                    self.dark[y][x] = not self.dark[y][x]

    def penalty(self) -> int:
        """Lower is easier to scan: long runs and solid blocks confuse readers."""
        size, dark = self.size, self.dark
        score = 0
        for lines in (dark, [list(column) for column in zip(*dark)]):
            for line in lines:
                run = 1
                for a, b in zip(line, line[1:]):
                    run = run + 1 if a == b else 1
                    if run == 5:
                        score += 3
                    elif run > 5:
                        score += 1
        for y in range(size - 1):
            for x in range(size - 1):
                if dark[y][x] == dark[y][x + 1] == dark[y + 1][x] == dark[y + 1][x + 1]:
                    score += 3
        total = sum(map(sum, dark))
        score += abs(total * 20 // (size * size) - 10) * 10
        return score


def encode(text: str) -> Optional[Matrix]:
    """The QR code for ``text`` as rows of booleans (True = dark), or ``None``
    when it does not fit in the sizes this module draws."""
    payload = text.encode("utf-8")
    version = next((v for v, (data, _) in _CAPACITY.items() if len(payload) <= data - 2), None)
    if version is None:
        return None
    codewords = _codewords(payload, version)
    best: Optional[_Grid] = None
    best_score = 0
    for mask in range(8):
        grid = _Grid(version)
        grid.draw_fixed_patterns(version)
        grid.place(codewords)
        grid.apply_mask(mask)
        grid.draw_format(mask)
        score = grid.penalty()
        if best is None or score < best_score:
            best, best_score = grid, score
    assert best is not None
    return best.dark


def render(matrix: Matrix, colour: bool = True, border: int = 2) -> str:
    """Draw a QR code with half-height blocks, two modules per text row.

    With ``colour`` the code is drawn black-on-white whatever the terminal's
    own colours are, which is what makes it scannable on a dark background.
    """
    size = len(matrix)
    width = size + 2 * border

    def dark(x: int, y: int) -> bool:
        x, y = x - border, y - border
        return 0 <= x < size and 0 <= y < size and matrix[y][x]

    lines = []
    for y in range(0, width, 2):
        row = ""
        for x in range(width):
            top, bottom = dark(x, y), dark(x, y + 1) if y + 1 < width else False
            if colour:
                # Foreground paints the light modules; background is black.
                row += " " if top and bottom else "▄" if top else "▀" if bottom else "█"
            else:
                row += "█" if top and bottom else "▀" if top else "▄" if bottom else " "
        lines.append(f"\x1b[40;97m{row}\x1b[0m" if colour else row)
    return "\n".join(lines)
