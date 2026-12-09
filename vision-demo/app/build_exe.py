"""Build VCA as one program that runs without Python, git clone or a terminal.

The result (dist/VCA.exe on Windows, dist/VCA on macOS and Linux) starts the local
server and opens VCA in the browser when double-clicked. Build it on each operating
system you want a download for; PyInstaller can't cross-compile.

    python -m pip install pyinstaller
    python vision-demo/app/build_exe.py
"""

from __future__ import annotations

import math
import os
import shutil
import struct
import sys
import tempfile
import zlib
from pathlib import Path

HERE = Path(__file__).resolve().parent


def png(size: int) -> bytes:
    """The VCA mark: a rounded tile in a violet-to-orange sweep with a white centre."""
    violet, lilac, orange = (110, 86, 207), (185, 169, 255), (217, 119, 87)
    r_out = size * 0.22
    rows = []
    c = (size - 1) / 2
    for y in range(size):
        row = bytearray([0])
        for x in range(size):
            dx, dy = abs(x - c), abs(y - c)
            # rounded-square distance (outside > 0)
            qx, qy = max(dx - (c - r_out), 0), max(dy - (c - r_out), 0)
            d = math.hypot(qx, qy) - r_out if (qx or qy) else max(dx, dy) - c
            alpha = max(0.0, min(1.0, 0.5 - d))
            if alpha == 0:
                row += bytes(4)
                continue
            t = (math.atan2(y - c, x - c) / (2 * math.pi) + 0.5 + 0.08) % 1
            a, b, f = (violet, lilac, t / 0.4) if t < 0.4 else (lilac, orange, (t - 0.4) / 0.35) if t < 0.75 \
                else (orange, violet, (t - 0.75) / 0.25)
            col = [round(a[i] + (b[i] - a[i]) * f) for i in range(3)]
            # white centre tile, softened on its edge
            hole = max(0.0, min(1.0, (c * 0.36 - max(dx, dy)) + 0.5))
            col = [round(v + (255 - v) * hole) for v in col]
            row += bytes(col + [round(alpha * 255)])
        rows.append(bytes(row))

    def chunk(kind: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data) & 0xFFFFFFFF)

    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", size, size, 8, 6, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(b"".join(rows), 9)) + chunk(b"IEND", b""))


def ico(path: Path) -> None:
    images = [png(s) for s in (16, 32, 48, 256)]
    head = struct.pack("<HHH", 0, 1, len(images))
    offset, entries = 6 + 16 * len(images), b""
    for s, img in zip((16, 32, 48, 256), images):
        entries += struct.pack("<BBBBHHII", s % 256, s % 256, 0, 0, 1, 32, len(img), offset)
        offset += len(img)
    path.write_bytes(head + entries + b"".join(images))


def main() -> int:
    try:
        import PyInstaller.__main__ as pyinstaller
    except ImportError:
        print("PyInstaller isn't installed. Run: python -m pip install pyinstaller", file=sys.stderr)
        return 1
    work = Path(tempfile.mkdtemp(prefix="vca-build-"))
    try:
        icon = work / "vca.ico"
        ico(icon)
        args = [str(HERE / "server.py"), "--onefile", "--console", "--name", "VCA", "--noconfirm", "--clean",
                "--paths", str(HERE.parent),  # extract.py
                "--add-data", f"{HERE / 'web'}{os.pathsep}web",
                "--distpath", str(HERE / "dist"), "--workpath", str(work / "build"), "--specpath", str(work)]
        if sys.platform.startswith("win"):
            args += ["--icon", str(icon)]
        pyinstaller.run(args)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    out = HERE / "dist" / ("VCA.exe" if sys.platform.startswith("win") else "VCA")
    print(f"\nBuilt {out} ({out.stat().st_size / 1e6:.1f} MB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
