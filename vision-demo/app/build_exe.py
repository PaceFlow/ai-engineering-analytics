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
    """The VCA mark, as in the app's top bar: a round orb in Paceflow's indigo-to-cyan sweep."""
    indigo, lilac, cyan = (46, 45, 191), (129, 140, 248), (103, 232, 249)
    rows = []
    c = (size - 1) / 2
    for y in range(size):
        row = bytearray([0])
        for x in range(size):
            d = math.hypot(x - c, y - c) - (c + 0.5)  # outside > 0
            alpha = max(0.0, min(1.0, 0.5 - d))
            if alpha == 0:
                row += bytes(4)
                continue
            t = (math.atan2(y - c, x - c) / (2 * math.pi) + 0.5 + 0.06) % 1
            a, b, f = (indigo, lilac, t / 0.4) if t < 0.4 else (lilac, cyan, (t - 0.4) / 0.3) if t < 0.7 \
                else (cyan, indigo, (t - 0.7) / 0.3)
            col = [round(a[i] + (b[i] - a[i]) * f) for i in range(3)]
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
        # The command-line program fills the report database (cargo build --release -p vibe-coding-analytics).
        cli = HERE.parent.parent / "target" / "release" / ("vca.exe" if sys.platform.startswith("win") else "vca")
        if cli.is_file():
            args += ["--add-binary", f"{cli}{os.pathsep}cli"]
        else:
            print(f"Warning: {cli} not found, so the reports will need vca installed separately.", file=sys.stderr)
        pyinstaller.run(args)
    finally:
        shutil.rmtree(work, ignore_errors=True)
    out = HERE / "dist" / ("VCA.exe" if sys.platform.startswith("win") else "VCA")
    print(f"\nBuilt {out} ({out.stat().st_size / 1e6:.1f} MB)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
