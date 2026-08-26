#!/usr/bin/env python3
"""Rewrite shell scripts with LF endings.

Files authored on Windows pick up CRLF, which bash in WSL rejects with
"$'\\r': command not found".
"""
from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def main() -> None:
    for path in sorted(ROOT.glob("scripts/*.sh")):
        raw = path.read_bytes()
        fixed = raw.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
        if fixed != raw:
            path.write_bytes(fixed)
            print(f"normalized {path.relative_to(ROOT)}")
        else:
            print(f"already LF  {path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
