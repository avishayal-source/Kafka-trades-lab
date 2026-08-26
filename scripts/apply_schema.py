#!/usr/bin/env python3
"""Apply docker/clickhouse/init.sql. Safe to re-run; all statements are IF NOT EXISTS."""
from __future__ import annotations

import os
from pathlib import Path

import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "docker" / "clickhouse" / "init.sql"


def main() -> None:
    client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "clickhouse123"),
    )

    statements = [s.strip() for s in SCHEMA_PATH.read_text().split(";") if s.strip()]
    for statement in statements:
        client.command(statement)
        first_line = statement.splitlines()[0]
        print(f"applied: {first_line}")

    tables = client.query("SHOW TABLES FROM market").result_rows
    print("market tables:", [row[0] for row in tables])


if __name__ == "__main__":
    main()
