#!/usr/bin/env python3
"""Print funnel stats from ClickHouse — use in README and interviews."""
from __future__ import annotations

import os

import clickhouse_connect
from dotenv import load_dotenv

load_dotenv()


def main() -> None:
    client = clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        database=os.getenv("CLICKHOUSE_DATABASE", "market"),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "clickhouse123"),
    )

    raw_n = client.query("SELECT count() FROM trades_raw").result_rows[0][0]
    anom_n = client.query("SELECT count() FROM anomalies").result_rows[0][0]
    inc_n = client.query("SELECT count() FROM incidents").result_rows[0][0]

    print("=== Pipeline funnel (ClickHouse) ===")
    print(f"Tier 0 raw trades:     {raw_n:>12,}")
    print(f"Tier 1 anomalies:      {anom_n:>12,}  ({100 * anom_n / max(raw_n, 1):.4f}%)")
    print(f"Tier 3 LLM incidents:  {inc_n:>12,}  ({100 * inc_n / max(raw_n, 1):.6f}%)")

    if inc_n:
        avg_latency = client.query("SELECT avg(llm_latency_ms) FROM incidents").result_rows[0][0]
        print(f"Avg LLM latency (ms):  {avg_latency:.0f}")


if __name__ == "__main__":
    main()
