# Streaming Anomaly Platform

Real-time market-data pipeline: **Binance public trades → Apache Kafka → tiered anomaly detection → LLM incident summaries → ClickHouse**.

Built to demonstrate Kafka at scale and an AI funnel where only a tiny fraction of events reach an LLM.

## Why this project exists

This repo gives **Kafka + millions of events/day**:

- A **live** firehose: the top 200 USDT pairs on Binance by quote volume, measured at
  **~200–300 trades/sec sustained (~18M events/day)**
- **Kafka** topics, partitions, consumer groups, lag, DLQ, broker restart
- A **3-tier cost funnel** (cheap stats → feature gate → LLM)
- **ClickHouse** analytics + numbers for your CV story

Symbol count is configurable via `SYMBOL_LIMIT` (Binance allows up to 1024 streams per
connection), so throughput can be pushed higher for load tests.

## Architecture

```
Binance WS ──► Producer ──► market.trades.raw (12 partitions, key=symbol)
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
              Tier 1 z-score   ClickHouse sink   AKHQ / lag
              (every event)    (batch insert)
                    │
                    ▼
           market.trades.anomalies
                    │
                    ▼
              Tier 2 volume spike gate (~0.1%)
                    │
                    ▼
           market.trades.flagged
                    │
                    ▼
              Tier 3 LLM summary (~0.001%)
                    │
                    ▼
           market.trades.incidents ──► ClickHouse
```

## Prerequisites

- **WSL2 Ubuntu** (you have Docker + Python there)
- WSL memory raised to **11GB** via `~/.wslconfig` (already written — run `wsl --shutdown` once from PowerShell, then reopen Ubuntu)
- OpenAI or Anthropic API key for tier 3

## Quick start (inside WSL)

```bash
cd /mnt/c/Users/Avishay/projects/streaming-anomaly-platform

make setup
cp .env.example .env   # add OPENAI_API_KEY or ANTHROPIC_API_KEY

make up                # Kafka, Schema Registry, ClickHouse, Grafana, AKHQ
```

Open:

| Service | URL |
|---------|-----|
| AKHQ (Kafka UI) | http://localhost:18080 |
| Kafka (from WSL/host) | `localhost:9092` |
| ClickHouse HTTP | http://localhost:8123 |
| Grafana | http://localhost:3000 (admin/admin) |

Run pipeline (separate terminals):

```bash
make producer    # ingest live trades
make tier1       # z-score on every event
make tier2       # volume spike gate
make tier3       # LLM summaries (needs API key)
make sink        # persist to ClickHouse
```



## License

MIT
