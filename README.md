# Streaming Anomaly Platform

Real-time market-data pipeline: **Binance public trades → Apache Kafka → tiered anomaly detection → LLM incident summaries → ClickHouse**.

Built to demonstrate Kafka at scale and an AI funnel where only a tiny fraction of events reach an LLM.

## Why this project exists

Interviewers ask about **Kafka + millions of events/day**. This repo gives you:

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

After a few minutes:

```bash
make throughput  # funnel stats for README / interviews
```

## Interview talking points

### Map Kinesis → Kafka

| Kinesis (your Prisma work) | Kafka (this project) |
|----------------------------|----------------------|
| Shard | Partition |
| Sequence number | Offset |
| Enhanced fan-out / polling | Consumer group + rebalance |
| Checkpoint (DynamoDB / app) | `__consumer_offsets` |
| Resharding | Add partitions + key design |

### Scale story

> "At Prisma we processed ~1TB/day per machine at the edge with Kinesis and streaming Lambdas. In this lab I ingest Binance's top 200 trading pairs into Kafka — about 18M trades/day — across 12 partitions keyed by symbol, so hot symbols like BTCUSDT create real partition skew. Tier-1 runs on 100% of events; the LLM tier runs on &lt;0.01% with rate limiting and a DLQ, because you can't call an LLM per event."

### Reliability drills

```bash
make chaos-restart   # kill broker, watch lag recover
```

Document: lag spike duration, whether consumers needed replay, idempotent writes.

## Week plan

| Day | Goal |
|-----|------|
| 1 | `make up`, producer running, AKHQ showing throughput |
| 2 | Tier 1 + sink + first ClickHouse rows |
| 3 | Tier 2/3 + funnel metrics |
| 4 | Tune thresholds; screenshot Grafana/AKHQ |
| 5 | Chaos + offset replay experiment |
| 6 | README numbers + CV bullet |
| 7 | Buffer / polish |

## Suggested CV bullet

> Built a Kafka-based real-time anomaly triage platform ingesting ~18M market trades/day from Binance across 12 partitions; designed a 3-tier AI funnel (streaming z-score → volume gate → LLM incident summaries) with ClickHouse analytics, consumer lag observability, and broker-failure recovery drills.

## License

MIT
