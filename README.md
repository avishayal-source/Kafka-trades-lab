# Kafka Trades Lab

A local streaming lab that ingests live Binance market trades into Apache Kafka, scores them in real time, and persists results to ClickHouse.

The design question is operational: how do you process millions of events per day when an LLM cannot sit on the hot path? The answer here is a **cost funnel** — every trade gets a cheap statistical check; only a thin slice of survivors is gated further; a tiny remainder is summarized by an LLM.

Measured on the top 200 USDT pairs by quote volume, the producer typically sustains **~150–300 trades/sec** (~13–26 million events/day). `SYMBOL_LIMIT` (up to 1024 streams per Binance connection) controls how wide the firehose is.

---

## Architecture

```
                    ┌─────────────────────────────────────────────────────────┐
                    │                     Binance public API                    │
                    │         REST (top symbols) + WebSocket @trade streams     │
                    └────────────────────────────┬────────────────────────────┘
                                                 │
                                                 ▼
                                      Kafka producer
                                      key = symbol
                                                 │
                                                 ▼
                           market.trades.raw   (12 partitions)
                                                 │
                    ┌────────────────────────────┼────────────────────────────┐
                    │                            │                            │
                    ▼                            ▼                            ▼
            Tier 1 detector              ClickHouse sink                 AKHQ / Grafana
            rolling z-score              batch insert                    lag & topics
            (100% of events)             (raw / anomalies /
                    │                     incidents)
                    ▼
         market.trades.anomalies   (6 partitions)
                    │
                    ▼
            Tier 2 feature gate
            volume spike in 60s window
                    │
                    ▼
          market.trades.flagged    (3 partitions)
                    │
                    ▼
            Tier 3 LLM summarizer
            rate-limited; failures → DLQ
                    │
                    ▼
         market.trades.incidents   (1 partition)
                    │
                    ▼
                  ClickHouse   (market.trades_raw / anomalies / incidents)
```

| Topic | Partitions | Role |
|-------|------------|------|
| `market.trades.raw` | 12 | Every ingested trade, keyed by symbol |
| `market.trades.anomalies` | 6 | Trades whose price z-score exceeds the threshold |
| `market.trades.flagged` | 3 | Windows that also show a volume spike |
| `market.trades.incidents` | 1 | LLM-written operator summaries |
| `market.trades.dlq` | 3 | Rate-limited or failed LLM calls |

Partitioning by symbol produces **hot partitions** (BTCUSDT / ETHUSDT dwarf the rest). That skew is intentional: it is the same key-design problem you get in production event streams.

---

## Processing funnel

| Tier | Consumer group | Cost | What it does |
|------|----------------|------|----------------|
| 1 | `tier1-zscore` | microseconds / event | Rolling mean/std per symbol; emit if \|z\| ≥ threshold (default 3.5 over a 100-trade window) |
| 2 | `tier2-features` | cheap / anomaly | Keep a 60s window; flag if ≥3 anomalies **and** volume ratio ≥ 2.5× |
| 3 | `tier3-llm` | API call | Summarize the window for an operator; max 10 calls/min; overflow and errors go to the DLQ |
| Sink | `clickhouse-sink` | batched HTTP | Persist raw trades, anomalies, and incidents |

Default thresholds are conservative. To see more of the funnel in a short run, lower `ZSCORE_THRESHOLD` (e.g. `2.0`) and/or `ZSCORE_WINDOW` (e.g. `50`) in `.env`, and optionally reduce `MIN_ANOMALIES_TO_FLAG` / `VOLUME_SPIKE_RATIO` in `src/consumers/tier2_features.py`.

---

## What this lab teaches

- **Kafka as a log, not a queue.** Topics, partitions, consumer groups, offsets, lag, and rebalance after a broker restart.
- **Producer reliability.** Idempotent producer, `acks=all`, lz4 batching, keys that drive partition assignment.
- **Listener topology.** Dual advertised listeners (`kafka:29092` for containers, `localhost:9092` for host processes) so UIs and Python clients both work.
- **Durable logs.** Broker `log.dirs` on a Docker volume; topics survive container recreate.
- **Cost-aware AI on a stream.** You cannot call an LLM per event; you filter first, then spend.
- **Observability.** AKHQ for topics and lag; ClickHouse for funnel counts; Grafana provisioned against ClickHouse.

A broker-kill drill is included (`make chaos-restart`). With the pipeline running, lag on consumer groups spikes, then drains as clients reconnect.

---

## Stack

| Layer | Technology |
|-------|------------|
| Ingest | Binance REST + WebSocket, Python, `websockets`, `httpx` |
| Messaging | Apache Kafka 3.9 (KRaft, single node), Confluent Schema Registry |
| Processing | Python consumers (`confluent-kafka`, NumPy) |
| LLM | OpenAI or Anthropic (pluggable) |
| Storage | ClickHouse 24.12 |
| Ops UI | AKHQ, Grafana 11 |
| Runtime | Docker Compose, Make, Python 3.10+ |

---

## Prerequisites

- Docker Engine with Compose (this repo is typically run from **WSL2 Ubuntu** on Windows)
- Python 3.10+
- ~4–5 GB RAM for the Compose stack (Kafka heap is capped at 384 MB)
- An OpenAI or Anthropic API key **only if** you run Tier 3

On WSL2, give the VM enough memory (e.g. `memory=11GB` in `~/.wslconfig`) so Kafka, ClickHouse, and Grafana fit together.

---

## Install and run

From the repository root (WSL or Linux):

```bash
make setup                 # venv, deps, copy .env.example → .env
```

Edit `.env`:

- Set `CLICKHOUSE_PASSWORD=clickhouse123` (matches Compose)
- For Tier 3, set `OPENAI_API_KEY` or `ANTHROPIC_API_KEY` and `LLM_PROVIDER`

Bring up infrastructure:

```bash
make up                    # Kafka, Schema Registry, ClickHouse, Grafana, AKHQ
make topics                # create pipeline topics if missing
make schema                # create ClickHouse tables if missing
```

Start the pipeline in **five terminals**:

```bash
make producer              # Binance → Kafka
make tier1                 # z-score on every event
make tier2                 # volume-spike gate
make tier3                 # LLM summaries
make sink                  # Kafka → ClickHouse
```

A healthy producer prints `throughput` every ~10 seconds (`eps` and a projected events/day). The sink logs `sink_throughput` as batches land.

### UIs

| Service | URL |
|---------|-----|
| AKHQ (topics, partitions, consumer lag) | http://localhost:18080 |
| Grafana | http://localhost:3000 (`admin` / `admin`) |
| ClickHouse HTTP | http://localhost:8123 |
| Kafka (host clients) | `localhost:9092` |
| Schema Registry | http://localhost:8081 |

In AKHQ: **Topics** should list the five `market.trades.*` topics. **Consumer Groups** should show `tier1-zscore`, `tier2-features`, `tier3-llm`, and `clickhouse-sink` with per-partition lag. Under `market.trades.raw` → **Partitions**, hot symbols occupy a few partitions.

### Funnel stats

```bash
make throughput
```

Prints counts and percentages for raw trades, anomalies, and LLM incidents from ClickHouse.

### Reliability drill

```bash
make chaos-restart         # restart the Kafka container; watch lag recover in AKHQ
```

### Tear down

```bash
make down
```

Volumes persist by default. Recreating Kafka without wiping volumes keeps topics and offsets.

---

## Project layout

```
docker/                 Compose stack, ClickHouse DDL, Grafana datasource
src/producer/           Binance WebSocket → Kafka
src/consumers/          Tier 1 / 2 / 3
src/sink/               ClickHouse writer
src/common/             Config and Kafka helpers
scripts/                Topics, schema, throughput, chaos, line-ending normalize
```

---

## License

MIT
