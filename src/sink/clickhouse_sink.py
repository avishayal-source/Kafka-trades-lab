from __future__ import annotations

import json
import signal
import time
from datetime import datetime
from typing import Any

import clickhouse_connect
import structlog

from src.common.config import settings
from src.common.kafka_utils import make_consumer

log = structlog.get_logger()


def _parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def run_sink() -> None:
    consumer = make_consumer(
        "clickhouse-sink",
        [settings.topic_raw, settings.topic_anomalies, settings.topic_incidents],
    )
    client = clickhouse_connect.get_client(
        host=settings.clickhouse_host,
        port=settings.clickhouse_port,
        database=settings.clickhouse_database,
        username=settings.clickhouse_user,
        password=settings.clickhouse_password,
    )

    stop = False

    def _handle_sig(*_: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    raw_batch: list[list[Any]] = []
    anomaly_batch: list[list[Any]] = []
    incident_batch: list[list[Any]] = []
    count = 0
    start = time.time()

    def flush() -> None:
        nonlocal raw_batch, anomaly_batch, incident_batch
        if raw_batch:
            client.insert(
                "trades_raw",
                raw_batch,
                column_names=[
                    "event_time",
                    "symbol",
                    "trade_id",
                    "price",
                    "quantity",
                    "is_buyer_maker",
                    "partition",
                    "offset",
                ],
            )
            raw_batch = []
        if anomaly_batch:
            client.insert(
                "anomalies",
                anomaly_batch,
                column_names=[
                    "event_time",
                    "symbol",
                    "trade_id",
                    "price",
                    "quantity",
                    "zscore",
                    "rolling_mean",
                    "rolling_std",
                ],
            )
            anomaly_batch = []
        if incident_batch:
            client.insert(
                "incidents",
                incident_batch,
                column_names=[
                    "incident_id",
                    "window_start",
                    "window_end",
                    "symbols",
                    "anomaly_count",
                    "summary",
                    "severity",
                    "llm_model",
                    "llm_latency_ms",
                ],
            )
            incident_batch = []

    while not stop:
        msg = consumer.poll(1.0)
        if msg is None:
            if len(raw_batch) + len(anomaly_batch) + len(incident_batch) > 0:
                flush()
            continue
        if msg.error():
            continue

        payload = json.loads(msg.value().decode("utf-8"))
        topic = msg.topic()

        if topic == settings.topic_raw:
            raw_batch.append(
                [
                    _parse_ts(payload["event_time"]),
                    payload["symbol"],
                    int(payload["trade_id"]),
                    float(payload["price"]),
                    float(payload["quantity"]),
                    int(payload["is_buyer_maker"]),
                    msg.partition(),
                    msg.offset(),
                ]
            )
        elif topic == settings.topic_anomalies:
            anomaly_batch.append(
                [
                    _parse_ts(payload["event_time"]),
                    payload["symbol"],
                    int(payload["trade_id"]),
                    float(payload["price"]),
                    float(payload["quantity"]),
                    float(payload["zscore"]),
                    float(payload["rolling_mean"]),
                    float(payload["rolling_std"]),
                ]
            )
        elif topic == settings.topic_incidents:
            incident_batch.append(
                [
                    payload["incident_id"],
                    _parse_ts(payload["window_start"]),
                    _parse_ts(payload["window_end"]),
                    payload["symbols"],
                    int(payload["anomaly_count"]),
                    payload["summary"],
                    payload.get("severity", "medium"),
                    payload["llm_model"],
                    int(payload["llm_latency_ms"]),
                ]
            )

        count += 1
        if count % 1000 == 0:
            flush()
            consumer.commit(asynchronous=False)
            elapsed = max(time.time() - start, 1e-6)
            log.info("sink_throughput", events=count, eps=round(count / elapsed, 1))

    flush()
    consumer.close()
    log.info("sink_stopped", total=count)


def main() -> None:
    structlog.configure(processors=[structlog.processors.TimeStamper(fmt="iso"), structlog.dev.ConsoleRenderer()])
    run_sink()


if __name__ == "__main__":
    main()
