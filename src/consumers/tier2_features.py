from __future__ import annotations

import json
import signal
import time
from collections import defaultdict, deque
from typing import Any

import structlog

from src.common.config import settings
from src.common.kafka_utils import make_consumer, make_producer, produce_json

log = structlog.get_logger()

WINDOW_SECONDS = 60
MIN_ANOMALIES_TO_FLAG = 3
VOLUME_SPIKE_RATIO = 2.5


def run_tier2() -> None:
    consumer = make_consumer("tier2-features", [settings.topic_anomalies])
    producer = make_producer(client_id="tier2-features")
    recent_by_symbol: dict[str, deque[dict[str, Any]]] = defaultdict(deque)
    stop = False

    def _handle_sig(*_: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    flagged = 0

    while not stop:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue

        anomaly = json.loads(msg.value().decode("utf-8"))
        symbol = anomaly["symbol"]
        now = time.time()
        window = recent_by_symbol[symbol]
        window.append(anomaly)
        while window and now - window[0].get("detected_at", now) > WINDOW_SECONDS:
            window.popleft()

        if len(window) < MIN_ANOMALIES_TO_FLAG:
            consumer.commit(message=msg)
            continue

        qty_sum = sum(float(a["quantity"]) for a in window)
        baseline = sum(float(a["quantity"]) for a in list(window)[:-1]) / max(len(window) - 1, 1)
        volume_ratio = qty_sum / max(baseline, 1e-9)

        if volume_ratio >= VOLUME_SPIKE_RATIO:
            flagged_event = {
                "symbol": symbol,
                "tier": 2,
                "anomaly_count": len(window),
                "volume_ratio": round(volume_ratio, 3),
                "window_start": window[0]["event_time"],
                "window_end": anomaly["event_time"],
                "sample_anomalies": window[-5:],
                "flagged_at": now,
            }
            produce_json(producer, settings.topic_flagged, symbol, flagged_event)
            flagged += 1
            recent_by_symbol[symbol].clear()

        producer.poll(0)
        consumer.commit(message=msg)

    consumer.close()
    producer.flush(10)
    log.info("tier2_stopped", flagged=flagged)


def main() -> None:
    structlog.configure(processors=[structlog.processors.TimeStamper(fmt="iso"), structlog.dev.ConsoleRenderer()])
    run_tier2()


if __name__ == "__main__":
    main()
