from __future__ import annotations

import json
import signal
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any

import numpy as np
import structlog

from src.common.config import settings
from src.common.kafka_utils import make_consumer, make_producer, poll_loop_stats, produce_json

log = structlog.get_logger()


@dataclass
class SymbolState:
    prices: deque[float]

    def zscore(self, price: float, window: int) -> tuple[float, float, float]:
        if len(self.prices) < window:
            return 0.0, price, 0.0
        arr = np.array(self.prices, dtype=np.float64)
        mean = float(arr.mean())
        std = float(arr.std(ddof=1)) or 1e-9
        return (price - mean) / std, mean, std


def run_tier1() -> None:
    consumer = make_consumer("tier1-zscore", [settings.topic_raw])
    producer = make_producer(client_id="tier1-detector")
    states: dict[str, SymbolState] = defaultdict(lambda: SymbolState(deque(maxlen=settings.zscore_window)))
    stop = False

    def _handle_sig(*_: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    count = 0
    anomalies = 0
    start = time.time()

    while not stop:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.warning("consumer_error", error=str(msg.error()))
            continue

        trade = json.loads(msg.value().decode("utf-8"))
        symbol = trade["symbol"]
        price = float(trade["price"])
        state = states[symbol]
        z, mean, std = state.zscore(price, settings.zscore_window)
        state.prices.append(price)

        if abs(z) >= settings.zscore_threshold and len(state.prices) >= settings.zscore_window:
            anomaly = {
                **trade,
                "zscore": round(z, 4),
                "rolling_mean": round(mean, 8),
                "rolling_std": round(std, 8),
                "tier": 1,
                "detected_at": time.time(),
            }
            produce_json(producer, settings.topic_anomalies, symbol, anomaly)
            anomalies += 1

        count += 1
        producer.poll(0)
        if count % 500 == 0:
            consumer.commit(asynchronous=False)
        poll_loop_stats(count, start, "tier1")

    consumer.close()
    producer.flush(10)
    log.info("tier1_stopped", processed=count, anomalies=anomalies)


def main() -> None:
    structlog.configure(processors=[structlog.processors.TimeStamper(fmt="iso"), structlog.dev.ConsoleRenderer()])
    run_tier1()


if __name__ == "__main__":
    main()
