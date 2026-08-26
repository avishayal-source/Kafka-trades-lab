from __future__ import annotations

import asyncio
import json
import signal
import time
from datetime import datetime, timezone
from typing import Any

import httpx
import structlog
import websockets

from src.common.config import settings
from src.common.kafka_utils import ensure_topics, make_producer, produce_json

log = structlog.get_logger()

BINANCE_REST = "https://api.binance.com/api/v3/ticker/24hr"
BINANCE_WS = "wss://stream.binance.com:9443/stream"

# Binance caps a connection at 1024 streams and throttles inbound control
# frames to 5/sec, so subscriptions are sent in spaced batches.
SUBSCRIBE_BATCH_SIZE = 100
SUBSCRIBE_BATCH_PAUSE_S = 0.5
STATS_INTERVAL_S = 10.0


def top_symbols(limit: int) -> list[str]:
    """Highest quote-volume USDT pairs — where the trade volume actually is."""
    response = httpx.get(BINANCE_REST, timeout=30)
    response.raise_for_status()
    tickers = [t for t in response.json() if t["symbol"].endswith("USDT")]
    tickers.sort(key=lambda t: float(t["quoteVolume"]), reverse=True)
    return [t["symbol"].lower() for t in tickers[:limit]]


def _parse_trade(raw: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_time": datetime.fromtimestamp(raw["T"] / 1000, tz=timezone.utc).isoformat(),
        "symbol": raw["s"],
        "trade_id": int(raw["t"]),
        "price": float(raw["p"]),
        "quantity": float(raw["q"]),
        "is_buyer_maker": bool(raw["m"]),
        "source": "binance",
    }


async def _subscribe(ws: Any, symbols: list[str]) -> None:
    streams = [f"{symbol}@trade" for symbol in symbols]
    for batch_start in range(0, len(streams), SUBSCRIBE_BATCH_SIZE):
        batch = streams[batch_start : batch_start + SUBSCRIBE_BATCH_SIZE]
        await ws.send(
            json.dumps({"method": "SUBSCRIBE", "params": batch, "id": batch_start + 1})
        )
        await asyncio.sleep(SUBSCRIBE_BATCH_PAUSE_S)
    log.info("subscribed", streams=len(streams))


async def run_producer() -> None:
    ensure_topics(
        [
            (settings.topic_raw, 12),
            (settings.topic_anomalies, 6),
            (settings.topic_flagged, 3),
            (settings.topic_incidents, 1),
            (settings.topic_dlq, 3),
        ]
    )

    symbols = top_symbols(settings.symbol_limit)
    log.info("symbols_selected", count=len(symbols), top5=symbols[:5])

    producer = make_producer(client_id="binance-producer")
    stop = asyncio.Event()

    def _handle_sig(*_: Any) -> None:
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _handle_sig)

    count = 0
    start = time.time()
    last_stats = start
    reconnect_delay = 1.0

    while not stop.is_set():
        try:
            async with websockets.connect(
                BINANCE_WS, ping_interval=20, ping_timeout=20, max_queue=4096
            ) as ws:
                log.info("binance_connected", symbols=len(symbols))
                await _subscribe(ws, symbols)
                reconnect_delay = 1.0

                while not stop.is_set():
                    message = await asyncio.wait_for(ws.recv(), timeout=60)
                    payload = json.loads(message)

                    # Subscription acks look like {"result": null, "id": 1}
                    data = payload.get("data") if isinstance(payload, dict) else None
                    if not data or data.get("e") != "trade":
                        continue

                    parsed = _parse_trade(data)
                    produce_json(producer, settings.topic_raw, parsed["symbol"], parsed)
                    count += 1
                    producer.poll(0)

                    now = time.time()
                    if now - last_stats >= STATS_INTERVAL_S:
                        window_eps = count / max(now - start, 1e-6)
                        log.info(
                            "throughput",
                            events=count,
                            eps=round(window_eps, 1),
                            projected_per_day=f"{int(window_eps * 86400):,}",
                        )
                        last_stats = now
        except asyncio.TimeoutError:
            log.warning("binance_idle_timeout", delay=reconnect_delay)
            await asyncio.sleep(reconnect_delay)
            reconnect_delay = min(reconnect_delay * 2, 30)
        except Exception as exc:
            log.warning(
                "binance_reconnect",
                error_type=type(exc).__name__,
                error=str(exc) or "(no message)",
                delay=reconnect_delay,
            )
            await asyncio.sleep(reconnect_delay)
            reconnect_delay = min(reconnect_delay * 2, 30)

    producer.flush(10)
    log.info("producer_stopped", total_events=count)


def main() -> None:
    structlog.configure(processors=[structlog.processors.TimeStamper(fmt="iso"), structlog.dev.ConsoleRenderer()])
    asyncio.run(run_producer())


if __name__ == "__main__":
    main()
