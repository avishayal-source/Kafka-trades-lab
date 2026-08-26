from __future__ import annotations

import json
import signal
import time
import uuid
from typing import Any

import structlog

from src.common.config import settings
from src.common.kafka_utils import make_consumer, make_producer, produce_json

log = structlog.get_logger()


class RateLimiter:
    def __init__(self, max_per_minute: int) -> None:
        self.max_per_minute = max_per_minute
        self.timestamps: list[float] = []

    def allow(self) -> bool:
        now = time.time()
        self.timestamps = [t for t in self.timestamps if now - t < 60]
        if len(self.timestamps) >= self.max_per_minute:
            return False
        self.timestamps.append(now)
        return True


def _call_llm(prompt: str) -> tuple[str, int]:
    start = time.time()
    if settings.llm_provider == "anthropic":
        import anthropic

        if not settings.anthropic_api_key:
            raise RuntimeError("ANTHROPIC_API_KEY is not set")
        client = anthropic.Anthropic(api_key=settings.anthropic_api_key)
        response = client.messages.create(
            model=settings.anthropic_model,
            max_tokens=400,
            messages=[{"role": "user", "content": prompt}],
        )
        text = response.content[0].text
    else:
        from openai import OpenAI

        if not settings.openai_api_key:
            raise RuntimeError("OPENAI_API_KEY is not set")
        client = OpenAI(api_key=settings.openai_api_key)
        response = client.chat.completions.create(
            model=settings.openai_model,
            max_tokens=400,
            messages=[
                {
                    "role": "system",
                    "content": "You are a market surveillance analyst. Be concise and actionable.",
                },
                {"role": "user", "content": prompt},
            ],
        )
        text = response.choices[0].message.content or ""

    latency_ms = int((time.time() - start) * 1000)
    return text, latency_ms


def _build_prompt(event: dict[str, Any]) -> str:
    return (
        f"Symbol: {event['symbol']}\n"
        f"Anomalies in window: {event['anomaly_count']}\n"
        f"Volume spike ratio: {event['volume_ratio']}x\n"
        f"Window: {event['window_start']} → {event['window_end']}\n"
        f"Sample trades: {json.dumps(event['sample_anomalies'], indent=2)}\n\n"
        "Summarize what happened, likely severity (low/medium/high), and suggested operator action."
    )


def run_tier3() -> None:
    consumer = make_consumer("tier3-llm", [settings.topic_flagged])
    producer = make_producer(client_id="tier3-llm")
    limiter = RateLimiter(settings.llm_max_calls_per_minute)
    stop = False

    def _handle_sig(*_: Any) -> None:
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    incidents = 0

    while not stop:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue

        event = json.loads(msg.value().decode("utf-8"))

        if not limiter.allow():
            produce_json(
                producer,
                settings.topic_dlq,
                event.get("symbol"),
                {"reason": "rate_limited", "event": event},
            )
            consumer.commit(message=msg)
            continue

        try:
            summary, latency_ms = _call_llm(_build_prompt(event))
            incident = {
                "incident_id": str(uuid.uuid4()),
                "symbols": [event["symbol"]],
                "window_start": event["window_start"],
                "window_end": event["window_end"],
                "anomaly_count": event["anomaly_count"],
                "summary": summary,
                "severity": "medium",
                "llm_model": settings.openai_model if settings.llm_provider == "openai" else settings.anthropic_model,
                "llm_latency_ms": latency_ms,
                "tier": 3,
            }
            produce_json(producer, settings.topic_incidents, event["symbol"], incident)
            incidents += 1
        except Exception as exc:
            log.error("llm_failed", error=str(exc))
            produce_json(
                producer,
                settings.topic_dlq,
                event.get("symbol"),
                {"reason": "llm_error", "error": str(exc), "event": event},
            )

        producer.poll(0)
        consumer.commit(message=msg)

    consumer.close()
    producer.flush(10)
    log.info("tier3_stopped", incidents=incidents)


def main() -> None:
    structlog.configure(processors=[structlog.processors.TimeStamper(fmt="iso"), structlog.dev.ConsoleRenderer()])
    run_tier3()


if __name__ == "__main__":
    main()
