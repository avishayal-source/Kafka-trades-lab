.PHONY: up down logs setup producer tier1 tier2 tier3 sink throughput chaos-restart

COMPOSE = docker compose -f docker/docker-compose.yml
PY = .venv/bin/python

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f kafka clickhouse

setup:
	python3 -m venv .venv
	.venv/bin/pip install -U pip
	.venv/bin/pip install -r requirements.txt
	cp -n .env.example .env || true

producer:
	PYTHONPATH=. $(PY) -m src.producer.binance_producer

tier1:
	PYTHONPATH=. $(PY) -m src.consumers.tier1_detector

tier2:
	PYTHONPATH=. $(PY) -m src.consumers.tier2_features

tier3:
	PYTHONPATH=. $(PY) -m src.consumers.tier3_llm_summarizer

sink:
	PYTHONPATH=. $(PY) -m src.sink.clickhouse_sink

throughput:
	PYTHONPATH=. $(PY) scripts/throughput_report.py

schema:
	PYTHONPATH=. $(PY) scripts/apply_schema.py

topics:
	bash scripts/create_topics.sh

chaos-restart:
	bash scripts/chaos_kill_broker.sh
