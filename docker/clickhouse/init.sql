CREATE DATABASE IF NOT EXISTS market;

CREATE TABLE IF NOT EXISTS market.trades_raw
(
    event_time DateTime64(3, 'UTC'),
    symbol LowCardinality(String),
    trade_id UInt64,
    price Float64,
    quantity Float64,
    is_buyer_maker UInt8,
    partition UInt16,
    offset UInt64,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (symbol, event_time, trade_id)
TTL toDateTime(event_time) + INTERVAL 7 DAY;

CREATE TABLE IF NOT EXISTS market.anomalies
(
    event_time DateTime64(3, 'UTC'),
    symbol LowCardinality(String),
    trade_id UInt64,
    price Float64,
    quantity Float64,
    zscore Float64,
    rolling_mean Float64,
    rolling_std Float64,
    tier UInt8 DEFAULT 1,
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(event_time)
ORDER BY (symbol, event_time);

CREATE TABLE IF NOT EXISTS market.incidents
(
    incident_id UUID,
    window_start DateTime64(3, 'UTC'),
    window_end DateTime64(3, 'UTC'),
    symbols Array(String),
    anomaly_count UInt32,
    summary String,
    severity LowCardinality(String),
    llm_model LowCardinality(String),
    llm_latency_ms UInt32,
    created_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree
ORDER BY (created_at, incident_id);

CREATE TABLE IF NOT EXISTS market.pipeline_metrics
(
    ts DateTime64(3, 'UTC'),
    component LowCardinality(String),
    metric LowCardinality(String),
    value Float64,
    tags Map(String, String)
)
ENGINE = MergeTree
ORDER BY (ts, component, metric);
