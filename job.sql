SET 'pipeline.name' = 'orbit-prices';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '30 s';
SET 'table.exec.state.ttl' = '10 d';
CREATE TABLE raw_bars (
  symbol STRING, bucket INT, ts BIGINT, close_ms BIGINT, observed_ms BIGINT, confirmed BOOLEAN, trade_count BIGINT, op DOUBLE, hi DOUBLE, lo DOUBLE,
  cl DOUBLE, vol DOUBLE, run_id STRING, arrival AS PROCTIME()
) WITH (
  'connector'='kafka', 'topic'='binance-raw',
  'properties.bootstrap.servers'='redpanda:9092',
  'properties.group.id'='binance-indicators',
  'scan.startup.mode'='earliest-offset', 'format'='json'
);

CREATE TABLE indicators (
  symbol STRING, bucket INT, ts BIGINT, close_ms BIGINT, observed_ms BIGINT, confirmed BOOLEAN, trade_count BIGINT, op DOUBLE, hi DOUBLE, lo DOUBLE,
  cl DOUBLE, vol DOUBLE, sma20 DOUBLE, sma50 DOUBLE, pct DOUBLE
) WITH (
  'connector'='kafka', 'topic'='binance-processed',
  'properties.bootstrap.servers'='redpanda:9092', 'format'='json'
);

CREATE VIEW short_average AS
SELECT symbol, bucket, ts, close_ms, observed_ms, confirmed, trade_count, op, hi, lo, cl, vol, run_id, arrival,
  CASE WHEN confirmed AND COUNT(*) OVER w = 20 THEN AVG(cl) OVER w END AS sma20
FROM raw_bars
WHERE op > 0 AND lo > 0 AND hi >= GREATEST(op, cl)
  AND lo <= LEAST(op, cl) AND vol >= 0 AND trade_count >= 0
WINDOW w AS (PARTITION BY run_id, symbol, bucket, confirmed ORDER BY arrival
  ROWS BETWEEN 19 PRECEDING AND CURRENT ROW);

INSERT INTO indicators
SELECT symbol, bucket, ts, close_ms, observed_ms, confirmed, trade_count, op, hi, lo, cl, vol, sma20,
  CASE WHEN confirmed AND COUNT(*) OVER w = 50 THEN AVG(cl) OVER w END,
  (cl / op - 1) * 100
FROM short_average
WINDOW w AS (PARTITION BY run_id, symbol, bucket, confirmed ORDER BY arrival
  ROWS BETWEEN 49 PRECEDING AND CURRENT ROW);
