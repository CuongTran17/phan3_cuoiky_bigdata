SET 'pipeline.name' = 'orbit-activity';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '30 s';
SET 'table.exec.state.ttl' = '10 d';

CREATE TABLE events_in (
  event_id STRING, `uid` STRING, `lane` STRING, `origin` STRING, `coin` STRING,
  `posted` BIGINT, `received` BIGINT, `processed` BIGINT, `body` STRING, `category` STRING,
  `tags` STRING, `score` DOUBLE, `bullish` DOUBLE, `neutral` DOUBLE, `bearish` DOUBLE,
  `usd` DOUBLE, `price` DOUBLE, `quantity` DOUBLE, `sender` STRING, `receiver` STRING,
  `history` BOOLEAN, `arrival` AS PROCTIME()
) WITH (
  'connector'='kafka', 'topic'='orbit-events', 'properties.bootstrap.servers'='redpanda:9092',
  'properties.group.id'='orbit-flink', 'scan.startup.mode'='earliest-offset', 'format'='json'
);

CREATE TABLE event_details (
  event_id STRING, `uid` STRING, `lane` STRING, `origin` STRING, `coin` STRING,
  `posted` BIGINT, `received` BIGINT, `processed` BIGINT, `body` STRING, `category` STRING,
  `tags` STRING, `score` DOUBLE, `bullish` DOUBLE, `neutral` DOUBLE, `bearish` DOUBLE,
  `usd` DOUBLE, `price` DOUBLE, `quantity` DOUBLE, `sender` STRING, `receiver` STRING,
  `history` BOOLEAN, flink_ms BIGINT
) WITH (
  'connector'='kafka', 'topic'='orbit-details',
  'properties.bootstrap.servers'='redpanda:9092', 'format'='json'
);

CREATE TABLE minute_summary (
  minute_ms BIGINT, `lane` STRING, `coin` STRING, `origin` STRING, `category` STRING,
  n BIGINT, amount_usd DOUBLE, score_sum DOUBLE,
  PRIMARY KEY (minute_ms,`lane`,`coin`,`origin`,`category`) NOT ENFORCED
) WITH (
  'connector'='upsert-kafka', 'topic'='orbit-summary',
  'properties.bootstrap.servers'='redpanda:9092', 'key.format'='json', 'value.format'='json'
);

CREATE VIEW unique_events AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY `arrival` ASC) AS rn
  FROM events_in
) WHERE rn = 1;

EXECUTE STATEMENT SET
BEGIN
  INSERT INTO event_details
    SELECT event_id, `uid`, `lane`, `origin`, `coin`, `posted`, `received`, `processed`, `body`,
           `category`, `tags`, `score`, `bullish`, `neutral`, `bearish`, `usd`, `price`, `quantity`,
           `sender`, `receiver`, `history`, UNIX_TIMESTAMP() * 1000 + CAST(DATE_FORMAT(CURRENT_TIMESTAMP, 'SSS') AS BIGINT)
    FROM unique_events;
  INSERT INTO minute_summary
    SELECT `posted` - MOD(`posted`, 60000), `lane`, `coin`, `origin`, `category`,
           COUNT(*), SUM(COALESCE(`usd`, CAST(0 AS DOUBLE))), SUM(COALESCE(`score`, CAST(0 AS DOUBLE)))
    FROM unique_events
    WHERE `lane` IN ('NEWS','WHALE','LIQUIDATION')
    GROUP BY `posted` - MOD(`posted`, 60000), `lane`, `coin`, `origin`, `category`;
END;
