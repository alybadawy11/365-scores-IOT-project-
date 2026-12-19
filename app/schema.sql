-- Live Score API - PostgreSQL schema.
--
-- This is the contract's schema (see "Database schema (PostgreSQL)" in the
-- reference) written as valid PostgreSQL. The contract's DDL is MySQL-flavoured,
-- so four things are spelled differently here and nothing else changed:
--
--   ENUM(...)                    -> VARCHAR(n) + CHECK (the same value set)
--   DATETIME                     -> TIMESTAMP
--   KEY idx_...(cols)            -> a separate CREATE INDEX
--   ON UPDATE CURRENT_TIMESTAMP  -> the writer sets updated_at on every upsert
--
-- No column was added or removed.

CREATE TABLE IF NOT EXISTS matches (
  match_id    BIGINT PRIMARY KEY,
  home_team   VARCHAR(80) NOT NULL,
  away_team   VARCHAR(80) NOT NULL,
  start_time  TIMESTAMP   NOT NULL,
  score       VARCHAR(9)  NOT NULL DEFAULT '0-0',
  minute      SMALLINT    NOT NULL DEFAULT 0,
  status      VARCHAR(16) NOT NULL DEFAULT 'SCHEDULED'
              CHECK (status IN ('SCHEDULED','LIVE','HALF_TIME','FINISHED')),
  last_seq    BIGINT      NOT NULL DEFAULT 0,
  yellow_home SMALLINT NOT NULL DEFAULT 0,
  red_home    SMALLINT NOT NULL DEFAULT 0,
  yellow_away SMALLINT NOT NULL DEFAULT 0,
  red_away    SMALLINT NOT NULL DEFAULT 0,
  updated_at  TIMESTAMP   NOT NULL DEFAULT (now() AT TIME ZONE 'utc')
);

CREATE INDEX IF NOT EXISTS idx_status ON matches (status);

CREATE TABLE IF NOT EXISTS match_events (
  event_id  VARCHAR(64) PRIMARY KEY,           -- idempotency
  match_id  BIGINT      NOT NULL,
  seq       BIGINT      NOT NULL,
  type      VARCHAR(16) NOT NULL,
  minute    SMALLINT    NOT NULL,
  team      VARCHAR(4)  CHECK (team IN ('home','away')),
  player    VARCHAR(80),
  reason    VARCHAR(24),
  score     VARCHAR(9)  NOT NULL,
  ts        TIMESTAMP   NOT NULL,
  CONSTRAINT fk_match FOREIGN KEY (match_id) REFERENCES matches(match_id)
);

CREATE INDEX IF NOT EXISTS idx_match_seq ON match_events (match_id, seq);
