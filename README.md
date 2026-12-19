# Live Score API

Real-time football score service (IoT course project). Implements the fixed
contract in `365_scores_description.md`: nine routes under `/api/v1`, the Event
model with its eight types, the three processing rules, the Redis key layout and
the PostgreSQL schema.

Stack: FastAPI, Redis, Kafka (Redpanda in docker compose), PostgreSQL.

## Architecture

    client --HTTP--> API --publish(key=match_id)--> Kafka topic match_updates (12 partitions)
                      |                                   |
                      | reads                              v
                      +------ Redis <---- Lua apply ---- consumer (group score-consumer)
                                                            |
                                                            +--> PostgreSQL (~1 write/sec per match)

- `app/main.py`: the nine HTTP routes, request validation, the error envelope.
- `app/validation.py`: match/event validation and the `INVALID_*` codes.
- `app/processor.py`: the Lua script that applies one event atomically (seq
  ordering per field group, event_id de-duplication, card counters, status), plus
  the periodic PostgreSQL flush.
- `app/consumer.py`: the Kafka consumer process.
- `app/store.py`: Redis reads, match creation, the PostgreSQL fallback when a
  Redis key is missing.
- `app/db.py` + `app/schema.sql`: the PostgreSQL schema and its queries.
- `app/bus.py`: publishing (Kafka in `full` mode, in-process otherwise).
- `scripts/smoke_test.py`: conformance test for every route and rule.

## Run

    docker compose up --build
    docker compose up --scale consumer=3

API: `http://localhost:8000/api/v1`

Without Docker (`MODE`):

- `full`: Kafka + Redis + PostgreSQL (default, what docker compose runs)
- `local`: real Redis and PostgreSQL, no Kafka; the API applies events in-process
- `memory`: fakeredis, no Kafka, no PostgreSQL; good for a quick demo

    pip install -r requirements.txt
    MODE=memory uvicorn app.main:app --port 8000
    python -m app.consumer          # full mode only

## Routes

| # | Method | Path | Success |
|---|--------|------|---------|
| 1 | `POST` | `/matches` | `201 {"status":"created","match_id":...}` |
| 2 | `GET` | `/matches?status=&limit=&offset=` | `200 {total,limit,offset,matches}` |
| 3 | `GET` | `/matches/{match_id}` | `200` MatchView |
| 4 | `GET` | `/matches/{match_id}/score` | `200` ScoreView (Redis, PostgreSQL fallback) |
| 5 | `GET` | `/matches/{match_id}/events?after_seq=&limit=` | `200 {match_id,events}` |
| 6 | `POST` | `/events` | `202 {"status":"accepted"}` |
| 7 | `POST` | `/events/batch` | `202 {status,accepted,rejected,errors}` |
| 8 | `GET` | `/health` | `200 {"status":"ok","time":...}`, `503` when a dependency is down |
| 9 | `GET` | `/stats` | `200` ingest counters |

`ScoreView` = `match_id, home_team, away_team, score ("2-1"), minute, status`.
`MatchView` = ScoreView + `start_time, cards.home/away.{yellow,red}, updated_at`.

Every non-2xx response is `{"status":"error","code":...,"message":...}` with the
codes and statuses from the contract (`MATCH_NOT_FOUND` 404, `MATCH_ALREADY_EXISTS`
409, `BATCH_TOO_LARGE` 413, the `INVALID_*` family 422, `VALIDATION_ERROR` /
`INVALID_JSON` / `INVALID_BODY` 400, `UNAVAILABLE` 503).

## Processing rules

All of it happens inside one Lua script (`APPLY_LUA` in `app/processor.py`), so
the `seq` comparison and the write cannot race.

1. **Ordering per field group.** `score` + `minute` (from `GOAL` and
   `SCORE_UPDATE`) are replaced only when the event's `seq` is greater than
   `last_seq`. `status` (from `KICKOFF`, `HALF_TIME`, `SECOND_HALF`, `FULL_TIME`)
   uses its own `status_seq`. A late event never moves a match backwards.
2. **Idempotent timeline events.** `event_id` is `SADD`ed to `match:{id}:seen`;
   a repeat is ignored, so card counters are never incremented twice.
3. **Cards come from timeline events**, not from `seq`, so a card that arrives
   late is still counted. A `RED_CARD` with `reason=SECOND_YELLOW` adds one yellow
   and one red.

`seq` is optional: when a producer leaves it out, the consumer assigns
`max(last_seq, status_seq) + 1` at apply time, i.e. arrival order.

`SCORE_UPDATE` is a state snapshot: it updates score and minute and is not
written to the timeline or to `match_events`.

## Kafka

Topic `match_updates`, key = `match_id` as a string, value = the Event JSON.
Producer: `acks=1`, `linger.ms=5`, `compression.type=lz4`, batching on. Consumer
group `score-consumer`. `docker-compose.yml` creates the topic with 12 partitions.

## Redis

| Key | Type | Content | TTL |
|-----|------|---------|-----|
| `match:{id}` | hash | `home_team, away_team, start_time, score, minute, status, last_seq, status_seq, yh, rh, ya, ra, updated_at` | 24 h after `FINISHED` |
| `match:{id}:events` | zset | timeline events (JSON), score = `seq` | same |
| `match:{id}:seen` | set | `event_id`s of timeline events | same |
| `matches:ids` | set | all known match ids | none |
| `matches:live` | set | ids with status `LIVE` / `HALF_TIME` | none |

Counters for `/stats` live in `stats:received`, `stats:applied`,
`stats:duplicate`, `stats:stale`, `stats:rejected`, `stats:requests`.

## PostgreSQL

`app/schema.sql` is the contract's schema. The contract's DDL is MySQL-flavoured,
so four things are spelled the PostgreSQL way and nothing else changed: `ENUM(...)`
became `VARCHAR(n) + CHECK` with the same value set, `DATETIME` became `TIMESTAMP`,
`KEY idx_...` became `CREATE INDEX`, and `ON UPDATE CURRENT_TIMESTAMP` became an
`updated_at` the writer sets on every upsert.

The consumer coalesces state changes and writes a match at most once per flush
interval (`FLUSH_INTERVAL`, default 1 s); timeline events are inserted as they are
applied, with `ON CONFLICT (event_id) DO NOTHING`.

## Smoke test

    python scripts/smoke_test.py http://localhost:8000/api/v1

It creates its own matches (ids 1001-1004) and checks every route, the error
envelope, the batch partial rejection body, the idempotency rule, the stale-`seq`
rule and the late-card rule.

## Notes

- The contract's `seq`-ordering and card rules are implemented exactly; the only
  interpretation is *which* types touch score/minute. The effect table says
  `GOAL` and `SCORE_UPDATE`, so a card or a period event never rewrites the score
  even though every event carries a `score` field.
- `status_seq` lives in Redis only, as the contract's table specifies. After a
  Redis restart a match restored from PostgreSQL resumes its status ordering from
  `last_seq`.
- `/stats` buckets each received event exactly once, so
  `events_received = events_applied + events_duplicate + events_stale`.
  `events_rejected` counts events refused at the API (including the rejected ones
  inside a batch). `events_per_sec` is `events_received / uptime_sec`.
- `POST /matches` defaults `start_time` to now when the body omits it, so a
  minimal create still inserts.
- `scripts/simulator.py`, `scripts/watch.py` and `scripts/mock_server.py` come
  with the assignment; they are not in this repository.
