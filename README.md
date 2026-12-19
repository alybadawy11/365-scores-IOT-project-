# Live Score API

Real-time football score service (IoT course project). Implements the fixed contract in `365_scores_description.md`.

Stack: FastAPI, Kafka (Redpanda in Docker), Redis, PostgreSQL.

## Architecture

    client --HTTP--> API --publish(key=match_id)--> Kafka topic match_updates (12 partitions)
                      |                                   |
                      | reads                              v
                      +------ Redis <---- Lua apply ---- consumer (group score-consumer)
                                                           |
                                                           +--> PostgreSQL (~1 write/sec per match)

- `app/main.py`: the 9 HTTP routes, validation, error format.
- `app/processor.py`: atomic Lua script applying one event (seq ordering, de-duplication, cards, status) and the periodic PostgreSQL flush.
- `app/consumer.py`: Kafka consumer process.
- `app/store.py`: Redis reads, match creation, fallback to PostgreSQL when a key expired.
- `app/validation.py`: event validation and error codes.

## Run (full stack)

    docker compose up --build
    docker compose up --scale consumer=3

API: http://localhost:8000/api/v1

## Run without Docker

Modes (env `MODE`):

- `memory`: no external services (fakeredis, in-process queue). Good for a quick demo.
- `local`: real Redis and PostgreSQL, no Kafka.
- `full`: Kafka + Redis + PostgreSQL (default, used by docker compose).

    pip install -r requirements.txt
    MODE=memory uvicorn app.main:app --port 8000

## Smoke test

    python scripts/smoke_test.py http://localhost:8000/api/v1

## Notes

- `status_seq` was added to the `matches` table (the spec keeps it in Redis only) so a match can be restored from PostgreSQL after its Redis keys expire.
- A `RED_CARD` with `reason=SECOND_YELLOW` increments both red and yellow.
- If `seq` is omitted the consumer assigns the next number in arrival order.
