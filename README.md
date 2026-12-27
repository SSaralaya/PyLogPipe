# PyLogPipe — Distributed Log Aggregation Pipeline

FastAPI + Redis + Celery + Elasticsearch. Structured JSON events are accepted by the API, buffered in Redis, drained in batches by Celery workers, and indexed through Elasticsearch's Bulk API. Search and aggregation endpoints are exposed through REST. Daily indices are deleted by an Elasticsearch ILM policy after `LOG_RETENTION_DAYS`.

## Architecture

1. Producers send JSON events to FastAPI (`POST /api/v1/logs` or `POST /api/v1/logs/batch`).
2. FastAPI validates each event, assigns an `event_id` when one is not supplied, and appends the payload to the Redis list `pylogpipe:buffer` (database 1). The enqueue is a single Lua script that refuses the batch with HTTP 503 when `MAX_BUFFER_LENGTH` would be exceeded.
3. Celery Beat schedules `flush_log_buffer` every `FLUSH_INTERVAL_SECONDS`. A Redis lock (`pylogpipe:flush_lock`) skips overlapping runs.
4. The worker atomically claims up to `BATCH_SIZE` events with a Lua `LRANGE` + `LTRIM`.
5. Workers index documents with Elasticsearch `helpers.bulk`. The document id is `event_id`, so a retried event overwrites the same document. Indices are daily: `{INDEX_PREFIX}-YYYY.MM.DD`.
6. Transient Elasticsearch failures (408, 429, 5xx, or a failed bulk request) are pushed back onto `pylogpipe:buffer`. Permanent failures (for example mapping errors) go to `pylogpipe:dlq`, which is trimmed to `MAX_DLQ_SIZE`. Malformed payloads are discarded.
7. On API startup, an ILM policy (`ES_LOG_ILM_POLICY`) deletes indices older than `LOG_RETENTION_DAYS` and is attached to the index template and to indices that already exist.
8. Query endpoints read from `{INDEX_PREFIX}-*`.

The Celery broker uses Redis database 0 (`REDIS_URL`). The log buffer uses database 1 (`REDIS_BUFFER_URL`) so queue data and broker traffic stay separate.

The included Python logging handler ships records from a background thread in batches, so application request threads do not make one HTTP call per log record.

## Requirements

- Docker Desktop (Windows/macOS) or Docker Engine + Compose plugin (Linux)
- 4+ GB RAM available to Docker; 6–8 GB is more comfortable for Elasticsearch
- Ports 8000 and 9200 available
- Python 3.12 for the sample scripts, the logging handler, and tests (the API image already includes its dependencies)

## Project layout

| Path | Role |
|---|---|
| `app/main.py` | FastAPI app, `/health`, ILM setup on startup |
| `app/api.py` | Ingest, search, aggregations, buffer depth |
| `app/tasks.py` | Celery flush, retry, and dead-letter handling |
| `app/retention.py` | Elasticsearch ILM policy and index template |
| `app/schemas.py` | Event, batch, and search models |
| `client/pylogpipe_handler.py` | Batched `logging.Handler` |
| `examples/` | One-shot ingest and handler demo |
| `scripts/load_test.py` | Concurrent ingest benchmark |
| `tests/` | Schema tests (`pytest`) |

## Create and run

### 1. Configure environment

Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

macOS/Linux:

```bash
cp .env.example .env
```

Edit `.env` and set `API_KEY` to a long random value. Compose uses the service names `redis` and `elasticsearch`, so keep those URLs when running inside Docker.

`.env.example` ships with `API_KEY=change-me-in-prod`. The sample scripts and the handler example default to `change-me-in-production` unless `PYLOGPIPE_API_KEY` is set. Use the same value in both places, or the samples will receive HTTP 401.

### 2. Start all services

```bash
docker compose up --build -d
```

Check containers:

```bash
docker compose ps
docker compose logs -f api celery-worker celery-beat
```

Elasticsearch first startup can take a minute or two. Wait until the health checks pass. The API log should include `Elasticsearch ILM policy configured`.

### 3. Verify

```bash
curl http://localhost:8000/health
```

Open Swagger UI: http://localhost:8000/docs

Elasticsearch: http://localhost:9200

`/health` does not require an API key. It reports Redis and Elasticsearch as `ok`, `unavailable`, or `error: <ExceptionName>`, and the overall status is `degraded` when either dependency is not ok.

### 4. Send sample logs

```bash
python -m pip install requests
set PYLOGPIPE_API_KEY=change-me-in-prod
python examples/send_logs.py
```

On macOS/Linux, use `export PYLOGPIPE_API_KEY=change-me-in-prod` instead of `set`.

PowerShell can also send a batch (use the key from `.env`):

```powershell
$headers = @{ "X-API-Key" = "change-me-in-prod" }
$body = @{
  events = @(
    @{ service = "orders"; level = "INFO"; message = "Order created"; order_id = "o-101" },
    @{ service = "payments"; level = "ERROR"; message = "Payment declined"; order_id = "o-101" }
  )
} | ConvertTo-Json -Depth 5
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/v1/logs/batch -Headers $headers -ContentType "application/json" -Body $body
```

Indexing is asynchronous. Search a second or two later, after Beat has flushed the buffer.

Ship logs from the standard library `logging` module:

```bash
python examples/use_logging_handler.py
```

`PyLogPipeHandler` queues records on a daemon thread (queue cap 10,000), posts them to `/api/v1/logs/batch`, and retries the current batch after one second when the request fails. Call `handler.close()` so the thread drains before the process exits.

### 5. Search logs

```bash
curl -H "X-API-Key: change-me-in-prod" "http://localhost:8000/api/v1/logs/search?q=payment&size=50"
```

Filter by service, level, and time:

```text
GET /api/v1/logs/search?service=payments&level=ERROR&start=2026-12-19T00:00:00Z&end=2026-12-20T00:00:00Z
```

`q` is a `simple_query_string` over `message`, `service`, and `trace_id`. `service` and `level` are keyword filters (`level` is uppercased). Results are newest first. `size` defaults to 100 and must be between 1 and 1000. When no matching index exists yet, the response is `{ "total": 0, "events": [] }`.

### 6. Time-range aggregations

`start` and `end` are required. `interval` matches `^([1-9][0-9]*)(m|h|d)$` and defaults to `1h`. Optional `service` narrows the filter.

```text
GET /api/v1/logs/aggregations?start=2026-12-19T00:00:00Z&end=2026-12-20T00:00:00Z&interval=1h
```

The body is the Elasticsearch aggregations object: `events_over_time` (date histogram), `by_level` (top 10), and `by_service` (top 20).

### 7. Check Redis buffer

```bash
curl -H "X-API-Key: change-me-in-prod" http://localhost:8000/api/v1/buffer
```

This reports the length of `pylogpipe:buffer`. It does not include the dead-letter list.

### 8. Load test

```bash
python -m pip install requests
set PYLOGPIPE_API_KEY=change-me-in-prod
python scripts/load_test.py
```

PowerShell:

```powershell
$env:PYLOGPIPE_API_KEY = "change-me-in-prod"
$env:TOTAL_EVENTS = "10000"
$env:BATCH_SIZE = "200"
python scripts/load_test.py
```

`TOTAL_EVENTS` defaults to 10000, `BATCH_SIZE` to 200, and the client uses 16 threads. The script measures API acceptance throughput. To measure end-to-end indexing, wait until `/api/v1/buffer` returns `buffer_depth` 0 and compare accepted events with the Elasticsearch document count.

### 9. Tests

```bash
python -m pip install -r requirements.txt
python -m pytest
```

## Configuration

Values come from the environment or `.env`. Names are case-insensitive.

| Variable | Default | Purpose |
|---|---|---|
| `API_KEY` | `change-me-in-production` | Required `X-API-Key` for `/api/v1`. An empty value disables the check. |
| `REDIS_URL` | `redis://redis:6379/0` | Celery broker and result backend |
| `REDIS_BUFFER_URL` | `redis://redis:6379/1` | Log buffer, flush lock, and dead-letter list |
| `ELASTICSEARCH_URL` | `http://elasticsearch:9200` | Elasticsearch HTTP endpoint |
| `ELASTICSEARCH_USER` / `ELASTICSEARCH_PASSWORD` | unset | Optional HTTP basic auth |
| `INDEX_PREFIX` | `pylogpipe` | Daily index prefix |
| `BATCH_SIZE` | `500` | Events claimed per flush |
| `FLUSH_INTERVAL_SECONDS` | `1` | Celery Beat interval |
| `MAX_BUFFER_LENGTH` | `1000000` | Ingest returns 503 when the buffer would grow past this |
| `MAX_DLQ_SIZE` | `5000` | Newest permanent failures kept on `pylogpipe:dlq` |
| `LOG_RETENTION_DAYS` | `30` | ILM delete age (`min_age`) |
| `ES_LOG_ILM_POLICY` | `pylogpipe-retention` | ILM policy name |

Compose starts the API with `uvicorn --workers 4` and the Celery worker with `--concurrency 4`. Redis runs with AOF enabled and `maxmemory-policy noeviction`. Elasticsearch 8.17 runs as a single node with security disabled and a 1 GB heap.

## API reference

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/health` | Dependency health (no API key) |
| POST | `/api/v1/logs` | Ingest one event (202) |
| POST | `/api/v1/logs/batch` | Ingest 1–1,000 events (202) |
| GET | `/api/v1/logs/search` | Full-text search and filters |
| GET | `/api/v1/logs/aggregations` | Time histogram, severity, and service counts |
| GET | `/api/v1/buffer` | Redis queue depth |

All `/api/v1` endpoints require `X-API-Key` when `API_KEY` is set. A wrong or missing key returns 401.

Ingest responses:

```json
{ "accepted": 2, "buffer_depth": 2 }
```

`buffer_depth` is the list length after the push. A full buffer returns 503 with `Log buffer capacity exceeded; retry later`.

Example event:

```json
{
  "timestamp": "2026-12-19T10:30:00Z",
  "level": "ERROR",
  "service": "payment-service",
  "message": "Payment gateway timeout",
  "trace_id": "trace-abc-123",
  "host": "payments-node-1",
  "event_id": "2f1c0c3e-7b1a-4d2e-9a10-6c0e5b1a9f22",
  "customer_tier": "gold"
}
```

| Field | Rules |
|---|---|
| `timestamp` | Optional. Defaults to now (UTC). Naive datetimes are treated as UTC. |
| `level` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, or `CRITICAL`. Case-insensitive. Defaults to `INFO`. |
| `service` | Required. 1–128 characters. |
| `message` | Required. 1–16,000 characters. |
| `trace_id` | Optional. Up to 128 characters. |
| `host` | Optional. Up to 255 characters. |
| `event_id` | Optional UUID string. Generated when omitted. Used as the Elasticsearch document id. |
| extra properties | Kept (`extra="allow"`) and stored on `_source`. |

## Retention and the dead-letter list

On startup the API creates or updates the ILM policy named by `ES_LOG_ILM_POLICY`. The only phase is `delete` at `LOG_RETENTION_DAYS`. The policy is written onto the `{INDEX_PREFIX}-template` index template and applied to existing `{INDEX_PREFIX}-*` indices. There is no hot/warm/cold rollover in this policy; each flush already writes a new daily index from the event timestamp.

`pylogpipe:dlq` holds the raw JSON of events Elasticsearch rejected permanently. Redis `LTRIM` keeps only the newest `MAX_DLQ_SIZE` entries. Inspect it with `redis-cli -n 1 LRANGE pylogpipe:dlq 0 -1` from the Redis container. Nothing in the API replays that list.

## Tuning for throughput

The compose file starts at:

- API workers: 4
- Celery concurrency: 4
- Batch size: 500
- Flush interval: 1 second

Benchmark while adjusting worker concurrency, batch size, flush interval, Elasticsearch heap, and storage. Batching reduces per-request overhead; measure it against an unbatched baseline rather than assuming a fixed gain. A flush that finds the lock held returns immediately, so a flush interval shorter than a slow bulk request does not stack concurrent indexers.

## Production hardening

This is a runnable reference implementation, not a fully hardened hosted service.

Before production:

- Enable Redis authentication, TLS, persistence, and backups.
- Enable Elasticsearch security and TLS, set `ELASTICSEARCH_USER` and `ELASTICSEARCH_PASSWORD`, and add snapshots plus explicit mappings for high-cardinality fields.
- Put API keys in a secrets manager. Add per-client keys, quotas, rotation, request size limits, rate limiting, tenant isolation, and structured audit logs.
- Alert on `pylogpipe:dlq` growth. Replay is manual; the list is capped and older permanent failures are dropped.
- The Redis list claim is atomic, but a worker crash after the claim and before requeue or DLQ write can drop that in-flight batch. Use Redis Streams or a broker with consumer acknowledgements if you need stronger delivery guarantees.
- The flush lock expires after 60 seconds. A bulk request that outlives the lock can overlap the next flush.
- Monitor queue depth, dead-letter length, event age, indexing failures, worker lag, CPU, memory, and disk.
- Run more than one Elasticsearch node and benchmark realistic event sizes and query patterns.

## Stop and clean up

Stop containers and keep data:

```bash
docker compose down
```

Delete containers and volumes (this deletes stored Redis and Elasticsearch data):

```bash
docker compose down -v
```

## Troubleshooting

**Docker Desktop engine unavailable (Windows):**

1. Start Docker Desktop.
2. Wait for the engine to report that it is running.
3. Ensure the Linux container engine is selected.
4. Run `docker info` and then `docker compose up --build -d`.

**Elasticsearch exits or is unhealthy (Linux):**

```bash
sudo sysctl -w vm.max_map_count=262144
```

On Docker Desktop, allocate sufficient memory to Docker. The compose file sets a 1 GB heap.

**401 from the sample scripts:** `API_KEY` in `.env` and `PYLOGPIPE_API_KEY` (or the hardcoded example default) do not match. `.env.example` uses `change-me-in-prod`.

**Search returns zero hits right after ingest:** the buffer has not been flushed yet. Check `GET /api/v1/buffer` and `docker compose logs -f celery-worker`.

**Events never appear and the buffer stays empty:** look for permanent indexing errors. Those payloads are on Redis database 1, key `pylogpipe:dlq`, not back on the main buffer.

**Inspect logs:**

```bash
docker compose logs -f elasticsearch
docker compose logs -f celery-worker
docker compose logs -f api
```

**Reset local environment:** `docker compose down -v` removes indexed data, the buffer, and the dead-letter list.
