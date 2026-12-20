# PyLogPipe — Distributed Log Aggregation Pipeline

FastAPI + Redis + Celery + Elasticsearch. Structured JSON events are accepted by the API, buffered in Redis, drained in batches by Celery workers, and indexed through Elasticsearch's Bulk API. Search and aggregation endpoints are exposed through REST.

## Architecture

1. Producers send JSON events to FastAPI.
2. FastAPI validates events and appends them to Redis list `pylogpipe:buffer`.
3. Celery Beat schedules a flush task every `FLUSH_INTERVAL_SECONDS`.
4. Celery workers atomically claim up to `BATCH_SIZE` events using a Redis Lua script.
5. Workers index documents with Elasticsearch `helpers.bulk`; failed documents are requeued.
6. Query endpoints read from Elasticsearch.

The included Python logging handler ships records from a background thread in batches, so application request threads do not make one HTTP call per log record.

## Requirements

- Docker Desktop (Windows/macOS) or Docker Engine + Compose plugin (Linux)
- 4+ GB RAM available to Docker; 6–8 GB is more comfortable for Elasticsearch
- Ports 8000 and 9200 available

## Create and run

### 1. Get the project

Unzip the supplied `pylogpipe.zip`, then open a terminal in the `pylogpipe` directory.

### 2. Configure environment

Windows PowerShell:
```powershell
Copy-Item .env.example .env
```

macOS/Linux:
```bash
cp .env.example .env
```

Edit `.env` and change `API_KEY` to a long random value. The compose file uses service names for Redis and Elasticsearch, so keep those URLs as shown when running inside Docker.

### 3. Start all services

```bash
docker compose up --build -d
```

Check containers:
```bash
docker compose ps
docker compose logs -f api celery-worker celery-beat
```

Elasticsearch first startup can take a minute or two. Wait until the health checks pass.

### 4. Verify

```bash
curl http://localhost:8000/health
```

Open Swagger UI: http://localhost:8000/docs

Elasticsearch: http://localhost:9200

### 5. Send sample logs

```bash
python -m pip install requests
python examples/send_logs.py
```

PowerShell can also send a batch:
```powershell
$headers = @{ "X-API-Key" = "change-me-in-production" }
$body = @{
  events = @(
    @{ service = "orders"; level = "INFO"; message = "Order created"; order_id = "o-101" },
    @{ service = "payments"; level = "ERROR"; message = "Payment declined"; order_id = "o-101" }
  )
} | ConvertTo-Json -Depth 5
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/v1/logs/batch -Headers $headers -ContentType "application/json" -Body $body
```

### 6. Search logs

```bash
curl -H "X-API-Key: change-me-in-production" "http://localhost:8000/api/v1/logs/search?q=payment&size=50"
```

Filter by service, level and time:
```text
GET /api/v1/logs/search?service=payments&level=ERROR&start=2026-12-19T00:00:00Z&end=2026-12-20T00:00:00Z
```

### 7. Time-range aggregations

```text
GET /api/v1/logs/aggregations?start=2026-12-19T00:00:00Z&end=2026-12-20T00:00:00Z&interval=1h
```

Returns event counts over time, by severity, and by service.

### 8. Check Redis buffer

```bash
curl -H "X-API-Key: change-me-in-production" http://localhost:8000/api/v1/buffer
```

### 9. Load test

Install requests locally:
```bash
python -m pip install requests
```

Run:
```bash
python scripts/load_test.py
```

PowerShell:
```powershell
$env:TOTAL_EVENTS="10000"
$env:BATCH_SIZE="200"
python scripts/load_test.py
```

This measures API acceptance throughput. To measure end-to-end indexing throughput, wait for the buffer to drain and compare accepted events with Elasticsearch document counts.

## API reference

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/health` | Dependency health |
| POST | `/api/v1/logs` | Ingest one event |
| POST | `/api/v1/logs/batch` | Ingest up to 1,000 events |
| GET | `/api/v1/logs/search` | Full-text search and filters |
| GET | `/api/v1/logs/aggregations` | Time histogram, severity and service counts |
| GET | `/api/v1/buffer` | Redis queue depth |

All `/api/v1` endpoints require `X-API-Key`.

Example event:
```json
{
  "timestamp": "2026-12-19T10:30:00Z",
  "level": "ERROR",
  "service": "payment-service",
  "message": "Payment gateway timeout",
  "trace_id": "trace-abc-123",
  "host": "payments-node-1",
  "customer_tier": "gold"
}
```

Additional JSON properties are retained and indexed.

## Tuning for throughput

Start with:
- API workers: 4
- Celery concurrency: 4
- Batch size: 500
- Flush interval: 1 second

Then benchmark while adjusting worker concurrency, batch size, flush interval, Elasticsearch heap, shard count and storage IOPS. Avoid assuming that a 60% reduction in Elasticsearch write pressure is guaranteed: batching reduces per-request overhead, but the actual improvement must be measured against an unbatched baseline.

## Important production hardening

This is a runnable reference implementation, not a fully hardened hosted service.

Before production:
- Enable Redis authentication/TLS, persistence and backups.
- Enable Elasticsearch security/TLS, credentials, snapshots, ILM retention and mappings.
- Put API keys in a secrets manager; implement per-client keys, quotas and rotation.
- Add request size limits, rate limiting, tenant isolation and structured audit logs.
- Add dead-letter handling and alerting for repeatedly failing events.
- Use Redis Streams or a broker with explicit consumer acknowledgements if stronger delivery guarantees are required. The current Redis list/Lua approach is atomic for claiming batches, but a worker crash after claiming and before requeueing can lose those in-flight events.
- Add index templates and explicit mappings for high-cardinality fields.
- Monitor queue depth, event age, indexing failures, worker lag, CPU, memory and disk.
- Use multiple Elasticsearch nodes and benchmark realistic event sizes and query patterns.

## Stop and clean up

Stop containers but preserve data:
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
On Docker Desktop, allocate sufficient memory to Docker.

**Inspect logs:**
```bash
docker compose logs -f elasticsearch
docker compose logs -f celery-worker
docker compose logs -f api
```

**Reset local environment:** `docker compose down -v` removes all indexed data and buffered events.
