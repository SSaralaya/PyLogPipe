import json
from datetime import datetime, timezone
from fastapi import APIRouter, Depends, Header, HTTPException, Query
from elasticsearch import NotFoundError
from app.config import settings
from app.schemas import LogBatch, LogEvent, SearchResponse
from app.redis_client import buffer
from app.elasticsearch_client import client

router = APIRouter()

def verify_api_key(x_api_key: str | None = Header(default=None)):
    if settings.api_key and x_api_key != settings.api_key:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")

@router.post("/logs", status_code=202, dependencies=[Depends(verify_api_key)])
def ingest_one(event: LogEvent):
    return _enqueue([event])

@router.post("/logs/batch", status_code=202, dependencies=[Depends(verify_api_key)])
def ingest_batch(batch: LogBatch):
    return _enqueue(batch.events)

ENQUEUE_LUA = """
local current = redis.call('LLEN', KEYS[1])
local incoming = #ARGV -1
local maximum = tonumber(ARGV[1])
if current + incoming > maximum then
  return -1
end
if incoming > 0 then
    redis.call('RPUSH', KEYS[1], unpack(ARGV, 2, #ARGV))
end
return current + incoming
"""

def _enqueue(events):
    payloads = [json.dumps(event.model_dump(mode="json")) for event in events]
    depth = buffer.eval(ENQUEUE_LUA, 1, "pylogpipe:buffer",
                        settings.max_buffer_length, *payloads)
    if depth == -1:
        raise HTTPException(status_code=503, detail="Log buffer capacity exceeded; retry later")
    return {"accepted": len(events), "buffer_depth": depth}

@router.get("/logs/search", response_model=SearchResponse, dependencies=[Depends(verify_api_key)])
def search_logs(
    q: str | None = Query(default=None, description="Full-text search"),
    service: str | None = None,
    level: str | None = None,
    start: datetime | None = None,
    end: datetime | None = None,
    size: int = Query(default=100, ge=1, le=1000),
):
    filters = []
    if service: filters.append({"term": {"service.keyword": service}})
    if level: filters.append({"term": {"level.keyword": level.upper()}})
    if start or end:
        bounds = {}
        if start: bounds["gte"] = start.isoformat()
        if end: bounds["lte"] = end.isoformat()
        filters.append({"range": {"timestamp": bounds}})
    query = {"bool": {"must": ([{"simple_query_string": {"query": q, "fields": ["message", "service", "trace_id"]}}] if q else [{"match_all": {}}]), "filter": filters}}
    try:
        result = client.search(index=f"{settings.index_prefix}-*", query=query,
                               size=size, sort=[{"timestamp": {"order": "desc"}}],
                               ignore_unavailable=True)
    except NotFoundError:
        return {"total": 0, "events": []}
    hits = result["hits"]
    return {"total": hits["total"]["value"], "events": [hit["_source"] for hit in hits["hits"]]}

@router.get("/logs/aggregations", dependencies=[Depends(verify_api_key)])
def aggregate_logs(
    start: datetime,
    end: datetime,
    interval: str = Query(default="1h", pattern=r"^([1-9][0-9]*)(m|h|d)$"),
    service: str | None = None,
):
    filters = [{"range": {"timestamp": {"gte": start.isoformat(), "lte": end.isoformat()}}}]
    if service: filters.append({"term": {"service.keyword": service}})
    result = client.search(
        index=f"{settings.index_prefix}-*",
        size=0,
        query={"bool": {"filter": filters}},
        aggs={
            "events_over_time": {"date_histogram": {"field": "timestamp", "fixed_interval": interval}},
            "by_level": {"terms": {"field": "level.keyword", "size": 10}},
            "by_service": {"terms": {"field": "service.keyword", "size": 20}},
        },
        ignore_unavailable=True,
    )
    return result.get("aggregations", {})

@router.get("/buffer", dependencies=[Depends(verify_api_key)])
def buffer_status():
    return {"buffer_depth": buffer.llen("pylogpipe:buffer")}
