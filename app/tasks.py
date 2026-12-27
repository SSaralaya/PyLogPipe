import json
import logging
from datetime import datetime, timezone
from celery import Celery
from elasticsearch.helpers import bulk
from app.config import settings
from app.redis_client import buffer, pop_batch
from app.elasticsearch_client import client, index_name

logger = logging.getLogger(__name__)
celery = Celery("pylogpipe", broker=settings.redis_url, backend=settings.redis_url)
celery.conf.update(
    task_serializer="json",
    accept_content=["json"],
    result_serializer="json",
    timezone="UTC",
    enable_utc=True,
    task_acks_late=True,
    worker_prefetch_multiplier=1,
    beat_schedule={
        "flush-log-buffer": {
            "task": "app.tasks.flush_log_buffer",
            "schedule": settings.flush_interval_seconds,
        }
    },
)

LOCK_KEY = "pylogpipe:flush_lock"

@celery.task(name="app.tasks.flush_log_buffer", bind=True, max_retries=5)
def flush_log_buffer(self):
    if not buffer.set(LOCK_KEY, "1", nx=True, ex=60):
        logger.debug("Flush already in progress; skipping overlapping run")
        return {"indexed": 0, "failed": 0, "skipped": True}

    try:  # <-- Must start here so early returns still trigger `finally`
        raw_events = pop_batch(settings.batch_size)
        if not raw_events:
            return {"indexed": 0, "failed": 0}

        actions = []
        decoded = []
        for raw in raw_events:
            try:
                event = json.loads(raw)
                decoded.append((raw, event))
                actions.append({
                    "_op_type": "index",
                    "_index": index_name(event.get("timestamp", datetime.now(timezone.utc).isoformat())),
                    "_id": event["event_id"],
                    "_source": event,
                })
            except (ValueError, KeyError, TypeError):
                logger.exception("Discarding malformed event from buffer")

        if not actions:
            return {"indexed": 0, "failed": len(raw_events)}

        try:
            success, errors = bulk(client, actions, chunk_size=settings.batch_size,
                                   request_timeout=30, raise_on_error=False)
            # Requeue only failed documents. Event IDs make retries idempotent.
            failed_ids = {str(item.get("index", {}).get("_id")) for item in errors}
            for raw, event in decoded:
                if str(event.get("event_id")) in failed_ids:
                    buffer.rpush("pylogpipe:buffer", raw)
            return {"indexed": success, "failed": len(errors)}
        except Exception as exc:
            # Put the whole claimed batch back before retrying.
            if decoded:
                buffer.rpush("pylogpipe:buffer", *[raw for raw, _ in decoded])
            raise self.retry(exc=exc, countdown=min(2 ** self.request.retries, 30))
    finally:
        buffer.delete(LOCK_KEY)
