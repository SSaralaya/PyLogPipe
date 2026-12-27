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
DLQ_KEY = "pylogpipe:dlq"
# Only transient server/rate-limit errors should be retried in the main buffer.
RETRYABLE_STATUSES = {408, 429, 500, 502, 503, 504}


@celery.task(name="app.tasks.flush_log_buffer", bind=True, max_retries=5)
def flush_log_buffer(self):
    # Prevent overlapping Beat runs or retries from competing on the buffer.
    if not buffer.set(LOCK_KEY, "1", nx=True, ex=60):
        logger.debug("Flush already in progress; skipping overlapping run")
        return {"indexed": 0, "failed": 0, "skipped": True}

    try:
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
            success, errors = bulk(
                client,
                actions,
                chunk_size=settings.batch_size,
                request_timeout=30,
                raise_on_error=False,
            )

            if errors:
                retryable_ids = set()
                dlq_ids = set()

                # Separate temporary ES errors (429/5xx) from permanent ones (e.g., 400 mapping errors).
                for item in errors:
                    info = item.get("index", {})
                    doc_id = str(info.get("_id"))
                    status = info.get("status")

                    if status in RETRYABLE_STATUSES:
                        retryable_ids.add(doc_id)
                    else:
                        dlq_ids.add(doc_id)
                        logger.error(
                            "Permanent ES error (status=%s) for event %s: %s",
                            status,
                            doc_id,
                            info.get("error"),
                        )

                to_retry = []
                to_dlq = []
                for raw, event in decoded:
                    eid = str(event.get("event_id"))
                    if eid in retryable_ids:
                        to_retry.append(raw)
                    elif eid in dlq_ids:
                        to_dlq.append(raw)

                # Requeue transient failures back to main buffer; event_id ensures idempotency.
                if to_retry:
                    buffer.rpush("pylogpipe:buffer", *to_retry)

                # Move permanent failures to DLQ and cap its size so Redis memory stays bounded.
                if to_dlq:
                    buffer.rpush(DLQ_KEY, *to_dlq)
                    buffer.ltrim(DLQ_KEY, -settings.max_dlq_size, -1)

            return {"indexed": success, "failed": len(errors)}
        except Exception as exc:
            # Put the whole claimed batch back before retrying on full cluster/network failure.
            if decoded:
                buffer.rpush("pylogpipe:buffer", *[raw for raw, _ in decoded])
            raise self.retry(exc=exc, countdown=min(2 ** self.request.retries, 30))
    finally:
        buffer.delete(LOCK_KEY)
