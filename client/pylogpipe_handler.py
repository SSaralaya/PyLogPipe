"""Threaded, batched Python logging handler for shipping logs to PyLogPipe."""
import json
import logging
import queue
import threading
import time
import requests
from datetime import datetime, timezone

class PyLogPipeHandler(logging.Handler):
    def __init__(self, endpoint, service, api_key, batch_size=100, flush_interval=1.0):
        super().__init__()
        self.endpoint = endpoint.rstrip("/") + "/api/v1/logs/batch"
        self.service = service
        self.api_key = api_key
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.queue = queue.Queue(maxsize=10000)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def emit(self, record):
        try:
            event = {
                "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
                "level": record.levelname if record.levelname in
                         ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL") else "INFO",
                "service": self.service,
                "message": self.format(record),
                "logger": record.name,
                "module": record.module,
                "line": record.lineno,
            }
            self.queue.put_nowait(event)
        except queue.Full:
            self.handleError(record)

    def _run(self):
        batch = []
        last_flush = time.monotonic()
        while not self._stop.is_set() or not self.queue.empty() or batch:
            timeout = max(0.05, self.flush_interval - (time.monotonic() - last_flush))
            try:
                batch.append(self.queue.get(timeout=timeout))
            except queue.Empty:
                pass
            if len(batch) >= self.batch_size or (batch and time.monotonic() - last_flush >= self.flush_interval) or (self._stop.is_set() and batch):
                try:
                    response = requests.post(self.endpoint, json={"events": batch},
                        headers={"X-API-Key": self.api_key}, timeout=5)
                    response.raise_for_status()
                    batch = []
                    last_flush = time.monotonic()
                except requests.RequestException:
                    # Retain the batch and retry after a short pause.
                    time.sleep(1)

    def close(self):
        self._stop.set()
        self._thread.join(timeout=10)
        super().close()
