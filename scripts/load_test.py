"""Simple concurrent ingestion load test; install requests first."""
import concurrent.futures, os, time, requests
URL = os.getenv("PYLOGPIPE_URL", "http://localhost:8000")
KEY = os.getenv("PYLOGPIPE_API_KEY", "change-me-in-production")
TOTAL = int(os.getenv("TOTAL_EVENTS", "10000"))
BATCH = int(os.getenv("BATCH_SIZE", "200"))
def send(offset):
    events = [{"service":"load-test","level":"INFO","message":f"synthetic event {i}",
               "sequence":i} for i in range(offset, min(offset+BATCH, TOTAL))]
    r = requests.post(f"{URL}/api/v1/logs/batch", json={"events":events},
                      headers={"X-API-Key":KEY}, timeout=30)
    r.raise_for_status()
    return len(events)
start=time.perf_counter()
with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
    count=sum(pool.map(send, range(0,TOTAL,BATCH)))
elapsed=time.perf_counter()-start
print(f"Accepted {count:,} events in {elapsed:.2f}s ({count/elapsed:,.0f} events/sec)")
