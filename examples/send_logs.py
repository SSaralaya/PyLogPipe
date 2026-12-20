import os, time, requests
URL = os.getenv("PYLOGPIPE_URL", "http://localhost:8000")
KEY = os.getenv("PYLOGPIPE_API_KEY", "change-me-in-production")
events = [
    {"service": "payments", "level": "INFO", "message": "Payment authorized",
     "trace_id": "trace-001", "amount": 1499},
    {"service": "auth", "level": "ERROR", "message": "Invalid login attempt",
     "trace_id": "trace-002", "user_id": "user-42"},
]
response = requests.post(f"{URL}/api/v1/logs/batch", json={"events": events},
                         headers={"X-API-Key": KEY}, timeout=10)
print(response.status_code, response.json())
