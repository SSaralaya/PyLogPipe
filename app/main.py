from fastapi import FastAPI
from app.api import router
from app.config import settings
from app.redis_client import buffer
from app.elasticsearch_client import client
from app.retention import setup_retention_policy

app = FastAPI(title=settings.app_name, version="1.0.0",
              description="Distributed structured log ingestion and search API")
app.include_router(router, prefix="/api/v1")

@app.on_event("startup")
def configure_elasticsearch_retention():
    setup_retention_policy()

@app.get("/health")
def health():
    checks = {}
    try:
        buffer.ping()
        checks["redis"] = "ok"
    except Exception as exc:
        checks["redis"] = f"error: {type(exc).__name__}"
    try:
        checks["elasticsearch"] = "ok" if client.ping() else "unavailable"
    except Exception as exc:
        checks["elasticsearch"] = f"error: {type(exc).__name__}"
    return {"status": "ok" if all(v == "ok" for v in checks.values()) else "degraded",
            "dependencies": checks}
