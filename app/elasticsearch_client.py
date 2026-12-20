from elasticsearch import Elasticsearch
from app.config import settings

kwargs = {"hosts": [settings.elasticsearch_url], "request_timeout": 30}
if settings.elasticsearch_user and settings.elasticsearch_password:
    kwargs["basic_auth"] = (settings.elasticsearch_user, settings.elasticsearch_password)
client = Elasticsearch(**kwargs)

def index_name(timestamp: str) -> str:
    # Daily indices keep time-based retention and querying manageable.
    return f"{settings.index_prefix}-{timestamp[:10].replace('-', '.')}"
