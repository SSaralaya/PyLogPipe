import redis
from app.config import settings

buffer = redis.Redis.from_url(settings.redis_buffer_url, decode_responses=True)
broker = redis.Redis.from_url(settings.redis_url, decode_responses=True)

# Atomically claim a batch so concurrent Celery workers never claim the same events.
POP_BATCH_LUA = """
local values = redis.call('LRANGE', KEYS[1], 0, tonumber(ARGV[1]) - 1)
if #values > 0 then
  redis.call('LTRIM', KEYS[1], #values, -1)
end
return values
"""

def pop_batch(size: int) -> list[str]:
    return buffer.eval(POP_BATCH_LUA, 1, "pylogpipe:buffer", size)
