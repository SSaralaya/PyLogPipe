import logging
from client.pylogpipe_handler import PyLogPipeHandler

logger = logging.getLogger("checkout")
logger.setLevel(logging.INFO)
handler = PyLogPipeHandler("http://localhost:8000", "checkout-service",
                           "change-me-in-production", batch_size=50)
handler.setFormatter(logging.Formatter("%(message)s"))
logger.addHandler(handler)
for n in range(100):
    logger.info("checkout event number %s", n)
handler.close()
