import os

import signal
def worker_int(worker):
    os.kill(worker.pid, signal.SIGINT)

# Gunicorn configuration for FastAPI using Uvicorn worker
bind = os.getenv("GUNICORN_BIND", "0.0.0.0:8000")
workers = 3
worker_class = "uvicorn.workers.UvicornWorker"

# Tuning and logging
loglevel = os.getenv("GUNICORN_LOGLEVEL", "info")
accesslog = os.getenv("GUNICORN_ACCESSLOG", "-")  # stdout
errorlog = os.getenv("GUNICORN_ERRORLOG", "-")   # stderr
keepalive = int(os.getenv("GUNICORN_KEEPALIVE", "5"))
timeout = int(os.getenv("GUNICORN_TIMEOUT", "60"))
graceful_timeout = int(os.getenv("GUNICORN_GRACEFUL_TIMEOUT", "30"))
