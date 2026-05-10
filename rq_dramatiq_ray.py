# ── RQ -- Redis Queue, simpler than Celery ─────────────────
from redis import Redis
from rq import Queue, Retry, job
from rq.job import Job

redis_conn = Redis()
high_q    = Queue("high",    connection=redis_conn)
default_q = Queue("default", connection=redis_conn)
low_q     = Queue("low",     connection=redis_conn)

def send_push_notification(user_id: int, message: str):
    # plain Python function -- no decorators needed
    fcm.send(user_id, message)

job = default_q.enqueue(
    send_push_notification,
    user_id=42, message="SOS alert received",
    job_timeout=30,
    retry=Retry(max=3, interval=[10, 30, 60]),   # retry 3x with backoff
    result_ttl=86400,   # keep result 24h
)
job.get_status()   # queued | started | finished | failed | stopped
job.result         # None until finished
job.exc_info       # exception traceback if failed

# Cron-like with rq-scheduler
from rq_scheduler import Scheduler
scheduler = Scheduler(queue=default_q, connection=redis_conn)
scheduler.cron("0 7 * * *", func=send_daily_report, args=[])

# rq worker high default low   (priority order)

# ── Dramatiq -- modern Celery alternative ─────────────────
import dramatiq
from dramatiq.brokers.redis import RedisBroker
from dramatiq.middleware import Retries, TimeLimit, AgeLimit

dramatiq.set_broker(RedisBroker(url="redis://localhost"))

@dramatiq.actor(
    queue_name="notifications",
    max_retries=5,
    min_backoff=1000,    # 1s initial
    max_backoff=60000,   # 60s max
    time_limit=30000,    # 30s hard limit
    age_limit=timedelta(minutes=5),   # discard if older than 5 min
)
def notify_user(user_id: int, event: str):
    push_service.send(user_id, event)

notify_user.send(42, "sos_triggered")      # fire and forget
notify_user.send_with_options(             # with options
    args=(42, "sos_triggered"),
    delay=5000,                             # delay 5 seconds
)
# dramatiq --processes 4 --threads 8 mymodule

# ── Ray -- distributed Python across machines ─────────────
import ray

ray.init()   # local, or ray.init(address="ray://head:10001") for cluster

@ray.remote
def compute(x: float) -> float:
    return x ** 2

@ray.remote(num_cpus=4, num_gpus=1)   # resource requirements
def gpu_compute(data):
    return model.predict(data)

# Fire off 10,000 tasks in parallel across all CPUs/nodes
futures = [compute.remote(i) for i in range(10_000)]
results = ray.get(futures)           # blocks until all done
results = ray.get(futures[:100])     # only first 100

# Ray Actors -- stateful distributed objects
@ray.remote
class ModelServer:
    def __init__(self, model_path: str):
        self.model = load_model(model_path)

    def predict(self, features: list) -> list:
        return self.model.predict(features)

server = ModelServer.remote("model.pt")
future = server.predict.remote([[1.0, 2.0, 3.0]])
result = ray.get(future)

# Ray Data -- distributed DataFrame operations
import ray.data
ds = ray.data.read_parquet("s3://bucket/data/*.parquet")
result = ds.filter(lambda r: r["score"] > 0.5).map(transform_fn)