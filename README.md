# CHAPTER 10 — ASYNC & CONCURRENCY

A comprehensive collection of Python concurrency patterns covering asyncio, threading, multiprocessing, distributed task queues, and modern async HTTP clients.

## 📁 Project Structure

```
CHAPTER 10 — ASYNC & CONCURRENCY/
├── asyncio_internals.py          # Core asyncio concepts and patterns
├── asyncio_advanced.py          # Advanced asyncio features
├── async_http.py                # Async HTTP clients (httpx, aiohttp)
├── celery_complete.py           # Distributed task queue with Celery
├── rq_dramatiq_ray.py           # Alternative task systems
├── concurrency_models.py        # Threading vs multiprocessing comparison
└── README.md                    # This file
```

## 🚀 Features

### Async Programming
- **asyncio Core**: Coroutines, tasks, event loop, structured concurrency
- **TaskGroup**: Modern structured concurrency (Python 3.11+)
- **Async HTTP**: httpx and aiohttp for concurrent API calls
- **Error Handling**: Robust exception handling in async contexts

### Distributed Computing
- **Celery**: Production-ready distributed task queue
- **RQ**: Simple Redis-based job queue
- **Dramatiq**: Modern Celery alternative
- **Ray**: Distributed computing and ML workloads

### Concurrency Models
- **Threading**: I/O-bound concurrency with thread pools
- **Multiprocessing**: CPU-bound parallelism
- **Comparison**: When to use each model

## 📋 Usage Examples

### AsyncIO Internals (`asyncio_internals.py`)
```python
import asyncio, time

# Coroutine vs Task vs Future
async def my_coroutine():
    return 42

coro = my_coroutine()    # coroutine object -- NOT running yet
type(coro)               # <class 'coroutine'>

# asyncio.run() creates loop, runs coroutine, closes loop
result = asyncio.run(my_coroutine())   # 42

# Task -- wraps coroutine and schedules it on the loop
async def main():
    task = asyncio.create_task(my_coroutine())
    # task is now SCHEDULED (will run when loop gets control)
    result = await task   # suspend here until task completes
    return result

# await suspends and yields control
async def slow_fetch(url: str):
    await asyncio.sleep(1)   # yields control to event loop for 1s
    return {"url": url}

# gather -- run multiple coroutines CONCURRENTLY
async def main():
    start = time.perf_counter()
    
    # Sequential (wrong for I/O-bound work):
    r1 = await slow_fetch("url1")   # waits 1s
    r2 = await slow_fetch("url2")   # waits another 1s = 2s total
    
    # Concurrent with gather (correct):
    r1, r2 = await asyncio.gather(
        slow_fetch("url1"),
        slow_fetch("url2"),
    )   # both run at same time = ~1s total
    
    elapsed = time.perf_counter() - start
    print(f"Elapsed: {elapsed:.2f}s")  # ~1.00s not 2.00s

# TaskGroup -- structured concurrency (Python 3.11+)
async def main_taskgroup():
    async with asyncio.TaskGroup() as tg:
        task1 = tg.create_task(slow_fetch("url1"))
        task2 = tg.create_task(slow_fetch("url2"))
        task3 = tg.create_task(slow_fetch("url3"))
    # EXITS when ALL tasks complete
    # If ANY task raises, ALL others are cancelled immediately
    # Much safer than bare gather() for production code
    results = [task1.result(), task2.result(), task3.result()]
```

### Async HTTP (`async_http.py`)
```python
import httpx, asyncio

async def fetch_many():
    # Use AsyncClient as context manager -- reuses connection pool
    async with httpx.AsyncClient(
        timeout=httpx.Timeout(5.0, connect=2.0),
        limits=httpx.Limits(max_connections=100, max_keepalive_connections=20),
        headers={"User-Agent": "MyApp/1.0"},
        follow_redirects=True,
    ) as client:
        
        # Basic GET
        r = await client.get("https://api.example.com/users")
        r.raise_for_status()
        users = r.json()
        
        # POST with JSON body
        r = await client.post(
            "https://api.example.com/users",
            json={"name": "Hila", "email": "hila@example.com"},
            headers={"Authorization": f"Bearer {token}"},
        )
        
        # Concurrent requests with semaphore
        sem = asyncio.Semaphore(20)
        async def get_one(uid: int):
            async with sem:
                r = await client.get(f"https://api.example.com/users/{uid}")
                return r.json()
        
        results = await asyncio.gather(*[get_one(i) for i in range(100)])
        
        # Streaming response -- don't load entire body in memory
        async with client.stream("GET", "https://example.com/large-file") as r:
            async for chunk in r.aiter_bytes(chunk_size=65536):
                await write_to_disk(chunk)

# Retry logic with tenacity
from tenacity import retry, stop_after_attempt, wait_exponential

@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=10))
async def resilient_fetch(url: str):
    async with httpx.AsyncClient() as client:
        r = await client.get(url)
        r.raise_for_status()
        return r.json()

# aiohttp -- alternative, also widely used
import aiohttp

async def aiohttp_example():
    connector = aiohttp.TCPConnector(limit=100, limit_per_host=10)
    async with aiohttp.ClientSession(connector=connector) as session:
        
        async with session.get("https://api.example.com/data") as resp:
            data = await resp.json()
        
        # WebSocket client
        async with session.ws_connect("wss://api.example.com/ws") as ws:
            await ws.send_json({"type": "subscribe", "channel": "alerts"})
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.TEXT:
                    data = msg.json()
                    await handle_alert(data)
                elif msg.type == aiohttp.WSMsgType.ERROR:
                    break
```

### Celery Distributed Tasks (`celery_complete.py`)
```python
from celery import Celery, group, chain, chord
from celery.utils.log import get_task_logger
from datetime import timedelta

# App creation and configuration
app = Celery("myapp",
             broker="redis://localhost:6379/0",
             backend="redis://localhost:6379/1")

app.conf.update(
    task_serializer         = "json",
    result_serializer       = "json",
    accept_content          = ["json"],
    task_acks_late          = True,    # ack AFTER task finishes
    task_reject_on_worker_lost = True, # requeue if worker crashes
    worker_prefetch_multiplier = 1,    # don't reserve more than 1 task
    task_soft_time_limit    = 300,     # raise SoftTimeLimitExceeded after 5 min
    task_time_limit         = 360,     # hard kill after 6 min
    task_track_started      = True,    # STARTED state visible
    result_expires          = 3600,    # results deleted after 1 hour
)

# Task definitions
@app.task(
    bind=True,
    name="myapp.tasks.send_email",
    max_retries=5,
    default_retry_delay=60,
    autoretry_for=(EmailServiceError, ConnectionError),
    retry_backoff=True,           # exponential backoff
    retry_backoff_max=600,        # max 10 min between retries
    retry_jitter=True,            # randomize backoff
)
def send_email(self, user_id: int, template: str, context: dict):
    try:
        user = User.objects.get(id=user_id)
        email_service.send(
            to=user.email,
            template=template,
            context=context,
        )
        logger.info(f"Email sent to {user.email}")
    except SoftTimeLimitExceeded:
        logger.warning(f"Email task {self.request.id} timed out")
        raise
    except Exception as exc:
        logger.error(f"Email failed: {exc}")
        raise self.retry(exc=exc, countdown=2 ** self.request.retries * 30)

@app.task(bind=True, soft_time_limit=120)
def process_upload(self, file_path: str, user_id: int):
    # Update task progress
    self.update_state(state="PROGRESS", meta={"current": 0, "total": 100})
    for i, chunk in enumerate(read_chunks(file_path)):
        process_chunk(chunk)
        self.update_state(state="PROGRESS", meta={"current": i, "total": 100})
    return {"processed": True, "file": file_path}

# Calling tasks
send_email.delay(user_id=42, template="welcome", context={})

# Full apply_async control
result = send_email.apply_async(
    args=[42],
    kwargs={"template": "welcome", "context": {}},
    countdown=30,          # delay 30 seconds
    eta=datetime(2025, 1, 1, 9, 0),  # run at specific time
    expires=3600,          # discard if not picked up within 1h
    priority=9,            # 0=low, 9=high
    queue="email",         # route to specific queue
    retry=True,
)

# Canvas: composing workflows
# chain -- sequential pipeline
workflow = chain(
    fetch_data.s(user_id=42),
    process_data.s(),
    send_report.s(email="hila@example.com"),
)
workflow.delay()

# group -- parallel fan-out
parallel_work = group(
    process_upload.s(f) for f in file_list
)
result = parallel_work.apply_async()
results = result.get()

# chord -- parallel then callback
job = chord(
    (process_upload.s(f) for f in file_list),
    send_report.s(),         # called with list of all results
)
job.delay()

# Beat scheduler -- periodic tasks
from celery.schedules import crontab
app.conf.beat_schedule = {
    "cleanup-every-midnight": {
        "task": "myapp.tasks.cleanup_expired_sessions",
        "schedule": crontab(hour=0, minute=0),
    },
    "hourly-health-check": {
        "task": "myapp.tasks.health_check",
        "schedule": timedelta(hours=1),
    },
}
```

### Alternative Task Systems (`rq_dramatiq_ray.py`)
```python
# RQ -- Redis Queue, simpler than Celery
from redis import Redis
from rq import Queue, Retry

redis_conn = Redis()
default_q = Queue("default", connection=redis_conn)

def send_push_notification(user_id: int, message: str):
    # plain Python function -- no decorators needed
    fcm.send(user_id, message)

job = default_q.enqueue(
    send_push_notification,
    user_id=42, message="SOS alert received",
    job_timeout=30,
    retry=Retry(max=3, interval=[10, 30, 60]),
    result_ttl=86400,   # keep result 24h
)

# Dramatiq -- modern Celery alternative
import dramatiq
from dramatiq.brokers.redis import RedisBroker

dramatiq.set_broker(RedisBroker(url="redis://localhost"))

@dramatiq.actor(
    queue_name="notifications",
    max_retries=5,
    min_backoff=1000,    # 1s initial
    max_backoff=60000,   # 60s max
    time_limit=30000,    # 30s hard limit
)
def notify_user(user_id: int, event: str):
    push_service.send(user_id, event)

notify_user.send(42, "sos_triggered")
notify_user.send_with_options(
    args=(42, "sos_triggered"),
    delay=5000,                             # delay 5 seconds
)

# Ray -- distributed Python across machines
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
```

### Concurrency Models (`concurrency_models.py`)
```python
import threading, multiprocessing, concurrent.futures, asyncio

# threading -- good for I/O-bound, limited by GIL for CPU
def download(url: str):
    return requests.get(url).text   # blocks on I/O, releases GIL

# Thread pool -- manages thread lifecycle
with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
    futures = [pool.submit(download, url) for url in urls]
    results = [f.result() for f in concurrent.futures.as_completed(futures)]

# Thread-safe data sharing
lock = threading.Lock()
with lock: shared_counter += 1    # exclusive access

event = threading.Event()
event.set()                       # signal waiting threads
event.wait(timeout=5)             # block until set

# multiprocessing -- true parallelism for CPU work
def cpu_task(n: int) -> int:
    return sum(i*i for i in range(n))   # pure CPU, no I/O

# Process pool -- each process has own GIL and memory space
with concurrent.futures.ProcessPoolExecutor(max_workers=8) as pool:
    results = list(pool.map(cpu_task, [10_000_000]*8))
# 8 cores => ~8x speedup for pure CPU work

# as_completed -- process results as they arrive
with concurrent.futures.ThreadPoolExecutor() as pool:
    futures = {pool.submit(fetch, url): url for url in urls}
    for future in concurrent.futures.as_completed(futures):
        url = futures[future]
        try:
            result = future.result()
        except Exception as e:
            print(f"{url} failed: {e}")

# Choosing the right tool
# asyncio:         I/O-bound, many concurrent connections, single process
# threading:       I/O-bound, legacy code, third-party blocking APIs
# multiprocessing: CPU-bound, parallel computation, separate memory safe
# Celery/RQ:       background tasks, distributed work, persistence needed
# Ray:             distributed computing, ML workloads, cluster scale
```

## 🛠️ Requirements

### Core Async
- **Python 3.11+** for TaskGroup (recommended)
- **asyncio**: Built into Python 3.7+
- **httpx**: `pip install httpx[http2]`
- **aiohttp**: `pip install aiohttp`
- **tenacity**: `pip install tenacity`

### Distributed Tasks
- **Celery**: `pip install celery redis`
- **RQ**: `pip install rq rq-scheduler`
- **Dramatiq**: `pip install dramatiq redis`
- **Ray**: `pip install ray[default]`

### Development
- **pytest**: `pip install pytest pytest-asyncio`
- **redis-server**: Required for all task queues

## 📚 Learning Objectives

This codebase demonstrates:

1. **Async Mastery**: Coroutines, tasks, event loop, structured concurrency
2. **HTTP Concurrency**: Async clients for high-performance API calls
3. **Distributed Computing**: Task queues, workers, scheduling, monitoring
4. **Performance Optimization**: Choosing the right concurrency model
5. **Error Handling**: Robust exception handling across all patterns
6. **Production Patterns**: Monitoring, retries, timeouts, resource management

## 🔧 Getting Started

1. Install core dependencies:
   ```bash
   pip install httpx[http2] aiohttp tenacity
   pip install celery redis rq rq-scheduler dramatiq ray[default]
   pip install pytest pytest-asyncio
   ```

2. Start Redis for task queues:
   ```bash
   redis-server
   ```

3. Run individual examples:
   ```bash
   python asyncio_internals.py
   python async_http.py
   python celery_complete.py
   python concurrency_models.py
   ```

4. Start Celery worker:
   ```bash
   celery -A myapp worker -l info -Q default,email,heavy
   celery -A myapp beat -l info
   ```

## 📖 Best Practices Covered

- **Structured Concurrency**: Use TaskGroup for safer async code
- **Connection Pooling**: Reuse connections for better performance
- **Error Isolation**: Handle failures without affecting other tasks
- **Resource Management**: Proper cleanup and timeout handling
- **Retry Strategies**: Exponential backoff with jitter
- **Monitoring**: Task status, progress tracking, health checks
- **Scalability**: Horizontal scaling with distributed workers

## 🚀 Advanced Topics

- **TaskGroup vs gather**: Structured concurrency benefits
- **Async Context Managers**: Resource management in async code
- **Distributed Computing**: Ray for ML and data processing
- **Workflow Orchestration**: Celery chains, groups, chords
- **Performance Tuning**: Worker optimization, connection limits
- **Monitoring**: Flower for Celery, Ray dashboard

## 🤝 Contributing

This is an educational repository. Feel free to:
- Add more concurrency patterns and examples
- Improve error handling and resilience
- Add performance benchmarks
- Update documentation with additional use cases
- Share optimization techniques

---

*Part of a larger educational series on Python advanced programming.*

