import asyncio
from contextlib import asynccontextmanager

# ── Semaphore -- limit concurrency ────────────────────────
async def main():
    sem = asyncio.Semaphore(10)   # max 10 concurrent

    async def limited(url: str):
        async with sem:            # blocks until slot available
            return await fetch(url)

    urls = [f"https://api.example.com/item/{i}" for i in range(1000)]
    results = await asyncio.gather(*[limited(u) for u in urls])
    # 1000 requests but max 10 in flight at any time

# ── asyncio.Queue -- producer / consumer pattern ──────────
async def main_queue():
    queue = asyncio.Queue(maxsize=100)   # blocks producer when full

    async def producer():
        for i in range(200):
            await queue.put(i)          # blocks if queue full# blocks until item available
            if item is None:
                queue.task_done()
                break
            await asyncio.sleep(0.01)   # simulate processing
            queue.task_done()

    await asyncio.gather(
        producer(),
        *[consumer(i) for i in range(5)],
    )
    await queue.join()   # wait until all items processed

# ── Timeout ───────────────────────────────────────────────
async def with_timeout():
    try:
        result = await asyncio.wait_for(slow_fetch("url"), timeout=5.0)
    except asyncio.TimeoutError:
        print("Request timed out after 5s")

    # Python 3.11+: timeout context manager
    async with asyncio.timeout(5.0):
        result = await slow_fetch("url")   # raises TimeoutError if >5s

# ── asyncio.Event, Lock, Condition ───────────────────────
async def sync_example():
    event = asyncio.Event()
    lock  = asyncio.Lock()
    cond  = asyncio.Condition()

    # Event -- one coroutine signals, others wait
    async def waiter():
        await event.wait()     # block until set()
        print("Event fired!")
    async def setter():
        await asyncio.sleep(1)
        event.set()            # wakes all waiters

    # Lock -- mutual exclusion
    async def critical_section():
        async with lock:
            await asyncio.sleep(0.1)  # only one at a time

# ── run_in_executor -- blocking code without blocking loop ─
import concurrent.futures

async def run_blocking():
    loop = asyncio.get_running_loop()

    # Thread pool -- good for blocking I/O (DB drivers, file ops)
    result = await loop.run_in_executor(None, blocking_db_call, arg)

    # Process pool -- good for CPU-bound work
    with concurrent.futures.ProcessPoolExecutor() as pool:
        result = await loop.run_in_executor(pool, cpu_heavy_fn, data)

# ── asynccontextmanager ───────────────────────────────────
@asynccontextmanager
async def managed_connection(url: str):
    conn = await create_connection(url)
    try:
        yield conn
    finally:
        await conn.close()

async def use_it():
    async with managed_connection("db://localhost") as conn:
        result = await conn.execute("SELECT 1")

# ── Async generators ──────────────────────────────────────
async def paginated_fetch(base_url: str):
    page = 1
    while True:
        data = await fetch(f"{base_url}?page={page}")
        if not data:
            break
        for item in data:
            yield item         # async generator
        page += 1

async def consume():
    async for item in paginated_fetch("https://api.example.com/items"):
        process(item)          # async for loop

# ── uvloop -- faster event loop (Linux/macOS) ─────────────
import uvloop
asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
asyncio.run(main())   # now uses uvloop -- typically 2-4x faster