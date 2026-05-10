import asyncio, time

# ── Coroutine vs Task vs Future ───────────────────────────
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

# ── await suspends and yields control ────────────────────
async def slow_fetch(url: str):
    await asyncio.sleep(1)   # yields control to event loop for 1s
    return {"url": url}

# ── gather -- run multiple coroutines CONCURRENTLY ───────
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

# ── gather with error handling ────────────────────────────
async def main_safe():
    results = await asyncio.gather(
        slow_fetch("url1"),
        slow_fetch("url2"),
        slow_fetch("url3"),
        return_exceptions=True,   # don't cancel others on failure
    )
    for r in results:
        if isinstance(r, Exception):
            print(f"Failed: {r}")
        else:
            print(f"Got: {r}")

# ── TaskGroup -- structured concurrency (Python 3.11+) ───
async def main_taskgroup():
    async with asyncio.TaskGroup() as tg:
        task1 = tg.create_task(slow_fetch("url1"))
        task2 = tg.create_task(slow_fetch("url2"))
        task3 = tg.create_task(slow_fetch("url3"))
    # EXITS when ALL tasks complete
    # If ANY task raises, ALL others are cancelled immediately
    # Much safer than bare gather() for production code
    results = [task1.result(), task2.result(), task3.result()]