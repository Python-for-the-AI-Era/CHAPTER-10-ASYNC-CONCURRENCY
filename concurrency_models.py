import threading, multiprocessing, concurrent.futures, asyncio

# ── threading -- good for I/O-bound, limited by GIL for CPU ─
def download(url: str):
    return requests.get(url).text   # blocks on I/O, releases GIL

# Thread pool -- manages thread lifecycle
with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
    futures = [pool.submit(download, url) for url in urls]
    results = [f.result() for f in concurrent.futures.as_completed(futures)]

# Direct thread creation (rare -- prefer ThreadPoolExecutor)
t = threading.Thread(target=worker_fn, args=(arg1,), daemon=True)
t.start()
t.join(timeout=10)   # wait up to 10s

# Thread-safe data sharing
lock = threading.Lock()
with lock: shared_counter += 1    # exclusive access

event = threading.Event()
event.set()                       # signal waiting threads
event.wait(timeout=5)             # block until set

# ── multiprocessing -- true parallelism for CPU work ─────
def cpu_task(n: int) -> int:
    return sum(i*i for i in range(n))   # pure CPU, no I/O

# Process pool -- each process has own GIL and memory space
with concurrent.futures.ProcessPoolExecutor(max_workers=8) as pool:
    results = list(pool.map(cpu_task, [10_000_000]*8))
# 8 cores => ~8x speedup for pure CPU work

# Shared memory (Python 3.8+)
from multiprocessing import shared_memory
shm = shared_memory.SharedMemory(create=True, size=1024)
# Access from multiple processes without pickling

# ── as_completed -- process results as they arrive ────────
with concurrent.futures.ThreadPoolExecutor() as pool:
    futures = {pool.submit(fetch, url): url for url in urls}
    for future in concurrent.futures.as_completed(futures):
        url = futures[future]
        try:
            result = future.result()
        except Exception as e:
            print(f"{url} failed: {e}")

# ── Choosing the right tool ───────────────────────────────
# asyncio:         I/O-bound, many concurrent connections, single process
# threading:       I/O-bound, legacy code, third-party blocking APIs
# multiprocessing: CPU-bound, parallel computation, separate memory safe
# Celery/RQ:       background tasks, distributed work, persistence needed
# Ray:             distributed computing, ML workloads, cluster scale