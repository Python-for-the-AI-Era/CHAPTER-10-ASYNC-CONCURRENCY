import httpx, asyncio

# ── httpx -- async HTTP (and sync compatible) ─────────────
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

# ── Retry logic with tenacity ─────────────────────────────
from tenacity import retry, stop_after_attempt, wait_exponential

@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=1, max=10))
async def resilient_fetch(url: str):
    async with httpx.AsyncClient() as client:
        r = await client.get(url)
        r.raise_for_status()
        return r.json()

# ── aiohttp -- alternative, also widely used ─────────────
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