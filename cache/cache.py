"""Haystack photo cache (Member 4): read-through cache over Redis (LRU, no persistence).
GET /objects/{id}/{size}?replicas=url1,url2
  hit  -> bytes from Redis,                    header X-Cache: HIT
  miss -> the cache itself fetches from the stores, fills Redis, header X-Cache: MISS
Delete writes a short-lived tombstone so a racing read cannot re-cache a deleted photo."""
import asyncio, logging, os, socket
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import httpx
import redis.asyncio as redis
from fastapi import FastAPI, Response

log = logging.getLogger("haystack.cache")
logging.basicConfig(level=logging.INFO)

r = redis.from_url(os.getenv("REDIS_URL", "redis://cache_redis:6379"))
TTL = int(os.getenv("CACHE_TTL", "3600"))
TOMB_TTL = int(os.getenv("TOMBSTONE_TTL", "60"))
SIZES = ("full", "thumb")
STORE_TIMEOUT = httpx.Timeout(3.0, connect=1.0)
STORE_URLS = [u.strip() for u in os.getenv("STORE_URLS", "").split(",") if u.strip()]
app = FastAPI(title="Haystack Cache")
stats = {"hits": 0, "misses": 0, "puts": 0, "invalidations": 0, "store_fetch_failures": 0}

# Name resolution outside the request path (same approach as the front end): a dead
# store's hostname must not stall lookups for healthy hosts.
_dns_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="dns")
_ip_cache: dict[str, str] = {}
_pending: dict[str, "asyncio.Future"] = {}


def rurl(url: str) -> str:
    p = urlsplit(url)
    ip = _ip_cache.get(p.hostname or "")
    return url.replace(p.netloc, p.netloc.replace(p.hostname, ip, 1), 1) if ip else url


async def _resolve(host: str) -> None:
    fut = _pending.get(host)
    if fut is None or fut.done():
        fut = asyncio.get_running_loop().run_in_executor(_dns_pool, socket.gethostbyname, host)
        fut.add_done_callback(lambda f: f.cancelled() or f.exception())
        _pending[host] = fut
    try:
        _ip_cache[host] = await asyncio.wait_for(asyncio.shield(fut), 2.0)
    except Exception:
        pass


async def _refresher() -> None:
    hosts = {h for h in (urlsplit(u).hostname for u in STORE_URLS) if h}
    while True:
        await asyncio.gather(*(_resolve(h) for h in hosts))
        await asyncio.sleep(5)


@app.on_event("startup")
async def startup() -> None:
    asyncio.create_task(_refresher())


async def fetch_from_stores(pid: str, size: str, replicas: list[str]) -> tuple[bytes | None, bool]:
    """Returns (bytes, any_store_said_404). Tries each replica in order."""
    saw_404 = False
    async with httpx.AsyncClient(timeout=STORE_TIMEOUT) as client:
        for base in replicas:
            try:
                resp = await client.get(f"{rurl(base)}/objects/{pid}/{size}")
            except httpx.HTTPError as exc:
                stats["store_fetch_failures"] += 1
                log.warning("Store fetch failed on %s: %s: %s", base, type(exc).__name__, exc)
                continue
            if resp.status_code == 200:
                return resp.content, saw_404
            if resp.status_code == 404:
                saw_404 = True
    return None, saw_404


@app.get("/objects/{pid}/{size}")
async def get(pid: str, size: str, replicas: str = ""):
    if size not in SIZES:
        return Response(status_code=400)
    key = f"obj:{pid}:{size}"
    data = await r.get(key)
    if data is not None:
        stats["hits"] += 1
        return Response(data, media_type="image/webp", headers={"X-Cache": "HIT"})
    stats["misses"] += 1
    urls = [u.strip().rstrip("/") for u in replicas.split(",") if u.strip()]
    if not urls:
        return Response(status_code=404, headers={"X-Cache": "MISS"})
    data, saw_404 = await fetch_from_stores(pid, size, urls)
    if data is None:
        # 404 only if a store actually said so; if every store errored, report 502.
        return Response(status_code=404 if saw_404 else 502, headers={"X-Cache": "MISS"})
    if not await r.exists(f"dead:{pid}"):
        await r.set(key, data, ex=TTL)
        stats["puts"] += 1
    return Response(data, media_type="image/webp", headers={"X-Cache": "MISS"})


@app.delete("/objects/{pid}", status_code=204)
async def delete(pid: str):
    await r.set(f"dead:{pid}", 1, ex=TOMB_TTL)
    await r.delete(*[f"obj:{pid}:{s}" for s in SIZES])
    stats["invalidations"] += 1
    return Response(status_code=204)


@app.get("/healthz")
async def health():
    await r.ping()
    return {"status": "ok"}


@app.get("/metrics", response_class=Response)
async def metrics():
    body = "".join(f"haystack_cache_{k}_total {v}\n" for k, v in stats.items())
    return Response(body, media_type="text/plain; version=0.0.4")
