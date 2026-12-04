import asyncio
import os
import io
import socket
import time
import uuid
import logging
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urlsplit

import httpx
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from PIL import Image, UnidentifiedImageError

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("haystack.frontend")

DIRECTORY_URL = os.getenv("DIRECTORY_URL", "http://directory:8200").rstrip("/")
DIRECTORY_FALLBACK_URL = os.getenv("DIRECTORY_FALLBACK_URL", "").rstrip("/")
CACHE_URL = os.getenv("CACHE_URL", "http://cache:8300").rstrip("/")
STORE_URLS = [x.strip().rstrip("/") for x in os.getenv(
    "STORE_URLS", "http://store1:8101,http://store2:8101"
).split(",") if x.strip()]
PRIMARY_STORE_URL = os.getenv("PRIMARY_STORE_URL", STORE_URLS[0] if STORE_URLS else "").rstrip("/")
THUMB_MAX = int(os.getenv("THUMB_MAX", "320"))
HTTP_TIMEOUT = httpx.Timeout(float(os.getenv("HTTP_TIMEOUT", "5")), connect=1.0)
# Cache is optional: fail fast (incl. DNS/connect) so a dead cache looks like a miss.
CACHE_TIMEOUT = httpx.Timeout(1.0, connect=0.3)
# A store that failed a write is tried last for this long, so a dead store costs
# one failed attempt per window instead of one per upload.
STORE_DOWN_SECONDS = float(os.getenv("STORE_DOWN_SECONDS", "5"))

# --- Name resolution outside the request path ---------------------------------
# A dead dependency's hostname can make DNS lookups hang, and lookups share one
# small resolver pool, so a single dead name would stall requests to healthy
# hosts too. Like a production proxy, we resolve in the background with a
# dedicated pool, keep the last known address, and never resolve per request.
_dns_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="dns")
_ip_cache: dict[str, str] = {}
_pending: dict[str, "asyncio.Future"] = {}
DNS_REFRESH_SECONDS = float(os.getenv("DNS_REFRESH_SECONDS", "5"))


def _hosts() -> set[str]:
    urls = [DIRECTORY_URL, DIRECTORY_FALLBACK_URL, CACHE_URL, PRIMARY_STORE_URL, *STORE_URLS]
    return {h for h in (urlsplit(u).hostname for u in urls if u) if h}


def rurl(url: str) -> str:
    """Swap a hostname for its last known IP so requests never wait on DNS."""
    p = urlsplit(url)
    ip = _ip_cache.get(p.hostname or "")
    if not ip:
        return url
    return url.replace(p.netloc, p.netloc.replace(p.hostname, ip, 1), 1)


async def _resolve(host: str) -> None:
    fut = _pending.get(host)
    if fut is None or fut.done():   # at most one lookup in flight per host
        fut = asyncio.get_running_loop().run_in_executor(_dns_pool, socket.gethostbyname, host)
        fut.add_done_callback(lambda f: f.cancelled() or f.exception())
        _pending[host] = fut
    try:
        ip = await asyncio.wait_for(asyncio.shield(fut), 2.0)
    except Exception:
        return                      # keep the last known address
    if _ip_cache.get(host) != ip:
        log.info("Resolved %s -> %s", host, ip)
    _ip_cache[host] = ip


async def _dns_refresher() -> None:
    while True:
        await asyncio.gather(*(_resolve(h) for h in _hosts()))
        await asyncio.sleep(DNS_REFRESH_SECONDS)


app = FastAPI(title="Haystack Front End", version="1.1.0")


@app.on_event("startup")
async def start_dns_refresher() -> None:
    await asyncio.gather(*(_resolve(h) for h in _hosts()))
    asyncio.create_task(_dns_refresher())


cache_hits = 0
cache_down_until = 0.0   # circuit breaker: skip the cache until this monotonic time
cache_misses = 0
read_count = 0
read_latencies_ms: list[float] = []
disk_reads = 0
store_down_until: dict[str, float] = {}   # store base URL -> monotonic time until tried last
write_failovers = 0                       # uploads accepted by a store other than the first choice


def encode_webp(png_bytes: bytes) -> tuple[bytes, bytes]:
    """Return full-size WebP and thumbnail WebP from a PNG upload."""
    try:
        image = Image.open(io.BytesIO(png_bytes))
        image.load()
    except (UnidentifiedImageError, OSError):
        raise HTTPException(status_code=400, detail="Request body must be a valid PNG image")

    if image.format != "PNG":
        raise HTTPException(status_code=400, detail="Content-Type/body must be PNG")

    if image.mode not in ("RGB", "RGBA"):
        image = image.convert("RGBA" if "transparency" in image.info else "RGB")

    full = io.BytesIO()
    image.save(full, format="WEBP", quality=90, method=4)

    thumb_image = image.copy()
    thumb_image.thumbnail((THUMB_MAX, THUMB_MAX), Image.Resampling.LANCZOS)
    thumb = io.BytesIO()
    thumb_image.save(thumb, format="WEBP", quality=78, method=4)
    return full.getvalue(), thumb.getvalue()


async def directory_call(method: str, path: str, **kw) -> httpx.Response:
    """Try the directory cache node first, then the directory proxy directly, so
    losing the cache node degrades lookups instead of breaking them."""
    last: Exception | None = None
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
        for base in [u for u in (DIRECTORY_URL, DIRECTORY_FALLBACK_URL) if u]:
            try:
                return await client.request(method, f"{rurl(base)}{path}", **kw)
            except httpx.HTTPError as exc:
                last = exc
                log.warning("Directory %s failed on %s: %s: %s", method, base, type(exc).__name__, exc)
    raise HTTPException(status_code=503, detail=f"Directory unavailable: {last}")


async def directory_get(photo_id: str) -> dict[str, Any]:
    r = await directory_call("GET", f"/photos/{photo_id}")
    if r.status_code == 404:
        raise HTTPException(status_code=404, detail="Photo not found")
    if r.status_code != 200:
        raise HTTPException(status_code=503, detail="Directory lookup failed")
    return r.json()


async def directory_register(photo_id: str, replicas: list[str]) -> None:
    payload = {
        "id": photo_id,
        "sizes": ["full", "thumb"],
        "format": "webp",
        "replicas": replicas,
    }
    r = await directory_call("POST", "/photos", json=payload)
    if r.status_code not in (200, 201, 204):
        raise HTTPException(status_code=503, detail="Directory registration failed")


async def directory_delete(photo_id: str) -> None:
    r = await directory_call("DELETE", f"/photos/{photo_id}")
    if r.status_code not in (200, 204, 404):
        raise HTTPException(status_code=503, detail="Directory deletion failed")


def write_order(prefer: str | None = None) -> list[str]:
    """Stores to try for a write: preferred first, then healthy ones in
    configured order, then recently failed ones as a last resort."""
    now = time.monotonic()
    healthy = [u for u in STORE_URLS if store_down_until.get(u, 0.0) <= now]
    recent_failures = [u for u in STORE_URLS if u not in healthy]
    order = healthy + recent_failures
    if prefer in order:
        order.remove(prefer)
        order.insert(0, prefer)
    return order


async def store_put(photo_id: str, size: str, data: bytes, prefer: str | None = None) -> str:
    """Write to the first store that accepts the object and return that store's URL.
    The accepting store replicates to its peer; if the peer is down, store sync
    copies the object later."""
    global write_failovers
    if not STORE_URLS:
        raise HTTPException(status_code=503, detail="No photo store configured")
    last = "no store tried"
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
        for base in write_order(prefer):
            try:
                r = await client.put(
                    f"{rurl(base)}/objects/{photo_id}/{size}",
                    content=data,
                    headers={"Content-Type": "image/webp"},
                )
            except httpx.HTTPError as exc:
                store_down_until[base] = time.monotonic() + STORE_DOWN_SECONDS
                last = f"{base}: {type(exc).__name__}"
                log.warning("Store write failed on %s: %s: %s", base, type(exc).__name__, exc)
                continue
            if r.status_code in (200, 201, 204):
                if base != STORE_URLS[0]:
                    write_failovers += 1
                return base
            last = f"{base}: HTTP {r.status_code}"
            log.warning("Store write rejected by %s: HTTP %s", base, r.status_code)
    raise HTTPException(status_code=503, detail=f"No photo store accepted the write ({last})")


def cache_available() -> bool:
    return time.monotonic() >= cache_down_until


def cache_failed(exc: Exception) -> None:
    """Open the breaker for 5 s so a dead cache costs one probe, not one per read."""
    global cache_down_until
    if cache_available():
        log.warning("Cache unavailable (%s: %s); bypassing for 5s", type(exc).__name__, exc)
    cache_down_until = time.monotonic() + 5.0


CACHE_FETCH_TIMEOUT = httpx.Timeout(8.0, connect=0.3)


async def cache_get(photo_id: str, size: str, replicas: list[str]) -> bytes | None:
    """Read through the cache node: on a miss the cache itself fetches from the stores.
    Returns None if the cache node is unavailable (the caller falls through to the
    stores); raises 404 if the stores report the photo missing."""
    global cache_hits, cache_misses, disk_reads
    if not cache_available():
        cache_misses += 1
        return None
    async with httpx.AsyncClient(timeout=CACHE_FETCH_TIMEOUT) as client:
        try:
            r = await client.get(
                f"{rurl(CACHE_URL)}/objects/{photo_id}/{size}",
                params={"replicas": ",".join(replicas)},
            )
        except httpx.HTTPError as exc:
            cache_failed(exc)
            cache_misses += 1
            return None
    if r.status_code == 200:
        if r.headers.get("x-cache") == "HIT":
            cache_hits += 1
        else:
            cache_misses += 1
            disk_reads += 1          # the cache had to read a store
        return r.content
    cache_misses += 1
    if r.status_code == 404:
        raise HTTPException(status_code=404, detail="Photo not found on available stores")
    cache_failed(RuntimeError(f"cache returned HTTP {r.status_code}"))
    return None


async def cache_delete(photo_id: str) -> None:
    async with httpx.AsyncClient(timeout=CACHE_TIMEOUT) as client:
        try:
            r = await client.delete(f"{rurl(CACHE_URL)}/objects/{photo_id}")
            if r.status_code not in (200, 204, 404):
                log.warning("Cache invalidation returned %s for %s", r.status_code, photo_id)
        except httpx.HTTPError:
            log.warning("Cache unavailable during deletion of %s", photo_id)


def normalize_replicas(metadata: dict[str, Any]) -> list[str]:
    # Directory contract: replicas is a list of base URLs such as
    # ["http://store1:8101", "http://store2:8101"].
    replicas = metadata.get("replicas", [])
    return [str(x).rstrip("/") for x in replicas if x]


async def store_read(photo_id: str, size: str, replicas: list[str]) -> bytes:
    global disk_reads
    urls = replicas or STORE_URLS
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
        for base in urls:
            try:
                r = await client.get(f"{rurl(base)}/objects/{photo_id}/{size}")
            except httpx.HTTPError as exc:
                log.warning("Store read failed on %s: %s: %s", base, type(exc).__name__, exc)
                continue
            if r.status_code == 200:
                disk_reads += 1
                return r.content
            if r.status_code == 404:
                continue
    raise HTTPException(status_code=404, detail="Photo not found on available stores")


@app.post("/photos", status_code=201)
async def upload_photo(request: Request):
    content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
    if content_type != "image/png":
        raise HTTPException(status_code=415, detail="Content-Type must be image/png")

    body = await request.body()
    if not body:
        raise HTTPException(status_code=400, detail="Empty image body")

    full, thumb = encode_webp(body)
    photo_id = uuid.uuid4().hex

    # Any available store accepts the write and replicates to its peer. Both sizes
    # go to the same store (the thumb prefers whichever store took the full image).
    first = await store_put(photo_id, "full", full)
    await store_put(photo_id, "thumb", thumb, prefer=first)

    # Directory is registered only after a store confirms the writes. It lists every
    # replica; a read that hits a store still missing the object (peer was down)
    # falls through to the next replica until store sync catches up.
    await directory_register(photo_id, STORE_URLS)
    return JSONResponse(status_code=201, content={"id": photo_id})


@app.get("/photos/{photo_id}")
async def read_photo(photo_id: str, size: str = "full"):
    global read_count
    if size not in ("full", "thumb"):
        raise HTTPException(status_code=400, detail="size must be 'full' or 'thumb'")

    started = time.perf_counter()
    metadata = await directory_get(photo_id)
    replicas = normalize_replicas(metadata)

    data = await cache_get(photo_id, size, replicas)
    if data is None:
        # Cache node unavailable: fall through to the stores directly.
        data = await store_read(photo_id, size, replicas)

    elapsed = (time.perf_counter() - started) * 1000
    read_count += 1
    read_latencies_ms.append(elapsed)
    if len(read_latencies_ms) > 10000:
        del read_latencies_ms[:5000]

    return Response(content=data, media_type="image/webp")


@app.delete("/photos/{photo_id}", status_code=204)
async def delete_photo(photo_id: str):
    # Mark the photo unavailable in the directory first so new reads stop.
    # Then invalidate cache and issue tombstones to every configured store.
    await directory_delete(photo_id)
    await cache_delete(photo_id)

    errors = []
    async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
        for base in STORE_URLS:
            try:
                r = await client.delete(f"{rurl(base)}/objects/{photo_id}")
                if r.status_code not in (200, 204, 404):
                    errors.append(f"{base}: HTTP {r.status_code}")
            except httpx.HTTPError as exc:
                errors.append(f"{base}: {exc}")

    if errors:
        # The directory already dropped the photo, so the delete succeeded for the
        # client. Store sync propagates the tombstone to any store that missed it.
        log.error("Delete replication incomplete for %s: %s (store sync will repair)", photo_id, errors)
    return Response(status_code=204)


@app.get("/healthz")
async def health():
    # Ready when the directory can be reached (via the cache node or directly).
    async with httpx.AsyncClient(timeout=2.0) as client:
        for base in [u for u in (DIRECTORY_URL, DIRECTORY_FALLBACK_URL) if u]:
            try:
                r = await client.get(f"{rurl(base)}/healthz")
                if r.status_code == 200:
                    return {"status": "ok"}
            except httpx.HTTPError:
                continue
    raise HTTPException(status_code=503, detail="Directory is not healthy")


@app.get("/metrics", response_class=Response)
async def metrics():
    latencies = sorted(read_latencies_ms)
    p50 = latencies[int(0.50 * (len(latencies) - 1))] if latencies else 0.0
    p99 = latencies[int(0.99 * (len(latencies) - 1))] if latencies else 0.0
    body = (
        "# HELP haystack_cache_hits_total Number of cache hits\n"
        "# TYPE haystack_cache_hits_total counter\n"
        f"haystack_cache_hits_total {cache_hits}\n"
        "# HELP haystack_cache_misses_total Number of cache misses\n"
        "# TYPE haystack_cache_misses_total counter\n"
        f"haystack_cache_misses_total {cache_misses}\n"
        "# HELP haystack_read_latency_ms_p50 Median read latency in milliseconds\n"
        "# TYPE haystack_read_latency_ms_p50 gauge\n"
        f"haystack_read_latency_ms_p50 {p50:.3f}\n"
        "# HELP haystack_read_latency_ms_p99 99th percentile read latency in milliseconds\n"
        "# TYPE haystack_read_latency_ms_p99 gauge\n"
        f"haystack_read_latency_ms_p99 {p99:.3f}\n"
        "# HELP haystack_disk_reads_total Number of store reads made by front end\n"
        "# TYPE haystack_disk_reads_total counter\n"
        f"haystack_disk_reads_total {disk_reads}\n"
        "# HELP haystack_reads_total Number of successful reads\n"
        "# TYPE haystack_reads_total counter\n"
        f"haystack_reads_total {read_count}\n"
        "# HELP haystack_write_failovers_total Uploads accepted by a store other than the first choice\n"
        "# TYPE haystack_write_failovers_total counter\n"
        f"haystack_write_failovers_total {write_failovers}\n"
    )
    return Response(content=body, media_type="text/plain; version=0.0.4")