"""Directory cache node: in-memory LRU+TTL cache in front of the directory proxy.
Reads are served from memory; writes pass through and invalidate the entry.
An epoch counter stops a read that raced with a write from re-filling a stale entry."""
import json
import os
import time
from collections import OrderedDict

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

UPSTREAM = os.getenv("UPSTREAM_URL", "http://directory_lb:8200").rstrip("/")
TTL = float(os.getenv("ENTRY_TTL", "30"))
MAX_ENTRIES = int(os.getenv("MAX_ENTRIES", "10000"))
TIMEOUT = httpx.Timeout(5.0, connect=1.0)
app = FastAPI(title="Haystack Directory Cache")
entries: "OrderedDict[str, tuple[float, dict]]" = OrderedDict()
stats = {"hits": 0, "misses": 0, "invalidations": 0, "upstream_errors": 0,
         "stale_fills_skipped": 0}


class Fetch:
    """Marker for one in-flight upstream lookup. Hashed by identity."""
    __slots__ = ("stale",)

    def __init__(self) -> None:
        self.stale = False


inflight: "dict[str, set[Fetch]]" = {}


def invalidate(pid: str) -> None:
    entries.pop(pid, None)
    for fetch in inflight.get(pid, ()):
        fetch.stale = True                   # only lookups of THIS photo are affected
    stats["invalidations"] += 1


@app.get("/photos/{pid}")
async def lookup(pid: str):
    hit = entries.get(pid)
    if hit and time.monotonic() - hit[0] < TTL:
        entries.move_to_end(pid)
        stats["hits"] += 1
        return JSONResponse(hit[1])
    stats["misses"] += 1

    fetch = Fetch()
    inflight.setdefault(pid, set()).add(fetch)
    try:
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT) as c:
                r = await c.get(f"{UPSTREAM}/photos/{pid}")
        except httpx.HTTPError:
            stats["upstream_errors"] += 1
            return Response(status_code=503)
        if r.status_code == 200:
            body = r.json()
            if fetch.stale:                  # this photo was written during the fetch
                stats["stale_fills_skipped"] += 1
            else:
                entries[pid] = (time.monotonic(), body)
                while len(entries) > MAX_ENTRIES:
                    entries.popitem(last=False)
            return JSONResponse(body)
        entries.pop(pid, None)
        return Response(status_code=404 if r.status_code == 404 else 502)
    finally:
        pending = inflight.get(pid)
        if pending is not None:
            pending.discard(fetch)
            if not pending:
                del inflight[pid]


@app.post("/photos")
async def register(request: Request):
    body = await request.body()
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as c:
            r = await c.post(f"{UPSTREAM}/photos", content=body, headers={"content-type": "application/json"})
    except httpx.HTTPError:
        stats["upstream_errors"] += 1
        return Response(status_code=503)
    try:
        invalidate(json.loads(body)["id"])
    except Exception:
        pass
    return Response(r.content, status_code=r.status_code, media_type="application/json")


@app.delete("/photos/{pid}")
async def delete(pid: str):
    invalidate(pid)                          # before AND after, so no window serves stale data
    try:
        async with httpx.AsyncClient(timeout=TIMEOUT) as c:
            r = await c.delete(f"{UPSTREAM}/photos/{pid}")
    except httpx.HTTPError:
        stats["upstream_errors"] += 1
        return Response(status_code=503)
    invalidate(pid)
    return Response(status_code=r.status_code)


@app.get("/healthz")
async def health():
    return {"status": "ok", "entries": len(entries)}


@app.get("/metrics", response_class=Response)
async def metrics():
    body = "".join(f"haystack_directory_cache_{k}_total {v}\n" for k, v in stats.items())
    body += f"haystack_directory_cache_entries {len(entries)}\n"
    body += f"haystack_directory_cache_inflight {sum(len(s) for s in inflight.values())}\n"
    return Response(body, media_type="text/plain; version=0.0.4")