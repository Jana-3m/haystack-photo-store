import os
import json
import struct
import time
import zlib
import asyncio
import logging
from pathlib import Path
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException, Request, Response

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("haystack.store")

STORE_NAME = os.getenv("STORE_NAME", "store1")
VOLUME_PATH = Path(os.getenv("VOLUME_PATH", "/data/volume.hay"))
PEER_STORE_URLS = [x.strip().rstrip("/") for x in os.getenv("PEER_STORE_URLS", "").split(",") if x.strip()]
REPLICATE_TIMEOUT = float(os.getenv("REPLICATE_TIMEOUT", "4"))
SYNC_EVERY = float(os.getenv("SYNC_EVERY", "5"))
MAGIC = b"HYSTACK1"             # 8 bytes
HEADER_LEN = struct.Struct(">I")  # 4-byte unsigned big-endian
PAYLOAD_LEN = struct.Struct(">Q") # 8-byte unsigned big-endian

# Index: object key -> (payload offset, payload length, content type)
index: dict[str, tuple[int, int, str]] = {}
# Tombstones: keys that were deleted. Kept across compaction so that peer sync
# can never resurrect a deleted photo.
deleted: set[str] = set()
append_lock = asyncio.Lock()
disk_reads = 0
disk_writes = 0
sync_puts = 0        # objects this store pulled from its peer
sync_deletes = 0     # tombstones this store applied from its peer


def object_key(photo_id: str, size: str) -> str:
    return f"{photo_id}:{size}"


def ensure_volume():
    VOLUME_PATH.parent.mkdir(parents=True, exist_ok=True)
    VOLUME_PATH.touch(exist_ok=True)


def write_record(f, key: str, op: str, payload: bytes = b"",
                 content_type: str = "application/octet-stream") -> int:
    """Write one record to an open file. Returns the payload offset."""
    header = {
        "key": key,
        "op": op,
        "time": time.time(),
        "content_type": content_type,
        "crc32": zlib.crc32(payload) & 0xffffffff,
    }
    encoded = json.dumps(header, separators=(",", ":")).encode("utf-8")
    f.write(MAGIC)
    f.write(HEADER_LEN.pack(len(encoded)))
    f.write(PAYLOAD_LEN.pack(len(payload)))
    f.write(encoded)
    payload_offset = f.tell()
    f.write(payload)
    return payload_offset


def rebuild_index():
    """Scan the append-only volume and reconstruct latest live object locations."""
    global index, deleted
    index = {}
    deleted = set()
    ensure_volume()
    valid_end = 0

    with VOLUME_PATH.open("r+b") as f:
        while True:
            record_start = f.tell()
            magic = f.read(8)
            if not magic:
                valid_end = record_start
                break
            if len(magic) != 8 or magic != MAGIC:
                log.warning("Invalid record magic at byte %d; truncating tail", record_start)
                valid_end = record_start
                break

            raw_hlen = f.read(4)
            raw_plen = f.read(8)
            if len(raw_hlen) != 4 or len(raw_plen) != 8:
                log.warning("Incomplete record header at byte %d; truncating tail", record_start)
                valid_end = record_start
                break

            hlen = HEADER_LEN.unpack(raw_hlen)[0]
            plen = PAYLOAD_LEN.unpack(raw_plen)[0]
            if hlen <= 0 or hlen > 1024 * 1024:
                log.warning("Invalid header length at byte %d; truncating tail", record_start)
                valid_end = record_start
                break

            header_bytes = f.read(hlen)
            if len(header_bytes) != hlen:
                valid_end = record_start
                break
            try:
                header = json.loads(header_bytes.decode("utf-8"))
            except Exception:
                valid_end = record_start
                break

            payload_offset = f.tell()
            payload = f.read(plen)
            if len(payload) != plen:
                valid_end = record_start
                break

            key = str(header["key"])
            op = header["op"]
            if op == "PUT":
                expected_crc = int(header.get("crc32", -1))
                if (zlib.crc32(payload) & 0xffffffff) != expected_crc:
                    log.warning("CRC mismatch for %s; ignoring record", key)
                else:
                    index[key] = (payload_offset, plen, str(header.get("content_type", "application/octet-stream")))
                    deleted.discard(key)
            elif op == "DELETE":
                index.pop(key, None)
                deleted.add(key)
            else:
                log.warning("Unknown operation %r in record", op)

            valid_end = f.tell()

        # If the last write was interrupted, discard only the incomplete tail.
        f.seek(0, os.SEEK_END)
        if f.tell() != valid_end:
            f.truncate(valid_end)


def append_record(key: str, op: str, payload: bytes = b"", content_type: str = "application/octet-stream"):
    global disk_writes
    with VOLUME_PATH.open("ab") as f:
        payload_offset = write_record(f, key, op, payload, content_type)
        f.flush()
        os.fsync(f.fileno())
    disk_writes += 1
    if op == "PUT":
        index[key] = (payload_offset, len(payload), content_type)
        deleted.discard(key)
    else:
        index.pop(key, None)
        deleted.add(key)


def read_local(key: str) -> Optional[tuple[bytes, str]]:
    global disk_reads
    entry = index.get(key)
    if entry is None:
        return None
    offset, length, content_type = entry
    with VOLUME_PATH.open("rb") as f:
        f.seek(offset)
        data = f.read(length)
    if len(data) != length:
        raise IOError("Stored object is truncated")
    disk_reads += 1
    return data, content_type


async def replicate_put(photo_id: str, size: str, data: bytes, content_type: str):
    errors = []
    async with httpx.AsyncClient(timeout=REPLICATE_TIMEOUT) as client:
        for peer in PEER_STORE_URLS:
            try:
                r = await client.put(
                    f"{peer}/objects/{photo_id}/{size}",
                    content=data,
                    headers={
                        "Content-Type": content_type,
                        "X-Haystack-Replication": "1",
                    },
                )
                if r.status_code not in (200, 201, 204):
                    errors.append(f"{peer}: HTTP {r.status_code}")
            except httpx.HTTPError as exc:
                errors.append(f"{peer}: {exc}")
    if errors:
        raise HTTPException(status_code=503, detail="Local write succeeded but replica write failed: " + "; ".join(errors))


async def replicate_delete(photo_id: str):
    errors = []
    async with httpx.AsyncClient(timeout=REPLICATE_TIMEOUT) as client:
        for peer in PEER_STORE_URLS:
            try:
                r = await client.delete(
                    f"{peer}/objects/{photo_id}",
                    headers={"X-Haystack-Replication": "1"},
                )
                if r.status_code not in (200, 204, 404):
                    errors.append(f"{peer}: HTTP {r.status_code}")
            except httpx.HTTPError as exc:
                errors.append(f"{peer}: {exc}")
    if errors:
        raise HTTPException(status_code=503, detail="Local tombstone written but replica delete failed: " + "; ".join(errors))


def compact_volume():
    """Rewrite live objects (streamed one at a time) plus all tombstones to a fresh volume.

    Tombstones are kept on purpose: if they were dropped, the peer would still
    report the key as live on the next sync and this store would copy the
    deleted photo back."""
    global index, disk_writes
    ensure_volume()
    temp_path = VOLUME_PATH.with_suffix(VOLUME_PATH.suffix + ".compact")
    new_index = {}
    with VOLUME_PATH.open("rb") as src, temp_path.open("wb") as dst:
        for key, (offset, length, content_type) in list(index.items()):
            src.seek(offset)
            payload = src.read(length)
            if len(payload) != length:
                log.warning("Skipping truncated object %s during compaction", key)
                continue
            new_offset = write_record(dst, key, "PUT", payload, content_type)
            new_index[key] = (new_offset, length, content_type)
        for key in deleted:
            write_record(dst, key, "DELETE")
        dst.flush()
        os.fsync(dst.fileno())
    os.replace(temp_path, VOLUME_PATH)
    index = new_index
    disk_writes += len(new_index)
    return len(new_index)


# ---------------------------------------------------------------------------
# Peer sync (anti-entropy): after an outage, a store catches up on what it missed.
# Objects are immutable (UUID ids), so no timestamps are needed:
#   - a tombstone on either store beats a live copy
#   - a key that is live on the peer and unknown here is copied over
# ---------------------------------------------------------------------------
async def sync_once():
    global sync_puts, sync_deletes
    async with httpx.AsyncClient(timeout=5) as client:
        for peer in PEER_STORE_URLS:
            try:
                snap = (await client.get(f"{peer}/sync")).json()

                for key in snap["deleted"]:
                    async with append_lock:
                        if key in index:
                            append_record(key, "DELETE")
                            sync_deletes += 1

                for key in snap["live"]:
                    if key in index or key in deleted:
                        continue
                    photo_id, size = key.rsplit(":", 1)
                    r = await client.get(f"{peer}/objects/{photo_id}/{size}")
                    if r.status_code != 200:
                        continue
                    async with append_lock:
                        # re-check: an upload or delete may have landed while we fetched
                        if key not in index and key not in deleted:
                            append_record(key, "PUT", r.content,
                                          r.headers.get("content-type", "image/webp"))
                            sync_puts += 1
            except (httpx.HTTPError, ValueError, KeyError):
                pass    # peer down or not ready; try again next round


async def sync_loop():
    while True:
        await sync_once()
        await asyncio.sleep(SYNC_EVERY)


app = FastAPI(title=f"Haystack Photo Store ({STORE_NAME})", version="1.1.0")


@app.on_event("startup")
async def startup():
    rebuild_index()
    log.info("Store %s rebuilt index: %d objects, %d tombstones", STORE_NAME, len(index), len(deleted))
    if PEER_STORE_URLS:
        asyncio.create_task(sync_loop())


@app.put("/objects/{photo_id}/{size}", status_code=201)
async def put_object(photo_id: str, size: str, request: Request):
    if size not in ("full", "thumb"):
        raise HTTPException(status_code=400, detail="size must be full or thumb")
    data = await request.body()
    if not data:
        raise HTTPException(status_code=400, detail="Empty object")
    content_type = request.headers.get("content-type", "application/octet-stream")
    key = object_key(photo_id, size)
    is_replica = request.headers.get("x-haystack-replication") == "1"

    async with append_lock:
        # A replicated PUT for a key we already hold (e.g. pulled by sync) is a no-op.
        if not (is_replica and key in index):
            append_record(key, "PUT", data, content_type)

    # Replicate synchronously for primary requests. Replication requests do not fan out.
    if not is_replica:
        try:
            await replicate_put(photo_id, size, data, content_type)
        except HTTPException as exc:
            log.warning("Peer unreachable for %s (%s); sync will copy it later", key, exc.detail)
    return {"stored": True, "store": STORE_NAME, "replicas": len(PEER_STORE_URLS) + 1}

@app.get("/objects/{photo_id}/{size}")
async def get_object(photo_id: str, size: str):
    if size not in ("full", "thumb"):
        raise HTTPException(status_code=400, detail="size must be full or thumb")
    key = object_key(photo_id, size)
    try:
        result = read_local(key)
    except IOError as exc:
        raise HTTPException(status_code=500, detail=str(exc))
    if result is None:
        raise HTTPException(status_code=404, detail="Object not found")
    data, content_type = result
    return Response(content=data, media_type=content_type)


@app.delete("/objects/{photo_id}", status_code=204)
async def delete_object(photo_id: str, request: Request):
    async with append_lock:
        append_record(object_key(photo_id, "full"), "DELETE")
        append_record(object_key(photo_id, "thumb"), "DELETE")

    if request.headers.get("x-haystack-replication") != "1":
        await replicate_delete(photo_id)
    return Response(status_code=204)


@app.get("/sync")
async def sync_state():
    """Snapshot used by the peer's anti-entropy loop."""
    return {"live": list(index.keys()), "deleted": list(deleted)}


@app.post("/admin/compact")
async def compact():
    async with append_lock:
        count = compact_volume()
    return {"compacted": True, "live_objects": count, "tombstones_kept": len(deleted)}


@app.get("/healthz")
async def health():
    return {"status": "ok", "store": STORE_NAME}


@app.get("/metrics", response_class=Response)
async def metrics():
    body = (
        "# HELP haystack_store_disk_reads_total Disk reads performed by this store\n"
        "# TYPE haystack_store_disk_reads_total counter\n"
        f"haystack_store_disk_reads_total {disk_reads}\n"
        "# HELP haystack_store_disk_writes_total Append records written by this store\n"
        "# TYPE haystack_store_disk_writes_total counter\n"
        f"haystack_store_disk_writes_total {disk_writes}\n"
        "# HELP haystack_store_live_objects Number of live size-specific objects\n"
        "# TYPE haystack_store_live_objects gauge\n"
        f"haystack_store_live_objects {len(index)}\n"
        "# HELP haystack_store_tombstones Number of tombstoned keys\n"
        "# TYPE haystack_store_tombstones gauge\n"
        f"haystack_store_tombstones {len(deleted)}\n"
        "# HELP haystack_store_sync_puts_total Objects pulled from the peer by sync\n"
        "# TYPE haystack_store_sync_puts_total counter\n"
        f"haystack_store_sync_puts_total {sync_puts}\n"
        "# HELP haystack_store_sync_deletes_total Tombstones applied from the peer by sync\n"
        "# TYPE haystack_store_sync_deletes_total counter\n"
        f"haystack_store_sync_deletes_total {sync_deletes}\n"
    )
    return Response(content=body, media_type="text/plain; version=0.0.4")