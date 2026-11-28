"""Haystack Directory (Member 3), replicated pair.
SQLite (WAL) for durability + in-memory index for speed. Writes are applied locally,
then forwarded to the peer; a background anti-entropy pull (last-write-wins on
`updated`) heals divergence after a peer outage or partition. Deletes are tombstones."""
import json, os, sqlite3, threading, time
import httpx
from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel

DB_PATH = os.getenv("DB_PATH", "/data/directory.db")
PEER = os.getenv("PEER_URL", "").rstrip("/")
SYNC_EVERY = float(os.getenv("SYNC_EVERY", "5"))
app = FastAPI(title="Haystack Directory")
lock = threading.Lock()
index: dict[str, dict] = {}      # live entries (in-memory metadata cache)
versions: dict[str, float] = {}  # id -> last update ts, incl. tombstones
stats = {"lookups": 0, "hits": 0, "misses": 0, "registers": 0, "deletes": 0,
         "replication_failures": 0, "sync_applied": 0}
db: sqlite3.Connection

class PhotoMeta(BaseModel):
    id: str
    sizes: list[str] = ["full", "thumb"]
    format: str = "webp"
    replicas: list[str]
    updated: float | None = None

def rebuild():
    global db
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    db = sqlite3.connect(DB_PATH, check_same_thread=False)
    db.execute("PRAGMA journal_mode=WAL"); db.execute("PRAGMA synchronous=FULL")
    db.execute("""CREATE TABLE IF NOT EXISTS photos(
        id TEXT PRIMARY KEY, sizes TEXT, format TEXT, replicas TEXT,
        deleted INTEGER DEFAULT 0, created REAL, updated REAL)""")
    db.commit()
    for pid, sizes, fmt, reps, deleted, created, upd in db.execute(
            "SELECT id,sizes,format,replicas,deleted,created,updated FROM photos"):
        versions[pid] = upd
        if not deleted:
            index[pid] = {"id": pid, "sizes": json.loads(sizes), "format": fmt,
                          "replicas": json.loads(reps), "created": created, "updated": upd}

def apply(pid, ts, meta=None):
    """Last-write-wins apply. meta=None means delete. Returns True if applied."""
    with lock:
        if ts < versions.get(pid, 0):
            return False
        if meta is None:
            db.execute("INSERT INTO photos VALUES(?,?,?,?,1,?,?) ON CONFLICT(id) DO UPDATE "
                       "SET deleted=1, updated=?", (pid, "[]", "", "[]", ts, ts, ts))
            index.pop(pid, None)
        else:
            db.execute("INSERT OR REPLACE INTO photos VALUES(?,?,?,?,0,?,?)",
                       (pid, json.dumps(meta["sizes"]), meta["format"], json.dumps(meta["replicas"]), ts, ts))
            index[pid] = {**meta, "created": ts, "updated": ts}
        db.commit()
        versions[pid] = ts
        return True

def forward(method, path, **kw):
    if not PEER: return
    try:
        httpx.request(method, PEER + path, headers={"x-dir-replication": "1"}, timeout=2, **kw)
    except Exception:
        stats["replication_failures"] += 1   # anti-entropy will repair

def sync_loop():
    while True:
        time.sleep(SYNC_EVERY)
        try:
            for r in httpx.get(PEER + "/sync", timeout=5).json():
                meta = None if r["deleted"] else {k: r[k] for k in ("id", "sizes", "format", "replicas")}
                if apply(r["id"], r["updated"], meta):
                    stats["sync_applied"] += 1
        except Exception:
            pass

@app.on_event("startup")
def startup():
    rebuild()
    if PEER: threading.Thread(target=sync_loop, daemon=True).start()

@app.post("/photos", status_code=201)
def register(m: PhotoMeta, x_dir_replication: str | None = Header(None)):
    if not m.id or not m.replicas:
        raise HTTPException(400, "id and replicas required")
    ts = m.updated or time.time()
    apply(m.id, ts, m.model_dump())
    stats["registers"] += 1
    if not x_dir_replication:
        forward("POST", "/photos", json={**m.model_dump(), "updated": ts})
    return {"id": m.id}

@app.get("/photos/{pid}")
def lookup(pid: str):
    stats["lookups"] += 1
    e = index.get(pid)
    if e is None:
        stats["misses"] += 1
        raise HTTPException(404, "not found")
    stats["hits"] += 1
    return e

@app.delete("/photos/{pid}", status_code=204)
def delete(pid: str, ts: float | None = None, x_dir_replication: str | None = Header(None)):
    ts = ts or time.time()
    apply(pid, ts)
    stats["deletes"] += 1
    if not x_dir_replication:
        forward("DELETE", f"/photos/{pid}", params={"ts": ts})
    return Response(status_code=204)

@app.get("/sync")
def sync():
    with lock:
        rows = db.execute("SELECT id,sizes,format,replicas,deleted,updated FROM photos").fetchall()
    return [{"id": i, "sizes": json.loads(s), "format": f, "replicas": json.loads(r),
             "deleted": bool(d), "updated": u} for i, s, f, r, d, u in rows]

@app.get("/healthz")
def health():
    db.execute("SELECT 1")
    return {"status": "ok", "photos": len(index)}

@app.get("/metrics", response_class=Response)
def metrics():
    body = "".join(f"haystack_directory_{k}_total {v}\n" for k, v in stats.items())
    body += f"haystack_directory_photos {len(index)}\n"
    return Response(body, media_type="text/plain; version=0.0.4")
