# Haystack Photo Store

A small, working re-implementation of the photo storage architecture from Facebook's **Haystack** paper,
built for the Net-Centric Computing lab (Faculty of Engineering, Alexandria University, Fall 2026).

You upload a PNG. The service turns it into two WebP images (full size and thumbnail), keeps two copies on two
independent photo stores, and serves it back through a replicated directory and two in-memory caches. Every
component is its own container, so any of them can be killed, restarted or cut off from the network while the
system keeps serving reads.

**Team:** Habiba Hamed (8854), Karen Wagdy (8851), Jana Mohamed (8898), Jana El Walily (8894)

## Contents

1. [The idea](#the-idea)
2. [The paper](#the-paper)
3. [Architecture](#architecture)
4. [Quick start](#quick-start)
5. [API](#api)
6. [Tests and graph](#tests-and-graph)
7. [What happens when something fails](#what-happens-when-something-fails)
8. [Paper versus this project](#paper-versus-this-project)
9. [Operations and configuration](#operations-and-configuration)
10. [Running on two laptops](#running-on-two-laptops)
11. [Known limitations](#known-limitations)
12. [Repository layout](#repository-layout)

## The idea

Storing a billion photos as a billion files is slow, and the reason is not the photo bytes. A traditional
filesystem has to read a directory entry and an inode from disk before it can read the file, so one photo
costs several disk operations, and most of them only fetch metadata. Haystack removes that cost:

- **Pack many photos into one large file.** There is no per-photo file, so there is no per-photo inode.
- **Keep the metadata in memory.** A small table maps `(photo id, size)` to an offset in the big file, so a read
  is one seek and one read of the photo itself.
- **Put a cache in front of the store**, and keep the "where does photo X live" information in a separate
  **directory**.

This project builds that system: a front end, a directory, a cache, and photo stores that use our own
append-only volume files (no S3, MinIO or distributed filesystem underneath).

## The paper

> Doug Beaver, Sanjeev Kumar, Harry C. Li, Jason Sobel and Peter Vajgel.
> **Finding a needle in Haystack: Facebook's photo storage.**
> *9th USENIX Symposium on Operating Systems Design and Implementation (OSDI '10)*, Vancouver, 2010, pp. 47-60.
> <https://www.usenix.org/conference/osdi10/finding-needle-haystack-facebooks-photo-storage>

The parts of the paper this project follows:

| Paper | Idea | Where it shows up here |
|---|---|---|
| Section 2.2 | An NFS design needs several disk operations per photo, and caching alone does not fix the long tail of rarely read photos | The reason the store keeps all metadata in memory |
| Section 3.1 | Three components: Store, Directory, Cache | `store/`, `directory/`, `cache/` |
| Section 3.2 | The Directory is a replicated database with a memcache layer in front | Two directory replicas, plus a separate in-memory directory cache node |
| Section 3.3 | The Cache is keyed by photo id and fetches from the Store on a miss | `cache/`, a read-through cache over Redis |
| Section 3.4 | Append-only volume files, an in-memory index, deletes that never overwrite | `store/store.py` |
| Section 3.4.2 | Photos are never modified; a changed photo is a new needle | Photos are immutable here: a new upload gets a new id |
| Section 3.5 | Recovery by copying data from a replica | Continuous store-to-store sync (see below) |
| Section 3.6.1 | Compaction reclaims the space of deleted photos | `POST /admin/compact` |

Differences from the paper are listed honestly in [Paper versus this project](#paper-versus-this-project).

## Architecture

```mermaid
flowchart LR
    client([Client]) --> fe["frontend :8080<br/>PNG to WebP, routing"]
    fe -->|"1. lookup"| dc["directory_cache :8201"]
    dc --> lb["directory_lb :8200<br/>NGINX failover"]
    lb --> d1["directory1<br/>SQLite + memory"]
    lb --> d2["directory2<br/>SQLite + memory"]
    d1 <-->|sync| d2
    fe -->|"2. photo"| c["cache :8300"]
    c --- r[("cache_redis<br/>256 MB LRU")]
    c -->|"3. on miss"| s1["store1 :8101<br/>volume file"]
    c -->|"3. on miss"| s2["store2 :8102<br/>volume file"]
    fe -->|"upload"| s1
    s1 <-->|"replicate + sync"| s2
```

| Container | Role | Host port |
|---|---|---|
| `haystack_frontend` | HTTP API, PNG to WebP conversion (full and thumbnail), request routing | 8080 |
| `directory_cache` | In-memory cache of directory lookups (30 s entries, invalidated on every write) | 8201 |
| `directory_lb` | NGINX that sends directory requests to either replica and fails over | 8200 |
| `directory1`, `directory2` | Replicated directory: SQLite on disk, full index in memory | none |
| `cache` | Read-through photo cache node | 8300 |
| `cache_redis` | Redis behind the cache node (256 MB, LRU, no persistence) | none |
| `store1`, `store2` | Photo stores, each with its own append-only volume file and volume | 8101, 8102 |

All containers share the Docker network `haystack_net`. The memory limits in `docker-compose.yml` add up to
2,560 MB, inside the lab's 4 GB budget.

### How a request flows

**Upload.** The front end validates the PNG, makes the full and thumbnail WebP images, and writes both to the
first healthy store. That store appends them to its volume file and copies them to its peer. Only after a store
has confirmed the write does the front end register the photo in the directory, so the directory never points at
a photo that was not stored.

**Read.** The front end asks the directory where the photo lives (directory cache first, then the replicas).
It then asks the photo cache. On a hit the cache answers from Redis. On a miss the cache itself fetches the photo
from a store, keeps a copy, and returns it. If the cache node is down, the front end reads from the stores directly.

**Delete.** The directory entry is removed first, so new reads stop at once. The photo cache entries are
removed and a 60-second marker stops a racing read from putting the photo back. Both stores then append
tombstones. A store that was down applies the tombstone when it syncs.

### The store in one paragraph

A store keeps one large append-only file. Each record is: 8-byte magic, 4-byte header length, 8-byte payload
length, a JSON header (key, operation, time, content type, CRC32) and the payload. In memory it keeps a map from
`photo-id:size` to `(offset, length, content type)`. A read looks the key up in memory, then does one seek and
one read, so **a read costs one disk read and no metadata reads**. A delete appends a tombstone record. On
restart the store scans the file, checks each record's CRC32, rebuilds the map, cuts off a partly written tail,
and then syncs with its peer.

## Quick start

You need Docker with Compose v2. Python 3.9 or newer is only needed for the test scripts.

```bash
docker compose up -d --build --wait
curl http://localhost:8080/healthz
```

The system is ready when the first command returns. Stop it with:

```bash
docker compose down        # keep the stored photos
docker compose down -v     # also delete all volumes
```

`haystack.env` in the repository root holds the values the grader reads:

```
BASE_URL=http://localhost:8080
STORE_CONTAINERS=store1,store2
CACHE_CONTAINER=cache
NETWORK=haystack_net
```

## API

| Request | Result |
|---|---|
| `POST /photos` (body: PNG bytes, `Content-Type: image/png`) | `201` and `{"id": "<id>"}` |
| `GET /photos/{id}?size=full` or `size=thumb` | `200` with a WebP image; `404` if unknown or deleted |
| `DELETE /photos/{id}` | `204` |
| `GET /healthz` | `200` when reads can be served |
| `GET /metrics` | Prometheus text, see below |

```bash
curl -X POST http://localhost:8080/photos -H "Content-Type: image/png" --data-binary @photo.png
curl "http://localhost:8080/photos/<id>?size=thumb" --output thumb.webp
curl -X DELETE http://localhost:8080/photos/<id>
```

**Metrics.** The front end exposes `haystack_cache_hits_total`, `haystack_cache_misses_total`,
`haystack_read_latency_ms_p50`, `haystack_read_latency_ms_p99`, `haystack_reads_total`,
`haystack_disk_reads_total` (store reads made on behalf of a read) and `haystack_write_failovers_total`.
Each store exposes its own `/metrics` with `haystack_store_disk_reads_total`, `haystack_store_disk_writes_total`,
`haystack_store_live_objects`, `haystack_store_tombstones` and sync counters. The cache and directory cache
expose hit, miss and invalidation counters.

## Tests and graph

Run these from the repository root with the system up. On Windows PowerShell, put each command on one line
(a trailing backslash is not a line continuation there).

### 1. The course checker

```bash
python3 haystack_check.py --base http://localhost:8080 --stores store1,store2 --cache cache --network haystack_net --json result.json
```

Expected: `11 passed, 0 failed, 0 skipped`. It kills and restarts containers, so do not touch Docker while it
runs. `scripts/run_failure_tests.sh` (bash) and `scripts/run_failure_tests.ps1` (PowerShell) start the system
and run the same command.

### 2. Failure scenario scripts

```bash
python3 verify_directory.py        # one directory replica is killed during reads, uploads and deletes
python3 verify_store_sync.py       # a store misses a delete, then catches up
python3 verify_upload_failover.py  # uploads succeed while one store is down and are copied later
python3 verify_cache_isolation.py  # writes to other photos do not stop a photo from being cached
```

| Script | Expected result |
|---|---|
| `verify_directory.py` | Reads, uploads and deletes keep working with `directory1` down. After it returns, the photo deleted during the outage gives `404` and the photo uploaded during the outage gives `200` |
| `verify_store_sync.py` | With `store1` down, a delete is accepted. After `store1` restarts, both stores return `404` for the deleted photo and `200` for the kept one |
| `verify_upload_failover.py` | Uploads give `201` with either store down. After the store returns, it holds the photo too |
| `verify_cache_isolation.py` | About 49 directory cache hits in 50 reads, and 0 skipped fills |

The scripts import `haystack_check.py`, so keep them in the same folder, and run one at a time because they stop
and start containers.

### 3. Metrics graph

```bash
pip install matplotlib
python3 scripts/collect_metrics.py --secs 60
```

It uploads 40 photos and reads them for 60 seconds with four reader threads, skewed so a few photos are read
most often. It kills the `cache` container at one third of the run, starts it again at two thirds, and samples
`/metrics` every second. It writes `metrics.csv` and `metrics.png`.

![Cache hit rate, read latency and store reads per read, with the cache killed at 20 s and restarted at 40 s](metrics.png)

How to read it:

- **Hit rate (top).** It climbs to 1.0 as the cache warms. When the cache is killed it drops to 0, and it
  returns to 1.0 a few seconds after the restart. The delay is the container starting plus the front end's
  5-second wait before it tries the cache again. It comes back at once because only the `cache` service was
  killed and `cache_redis` kept the photos.
- **Store reads per read (bottom).** About 0 while the cache is warm and 1 while it is down, because every read
  then goes to a store. Reads kept succeeding the whole time. The cache saves disk reads, and losing it costs
  load, not correctness.
- **Latency (middle).** The percentiles are computed over a long sliding window, so they move slowly and do not
  resolve a 20-second outage.

## What happens when something fails

| Failure | What the system does |
|---|---|
| A store is killed | Reads that cannot get an answer from one replica (1 s connect timeout) try the next one. An upload to a store that fails is retried on the other store, and the failed store is tried last for 5 s (`STORE_DOWN_SECONDS`). When the store returns it rebuilds its index from its volume file and copies what it missed from its peer |
| A store is cut off from the network | Same as a kill from the front end's point of view. When the network heals, the sync loop reconciles the two stores |
| The photo cache node is killed | The front end treats it as a miss and reads from the stores directly. A short circuit breaker stops it trying the dead cache on every request |
| The directory cache is killed | The front end falls back to `directory_lb` for lookups, writes and `/healthz` |
| One directory replica is killed | `directory_lb` sends requests to the other. The replica that was down pulls what it missed (last write wins, deletes are tombstones) |
| A write is half done (primary stored, peer unreachable) | The write is accepted. The peer copies the object during its next sync round, so a replica that missed a write is repaired later |

## Paper versus this project

| Topic | Haystack paper | This project |
|---|---|---|
| Volume record | Needle with header and footer magic numbers, cookie, key, alternate key, flags, size, data, checksum, padding | Record with magic, lengths, JSON header (key, op, time, content type, CRC32) and payload; no cookie |
| In-memory index | `(key, alternate key)` to flags, size and offset; about 10 bytes per photo | `photo-id:size` to `(offset, length, content type)` in a Python dict; not tuned for size |
| Restart | Loads an index file checkpoint, then reads only the orphan needles | Scans the whole volume file; simpler, slower for very large volumes |
| Delete | Sets a flag in the needle | Appends a tombstone record; the file is never overwritten |
| Compaction | Online, then swaps the files | Manual `POST /admin/compact`, run when the store is quiet; tombstones are kept so a deleted photo is not copied back by the peer |
| Replication | The web server writes to every physical volume of a logical volume | The first healthy store replicates to its peer synchronously, and a background sync repairs gaps |
| Failure handling | `pitchfork` health checks mark volumes read-only; rare bulk syncs copy a whole volume | The front end routes around a failed store; continuous sync instead of bulk sync |
| Directory | Replicated database behind memcache, also picks logical volumes and CDN or Cache | Two SQLite replicas behind NGINX, a separate cache node, and a plain photo-to-replicas mapping |
| Cache | Distributed hash table; caches a photo only if the request comes straight from a user and the store is write-enabled | Redis behind a read-through node; caches every photo it fetches, with LRU eviction |
| Sizes | Four sizes per photo, three copies | Two sizes (full and thumbnail), two copies |
| CDN | Used in front of the Cache | None; every request reaches the front end |

## Operations and configuration

Reclaim the space of deleted photos on a store (run it when the store is quiet):

```bash
curl -X POST http://localhost:8101/admin/compact
curl -X POST http://localhost:8102/admin/compact
```

Check resource use with `docker stats --no-stream` and `docker system df`.

Settings are environment variables. The defaults below apply unless you set them in `docker-compose.yml`:

| Variable | Service | Default | Meaning |
|---|---|---|---|
| `STORE_URLS` | frontend, cache | store1, store2 | Stores, in the order they are tried |
| `STORE_DOWN_SECONDS` | frontend | 5 | How long a store that failed a write is tried last |
| `HTTP_TIMEOUT` | frontend | 5 | Request timeout in seconds (1 s to connect) |
| `DNS_REFRESH_SECONDS` | frontend | 5 | How often container names are re-resolved |
| `PEER_STORE_URLS` | stores | the other store | Peer for replication and sync |
| `SYNC_EVERY` | stores, directory | 5 | Seconds between sync rounds with the peer |
| `REPLICATE_TIMEOUT` | stores | 4 | Seconds a store waits for its peer on a write |
| `ENTRY_TTL`, `MAX_ENTRIES` | directory_cache | 30, 10000 | Entry lifetime in seconds, and size |
| `CACHE_TTL`, `TOMBSTONE_TTL` | cache | 3600, 60 | Photo lifetime and delete-marker lifetime in seconds |

## Running on two laptops

The graded setup is the single-machine `docker-compose.yml`. To spread the nodes over two machines, run the
stores and one directory replica on one laptop and the rest on the other. Put both on the same Wi-Fi or hotspot
(or on a VPN such as Tailscale), publish the ports each side needs, and make the compose files resolve the other
laptop's service names to its address, for example with `extra_hosts`.

Tip: if the hotspot gives your laptops addresses that overlap Docker's default bridge range (for example
`172.20.x.x`), containers cannot reach the other laptop. Pin the Docker network to an unused subnet such as
`10.77.0.0/24` in both compose files.

On a real network the failure modes change: a cut link can leave one replica unreachable for a long time, so the
sync between stores and between directory replicas, not the synchronous write, is what restores consistency.

## Known limitations

- The directory pair and the two stores are replicated. The front end, `directory_lb`, `directory_cache`, `cache`
  and `cache_redis` are single containers. Losing a cache only costs speed, but `directory_lb` and the front end
  are single points of failure.
- Directory replicas reconcile by last write wins on a timestamp, which assumes the replicas' clocks are close.
- Photos are immutable. There is no update call; a changed photo is a new upload with a new id.
- A restarted store scans its whole volume file, which is fine at lab scale and slow for very large volumes.
- `haystack_disk_reads_total` is counted at the front end as store reads. Each store also reports its own disk
  reads in `haystack_store_disk_reads_total`.
- The front end keeps the last known IP of each container and refreshes it every 5 seconds, so a container that
  returns with a new address can be unreachable for a few seconds.

## Repository layout

```
docker-compose.yml        the whole system on one machine
haystack.env              values read by the grader
haystack_check.py         the course test script
frontend/                 HTTP API (FastAPI)
directory/                directory replica and NGINX config
directory_cache/          in-memory cache in front of the directory
cache/                    read-through photo cache over Redis
store/                    photo store with append-only volume file
scripts/                  failure test runner and metrics graph script
verify_*.py               failure scenario scripts
metrics.png, metrics.csv  output of scripts/collect_metrics.py
```

## References

1. D. Beaver, S. Kumar, H. C. Li, J. Sobel, P. Vajgel. *Finding a needle in Haystack: Facebook's photo storage.*
   OSDI '10, USENIX, 2010. <https://www.usenix.org/conference/osdi10/finding-needle-haystack-facebooks-photo-storage>
