# Haystack Lab 3 — Member 1 + Member 2

This package implements:
- Member 1: Front-end HTTP API (`member1_frontend/main.py`)
- Member 2: Append-only photo store (`member2_store/store.py`)

The lab requires a separate Directory and Cache. They are not implemented here because they belong to Members 3 and 4. This package defines the interface those members must provide.

## 1. Internal HTTP contracts

### Directory (Member 3)
The front end expects:

- `GET /healthz` -> HTTP 200
- `POST /photos` with JSON:
  ```json
  {
    "id": "photo-id",
    "sizes": ["full", "thumb"],
    "format": "webp",
    "replicas": ["http://store1:8101", "http://store2:8101"]
  }
  ```
  -> HTTP 200, 201, or 204
- `GET /photos/{id}` -> HTTP 200 JSON:
  ```json
  {
    "id": "photo-id",
    "sizes": ["full", "thumb"],
    "replicas": ["http://store1:8101", "http://store2:8101"]
  }
  ```
  or 404
- `DELETE /photos/{id}` -> HTTP 200 or 204

### Cache (Member 4)
The front end expects:

- `GET /objects/{id}/{size}` -> 200 + image bytes when cached, otherwise 404
- `PUT /objects/{id}/{size}` with bytes -> 200, 201, or 204
- `DELETE /objects/{id}` -> 200, 204, or 404

Cache must treat `full` and `thumb` as separate keys. Its `/metrics` must expose:
`haystack_cache_hits_total` and `haystack_cache_misses_total`.

## 2. Photo store API

Each store listens on port 8101 inside its container:

- `PUT /objects/{id}/{size}` stores `full` or `thumb`.
- `GET /objects/{id}/{size}` returns the stored bytes.
- `DELETE /objects/{id}` appends tombstones for both sizes.
- `GET /healthz`
- `GET /metrics`

The store writes records to one append-only volume file. Each record contains:
- 8-byte magic
- 4-byte header length
- 8-byte payload length
- JSON metadata header
- payload bytes

The index is rebuilt by scanning the volume at startup. A deletion is recorded as a tombstone; old photo bytes are not immediately erased. Space reclamation/compaction is a system-level requirement that the team must design and document.

## 3. Replication

Configure each store with the other store in `PEER_STORE_URLS`.
A primary store writes locally and synchronously sends the same object to its peer. Replication requests include `X-Haystack-Replication: 1`, preventing replication loops.

The front end uses `store1` as primary. Directory metadata lists both replica URLs so reads can fail over to `store2`.

## 4. Run instructions

This compose file starts only Member 1 and Member 2. It will not pass the complete lab until Members 3 and 4 provide their services.

Build and start:
```bash
docker compose -f docker-compose.member1-2.yml up -d --build
```

The services expect `directory` and `cache` containers on `haystack_net`. Once Members 3 and 4 implement their services, add them to the Compose file with container names `directory` and `cache`, and attach them to the same network.

Front end:
`http://localhost:8080`

## 5. Test the store directly

```bash
curl -X PUT http://localhost:8101/objects/demo/full \
  -H "Content-Type: image/webp" --data-binary @photo.webp

curl http://localhost:8101/objects/demo/full --output result.webp

curl -X DELETE http://localhost:8101/objects/demo

# Reclaim space from old/deleted records on a store
curl -X POST http://localhost:8101/admin/compact
```

For a two-store demo, send the PUT to store1. It should replicate to store2. Stop store1 and read the object from store2 to demonstrate replica availability.

## 6. Important implementation notes

- The front end rejects uploads that are not PNG with `Content-Type: image/png`.
- Uploaded images are converted to WebP; full-size and thumbnail versions are stored separately.
- Store data survives container restart because each store has its own named Docker volume.
- The store rebuilds its in-memory index from its volume at startup.
- The append-only file keeps old records after deletion. `POST /admin/compact` rewrites the volume with live records only and reclaims space. Run it when the store is quiescent; this implementation serializes it with local writes/deletes.
- The provided store synchronously replicates writes/deletes. If a peer is unavailable, the request returns 503 after the local append. A production-quality version would also need a retry/reconciliation mechanism for partially replicated operations.
- Use the course-provided `haystack_check.py` against the complete system when all four members' services are integrated.
