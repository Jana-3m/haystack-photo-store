#!/usr/bin/env python3
"""Drives a Zipf-skewed read workload, kills the cache mid-run, samples /metrics
every second, writes metrics.csv and metrics.png (needs matplotlib for the PNG).
Usage: python3 scripts/collect_metrics.py [--base URL] [--cache cache] [--secs 60]"""
import argparse, csv, json, os, random, re, struct, subprocess, threading, time, urllib.request, zlib

def png(w, h):
    raw = b"".join(b"\x00" + os.urandom(w * 3) for _ in range(h))
    ch = lambda t, d: struct.pack(">I", len(d)) + t + d + struct.pack(">I", zlib.crc32(t + d))
    return b"\x89PNG\r\n\x1a\n" + ch(b"IHDR", struct.pack(">IIBBBBB", w, h, 8, 2, 0, 0, 0)) + ch(b"IDAT", zlib.compress(raw)) + ch(b"IEND", b"")

def metrics(base):
    t = urllib.request.urlopen(base + "/metrics", timeout=5).read().decode()
    return {m[0]: float(m[1]) for m in re.findall(r"^(\w+) ([\d.]+)$", t, re.M)}

ap = argparse.ArgumentParser()
ap.add_argument("--base", default="http://localhost:8080"); ap.add_argument("--cache", default="cache")
ap.add_argument("--secs", type=int, default=60); a = ap.parse_args()

ids = []
for _ in range(40):
    r = urllib.request.Request(a.base + "/photos", data=png(300, 300), headers={"Content-Type": "image/png"}, method="POST")
    ids.append(json.loads(urllib.request.urlopen(r).read())["id"])
weights = [1 / (i + 1) for i in range(len(ids))]
stop = False; errors = [0]

def worker():
    while not stop:
        try: urllib.request.urlopen(f"{a.base}/photos/{random.choices(ids, weights)[0]}?size=full", timeout=5).read()
        except Exception: errors[0] += 1
        time.sleep(0.01)
ts = [threading.Thread(target=worker, daemon=True) for _ in range(4)]; [t.start() for t in ts]

rows, prev, t0 = [], metrics(a.base), time.time()
events = {a.secs // 3: ("kill cache", ["docker", "kill", a.cache]), 2 * a.secs // 3: ("start cache", ["docker", "start", a.cache])}
marks = []
for s in range(1, a.secs + 1):
    time.sleep(1)
    if s in events:
        subprocess.run(events[s][1], capture_output=True); marks.append((s, events[s][0]))
    m = metrics(a.base); dh = m["haystack_cache_hits_total"] - prev["haystack_cache_hits_total"]
    dm = m["haystack_cache_misses_total"] - prev["haystack_cache_misses_total"]
    dd = m["haystack_disk_reads_total"] - prev["haystack_disk_reads_total"]; dr = m["haystack_reads_total"] - prev["haystack_reads_total"]
    rows.append(dict(t=s, hit_rate=dh / (dh + dm) if dh + dm else 0, p50_ms=m["haystack_read_latency_ms_p50"],
                     p99_ms=m["haystack_read_latency_ms_p99"], disk_ops_per_read=dd / dr if dr else 0))
    prev = m
stop = True
with open("metrics.csv", "w", newline="") as f:
    w = csv.DictWriter(f, rows[0].keys()); w.writeheader(); w.writerows(rows)
print(f"read errors during run: {errors[0]}")
try:
    import matplotlib; matplotlib.use("Agg"); import matplotlib.pyplot as plt
    fig, ax = plt.subplots(3, 1, figsize=(8, 8), sharex=True); x = [r["t"] for r in rows]
    ax[0].plot(x, [r["hit_rate"] for r in rows]); ax[0].set_ylabel("cache hit rate")
    ax[1].plot(x, [r["p50_ms"] for r in rows], label="p50"); ax[1].plot(x, [r["p99_ms"] for r in rows], label="p99")
    ax[1].set_ylabel("read latency (ms)"); ax[1].legend()
    ax[2].plot(x, [r["disk_ops_per_read"] for r in rows]); ax[2].set_ylabel("store reads / read"); ax[2].set_xlabel("seconds")
    for s, n in marks:
        for axis in ax: axis.axvline(s, ls="--", c="gray")
        ax[0].text(s, 0.5, n, rotation=90, va="center", ha="right")
    fig.tight_layout(); fig.savefig("metrics.png", dpi=120); print("wrote metrics.png")
except ImportError:
    print("matplotlib missing: pip install matplotlib, then plot metrics.csv")
