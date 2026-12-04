import re, threading, time
import haystack_check as h

BASE = "http://localhost:8080"
DC = "http://localhost:8201"          # directory cache metrics

def metric(name):
    _, body, _ = h.http("GET", f"{DC}/metrics")
    return float(re.search(rf"^{name}\s+(\S+)", body.decode(), re.M).group(1))

def upload(seed):
    s, b, _ = h.http("POST", f"{BASE}/photos", h.make_png(128, 128, seed),
                     {"Content-Type": "image/png"})
    return __import__("json").loads(b)["id"] if s == 201 else None

photo_b = upload(1)

stop = threading.Event()
def writer(base):
    i = base
    while not stop.is_set():
        upload(i); i += 1

threads = [threading.Thread(target=writer, args=(1000 * (k + 1),)) for k in range(4)]
for t in threads: t.start()
time.sleep(0.5)

hits0 = metric("haystack_directory_cache_hits_total")
skip0 = metric("haystack_directory_cache_stale_fills_skipped_total")
for _ in range(50):
    h.http("GET", f"{BASE}/photos/{photo_b}?size=thumb")
hits1 = metric("haystack_directory_cache_hits_total")
skip1 = metric("haystack_directory_cache_stale_fills_skipped_total")

stop.set()
for t in threads: t.join()

print(f"directory cache hits for 50 reads of B during uploads of other photos: {hits1 - hits0:.0f} (want about 49)")
print(f"stale fills skipped: {skip1 - skip0:.0f} (want 0)")