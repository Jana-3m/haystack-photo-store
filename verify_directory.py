import subprocess, time
import haystack_check as h

BASE = "http://localhost:8080"
def up(seed):
    s, b, _ = h.http("POST", f"{BASE}/photos", h.make_png(200, 200, seed), {"Content-Type": "image/png"})
    return s, (__import__("json").loads(b)["id"] if s == 201 else None)

s, pid = up(1); print("upload before:", s)
subprocess.run(["docker", "kill", "directory1"], capture_output=True); time.sleep(2)
print("read with directory1 down:", h.http("GET", f"{BASE}/photos/{pid}?size=full")[0])
s2, pid2 = up(2); print("upload with directory1 down:", s2)
print("delete with directory1 down:", h.http("DELETE", f"{BASE}/photos/{pid}")[0])
subprocess.run(["docker", "start", "directory1"], capture_output=True); time.sleep(12)  # allow sync
print("deleted photo after rejoin:", h.http("GET", f"{BASE}/photos/{pid}?size=full")[0], "(want 404)")
print("photo uploaded during outage:", h.http("GET", f"{BASE}/photos/{pid2}?size=full")[0], "(want 200)")