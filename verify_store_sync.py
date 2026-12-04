import subprocess, time
import haystack_check as h

BASE = "http://localhost:8080"
S1, S2 = "http://localhost:8101", "http://localhost:8102"

def up(seed):
    s, b, _ = h.http("POST", f"{BASE}/photos", h.make_png(200, 200, seed), {"Content-Type": "image/png"})
    return s, (__import__("json").loads(b)["id"] if s == 201 else None)

_, keep = up(1)
_, gone = up(2)
subprocess.run(["docker", "kill", "store1"], capture_output=True); time.sleep(2)
print("upload with store1 down:", up(3)[0], "(want 201)")
print("delete with store1 down:", h.http("DELETE", f"{BASE}/photos/{gone}")[0], "(want 204)")
h.http("POST", f"{S2}/admin/compact")        # must not forget the tombstone
subprocess.run(["docker", "start", "store1"], capture_output=True); time.sleep(20)
for name, url in (("store1", S1), ("store2", S2)):
    print(name, "deleted photo:", h.http("GET", f"{url}/objects/{gone}/full")[0], "(want 404)")
    print(name, "kept photo:   ", h.http("GET", f"{url}/objects/{keep}/full")[0], "(want 200)")