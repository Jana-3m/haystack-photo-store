import json, subprocess, time
import haystack_check as h

BASE = "http://localhost:8080"
S1, S2 = "http://localhost:8101", "http://localhost:8102"


def up(seed):
    s, b, _ = h.http("POST", f"{BASE}/photos", h.make_png(200, 200, seed), {"Content-Type": "image/png"})
    return s, (json.loads(b)["id"] if s == 201 else None)


def direct(url, pid, size="full"):
    return h.http("GET", f"{url}/objects/{pid}/{size}")[0]


print("== store1 down ==")
subprocess.run(["docker", "kill", "store1"], capture_output=True)
time.sleep(2)
s, pid = up(501)
print("upload with store1 down:", s, "(want 201)")
print("read full via front end:", h.http("GET", f"{BASE}/photos/{pid}?size=full")[0], "(want 200)")
print("read thumb via front end:", h.http("GET", f"{BASE}/photos/{pid}?size=thumb")[0], "(want 200)")
print("store2 has full/thumb:", direct(S2, pid), direct(S2, pid, "thumb"), "(want 200 200)")

print("== store1 back ==")
subprocess.run(["docker", "start", "store1"], capture_output=True)
time.sleep(20)  # allow sync
print("store1 has full/thumb after sync:", direct(S1, pid), direct(S1, pid, "thumb"), "(want 200 200)")

print("== store2 down ==")
subprocess.run(["docker", "kill", "store2"], capture_output=True)
time.sleep(2)
s2, pid2 = up(502)
print("upload with store2 down:", s2, "(want 201)")
print("read via front end:", h.http("GET", f"{BASE}/photos/{pid2}?size=full")[0], "(want 200)")
subprocess.run(["docker", "start", "store2"], capture_output=True)
time.sleep(20)
print("store2 has it after sync:", direct(S2, pid2), "(want 200)")