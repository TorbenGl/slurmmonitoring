#!/usr/bin/env python3
"""Generate a fake cluster + 70 days of job history with a tiny FIFO scheduler.
Usage: make_cluster.py OUT.json [NOW_EPOCH]"""
import json, random, sys, time

random.seed(7)
now = int(sys.argv[2]) if len(sys.argv) > 2 else int(time.time()) // 60 * 60
nodes = [
    {"name": "gpu01", "types": {"a100": 4}, "cpus": 64, "mem": 512000, "parts": ["gpu"]},
    {"name": "gpu02", "types": {"a100": 4}, "cpus": 64, "mem": 512000, "parts": ["gpu"]},
    {"name": "gpu03", "types": {"1g.10gb": 7}, "cpus": 32, "mem": 256000, "parts": ["gpu", "mig"]},
    {"name": "cpu01", "types": {}, "cpus": 128, "mem": 512000, "parts": ["cpu"]},
]
users = [("alice", "physics"), ("bob", "physics"), ("carol", "bio"), ("dave", "bio"), ("eve", "ml")]
t0 = now - 70 * 86400
# job arrivals: heavy during weekday work hours
reqs, t, jid = [], t0, 1000
while t < now + 3600:
    lt = time.localtime(t)
    rate = 5.0 if (lt.tm_wday < 5 and 8 <= lt.tm_hour < 18) else 0.8        # jobs / hour
    t += int(random.expovariate(rate / 3600.0))
    user, acct = random.choice(users)
    mig = random.random() < 0.3
    g = 1 if mig else random.choice([1, 1, 1, 2, 2, 4])
    dur = int(random.lognormvariate(8.3, 1.0)) + 120                            # ~1h median
    util = random.choice([0, 3, 15, 40, 70, 85, 95, 95]) if user != "eve" else random.choice([0, 0, 5])
    steps = [{"name": "batch", "util": util, "mem": random.randint(1000, 70000 if not mig else 9000)}] if random.random() < 0.5 else \
        [{"name": "batch", "util": 0, "mem": 0}, {"name": "0", "util": util, "mem": random.randint(1000, 70000 if not mig else 9000)}]
    steps.append({"name": "extern", "util": 0, "mem": 0})
    reqs.append({"id": jid, "user": user, "account": acct, "part": "mig" if mig else "gpu", "type": "1g.10gb" if mig else "a100",
                 "gpus": g, "cpus": 8 * g, "mem": 32000 * g, "submit": t, "dur": dur, "steps": steps, "typed": jid % 5 != 0})
    jid += 1
# a CPU-only job that eats all CPUs of gpu02 on some days -> its GPUs are blocked
for d in range(3, 70, 9):
    s = t0 + d * 86400 + 9 * 3600
    reqs.append({"id": jid, "user": "frank", "account": "chem", "part": "gpu", "type": "", "gpus": 0, "cpus": 64, "mem": 100000,
                 "submit": s, "dur": 6 * 3600, "steps": [{"name": "batch", "util": 0, "mem": 0}], "force": "gpu02"})
    jid += 1
reqs.sort(key=lambda r: r["submit"])

free = {n["name"]: {"gpu": sum(n["types"].values()), "cpu": n["cpus"]} for n in nodes}
running, queue, jobs = [], [], []
events = [{"node": "gpu01", "start": t0 + 20 * 86400 + 8 * 3600, "end": t0 + 21 * 86400 + 16 * 3600}]
i, t = 0, t0
while t < now + 3600 and (i < len(reqs) or queue or running):
    for r in list(running):
        if r["end"] <= t:
            free[r["node"]]["gpu"] += r["gpus"]; free[r["node"]]["cpu"] += r["cpus"]; running.remove(r)
    while i < len(reqs) and reqs[i]["submit"] <= t:
        queue.append(reqs[i]); i += 1
    for r in list(queue):
        cand = [n["name"] for n in nodes if r["part"] in n["parts"] and (r["type"] in n["types"] or not r["gpus"])]
        if r.get("force"):
            cand = [r["force"]]
        drained = {e["node"] for e in events if e["start"] <= t < e["end"]}
        for nd in cand:
            if nd not in drained and free[nd]["gpu"] >= r["gpus"] and free[nd]["cpu"] >= r["cpus"]:
                free[nd]["gpu"] -= r["gpus"]; free[nd]["cpu"] -= r["cpus"]
                r.update(node=nd, start=t, end=t + r["dur"])
                running.append(r); queue.remove(r); jobs.append(r)
                break
    t += 60
for r in queue:                                    # still pending at the end
    r.update(node="", start=now + 10 ** 7, end=now + 10 ** 7 + r["dur"]); jobs.append(r)
json.dump({"now": now, "nodes": nodes, "jobs": jobs, "events": events}, open(sys.argv[1], "w"))
print("%d jobs, now=%s" % (len(jobs), time.ctime(now)))
