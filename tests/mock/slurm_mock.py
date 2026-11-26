#!/usr/bin/env python3
"""Fake sacct / scontrol / sacctmgr / sstat for testing gpumon.py.

Symlink this file as sacct, scontrol, sacctmgr and sstat into a directory on PATH.
Cluster state comes from $MOCK_CLUSTER (JSON written by make_cluster.py); "now" from $MOCK_NOW (epoch).
"""
import json, os, sys, time

C = json.load(open(os.environ["MOCK_CLUSTER"]))
NOW = int(os.environ.get("MOCK_NOW", C["now"]))
prog = os.path.basename(sys.argv[0])
args = sys.argv[1:]


def ts(t):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(t))


def pts(s):
    return int(time.mktime(time.strptime(s, "%Y-%m-%dT%H:%M:%S")))


def opt(name, default=None):
    return args[args.index(name) + 1] if name in args else default


def elapsed(s):
    return "%02d:%02d:%02d" % (s // 3600, s // 60 % 60, s % 60)


if prog == "scontrol":
    if args[:2] == ["show", "node"]:
        for n in C["nodes"]:
            gres = ",".join("gpu:%s:%d(S:0)" % (t, c) for t, c in n["types"].items()) or "(null)"
            tot = sum(n["types"].values())
            print("NodeName=%s Arch=x86_64 CoresPerSocket=16 CPUAlloc=0 CPUTot=%d CPULoad=0.0 AvailableFeatures=(null) "
                  "Gres=%s NodeAddr=%s RealMemory=%d State=IDLE Partitions=%s CfgTRES=cpu=%d,mem=%dM,billing=1%s"
                  % (n["name"], n["cpus"], gres, n["name"], n["mem"], ",".join(n["parts"]), n["cpus"], n["mem"],
                     ",gres/gpu=%d" % tot if tot else ""))
    sys.exit(0)

if prog == "sacctmgr":
    start = next((a.split("=", 1)[1] for a in args if a.lower().startswith("start=")), None)
    s0 = pts(start) if start else NOW
    for e in C["events"]:
        if e["start"] > NOW:
            continue
        end = e["end"] if e["end"] is not None and e["end"] <= NOW else None
        if end is not None and end < s0:
            continue
        print("%s|%s|%s|DRAIN|maintenance" % (e["node"], ts(e["start"]), ts(end) if end else "Unknown"))
    sys.exit(0)


def job_state(j):
    if j["submit"] > NOW:
        return None
    if j["start"] > NOW:
        return "PENDING"
    if j["end"] > NOW:
        return "RUNNING"
    return "COMPLETED"


if prog == "sacct":
    S, E = pts(opt("-S")), min(pts(opt("-E")), NOW)
    for j in C["jobs"]:
        st = job_state(j)
        if st is None:
            continue
        end_eff = j["end"] if st == "COMPLETED" else NOW
        if j["submit"] > E or end_eff < S:
            continue
        if st == "COMPLETED" and j["end"] < S:
            continue
        g = j["gpus"]
        typ = ",gres/gpu:%s=%d" % (j["type"], g) if g and j.get("typed", True) else ""
        req = "billing=1,cpu=%d,mem=%dM,node=1%s" % (j["cpus"], j["mem"], (",gres/gpu=%d" % g + typ) if g else "")
        if st == "PENDING":
            print("|".join([str(j["id"]), str(j["id"]), j["user"], j["account"], j["part"], "PENDING", ts(j["submit"]),
                            ts(j["submit"]), "Unknown", "Unknown", "00:00:00", "None assigned", "", req, "", ""]))
            continue
        alloc = "billing=1,cpu=%d,mem=%dM,node=1%s" % (j["cpus"], j["mem"], (",gres/gpu=%d" % g + typ) if g else "")
        el = (min(j["end"], NOW) - j["start"])
        print("|".join([str(j["id"]), str(j["id"]), j["user"], j["account"], j["part"], st, ts(j["submit"]), ts(j["submit"]),
                        ts(j["start"]), ts(j["end"]) if st == "COMPLETED" else "Unknown", elapsed(el), j["node"], alloc, req, "", ""]))
        done = st == "COMPLETED"
        for step in j["steps"]:
            u = "cpu=00:00:01,gres/gpumem=%dM,gres/gpuutil=%d" % (step["mem"], step["util"]) if done and g else ""
            m = "cpu=00:00:01,gres/gpumem=%dM,gres/gpuutil=%d" % (step["mem"], step["util"]) if done and g else ""
            print("|".join(["%d.%s" % (j["id"], step["name"]), "%d.%s" % (j["id"], step["name"]), "", "", "", st, "", "",
                            ts(j["start"]), "", elapsed(el), j["node"], alloc, "", u, m]))
    sys.exit(0)

if prog == "sstat":
    ids = set(opt("-j").split(","))
    for j in C["jobs"]:
        if str(j["id"]) in ids and job_state(j) == "RUNNING" and j["gpus"]:
            for step in j["steps"]:
                print("%d.%s|cpu=00:00:01,gres/gpumem=%dM,gres/gpuutil=%d|gres/gpumem=%dM,gres/gpuutil=%d"
                      % (j["id"], step["name"], step["mem"], step["util"], step["mem"], step["util"]))
    sys.exit(0)

sys.exit("mock: unknown command %s" % prog)
