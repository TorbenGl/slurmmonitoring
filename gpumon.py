#!/usr/bin/env python3
# /// script
# requires-python = ">=3.6"
# dependencies = []
# ///
"""gpumon.py - Slurm GPU occupancy / efficiency monitor backed by SQLite.

Only standard Slurm client commands (sacct, scontrol, sacctmgr, sstat) and the
Python 3.6+ standard library are used.

Sub-commands
  collect     pull new accounting data, (re)compute per-minute tables up to the
              last complete aggregation slot, store everything in SQLite.
              Run it from cron every 15 minutes.
  report      terminal summary + CSVs (per bucket, per day in work window,
              hour-of-week profile).
  grid        day x hour grid SVGs (one per partition / GPU type / ALL) + index.html
  efficiency  allocated-but-idle GPUs: per job / user / account / GPU type.
  minutes     dump the raw per-minute table of one group as CSV.

Core metric (table minute_group, one row per minute and group):
  cap      GPUs configured                  avail    cap minus free GPUs on DOWN/DRAIN nodes
  alloc    GPUs allocated (time-weighted within the minute, so sum/60 = GPU-hours)
  blocked  free GPUs on nodes whose CPUs or memory are fully allocated (unusable)
  pending  GPUs requested by eligible pending jobs
  util_sum / util_gpus   sum(gpus*util%) / gpus with known util -> mean util of allocated GPUs
  gpu_mem_mb             GPU memory in use (job peak values, see README)
"full" is decided at read time: alloc >= avail * threshold.
"""
import argparse, datetime as dt, fcntl, json, os, re, sqlite3, subprocess, sys, time
from collections import defaultdict

DEFAULT_DB = os.environ.get("GPUMON_DB", os.path.expanduser("~/gpumon.sqlite"))
EPS = 1e-6

# --------------------------------------------------------------------------- helpers

def sh(cmd, soft=False):
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True)
    if p.returncode != 0:
        msg = "command failed (%d): %s\n%s" % (p.returncode, " ".join(cmd), p.stderr.strip())
        if soft:
            sys.stderr.write("warning: " + msg + "\n")
            return None
        sys.exit(msg)
    return p.stdout


def split_top(s, opn="[(", cls="])"):
    items, depth, cur = [], 0, ""
    for ch in s:
        if ch == "," and depth == 0:
            items.append(cur); cur = ""; continue
        depth += (ch in opn) - (ch in cls)
        cur += ch
    items.append(cur)
    return [i.strip() for i in items if i.strip()]


def expand_hostlist(hl):
    if not hl or hl in ("None assigned", "(null)", "None"):
        return []

    def one(s):
        m = re.search(r"\[([^\]]+)\]", s)
        if not m:
            return [s] if s else []
        pre, rng, post = s[:m.start()], m.group(1), s[m.end():]
        out = []
        for part in rng.split(","):
            if "-" in part:
                a, b = part.split("-")
                out += [x for i in range(int(a), int(b) + 1) for x in one(pre + str(i).zfill(len(a)) + post)]
            else:
                out += one(pre + part + post)
        return out
    return [n for it in split_top(hl) for n in one(it)]


def parse_tres(s):
    d = {}
    for it in (s or "").split(","):
        if "=" in it:
            k, v = it.split("=", 1)
            d[k.strip()] = v.strip()
    return d


_UNITS = {"": 1, "K": 1024, "M": 1024 ** 2, "G": 1024 ** 3, "T": 1024 ** 4, "P": 1024 ** 5}


def size_mb(v, default_unit=""):
    """'64G' -> 65536.0 ; plain numbers are interpreted in default_unit ('' = bytes, 'M' = MiB)."""
    m = re.match(r"^\s*([\d.]+)\s*([KMGTP]?)", v or "")
    if not m:
        return None
    return float(m.group(1)) * _UNITS[m.group(2) or default_unit] / 1024 ** 2


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def gpus_from_tres(t):
    """-> (total, {type: count})"""
    tot = num(t.get("gres/gpu")) or 0
    typed = {k.split(":", 1)[1]: num(v) or 0 for k, v in t.items() if k.startswith("gres/gpu:")}
    if not tot and typed:
        tot = sum(typed.values())
    return tot, typed


def parse_ts(s):
    if not s or s in ("Unknown", "None", "N/A"):
        return None
    try:
        return int(time.mktime(dt.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").timetuple()))
    except ValueError:
        return None


def parse_elapsed(s):
    m = re.match(r"^(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)", s or "")
    if not m:
        return 0
    d, h, mi, se = (int(x) if x else 0 for x in m.groups())
    return ((d * 24 + h) * 60 + mi) * 60 + se


def slurm_time(ts):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime(ts))


def fmt(ts):
    return time.strftime("%Y-%m-%d %H:%M", time.localtime(ts))


def local_midnight(ts):
    t = time.localtime(ts)
    return int(time.mktime((t.tm_year, t.tm_mon, t.tm_mday, 0, 0, 0, 0, 0, -1)))


def floor_to(ts, sec):
    return int(ts // sec * sec)

# --------------------------------------------------------------------------- database

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS node_config(node TEXT, gpu_type TEXT, gpus INTEGER, cpus INTEGER, mem_mb INTEGER,
    partitions TEXT, valid_from INTEGER, valid_to INTEGER);
CREATE INDEX IF NOT EXISTS ix_nc_to ON node_config(valid_to);
CREATE TABLE IF NOT EXISTS node_events(node TEXT, t_start INTEGER, t_end INTEGER, state TEXT, reason TEXT,
    PRIMARY KEY(node, t_start));
CREATE TABLE IF NOT EXISTS jobs(jobid TEXT PRIMARY KEY, jobid_disp TEXT, user TEXT, account TEXT, partition TEXT,
    state TEXT, submit INTEGER, eligible INTEGER, start INTEGER, end INTEGER, nodelist TEXT,
    gpus REAL, gpu_types TEXT, req_gpus REAL, req_types TEXT, cpus REAL, mem_mb REAL,
    gpu_util REAL, gpu_mem_mb REAL, updated INTEGER);
CREATE INDEX IF NOT EXISTS ix_jobs_start ON jobs(start);
CREATE INDEX IF NOT EXISTS ix_jobs_end ON jobs(end);
CREATE TABLE IF NOT EXISTS job_samples(jobid TEXT, ts INTEGER, gpu_util REAL, gpu_mem_mb REAL, PRIMARY KEY(jobid, ts));
CREATE TABLE IF NOT EXISTS minute_group(ts INTEGER, grp TEXT, cap REAL, avail REAL, alloc REAL, blocked REAL,
    pending REAL, util_sum REAL, util_gpus REAL, gpu_mem_mb REAL, PRIMARY KEY(grp, ts));
CREATE INDEX IF NOT EXISTS ix_mg_ts ON minute_group(ts);
CREATE TABLE IF NOT EXISTS minute_node(ts INTEGER, node TEXT, cap REAL, alloc REAL, cpus_alloc REAL, mem_alloc_mb REAL,
    util_sum REAL, util_gpus REAL, gpu_mem_mb REAL, down INTEGER, blocked INTEGER, PRIMARY KEY(node, ts));
CREATE INDEX IF NOT EXISTS ix_mn_ts ON minute_node(ts);
-- slot aggregates (default 15 min), rebuilt by collect together with the minute rows
CREATE TABLE IF NOT EXISTS slot_group(slot INTEGER, grp TEXT, minutes INTEGER, cap REAL, avail_avg REAL, alloc_avg REAL,
    alloc_max REAL, min_free REAL, full_min INTEGER, any_free_min INTEGER, eff_full_min INTEGER, blocked_avg REAL,
    pending_avg REAL, contention_min INTEGER, util_pct REAL, util_coverage_pct REAL, gpu_mem_gb_avg REAL,
    PRIMARY KEY(grp, slot));
CREATE INDEX IF NOT EXISTS ix_sg_slot ON slot_group(slot);
CREATE VIEW IF NOT EXISTS v_slot AS
  SELECT datetime(slot, 'unixepoch', 'localtime') AS slot_start,
         strftime('%w', slot, 'unixepoch', 'localtime') AS weekday_0sun,
         CAST(strftime('%H', slot, 'unixepoch', 'localtime') AS INTEGER) AS hour, *,
         ROUND(100.0 * alloc_avg / NULLIF(avail_avg, 0), 1) AS alloc_pct,
         full_min = minutes AS full_whole_slot, any_free_min = 0 AS never_free
  FROM slot_group;
CREATE VIEW IF NOT EXISTS v_minute AS
  SELECT datetime(ts, 'unixepoch', 'localtime') AS minute, grp, cap, avail, alloc, MAX(avail - alloc, 0) AS free,
         blocked, pending, alloc >= avail - 1e-3 AND avail > 0 AS full,
         ROUND(util_sum / NULLIF(util_gpus, 0), 1) AS util_pct, ROUND(gpu_mem_mb / 1024, 2) AS gpu_mem_gb, ts
  FROM minute_group;
CREATE VIEW IF NOT EXISTS v_jobs AS
  SELECT jobid_disp AS jobid, user, account, partition, state, gpus, gpu_types, req_gpus,
         datetime(submit, 'unixepoch', 'localtime') AS submit, datetime(start, 'unixepoch', 'localtime') AS start,
         datetime(end, 'unixepoch', 'localtime') AS end,
         ROUND((start - COALESCE(eligible, submit)) / 60.0, 1) AS wait_min,
         ROUND(gpus * (COALESCE(end, updated) - start) / 3600.0, 2) AS gpu_hours,
         gpu_util AS util_pct, ROUND(gpu_mem_mb / 1024, 2) AS gpu_mem_gb, nodelist
  FROM jobs;
"""


def open_db(path):
    con = sqlite3.connect(path, timeout=60)
    con.executescript(SCHEMA)
    return con


def meta_get(con, k, default=None):
    r = con.execute("SELECT v FROM meta WHERE k=?", (k,)).fetchone()
    return r[0] if r else default


def meta_set(con, k, v):
    con.execute("INSERT OR REPLACE INTO meta(k, v) VALUES(?, ?)", (k, str(v)))

# --------------------------------------------------------------------------- collect: nodes

def snapshot_nodes():
    """-> {node: {"types": {type: n}, "cpus": int, "mem": int, "parts": [..]}} for GPU nodes and all others."""
    nodes = {}
    for line in sh(["scontrol", "show", "node", "-o"]).splitlines():
        n = re.search(r"NodeName=(\S+)", line)
        if not n:
            continue
        types = defaultdict(int)
        g = re.search(r"(?<![A-Za-z])Gres=(\S+)", line)
        for ent in split_top(g.group(1)) if g and g.group(1) != "(null)" else []:
            p = re.sub(r"\(.*?\)", "", ent).split(":")
            if p[0] != "gpu":
                continue
            if len(p) >= 3 and p[-1].isdigit():
                types[":".join(p[1:-1])] += int(p[-1])
            elif len(p) == 2:
                if p[1].isdigit():
                    types["untyped"] += int(p[1])
                else:
                    types[p[1]] += 1
        if not types:
            c = re.search(r"CfgTRES=(\S+)", line)
            tot = gpus_from_tres(parse_tres(c.group(1)))[0] if c else 0
            if tot:
                types["untyped"] = int(tot)
        cpus = re.search(r"CPUTot=(\d+)", line)
        mem = re.search(r"RealMemory=(\d+)", line)
        parts = re.search(r"(?<![A-Za-z])Partitions=(\S+)", line)
        nodes[n.group(1)] = {"types": dict(types), "cpus": int(cpus.group(1)) if cpus else 0,
                             "mem": int(mem.group(1)) if mem else 0,
                             "parts": parts.group(1).split(",") if parts and parts.group(1) != "(null)" else []}
    if not any(v["parts"] for v in nodes.values()):          # old Slurm without Partitions= in node output
        for line in sh(["scontrol", "show", "partition", "-o"]).splitlines():
            p = re.search(r"PartitionName=(\S+)", line)
            nl = re.search(r"(?<![A-Za-z])Nodes=(\S+)", line)
            if p and nl:
                members = nodes.keys() if nl.group(1) == "ALL" else expand_hostlist(nl.group(1))
                for x in members:
                    if x in nodes:
                        nodes[x]["parts"].append(p.group(1))
    return nodes


def update_node_config(con, nodes, now):
    """Slowly changing dimension: one row per (node, gpu_type) with validity interval."""
    first = con.execute("SELECT COUNT(*) FROM node_config").fetchone()[0] == 0
    cur = {(r[0], r[1]): r[2:6] for r in con.execute(
        "SELECT node, gpu_type, gpus, cpus, mem_mb, partitions FROM node_config WHERE valid_to IS NULL")}
    new = {}
    for nd, v in nodes.items():
        for t, c in v["types"].items():
            new[(nd, t)] = (c, v["cpus"], v["mem"], ",".join(sorted(v["parts"])))
    changed = 0
    for k, v in cur.items():
        if new.get(k) != tuple(v):
            con.execute("UPDATE node_config SET valid_to=? WHERE node=? AND gpu_type=? AND valid_to IS NULL", (now, k[0], k[1]))
            changed += 1
    for k, v in new.items():
        if cur.get(k) is None or tuple(cur[k]) != v:
            # the very first snapshot is assumed to be valid for the whole back-fill period
            con.execute("INSERT INTO node_config VALUES(?,?,?,?,?,?,?,NULL)", k + v + (0 if first else now,))
            changed += 1
    return changed


def collect_events(con, since):
    out = sh(["sacctmgr", "-n", "-P", "show", "event", "start=" + slurm_time(since),
              "format=NodeName,TimeStart,TimeEnd,State,Reason"], soft=True)
    if out is None:
        return None
    dirty = None
    for line in out.splitlines():
        f = line.split("|")
        if len(f) < 4 or not f[0].strip():
            continue                                   # cluster-level events have no node
        s, e = parse_ts(f[1]), parse_ts(f[2])
        if s is None:
            continue
        for nd in expand_hostlist(f[0].strip()):
            old = con.execute("SELECT t_end FROM node_events WHERE node=? AND t_start=?", (nd, s)).fetchone()
            if old is None or old[0] != e:
                con.execute("INSERT OR REPLACE INTO node_events VALUES(?,?,?,?,?)", (nd, s, e, f[3], f[4] if len(f) > 4 else ""))
                dirty = s if dirty is None else min(dirty, s)
    return dirty

# --------------------------------------------------------------------------- collect: jobs

SACCT_FIELDS = ("JobIDRaw,JobID,User,Account,Partition,State,Submit,Eligible,Start,End,Elapsed,"
                "NodeList,AllocTRES,ReqTRES,TRESUsageInAve,TRESUsageInMax")


def step_usage(steps):
    """steps: {stepname: (elapsed_s, ave_tres, max_tres)} -> (util %, gpu mem MiB) or (None, None).
    extern is ignored; batch is ignored when real (numbered) steps report GPU data, because the
    batch shell of an srun-based job reports ~0 % although its steps use the GPU."""
    rows = [(n, el, num(a.get("gres/gpuutil")), size_mb(mx.get("gres/gpumem"), ""))
            for n, (el, a, mx) in steps.items() if n != "extern"]
    rows = [r for r in rows if r[2] is not None or r[3] is not None]
    if any(r[0] != "batch" for r in rows):
        rows = [r for r in rows if r[0] != "batch"] or rows
    mems = [r[3] for r in rows if r[3] is not None]
    ut = [(max(r[1], 1), r[2]) for r in rows if r[2] is not None]
    util = sum(w * u for w, u in ut) / sum(w for w, _ in ut) if ut else None
    return util, (max(mems) if mems else None)


def run_sacct(since, until):
    out = sh(["sacct", "-a", "-n", "-P", "-S", slurm_time(since), "-E", slurm_time(until), "-o", SACCT_FIELDS])
    jobs, steps = {}, defaultdict(dict)
    for line in out.splitlines():
        f = line.split("|")
        if len(f) < 16:
            continue
        raw = f[0]
        if "." in raw:
            jid, step = raw.split(".", 1)
            steps[jid][step] = (parse_elapsed(f[10]), parse_tres(f[14]), parse_tres(f[15]))
            continue
        at, rt = parse_tres(f[12]), parse_tres(f[13])
        g, gt = gpus_from_tres(at)
        rg, rgt = gpus_from_tres(rt)
        jobs[raw] = {
            "jobid": raw, "jobid_disp": f[1], "user": f[2], "account": f[3], "partition": f[4],
            "state": f[5].split()[0] if f[5] else "", "submit": parse_ts(f[6]), "eligible": parse_ts(f[7]),
            "start": parse_ts(f[8]), "end": parse_ts(f[9]), "nodelist": f[11],
            "gpus": g, "gpu_types": json.dumps(gt, sort_keys=True) if gt else None,
            "req_gpus": rg, "req_types": json.dumps(rgt, sort_keys=True) if rgt else None,
            "cpus": num(at.get("cpu")) or 0, "mem_mb": size_mb(at.get("mem"), "M") or 0,
        }
    return jobs, steps


JOB_COLS = ["jobid", "jobid_disp", "user", "account", "partition", "state", "submit", "eligible", "start", "end",
            "nodelist", "gpus", "gpu_types", "req_gpus", "req_types", "cpus", "mem_mb", "gpu_util", "gpu_mem_mb"]


def upsert_jobs(con, jobs, steps, gpu_nodes, now):
    """Store relevant jobs; return the earliest timestamp whose per-minute values may have changed."""
    dirty, n = None, 0
    for jid, j in jobs.items():
        if j["start"] is None and not j["req_gpus"]:
            continue                                            # pending CPU job: irrelevant
        if j["start"] is not None and not j["gpus"] and not (set(expand_hostlist(j["nodelist"])) & gpu_nodes):
            continue                                            # CPU job on a CPU node: irrelevant
        j["gpu_util"], j["gpu_mem_mb"] = step_usage(steps.get(jid, {}))
        old = con.execute("SELECT %s FROM jobs WHERE jobid=?" % ",".join(JOB_COLS), (jid,)).fetchone()
        new = [j[c] for c in JOB_COLS]
        if old is not None and list(old) == new:
            continue
        o = dict(zip(JOB_COLS, old)) if old else {}
        if o and o["start"] is None and j["start"] is not None:
            cand = min(j["start"], now)                         # left the queue: only minutes from start on change
        elif not o or any(o[c] != j[c] for c in ("gpus", "gpu_types", "cpus", "mem_mb", "nodelist", "gpu_util", "gpu_mem_mb", "req_gpus")):
            cand = min(x for x in (j["eligible"], j["submit"], j["start"], now) if x is not None)
        elif o["start"] != j["start"]:
            cand = min(x for x in (o["start"], j["start"], now) if x is not None)
        elif o["end"] != j["end"]:
            cand = min(x for x in (o["end"], j["end"], now) if x is not None)
        else:
            cand = now                                          # state / text change only
        dirty = cand if dirty is None else min(dirty, cand)
        con.execute("INSERT OR REPLACE INTO jobs(%s, updated) VALUES(%s)" % (",".join(JOB_COLS), ",".join("?" * (len(JOB_COLS) + 1))),
                    new + [now])
        n += 1
    return dirty, n


def collect_sstat(con, now):
    """Sample live GPU utilisation of running GPU jobs (needs operator/admin rights for other users' jobs)."""
    running = con.execute("SELECT jobid, jobid_disp, start FROM jobs WHERE start IS NOT NULL AND end IS NULL AND gpus > 0").fetchall()
    if not running:
        return None, 0
    alias = {}
    for raw, disp, _ in running:
        alias[raw] = raw
        alias[disp] = raw
    ids = [r[0] for r in running]
    per_job = defaultdict(dict)
    for i in range(0, len(ids), 50):
        out = sh(["sstat", "-a", "-n", "-P", "-j", ",".join(ids[i:i + 50]), "-o", "JobID,TRESUsageInAve,TRESUsageInMax"], soft=True)
        if out is None:
            return None, 0
        for line in out.splitlines():
            f = line.split("|")
            if len(f) < 3 or "." not in f[0]:
                continue
            jid, step = f[0].split(".", 1)
            if jid in alias:
                per_job[alias[jid]][step] = (0, parse_tres(f[1]), parse_tres(f[2]))
    dirty, n = None, 0
    for jid, st in per_job.items():
        u, m = step_usage(st)
        if u is None and m is None:
            continue
        prev = con.execute("SELECT MAX(ts) FROM job_samples WHERE jobid=?", (jid,)).fetchone()[0]
        start = next(r[2] for r in running if r[0] == jid)
        cand = prev if prev is not None else start
        dirty = cand if dirty is None else min(dirty, cand)
        con.execute("INSERT OR REPLACE INTO job_samples VALUES(?,?,?,?)", (jid, now, u, m))
        n += 1
    return dirty, n

# --------------------------------------------------------------------------- per-minute computation

def add_interval(arr, c0, c1, s, e, v):
    """Add value v to the per-minute diff array for [s, e) clipped to [c0, c1); fractional first/last minute."""
    s, e = max(s, c0), min(e, c1)
    if e <= s or not v:
        return
    a, fs = divmod(s - c0, 60)
    b, fe = divmod(e - c0, 60)
    fs, fe = fs / 60.0, fe / 60.0
    arr[a] += v * (1 - fs); arr[a + 1] += v * fs
    arr[b] -= v * (1 - fe); arr[b + 1] -= v * fe


def cumsum(d, m):
    out, acc = [0.0] * m, 0.0
    for i in range(m):
        acc += d[i]
        out[i] = acc
    return out


def job_segments(j, samples, end):
    """Piecewise util/mem: sample at ts covers (previous sample, ts]; after the last sample the job's
    final accounting value (or the last sample while it is still running)."""
    segs, prev, last = [], j["start"], (None, None)
    for ts, u, m in samples:
        if ts <= prev or ts > end:
            continue
        segs.append((prev, ts, u, m)); prev = ts; last = (u, m)
    fu = j["gpu_util"] if j["gpu_util"] is not None else last[0]
    fm = j["gpu_mem_mb"] if j["gpu_mem_mb"] is not None else last[1]
    if prev < end:
        segs.append((prev, end, fu, fm))
    return segs


def compute_minutes(con, r0, r1, now, node_detail=True):
    """(Re)build minute_group / minute_node for [r0, r1) (both minute aligned)."""
    jcols = ["jobid", "partition", "start", "end", "eligible", "submit", "nodelist", "gpus", "gpu_types",
             "req_gpus", "req_types", "cpus", "mem_mb", "gpu_util", "gpu_mem_mb"]
    jobs = [dict(zip(jcols, r)) for r in con.execute(
        "SELECT %s FROM jobs WHERE (start IS NOT NULL AND start < ? AND (end IS NULL OR end > ?))"
        " OR (req_gpus > 0 AND COALESCE(eligible, submit) < ? AND COALESCE(start, end, ?) > ?)" % ",".join(jcols),
        (r1, r0, r1, now, r0))]
    samples = defaultdict(list)
    for jid, ts, u, m in con.execute("SELECT jobid, ts, gpu_util, gpu_mem_mb FROM job_samples WHERE ts > ? ORDER BY ts", (r0 - 86400 * 30,)):
        samples[jid].append((ts, u, m))
    cfg = con.execute("SELECT node, gpu_type, gpus, cpus, mem_mb, partitions, valid_from, COALESCE(valid_to, 9e18) "
                      "FROM node_config WHERE valid_from < ? AND (valid_to IS NULL OR valid_to > ?)", (r1, r0)).fetchall()
    evs = con.execute("SELECT node, t_start, COALESCE(t_end, ?) FROM node_events WHERE t_start < ? AND (t_end IS NULL OR t_end > ?)",
                      (now, r1, r0)).fetchall()
    hl_cache = {}
    con.execute("DELETE FROM minute_group WHERE ts >= ? AND ts < ?", (r0, r1))
    con.execute("DELETE FROM minute_node WHERE ts >= ? AND ts < ?", (r0, r1))
    written = 0
    for c0 in range(r0, r1, 86400):
        c1 = min(c0 + 86400, r1)
        written += _compute_chunk(con, c0, c1, now, jobs, samples, cfg, evs, hl_cache, node_detail)
    return written


def _compute_chunk(con, c0, c1, now, jobs, samples, cfg, evs, hl_cache, node_detail):
    M = (c1 - c0) // 60
    D = lambda: [0.0] * (M + 2)
    rows = [r for r in cfg if r[6] < c1 and r[7] > c0]
    if not rows:
        return 0
    # node / type capacity (exact per minute) ; membership + cpu/mem from latest row in chunk
    cap_nt = defaultdict(D)
    info = {}                                   # node -> (cpus, mem, parts, {types})
    for nd, t, g, cpus, mem, parts, vf, vt in sorted(rows, key=lambda r: r[6]):
        add_interval(cap_nt[(nd, t)], c0, c1, max(vf, c0), min(vt, c1), g)
        prev = info.get(nd, (0, 0, [], set()))
        info[nd] = (cpus, mem, [p for p in (parts or "").split(",") if p], prev[3] | {t})
    alloc_nt, util_nt, ugpu_nt, mem_nt = defaultdict(D), defaultdict(D), defaultdict(D), defaultdict(D)
    cpu_n, ram_n, down_n = defaultdict(D), defaultdict(D), defaultdict(D)
    pend_g = defaultdict(D)
    for nd, s, e in evs:
        if nd in info:
            add_interval(down_n[nd], c0, c1, s, e, 1)

    all_types = sorted({t for v in info.values() for t in v[3]})
    for j in jobs:
        # ---- pending GPU demand
        if j["req_gpus"]:
            ps = j["eligible"] or j["submit"]
            pe = j["start"] or j["end"] or now
            if ps is not None and ps < c1 and pe > c0:
                rt = json.loads(j["req_types"]) if j["req_types"] else {}
                grps = ["ALL"] + ["part:" + p for p in (j["partition"] or "").split(",") if p]
                grps += ["type:" + t for t in rt]
                for gname in grps:
                    v = rt.get(gname[5:], 0) if gname.startswith("type:") else j["req_gpus"]
                    add_interval(pend_g[gname], c0, c1, ps, pe, v)
        # ---- allocation
        if j["start"] is None or j["start"] >= c1:
            continue
        end = j["end"] if j["end"] is not None else now
        if end <= c0:
            continue
        nl = hl_cache.get(j["nodelist"])
        if nl is None:
            nl = hl_cache[j["nodelist"]] = expand_hostlist(j["nodelist"])
        if not nl:
            continue
        k = float(len(nl))
        for nd in nl:
            if nd in info:
                add_interval(cpu_n[nd], c0, c1, j["start"], end, (j["cpus"] or 0) / k)
                add_interval(ram_n[nd], c0, c1, j["start"], end, (j["mem_mb"] or 0) / k)
        if not j["gpus"]:
            continue
        typed = json.loads(j["gpu_types"]) if j["gpu_types"] else {}
        rest = j["gpus"] - sum(typed.values())
        parts = []                                       # (node, type|None, gpus)
        for nd in nl:
            for t, c in typed.items():
                parts.append((nd, t, c / k))
            if rest > EPS:
                ts = info.get(nd, (0, 0, [], set()))[3]
                parts.append((nd, next(iter(ts)) if len(ts) == 1 else None, rest / k))
        segs = job_segments(j, samples.get(j["jobid"], []), end)
        for nd, t, g in parts:
            key = (nd, t)
            add_interval(alloc_nt[key], c0, c1, j["start"], end, g)
            share = g / j["gpus"]
            for s, e, u, m in segs:
                if u is not None:
                    add_interval(util_nt[key], c0, c1, s, e, g * u)
                    add_interval(ugpu_nt[key], c0, c1, s, e, g)
                if m is not None:
                    add_interval(mem_nt[key], c0, c1, s, e, m * share)

    C = lambda dd: {k: cumsum(v, M) for k, v in dd.items()}
    cap_nt, alloc_nt, util_nt, ugpu_nt, mem_nt = C(cap_nt), C(alloc_nt), C(util_nt), C(ugpu_nt), C(mem_nt)
    cpu_n, ram_n, down_n, pend_g = C(cpu_n), C(ram_n), C(down_n), C(pend_g)
    zero = [0.0] * M

    groups = ["ALL"] + sorted({"part:" + p for v in info.values() for p in v[2]})
    if len(all_types) > 1:
        groups += ["type:" + t for t in all_types]
    acc = {g: [[0.0] * M for _ in range(7)] for g in groups}   # cap, avail, alloc, blocked, util_sum, util_gpus, mem
    node_rows = []
    keys_by_node = defaultdict(set)
    for key in set(cap_nt) | set(alloc_nt):
        keys_by_node[key[0]].add(key)
    for nd, keys in keys_by_node.items():
        if nd not in info:
            continue
        cpus, mem, parts, _ = info[nd]
        node_groups = ["ALL"] + ["part:" + p for p in parts]
        down, cpu, ram = down_n.get(nd, zero), cpu_n.get(nd, zero), ram_n.get(nd, zero)
        series = {key: (cap_nt.get(key, zero), alloc_nt.get(key, zero), util_nt.get(key, zero),
                        ugpu_nt.get(key, zero), mem_nt.get(key, zero)) for key in keys}
        for i in range(M):
            is_down = down[i] > 0.5
            is_blocked = (cpus and cpu[i] >= cpus - 0.01) or (mem and ram[i] >= mem * 0.99)
            n_cap = n_alloc = n_util = n_ug = n_mem = 0.0
            for key, (cp, al, ut, ug, me) in series.items():
                n_cap += cp[i]; n_alloc += al[i]; n_util += ut[i]; n_ug += ug[i]; n_mem += me[i]
                if key[1] is not None and len(groups) > 1 and "type:" + key[1] in acc:
                    free = max(0.0, cp[i] - al[i])
                    a = acc["type:" + key[1]]
                    a[0][i] += cp[i]; a[1][i] += cp[i] - (free if is_down else 0)
                    a[2][i] += al[i]; a[3][i] += free if (is_blocked and not is_down) else 0
                    a[4][i] += ut[i]; a[5][i] += ug[i]; a[6][i] += me[i]
            free = max(0.0, n_cap - n_alloc)
            vals = (n_cap, n_cap - (free if is_down else 0), n_alloc, free if (is_blocked and not is_down) else 0,
                    n_util, n_ug, n_mem)
            for gname in node_groups:
                a = acc.get(gname)
                if a is not None:
                    for x in range(7):
                        a[x][i] += vals[x]
            if node_detail and (n_alloc > EPS or is_down or cpu[i] > EPS):
                node_rows.append((c0 + 60 * i, nd, n_cap, n_alloc, cpu[i], ram[i], n_util, n_ug, n_mem,
                                  int(is_down), int(bool(is_blocked))))
    group_rows = []
    for gname, a in acc.items():
        pend = pend_g.get(gname, zero)
        for i in range(M):
            group_rows.append((c0 + 60 * i, gname, a[0][i], a[1][i], a[2][i], a[3][i], pend[i], a[4][i], a[5][i], a[6][i]))
    con.executemany("INSERT OR REPLACE INTO minute_group VALUES(?,?,?,?,?,?,?,?,?,?)", group_rows)
    if node_rows:
        con.executemany("INSERT OR REPLACE INTO minute_node VALUES(?,?,?,?,?,?,?,?,?,?,?)", node_rows)
    return M


def rebuild_slots(con, r0, r1, slot):
    """Aggregate minute_group into slot_group for the slots touching [r0, r1). Only complete slots are written."""
    s0 = floor_to(r0, slot)
    con.execute("DELETE FROM slot_group WHERE slot >= ? AND slot < ?", (s0, r1))
    con.execute("""
      INSERT INTO slot_group
      SELECT (ts / ?) * ? AS slot, grp, COUNT(*), MAX(cap), AVG(avail), AVG(alloc), MAX(alloc), MIN(avail - alloc),
             SUM(alloc >= avail - 1e-3 AND avail > 0), SUM(avail - alloc >= 1 - 1e-3),
             SUM(alloc + blocked >= avail - 1e-3 AND avail > 0), AVG(blocked), AVG(pending),
             SUM(alloc >= avail - 1e-3 AND avail > 0 AND pending > 0.5),
             SUM(util_sum) / NULLIF(SUM(util_gpus), 0), 100.0 * SUM(util_gpus) / NULLIF(SUM(alloc), 0),
             AVG(gpu_mem_mb) / 1024.0
      FROM minute_group WHERE ts >= ? AND ts < ? GROUP BY slot, grp HAVING COUNT(*) = ? / 60""",
                (slot, slot, s0, r1, slot))


def cmd_collect(a):
    now = int(a.now) if a.now else int(time.time())
    slot = a.slot * 60
    cutoff = floor_to(now - a.lag * 60, slot)                       # end of the last complete aggregation slot
    lock = open(a.db + ".lock", "w")
    fcntl.flock(lock, fcntl.LOCK_EX)
    con = open_db(a.db)
    wm = meta_get(con, "watermark")
    wm = int(wm) if wm else None
    backfill_start = floor_to(now - a.days * 86400, 60) if wm is None else int(meta_get(con, "data_start"))
    if wm is None:
        meta_set(con, "data_start", backfill_start)

    nodes = snapshot_nodes()
    gpu_nodes = {n for n, v in nodes.items() if v["types"]}
    if not gpu_nodes:
        sys.exit("No GPU nodes found in 'scontrol show node'.")
    cfg_changes = update_node_config(con, {n: v for n, v in nodes.items() if n in gpu_nodes}, now)

    since = backfill_start if wm is None else wm - a.overlap * 3600
    dirty = wm if wm is not None else backfill_start
    if not a.no_events:
        d = collect_events(con, since)
        if d is not None:
            dirty = min(dirty, d)
    njobs = 0
    step = a.sacct_chunk_days * 86400
    all_jobs, all_steps = {}, defaultdict(dict)
    for s in range(since, now, step):                              # chunked to bound sacct output size
        j, st = run_sacct(s, min(s + step, now))
        all_jobs.update(j)
        for k, v in st.items():
            all_steps[k].update(v)
    d, njobs = upsert_jobs(con, all_jobs, all_steps, gpu_nodes, now)
    if d is not None:
        dirty = min(dirty, d)
    nsamp = 0
    if not a.no_sstat:
        d, nsamp = collect_sstat(con, now)
        if d is not None:
            dirty = min(dirty, d)
    r0 = max(floor_to(dirty, 60), backfill_start)
    written = compute_minutes(con, r0, cutoff, now, node_detail=not a.no_node_detail) if r0 < cutoff else 0
    if r0 < cutoff:
        rebuild_slots(con, r0, cutoff, slot)
    meta_set(con, "slot_seconds", slot)
    meta_set(con, "watermark", max(cutoff, wm or 0))
    meta_set(con, "last_collect", now)
    if a.retain_days:
        lim = now - a.retain_days * 86400
        con.execute("DELETE FROM minute_node WHERE ts < ?", (lim,))
        con.execute("DELETE FROM minute_group WHERE ts < ?", (lim,))
        con.execute("DELETE FROM job_samples WHERE ts < ?", (lim,))
        con.execute("DELETE FROM slot_group WHERE slot < ?", (lim,))
    con.commit()
    print("collect: %d GPU nodes (%d config changes), %d jobs updated, %d live samples, recomputed %s -> %s (%d min), data until %s"
          % (len(gpu_nodes), cfg_changes, njobs, nsamp, fmt(r0), fmt(cutoff), written, fmt(cutoff)))

# --------------------------------------------------------------------------- reading

class Data(object):
    """minute_group rows of the requested period, grouped by group."""

    def __init__(self, con, days, groups=None):
        self.wm = int(meta_get(con, "watermark") or 0)
        if not self.wm:
            sys.exit("Database is empty - run 'gpumon.py collect' first.")
        self.start = max(int(meta_get(con, "data_start")), floor_to(self.wm - days * 86400, 60))
        self.series = defaultdict(list)
        for r in con.execute("SELECT grp, ts, cap, avail, alloc, blocked, pending, util_sum, util_gpus, gpu_mem_mb "
                             "FROM minute_group WHERE ts >= ? AND ts < ? ORDER BY grp, ts", (self.start, self.wm)):
            if groups and r[0] not in groups:
                continue
            self.series[r[0]].append(r[1:])
        order = lambda g: (0 if g.startswith("part:") else 1 if g.startswith("type:") else 2, g)
        self.groups = sorted(self.series, key=order)


def is_full(r, thr):           # r = (ts, cap, avail, alloc, blocked, pending, util_sum, util_gpus, mem)
    return r[2] > 0 and r[3] >= r[2] * thr - 1e-3


def is_eff_full(r, thr):
    return r[2] > 0 and r[3] + r[4] >= r[2] * thr - 1e-3


def in_window(ts, h0, h1, weekdays):
    t = time.localtime(ts)
    return h0 <= t.tm_hour < h1 and not (weekdays and t.tm_wday >= 5)


def parse_window(w):
    h0, h1 = [int(x) for x in w.split("-")]
    return h0, h1


def cmd_report(a):
    con = open_db(a.db)
    D = Data(con, a.days, a.group)
    h0, h1 = parse_window(a.window)
    thr = a.threshold
    os.makedirs(a.out_dir, exist_ok=True)
    wlab = "%02d-%02d%s" % (h0, h1, " Mon-Fri" if a.weekdays else "")
    print("Period: %s -> %s (data until last complete slot) | full = alloc >= %.0f%% of available GPUs | work window %s\n"
          % (fmt(D.start), fmt(D.wm), thr * 100, wlab))
    hdr = ("GROUP", "GPUs", "ALLOC%", "FULL%", "WIN_FULL%", "EFF_FULL%", "CONTEND%", "LONGEST", "PEND_GPUh", "UTIL%", "IDLE_GPUh")
    print("%-22s %5s %7s %6s %9s %9s %8s %8s %9s %6s %9s" % hdr)
    print("  (ALLOC% = allocated GPU-hours / available; FULL% = minutes full; WIN_FULL% = inside work window; EFF_FULL% = full\n"
          "   counting GPUs blocked by full CPU/RAM; CONTEND% = full while GPU jobs were pending; UTIL% = mean util of\n"
          "   allocated GPUs (where measured); IDLE_GPUh = allocated-but-idle GPU-hours)")
    summary = []
    for g in D.groups:
        rs = D.series[g]
        n = len(rs)
        avail = sum(r[2] for r in rs); alloc = sum(r[3] for r in rs)
        full = [is_full(r, thr) for r in rs]
        win = [in_window(r[0], h0, h1, a.weekdays) for r in rs]
        nwin = sum(win)
        wfull = sum(1 for f, w in zip(full, win) if f and w)
        eff = sum(1 for r in rs if is_eff_full(r, thr))
        cont = sum(1 for f, r in zip(full, rs) if f and r[5] > 0.5)
        longest = cur = 0
        for f in full:
            cur = cur + 1 if f else 0
            longest = max(longest, cur)
        us, ug = sum(r[6] for r in rs), sum(r[7] for r in rs)
        util = us / ug if ug > EPS else None
        idle = (ug - us / 100.0) / 60 if ug > EPS else None
        pend = sum(r[5] for r in rs) / 60
        cap = rs[-1][1] if rs else 0
        row = [g, cap, 100 * alloc / avail if avail else 0, 100.0 * sum(full) / n if n else 0,
               100.0 * wfull / nwin if nwin else 0, 100.0 * eff / n if n else 0, 100.0 * cont / n if n else 0,
               longest / 60.0, pend, util, idle, 100.0 * ug / alloc if alloc > EPS else 0]
        summary.append(row)
        print("%-22s %5d %7.1f %6.1f %9.1f %9.1f %8.1f %7.1fh %9.0f %6s %9s" % tuple(row[:9] + [
            "%.0f" % util if util is not None else "-", "%.0f" % idle if idle is not None else "-"]))
    cov = [r for r in summary if r[0] == "ALL"]
    if cov and cov[0][11] < 99:
        print("\nGPU utilisation is known for %.0f%% of allocated GPU-minutes (needs AccountingStorageTRES=gres/gpuutil,gres/gpumem;"
              " running jobs only via sstat)." % cov[0][11])

    # ---- buckets CSV
    bsec = a.bucket * 60
    path = os.path.join(a.out_dir, "gpu_buckets_%dmin.csv" % a.bucket)
    with open(path, "w") as fh:
        fh.write("bucket_start,group,minutes,cap_avg,avail_avg,alloc_avg,alloc_pct,full_min,eff_full_min,"
                 "any_free_min,pending_avg,contention_min,util_pct,gpu_mem_gb_avg\n")
        for g in D.groups:
            b = defaultdict(list)
            for r in D.series[g]:
                b[floor_to(r[0] - local_offset(r[0]), bsec) + local_offset(r[0])].append(r)
            for bs in sorted(b):
                rs = b[bs]; n = len(rs)
                av, al = sum(r[2] for r in rs), sum(r[3] for r in rs)
                us, ug = sum(r[6] for r in rs), sum(r[7] for r in rs)
                fh.write("%s,%s,%d,%.2f,%.2f,%.2f,%.1f,%d,%d,%d,%.2f,%d,%s,%.2f\n" % (
                    fmt(bs), g, n, sum(r[1] for r in rs) / n, av / n, al / n, 100 * al / av if av else 0,
                    sum(is_full(r, thr) for r in rs), sum(is_eff_full(r, thr) for r in rs),
                    sum(1 for r in rs if r[2] - r[3] >= 1 - 1e-3), sum(r[5] for r in rs) / n,
                    sum(1 for r in rs if is_full(r, thr) and r[5] > 0.5),
                    "%.1f" % (us / ug) if ug > EPS else "", sum(r[8] for r in rs) / n / 1024))
    # ---- per day in window CSV (as before)
    path2 = os.path.join(a.out_dir, "gpu_window_minutes.csv")
    days = defaultdict(lambda: defaultdict(int))
    for g in D.groups:
        for r in D.series[g]:
            if in_window(r[0], h0, h1, a.weekdays) and is_full(r, thr):
                days[local_midnight(r[0])][g] += 1
    with open(path2, "w") as fh:
        fh.write("day,weekday," + ",".join(D.groups) + "\n")
        d = local_midnight(D.start)
        while d < D.wm:
            t = time.localtime(d)
            if not (a.weekdays and t.tm_wday >= 5):
                fh.write("%s,%s,%s\n" % (time.strftime("%Y-%m-%d", t), time.strftime("%a", t),
                                         ",".join(str(days[d][g]) for g in D.groups)))
            d = local_midnight(d + 26 * 3600)
    # ---- hour-of-week profile for every group that was ever full (and ALL)
    for g in D.groups:
        if g != "ALL" and not any(is_full(r, thr) for r in D.series[g]):
            continue
        prof = defaultdict(lambda: [0, 0])
        for r in D.series[g]:
            t = time.localtime(r[0])
            prof[(t.tm_wday, t.tm_hour)][0] += is_full(r, thr)
            prof[(t.tm_wday, t.tm_hour)][1] += 1
        print("\n[%s] %% of minutes fully occupied, by weekday and hour:" % g)
        print("     " + "".join("%4d" % h for h in range(24)))
        for wd, name in enumerate(["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]):
            print("%-5s" % name + "".join("%4s" % ("%.0f" % (100.0 * prof[(wd, h)][0] / prof[(wd, h)][1]) if prof[(wd, h)][1] else "")
                                           for h in range(24)))
    print("\nCSV: %s\n     %s" % (path, path2))


def local_offset(ts):
    """seconds east of UTC at ts (so bucket boundaries align with local time)."""
    t = time.localtime(ts)
    return t.tm_gmtoff if hasattr(t, "tm_gmtoff") else -time.timezone

# --------------------------------------------------------------------------- grid SVG

C_FULL, C_FREE, C_NONE, C_TEXT, C_MUTED, C_WORK = "#F09595", "#9FE1CB", "#c3c2b7", "#52514e", "#898781", "#4a6fa5"


def mix(c1, c2, f):
    f = max(0.0, min(1.0, f))
    a = [int(c1[i:i + 2], 16) for i in (1, 3, 5)]
    b = [int(c2[i:i + 2], 16) for i in (1, 3, 5)]
    return "#%02X%02X%02X" % tuple(int(round(x + (y - x) * f)) for x, y in zip(a, b))


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def grid_svg(group, rows, a, wm, data_start):
    """rows: list of minute rows of this group. Returns SVG text."""
    thr, bmin = a.threshold, a.bucket
    nb = 24 * 60 // bmin
    cw = max(4.0, 20.0 * bmin / 60.0) if bmin < 60 else 20.0
    gap, ch, rowh = 2.0, 10, 12
    by_cell = defaultdict(list)
    for r in rows:
        t = time.localtime(r[0])
        by_cell[(local_midnight(r[0]), (t.tm_hour * 60 + t.tm_min) // bmin)].append(r)
    now_day = local_midnight(wm - 1)
    days = []
    d = now_day
    for _ in range(a.days + 1):
        if d < local_midnight(data_start) - 1:
            break
        if not (a.weekdays and time.localtime(d).tm_wday >= 5):
            days.append(d)
        d = local_midnight(d - 3600 * 12)
    L, TOP = 86, 84
    W = int(L + nb * (cw + gap) + 4)
    H = int(TOP + len(days) * rowh + 6)
    x_of = lambda col: L + col * (cw + gap)
    cap = rows[-1][1] if rows else 0
    labels = {
        "full": ("All GPUs occupied (&#8805;%.0f%%)" % (thr * 100), "GPU available"),
        "effective": ("No usable GPU (alloc + blocked &#8805;%.0f%%)" % (thr * 100), "Usable GPU free"),
        "contention": ("Full while GPU jobs pending", "No contention"),
        "alloc": ("Share of GPUs allocated", "0 % allocated"),
        "util": ("Mean util of allocated GPUs", "Nothing allocated"),
        "idle": ("Allocated but idle share", "No idle allocation"),
    }[a.metric]
    svg = ['<svg xmlns="http://www.w3.org/2000/svg" width="%d" height="%d" viewBox="0 0 %d %d" font-family="sans-serif" font-size="11">'
           % (W, H, W, H), '<rect width="100%" height="100%" fill="#fff"/>',
           '<text x="0" y="14" font-size="13" font-weight="bold" fill="%s">%s &#8211; %d GPUs &#8211; %s</text>'
           % (C_TEXT, esc(group), cap, esc(a.metric) + (" (shaded)" if a.shade else ""))]
    ly, lx = 34, 0.0
    def legend_box(fill, text, stroke=False):
        nonlocal lx
        svg.append('<rect x="%.1f" y="%d" width="10" height="10" rx="2" fill="%s"%s/><text x="%.1f" y="%d" fill="%s">%s</text>'
                   % (lx, ly - 9, fill, ' stroke="%s" stroke-width="0.5"' % C_NONE if stroke else "", lx + 14, ly, C_TEXT, text))
        lx += 14 + 6.2 * len(re.sub(r"&[^;]+;", "x", text)) + 16
    graded = a.shade or a.metric in ("alloc", "util", "idle")
    hi = "#2F5D9A" if a.metric == "util" else "#D9534F"
    lo = "#E3ECF7" if a.metric == "util" else "#FBE1E1"
    if graded:
        for k in range(5):
            svg.append('<rect x="%.1f" y="%d" width="10" height="10" rx="2" fill="%s"/>' % (lx + k * 11, ly - 9, mix(lo, hi, k / 4.0)))
        svg.append('<text x="%.1f" y="%d" fill="%s">%s 0&#8594;100%%</text>' % (lx + 58, ly, C_TEXT, labels[0]))
        lx += 58 + 6.2 * len(labels[0]) + 30
    else:
        legend_box(C_FULL, labels[0])
    legend_box(C_FREE if a.metric != "util" else "#f1efe8", labels[1])
    legend_box("#fff", "No data yet", stroke=True)
    svg.append('<line x1="%.1f" y1="%d" x2="%.1f" y2="%d" stroke="%s" stroke-width="1.2" stroke-dasharray="3,2"/>'
               '<text x="%.1f" y="%d" fill="%s">Work day %02d:00&#8211;%02d:00</text>'
               % (lx, ly - 10, lx, ly + 2, C_WORK, lx + 6, ly, C_TEXT, a.h0, a.h1))
    for h in range(0, 24, 3):
        svg.append('<text x="%.1f" y="%d" fill="%s" text-anchor="middle">%d</text>' % (x_of(h * 60 // bmin) + cw / 2, TOP - 8, C_MUTED, h))
    for ri, d in enumerate(days):
        y = TOP + ri * rowh
        t = time.localtime(d)
        svg.append('<text x="0" y="%d" fill="%s">%s</text>' % (y + 9, C_MUTED if t.tm_wday >= 5 else C_TEXT, time.strftime("%a %d.%m", t)))
        for col in range(nb):
            rs = by_cell.get((d, col))
            label = "%s %02d:%02d" % (time.strftime("%a %d.%m.", t), col * bmin // 60, col * bmin % 60)
            if not rs:
                svg.append('<rect x="%.1f" y="%d" width="%.1f" height="%d" rx="2" fill="#fff" stroke="%s" stroke-width="0.5">'
                           '<title>%s &#8211; no data</title></rect>' % (x_of(col), y, cw, ch, C_NONE, label))
                continue
            n = len(rs)
            av, al = sum(r[2] for r in rs) / n, sum(r[3] for r in rs) / n
            us, ug = sum(r[6] for r in rs), sum(r[7] for r in rs)
            fullm = sum(is_full(r, thr) for r in rs)
            effm = sum(is_eff_full(r, thr) for r in rs)
            contm = sum(1 for r in rs if is_full(r, thr) and r[5] > 0.5)
            util = us / ug if ug > EPS else None
            if a.metric == "full":
                share = fullm / float(n)
            elif a.metric == "effective":
                share = effm / float(n)
            elif a.metric == "contention":
                share = contm / float(n)
            elif a.metric == "alloc":
                share = al / av if av else 0
            elif a.metric == "util":
                share = (util / 100.0) if util is not None else None
            else:  # idle
                share = (ug - us / 100.0) / n / av if (av and ug > EPS) else 0
            if share is None:
                fill = "#f1efe8" if al < EPS else "#dddddd"
                status = "nothing allocated" if al < EPS else "util unknown"
            elif graded:
                fill = (C_FREE if a.metric != "util" else "#f1efe8") if share <= 0.001 and not (a.metric == "util" and al > EPS) \
                    else mix(lo, hi, share)
                status = "%s %.0f%%" % (a.metric, 100 * share)
            else:
                occ = share >= a.cell_threshold and share > 0
                fill = C_FULL if occ else C_FREE
                status = labels[0].replace("&#8805;", ">=") if occ else labels[1]
            tip = "%s &#8211; %s | full %d/%d min | alloc %.1f/%.1f GPUs | util %s | pending %.1f GPUs" % (
                label, status, fullm, n, al, av, "%.0f%%" % util if util is not None else "n/a", sum(r[5] for r in rs) / n)
            svg.append('<rect x="%.1f" y="%d" width="%.1f" height="%d" rx="2" fill="%s"><title>%s</title></rect>'
                       % (x_of(col), y, cw, ch, fill, tip))
    ybot = TOP + len(days) * rowh - 2
    for hh in (a.h0, a.h1):
        x = x_of(hh * 60 // bmin) - gap / 2
        svg.append('<line x1="%.1f" y1="%d" x2="%.1f" y2="%d" stroke="%s" stroke-width="1.2" stroke-dasharray="3,2"/>' % (x, TOP - 20, x, ybot, C_WORK))
    svg.append('<text x="%.1f" y="%d" fill="%s" text-anchor="middle">work day</text>'
               % ((x_of(a.h0 * 60 // bmin) + x_of(a.h1 * 60 // bmin)) / 2, TOP - 22, C_WORK))
    svg.append("</svg>")
    return "\n".join(svg)


def cmd_grid(a):
    con = open_db(a.db)
    a.h0, a.h1 = parse_window(a.window)
    if 1440 % a.bucket:
        sys.exit("--bucket must divide 1440")
    D = Data(con, a.days, a.group)
    os.makedirs(a.out_dir, exist_ok=True)
    files = []
    for g in D.groups:
        fn = "gpu_grid_%s_%s.svg" % (a.metric, re.sub(r"[^A-Za-z0-9_.-]+", "_", g))
        with open(os.path.join(a.out_dir, fn), "w") as fh:
            fh.write(grid_svg(g, D.series[g], a, D.wm, D.start))
        files.append((g, fn))
    idx = os.path.join(a.out_dir, "gpu_grid_%s.html" % a.metric)
    with open(idx, "w") as fh:
        fh.write("<!doctype html><meta charset='utf-8'><title>GPU occupancy</title>"
                 "<body style='font-family:sans-serif;background:#fff;color:#52514e'>"
                 "<p>Data until %s &#183; metric <b>%s</b> &#183; threshold %.0f%% &#183; hover a cell for details</p>"
                 % (fmt(D.wm), a.metric, a.threshold * 100))
        for g, fn in files:
            fh.write("<div style='display:inline-block;vertical-align:top;margin:0 24px 24px 0'><img src='%s'></div>" % fn)
    print("Grid SVGs (%d) + overview: %s" % (len(files), idx))

# --------------------------------------------------------------------------- efficiency

def cmd_efficiency(a):
    con = open_db(a.db)
    wm = int(meta_get(con, "watermark") or 0)
    if not wm:
        sys.exit("Database is empty - run 'gpumon.py collect' first.")
    t0 = wm - a.days * 86400
    now = int(meta_get(con, "last_collect") or wm)
    rows = con.execute("SELECT jobid, jobid_disp, user, account, partition, state, start, end, nodelist, gpus, gpu_types, "
                       "gpu_util, gpu_mem_mb FROM jobs WHERE gpus > 0 AND start IS NOT NULL AND start < ? AND (end IS NULL OR end > ?)",
                       (now, t0)).fetchall()
    live = {}
    for jid, u in con.execute("SELECT s.jobid, AVG(s.gpu_util) FROM job_samples s GROUP BY s.jobid"):
        live[jid] = u
    gmem = dict(x.split("=") for x in a.gpu_mem) if a.gpu_mem else {}
    node_types = defaultdict(set)
    for nd, t in con.execute("SELECT node, gpu_type FROM node_config WHERE valid_to IS NULL"):
        node_types[nd].add(t)
    jobs = []
    for jid, disp, user, acct, part, state, s, e, nl, g, gt, util, mem in rows:
        e2 = min(e if e is not None else now, now)
        gh = g * (e2 - max(s, t0)) / 3600.0
        if util is None and jid in live:
            util = live[jid]
        types = ",".join(sorted(json.loads(gt))) if gt else ""
        if not types:
            ts = set().union(*[node_types.get(n, set()) for n in expand_hostlist(nl)] or [set()])
            types = ts.pop() if len(ts) == 1 else "(untyped)"
        idle = gh * (1 - util / 100.0) if util is not None else None
        memcap = None
        if types and len(types.split(",")) == 1 and types in gmem:
            memcap = float(gmem[types]) * 1024 * g
        jobs.append(dict(jobid=disp or jid, user=user, account=acct, partition=part, state=state, start=s, end=e,
                         nodes=nl, gpus=g, types=types, gpu_h=gh, util=util, idle_h=idle, mem_gb=(mem or 0) / 1024 if mem is not None else None,
                         mem_pct=100 * mem / memcap if (mem is not None and memcap) else None))
    tot = sum(j["gpu_h"] for j in jobs)
    known = [j for j in jobs if j["util"] is not None]
    kh = sum(j["gpu_h"] for j in known)
    idle = sum(j["idle_h"] for j in known)
    print("GPU jobs %s -> %s: %d jobs, %.0f allocated GPU-hours, util known for %.0f%% of them"
          % (fmt(t0), fmt(wm), len(jobs), tot, 100 * kh / tot if tot else 0))
    if not known:
        print("\nNo GPU utilisation in accounting. Enable in slurm.conf:\n"
              "  AccountingStorageTRES=gres/gpu,gres/gpumem,gres/gpuutil   (+ typed gres/gpu:<type> for per-type numbers)\n"
              "  JobAcctGatherType=jobacct_gather/cgroup   and gres.conf AutoDetect=nvml (or rsmi)")
        return
    print("Weighted mean util of allocated GPUs: %.1f%%  |  allocated-but-idle: %.0f GPU-hours (%.0f%% of measured)\n"
          % (100 - 100 * idle / kh if kh else 0, idle, 100 * idle / kh if kh else 0))

    def agg(key):
        d = defaultdict(lambda: [0, 0.0, 0.0, 0.0, 0, 0.0])   # jobs, gpu_h, known_h, idle_h, zero-util jobs, peak mem
        for j in jobs:
            x = d[j[key] or "-"]
            x[0] += 1; x[1] += j["gpu_h"]
            if j["util"] is not None:
                x[2] += j["gpu_h"]; x[3] += j["idle_h"]; x[4] += j["util"] < 1
            if j["mem_gb"]:
                x[5] = max(x[5], j["mem_gb"])
        return sorted(d.items(), key=lambda kv: -kv[1][3])

    for key, title in (("user", "USER"), ("account", "ACCOUNT"), ("types", "GPU TYPE"), ("partition", "PARTITION")):
        print("%-18s %6s %9s %7s %9s %7s %10s" % (title, "JOBS", "GPU_h", "UTIL%", "IDLE_GPUh", "0%JOBS", "PEAK_MEMGB"))
        for k, (n, gh, kh2, ih, z, pm) in agg(key)[:a.top]:
            print("%-18s %6d %9.0f %7s %9.0f %7d %10.1f" % (k[:18], n, gh, "%.0f" % (100 - 100 * ih / kh2) if kh2 else "-", ih, z, pm))
        print()
    bad = sorted([j for j in known if j["util"] < a.low_util and j["gpu_h"] >= a.min_gpu_hours], key=lambda j: -j["idle_h"])
    print("Jobs with util < %.0f%% and >= %.1f GPU-hours (top %d by idle GPU-hours):" % (a.low_util, a.min_gpu_hours, a.top))
    print("%-14s %-12s %-10s %4s %-12s %8s %6s %8s %7s %s" % ("JOBID", "USER", "PART", "GPUS", "TYPE", "GPU_h", "UTIL%", "IDLE_h", "MEM_GB", "START"))
    for j in bad[:a.top]:
        print("%-14s %-12s %-10s %4g %-12s %8.1f %6.0f %8.1f %7s %s" % (
            j["jobid"], (j["user"] or "")[:12], (j["partition"] or "")[:10], j["gpus"], j["types"][:12], j["gpu_h"], j["util"],
            j["idle_h"], "%.1f" % j["mem_gb"] if j["mem_gb"] is not None else "-", fmt(j["start"])))
    if gmem:
        small = [j for j in known if j["mem_pct"] is not None and j["mem_pct"] < a.low_mem and j["gpu_h"] >= a.min_gpu_hours]
        print("\nJobs using < %.0f%% of GPU memory (candidates for smaller GPUs / MIG slices): %d jobs, %.0f GPU-hours"
              % (a.low_mem, len(small), sum(j["gpu_h"] for j in small)))
    os.makedirs(a.out_dir, exist_ok=True)
    path = os.path.join(a.out_dir, "gpu_jobs_efficiency.csv")
    with open(path, "w") as fh:
        cols = ["jobid", "user", "account", "partition", "state", "types", "gpus", "gpu_h", "util", "idle_h", "mem_gb", "mem_pct", "start", "end", "nodes"]
        fh.write(",".join(cols) + "\n")
        for j in sorted(jobs, key=lambda j: -(j["idle_h"] or 0)):
            v = dict(j, start=fmt(j["start"]), end=fmt(j["end"]) if j["end"] else "")
            fh.write(",".join('"%s"' % x if isinstance(x, str) and "," in x else ("" if x is None else
                              ("%.2f" % x if isinstance(x, float) else str(x))) for x in (v[c] for c in cols)) + "\n")
    print("\nCSV: %s" % path)

# --------------------------------------------------------------------------- minutes dump

def cmd_minutes(a):
    con = open_db(a.db)
    D = Data(con, a.days, [a.group_name])
    rs = D.series.get(a.group_name)
    if not rs:
        sys.exit("unknown group %r; groups: %s" % (a.group_name, ", ".join(r[0] for r in con.execute("SELECT DISTINCT grp FROM minute_group"))))
    out = open(a.out, "w") if a.out else sys.stdout
    out.write("minute,cap,avail,alloc,free,blocked,pending,full,util_pct,gpu_mem_gb\n")
    for r in rs:
        out.write("%s,%.0f,%.2f,%.2f,%.2f,%.2f,%.2f,%d,%s,%.2f\n" % (
            fmt(r[0]), r[1], r[2], r[3], max(0, r[2] - r[3]), r[4], r[5], is_full(r, a.threshold),
            "%.1f" % (r[6] / r[7]) if r[7] > EPS else "", r[8] / 1024))

# --------------------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--db", default=DEFAULT_DB, help="SQLite file (default %(default)s, env GPUMON_DB)")
    sp = ap.add_subparsers(dest="cmd")
    sp.required = True

    c = sp.add_parser("collect", help="fetch accounting data and update per-minute tables")
    c.add_argument("--days", type=int, default=60, help="back-fill on first run")
    c.add_argument("--slot", type=int, default=15, help="aggregation slot in minutes; data is stored up to the last complete slot")
    c.add_argument("--lag", type=int, default=5, help="minutes to wait for slurmdbd before a slot counts as complete")
    c.add_argument("--overlap", type=float, default=2, help="hours re-read from sacct before the watermark")
    c.add_argument("--sacct-chunk-days", type=int, default=7)
    c.add_argument("--no-sstat", action="store_true", help="do not sample running jobs with sstat")
    c.add_argument("--no-events", action="store_true", help="do not read DOWN/DRAIN events from sacctmgr")
    c.add_argument("--no-node-detail", action="store_true", help="skip the per-node minute table")
    c.add_argument("--retain-days", type=int, default=0, help="delete minute data older than this (0 = keep)")
    c.add_argument("--now", type=float, help=argparse.SUPPRESS)
    c.set_defaults(func=cmd_collect)

    def common(p):
        p.add_argument("--days", type=int, default=60)
        p.add_argument("--threshold", type=float, default=1.0, help="fraction of available GPUs counted as full")
        p.add_argument("--window", default="7-18", help="work-day window HH-HH")
        p.add_argument("--weekdays", action="store_true", help="work window / grid rows only Mon-Fri")
        p.add_argument("--group", action="append", help="limit to group(s), e.g. ALL, part:gpu, type:a100")
        p.add_argument("--out-dir", default=".")

    r = sp.add_parser("report", help="terminal summary and CSVs")
    common(r)
    r.add_argument("--bucket", type=int, default=15, help="bucket size for the CSV in minutes (1, 15, 60, ...)")
    r.set_defaults(func=cmd_report)

    g = sp.add_parser("grid", help="day x hour grid SVGs")
    common(g)
    g.add_argument("--bucket", type=int, default=60, help="cell size in minutes (60, 30, 15)")
    g.add_argument("--cell-threshold", type=float, default=0.5, help="share of full minutes that makes a cell red")
    g.add_argument("--shade", action="store_true", help="shade red by the share instead of a hard threshold")
    g.add_argument("--metric", default="full", choices=["full", "effective", "contention", "alloc", "util", "idle"])
    g.set_defaults(func=cmd_grid)

    e = sp.add_parser("efficiency", help="allocated-but-idle GPUs per job/user/account/type")
    e.add_argument("--days", type=int, default=60)
    e.add_argument("--low-util", type=float, default=30, help="util %% below which a job is listed")
    e.add_argument("--low-mem", type=float, default=25, help="GPU memory %% below which a job is a MIG candidate")
    e.add_argument("--min-gpu-hours", type=float, default=1)
    e.add_argument("--gpu-mem", action="append", help="GPU memory per type in GB, e.g. a100=80 (repeatable)")
    e.add_argument("--top", type=int, default=20)
    e.add_argument("--out-dir", default=".")
    e.set_defaults(func=cmd_efficiency)

    m = sp.add_parser("minutes", help="dump per-minute rows of one group as CSV")
    m.add_argument("group_name", nargs="?", default="ALL")
    m.add_argument("--days", type=int, default=60)
    m.add_argument("--threshold", type=float, default=1.0)
    m.add_argument("--out")
    m.set_defaults(func=cmd_minutes, group=None)

    a = ap.parse_args()
    a.func(a)


if __name__ == "__main__":
    main()
