# gpumon – Slurm GPU occupancy & efficiency in SQLite

`gpumon.py` uses only standard Slurm commands (`sacct`, `scontrol`, `sacctmgr`, `sstat`) and the Python 3.6+ standard library.
It stores the data needed to answer **"is the cluster full, and are the allocated GPUs actually used?"** in one SQLite file.

## Setup

```bash
# first run: back-fills the last 60 days (takes a minute or so)
./gpumon.py --db ~/gpumon.sqlite collect --days 60

# cron, every 15 min: stores everything up to the last complete 15-min slot
*/15 * * * *  /path/gpumon.py --db /path/gpumon.sqlite collect >> /path/gpumon.log 2>&1
```

No packages are needed (standard library only). `uv run gpumon.py ...` works just as well as `python3 gpumon.py ...`.
In cron, use uv's full path (`which uv`, usually `~/.local/bin/uv`), because cron's PATH is minimal.

Cron is optional: you can also run `collect` by hand whenever you like (or via `./sync.sh --collect`). Each run catches up from where the last one stopped, however long ago that was.
Run it as root or a Slurm operator: `sacct -a` needs it on most sites, and so does `sstat` for other users' jobs.
Each run is incremental. It re-reads the last 2 h from `sacct`, and when a job finishes it recomputes that job's minutes with the final utilisation.

### Slurm settings for GPU utilisation / memory

Allocation data always works. Utilisation and GPU memory need:

```
AccountingStorageTRES=gres/gpu,gres/gpu:a100,gres/gpu:1g.10gb,gres/gpumem,gres/gpuutil   # typed entries -> per-type numbers
JobAcctGatherType=jobacct_gather/cgroup        # gres.conf: AutoDetect=nvml
```

Without them, the util columns stay empty and everything else still works.

## What is stored

| table | grain | content |
|---|---|---|
| `minute_group` | minute × group (`ALL`, `part:<p>`, `type:<gpu type / MIG profile>`) | `cap`, `avail` (minus free GPUs on DOWN/DRAIN nodes), `alloc` (time-weighted), `blocked` (free GPUs on nodes whose CPUs/RAM are fully allocated), `pending` (GPUs requested by eligible pending jobs), `util_sum/util_gpus`, `gpu_mem_mb` |
| `slot_group` | 15 min × group | `alloc_avg`, `alloc_max`, `min_free`, `full_min`, `any_free_min`, `eff_full_min`, `contention_min` (full **and** jobs waiting), `util_pct`, `gpu_mem_gb_avg` |
| `minute_node` | minute × node | GPUs/CPUs/RAM allocated, util, GPU memory, down, blocked |
| `jobs` | job | user, account, partition, submit/eligible/start/end, GPUs (by type), requested GPUs, CPUs, RAM, mean GPU util, peak GPU memory |
| `job_samples` | job × collect run | live util/memory of running jobs from `sstat` |
| `node_config`, `node_events` | | capacity history, DOWN/DRAIN periods (`sacctmgr show event`) |

Readable views: `v_slot`, `v_minute`, `v_jobs`.

```sql
-- per hour of the work day (Mon-Fri): % of time all A100s were taken, and % with jobs waiting
SELECT hour, ROUND(100.0*SUM(full_min)/SUM(minutes),1) AS full_pct,
             ROUND(100.0*SUM(contention_min)/SUM(minutes),1) AS contention_pct
FROM v_slot WHERE grp='type:a100' AND weekday_0sun BETWEEN '1' AND '5' GROUP BY hour;

-- 15-min slots in which not a single GPU was free
SELECT slot_start, grp, pending_avg, util_pct FROM v_slot WHERE min_free <= 0 ORDER BY slot DESC;

-- who holds GPUs without using them
SELECT user, ROUND(SUM(gpu_hours)) gpu_h, ROUND(SUM(gpu_hours*util_pct)/SUM(gpu_hours)) util
FROM v_jobs WHERE util_pct IS NOT NULL GROUP BY user ORDER BY gpu_h*(100-util) DESC;
```

## Look at it on your laptop: sync + dashboard

```bash
cp sync.env.example sync.env      # once: fill in REMOTE (user@host), REMOTE_DB (path on the cluster), LOCAL_DIR, SSH_OPTS
./sync.sh                         # consistent snapshot on the cluster -> rsync -> ./data/gpumon.sqlite
uv run web/serve.py --open        # dashboard on http://localhost:8050 (read-only; press "Reload" after the next sync)
./sync.sh --serve                 # both in one go
./sync.sh --collect --serve       # run collect on the cluster first (no cron needed), then sync + dashboard
```

You need `ssh` + `rsync` locally, and `python3` on the cluster.
`sync.sh` holds SQLite's write lock while copying, so a running cron `collect` can't leave you with a half-written file. rsync then transfers only the changed parts.

The dashboard is one file, `web/index.html`. You can also open it directly in a browser **without any server**: pick or drop the `.sqlite` file and it is queried in the browser with sql.js (loaded from cdnjs, so this needs internet).
It shows:
- headline numbers for the selected group
- the day × hour grid (full / no usable GPU / full while waiting / allocated / utilisation / idle)
- a typical-week heatmap and GPUs over time (allocated, available, waiting)
- tables of all groups, users/accounts, the least efficient jobs and nodes
- a read-only SQL console with example queries

## Reports (terminal, on the cluster)

```bash
./gpumon.py report     --days 60 --window 7-18 --weekdays --bucket 15   # summary + hour-of-week table + CSVs
./gpumon.py grid       --metric full --cell-threshold 0.5 [--shade] [--bucket 15]
./gpumon.py grid       --metric util          # mean util of allocated GPUs (blue = busy)
./gpumon.py grid       --metric effective     # also counts GPUs blocked by full CPU/RAM
./gpumon.py grid       --metric contention    # full while GPU jobs were pending
./gpumon.py grid       --metric idle          # allocated-but-idle share
./gpumon.py efficiency --low-util 30 --gpu-mem a100=80 --gpu-mem 1g.10gb=10
./gpumon.py minutes type:a100 --days 1        # raw minutes as CSV
```

`grid` writes one SVG per group plus an `index` HTML page: rows are days (newest at the top) and columns are hours, with work-day lines at the `--window` hours.
`full` is decided when a report runs (`--threshold`, default 1.0 = every available GPU). The `slot_group` columns use 100 %.

## Caveats
- Untyped GPU allocations on nodes with mixed GPU types count only for partitions and `ALL`. Add typed TRES to fix this.
- Multi-node jobs are assumed to use the same share on every node.
- Util is a per-job average from `sacct`, refined over time by `sstat` samples while the job runs. GPU memory is the job's peak, so it overstates memory use per minute.
- A job's batch step is ignored when the job also has `srun` steps, because the batch shell reports ~0 % util.
- Size: about 80 MB for 60 days on 3 GPU nodes. Use `--no-node-detail` / `--retain-days N` on large clusters.

## Test without a cluster
`tests/run_mock.sh [outdir]` simulates 3 GPU nodes (A100 + MIG), 70 days of jobs, a drain event and a CPU job that blocks GPUs. It runs a back-fill, two incremental collects and every report.
