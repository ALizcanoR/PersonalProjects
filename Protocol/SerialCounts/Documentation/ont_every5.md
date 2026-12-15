# ont_every5.py — ONT Key Tracker

## Purpose

`ont_every5.py` is a long-running Python 3 daemon that periodically scans a folder for newly modified `.gz` files, extracts ONT (Optical Network Terminal) device keys from their JSON payloads, and maintains a persistent count of unique ONTs seen over time.

It is designed to run as a scheduled process (e.g. every 5 minutes via a service or cron) or as a continuous loop with its own internal timer. State is kept on disk and survives restarts. Stale ONT entries are automatically pruned, and per-hour cycle logs are rotated after a configurable number of days.

---

## How It Works — Execution Flow

```
Start
  └─ load state (ont_state.json)
  └─ Loop every N minutes:
        1. Find .gz files modified in the last N minutes
        2. Parse each file in parallel (ThreadPool / ProcessPool)
        3. Extract ONT keys (Key / key / Id / id fields)
        4. Merge newly found keys into known_onts dict
        5. Update last_seen / last_file for each key
        6. Remove entries whose last_seen is older than state-ttl-hours
        7. Atomically write updated state to disk
        8. Append summary line to hourly cycle log
        9. Wait until next interval (or shutdown signal)
  └─ On SIGINT / SIGTERM: save final state and exit cleanly
```

---

## CLI Usage

```bash
python ont_every5.py \
  --folder   /data/gz_files \
  --output   /data/output \
  --interval 5 \
  --state-filename ont_state.json \
  --state-ttl-hours 12 \
  --log-retain-days 7
```

### Arguments

| Flag | Short | Required | Default | Description |
|---|---|---|---|---|
| `--folder` | `-d` | Yes | — | Folder to watch for `.gz` files |
| `--output` | `-o` | Yes | — | Folder for state file and cycle logs |
| `--interval` | `-i` | No | `5` | Polling interval in minutes |
| `--state-filename` | | No | `ont_state.json` | Name of the persistent state file |
| `--state-ttl-hours` | | No | `12` | Hours before an inactive ONT is removed from state |
| `--log-retain-days` | | No | `7` | Days to keep hourly `ont_cycles_*.txt` log files |

### Environment Variables

| Variable | Default | Description |
|---|---|---|
| `KPA_WORKERS` | auto (max 8) | Number of parallel worker threads/processes |
| `KPA_USE_THREADS` | `1` | `1` = ThreadPoolExecutor, `0` = ProcessPoolExecutor |

---

## Input Files

### Format

Gzip-compressed (`.gz`) files whose decompressed content is JSON. Three top-level shapes are supported (tried in order when `ijson` is available):

1. **`Data.Messages` envelope** *(primary)*
   ```json
   {
     "Data": {
       "Messages": [
         { "Key": "ALCLB3609189", "Timestamp": "2026-08-07T10:00:00", "Value": "..." },
         { "Key": "ALCLB3609190", "Timestamp": "2026-08-07T10:00:01", "Value": "..." }
       ]
     }
   }
   ```

2. **Top-level array**
   ```json
   [
     { "Key": "ALCLB3609191" },
     { "key": "ALCLB3609192" }
   ]
   ```

3. **`Messages` envelope** *(fallback)*
   ```json
   {
     "Messages": [
       { "Id": "ALCLB3609193" }
     ]
   }
   ```

### Key Field Resolution (per message)

The script looks for the first non-null value among these fields (case-sensitive, in order):

1. `Key`
2. `key`
3. `Id`
4. `id`

Any message missing all four fields is silently skipped.

### File Discovery

Only files whose `mtime` falls within the last `interval` minutes are processed each cycle. Files are sorted newest-first before processing.

---

## Output Files

### 1. State File (`ont_state.json`)

Written atomically (via a `.tmp` rename) to the `--output` folder after every cycle.

**Schema:**

```json
{
  "last_updated": "2026-08-07T10:05:02.123456",
  "known_onts": {
    "ALCLB3609189": {
      "last_seen": "2026-08-07T10:05:01.987654",
      "last_file": "messages_20260807_1000.gz"
    },
    "ALCLB3609190": {
      "last_seen": "2026-08-07T09:58:44.001234",
      "last_file": "messages_20260807_0955.gz"
    }
  }
}
```

| Field | Type | Description |
|---|---|---|
| `last_updated` | ISO 8601 string | Timestamp of the last state write |
| `known_onts` | object | Map of ONT key → metadata |
| `known_onts[key].last_seen` | ISO 8601 string | When the ONT was last observed |
| `known_onts[key].last_file` | string | Basename of the `.gz` file where it was last seen |

**State migration:** The loader accepts two legacy formats and silently upgrades them:
- `known_onts` as a plain `{"ONTKEY": "2026-08-07T10:00:00"}` (ISO string value → `last_file` is set to `""`)
- `known_onts` as a list of key strings (all get `last_seen = now`, `last_file = ""`)

### 2. Hourly Cycle Logs (`ont_cycles_YYYYMMDD_HH.txt`)

One file per hour, written to the `--output` folder. Each line is appended at the end of a cycle.

**Filename pattern:** `ont_cycles_20260807_10.txt`

**Content example:**

```
2026-08-07 10:00:02: 1452
2026-08-07 10:05:03: 1459
2026-08-07 10:10:01: 1461
2026-08-07 10:15:04: 1461
```

Each line records `YYYY-MM-DD HH:MM:SS: <total_unique_onts_in_state>`.

Files older than `--log-retain-days` days are deleted automatically at the end of each cycle.

---

## Optional Dependency: `ijson`

If `ijson` is installed, the script uses **streaming JSON parsing**, which reduces peak memory usage for large payloads. Without it, the full decompressed file is loaded into memory with `json.load`.

```bash
pip install ijson
```

The script detects availability at startup and works correctly either way.

---

## Parallelism

| Mechanism | When used |
|---|---|
| `ThreadPoolExecutor` | Default (`KPA_USE_THREADS=1`) — best for I/O-bound `.gz` parsing |
| `ProcessPoolExecutor` | When `KPA_USE_THREADS=0` — useful for CPU-bound scenarios |

Worker count defaults to `min(8, cpu_count)` and can be overridden with `KPA_WORKERS`.

---

## Graceful Shutdown

The script installs handlers for `SIGINT` (Ctrl+C) and `SIGTERM`. On receipt of either signal:

1. The current cycle finishes processing.
2. State is saved to disk.
3. The process exits.

This means the state file is always consistent; partial cycles are never written without a final atomic flush.

---

## State TTL / Pruning

At the end of every cycle, `known_onts` entries whose `last_seen` is older than `--state-ttl-hours` are removed. This prevents unbounded growth when ONTs go offline permanently. The count of deleted entries is printed to stdout each cycle.

Set `--state-ttl-hours 0` to disable pruning entirely.

---

## Console Output (example)

```
Loaded state. Known Onts: 1450
Cycle 1 start (10:00:02): scanning for files modified in the last 5 minute(s)
Found 3 file(s) to process
2026-08-07 10:00:03 UTC processed 1/3: messages_20260807_0958.gz; found 120 keys
2026-08-07 10:00:03 UTC processed 2/3: messages_20260807_0959.gz; found 98 keys
2026-08-07 10:00:04 UTC processed 3/3: messages_20260807_1000.gz; found 115 keys
Cycle 1 complete. Unique Onts so far: 1,459 (new this cycle: 9, deleted due to inactivity: 0)
```

---

## Key Functions Reference

| Function | Description |
|---|---|
| `iter_messages_from_fh(fh)` | Yields message dicts from an open text file handle; tries `ijson` paths then falls back to `json.load` |
| `extract_onts_from_file(path)` | Opens a `.gz` file and returns a `set` of ONT key strings |
| `atomic_write(path, data)` | Writes JSON to `path.tmp` then renames to `path`; calls `fsync` for durability |
| `load_state(path)` | Reads `ont_state.json`; handles all three legacy formats; returns `Dict[str, Dict]` |
| `cleanup_state(state, ttl_hours)` | Removes entries older than `ttl_hours`; returns count removed |
| `rotate_cycle_logs(outdir, retain_days)` | Deletes `ont_cycles_*.txt` files older than `retain_days` |
| `find_recent_gz_files(folder, interval_seconds)` | Returns list of `.gz` paths with `mtime >= now - interval_seconds`, sorted newest-first |
| `main(argv)` | Entry point; parses args, runs the main loop |

---

## Suggested Output Folder Layout

```
/data/output/
  ont_state.json              ← persistent ONT map (always present after first cycle)
  ont_state.json.tmp          ← only visible during write; renamed atomically
  ont_cycles_20260807_10.txt  ← hourly log, today 10:xx cycles
  ont_cycles_20260807_09.txt  ← hourly log, today 09:xx cycles
  ont_cycles_20260806_23.txt  ← yesterday — deleted after log-retain-days
```
