#!/usr/bin/env python3
"""
ont_every5.py

Run every N minutes (default 5) and:
 - discover .gz files modified within the last interval
 - parse messages and extract the `Ont` key (case-insensitive, also inside MessageValue JSON)
 - compare against previously-known Onts and update persistent state (unique Ont set and per-Ont counts)
 - save state atomically to disk to avoid losing counts on crash
 - supports graceful shutdown (SIGINT/SIGTERM)

This script is standalone and implements a streaming JSON parser using `ijson` if available
for better performance on large payloads. Processing of files is parallelized using a
ThreadPoolExecutor by default; you can force processes or change worker count via env vars.
"""

from __future__ import annotations

import gzip
import json
import os
import signal
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor, as_completed

from datetime import datetime, timedelta
from typing import Set, Dict

# try ijson for streaming
try:
    import ijson  # type: ignore
    HAS_IJSON = True
except Exception:
    HAS_IJSON = False

shutdown_event = threading.Event()


def handle_shutdown_signal(signum, frame):
    print("Shutdown signal received, stopping after current work...")
    shutdown_event.set()


signal.signal(signal.SIGINT, handle_shutdown_signal)
signal.signal(signal.SIGTERM, handle_shutdown_signal)


def iter_messages_from_fh(fh):
    """Yield message objects from an open text file handle.
    Uses ijson if available; falls back to json.load for smaller files.
    """
    if HAS_IJSON:
        # try Data.Messages, top-level array, top-level Messages
        try:
            for obj in ijson.items(fh, "Data.Messages.item"):
                yield obj
            return
        except Exception:
            fh.seek(0)
        try:
            for obj in ijson.items(fh, "item"):
                yield obj
            return
        except Exception:
            fh.seek(0)
        try:
            for obj in ijson.items(fh, "Messages.item"):
                yield obj
            return
        except Exception:
            fh.seek(0)

    # fallback
    try:
        fh.seek(0)
        data = json.load(fh)
    except Exception as ex:
        raise RuntimeError(f"Failed to parse JSON: {ex}")

    msgs = []
    if isinstance(data, dict):
        if "Data" in data and isinstance(data["Data"], dict) and "Messages" in data["Data"]:
            msgs = data["Data"]["Messages"]
        elif "Messages" in data:
            msgs = data["Messages"]
        else:
            msgs = [data]
    elif isinstance(data, list):
        msgs = data

    for m in msgs:
        yield m


def extract_onts_from_file(path: str) -> Set[str]:
    """Open gz file and return a set of ONT keys (from message `Key`) found in it.

    The input files contain messages under Data.Messages where each message has a
    `Key` field (e.g. "ALCLB3609189"). We only look at `Key`/`key` and ignore
    MessageValue contents for ONT identification.
    """
    found = set()
    try:
        with gzip.open(path, "rt", encoding="latin-1", errors="replace") as fh:
            for msg in iter_messages_from_fh(fh):
                if shutdown_event.is_set():
                    break

                if not isinstance(msg, dict):
                    continue

                # prefer 'Key' then 'key' then 'Id'/'id'
                key = msg.get("Key") or msg.get("key") or msg.get("Id") or msg.get("id")
                if key:
                    found.add(str(key))

    except Exception as ex:
        print(f"Warning: failed to scan {path}: {ex}", file=sys.stderr)

    return found


def atomic_write(path: str, data: Dict):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
        f.flush()
        try:
            os.fsync(f.fileno())
        except Exception:
            pass
    try:
        os.replace(tmp, path)
    except Exception:
        # best-effort fallback
        try:
            os.remove(tmp)
        except Exception:
            pass


def load_state(path: str):
    """Load known ONTs from JSON state file. Returns (set_of_known_onts).

    If the file does not exist or is invalid, returns an empty set.
    """
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        # expect mapping of ont -> {"last_seen": iso, "last_file": filename} OR ont -> iso string
        ko = data.get("known_onts", {})
        result: Dict[str, Dict[str, str]] = {}
        if isinstance(ko, dict):
            for k, v in ko.items():
                if isinstance(v, dict):
                    # already new format
                    last_seen = v.get("last_seen") or v.get("timestamp") or ""
                    last_file = v.get("last_file") or v.get("file") or ""
                    result[str(k)] = {"last_seen": str(last_seen), "last_file": str(last_file)}
                else:
                    # old format: timestamp string
                    result[str(k)] = {"last_seen": str(v), "last_file": ""}
            return result
        # support older list format (list of ONT keys)
        if isinstance(ko, list):
            nowiso = datetime.now().isoformat()
            return {str(k): {"last_seen": nowiso, "last_file": ""} for k in ko}
        return {}
    except Exception as ex:
        print(f"Failed to load state {path}: {ex}", file=sys.stderr)
        return {}


def cleanup_state(state: Dict[str, str], ttl_hours: int) -> int:
    """Remove entries last-seen older than ttl_hours. Returns number deleted."""
    if ttl_hours <= 0:
        return 0
    now = datetime.now()
    cutoff = now - timedelta(hours=ttl_hours)
    to_delete = []
    for k, v in list(state.items()):
        # v may be dict with 'last_seen' or a string
        last_iso = None
        if isinstance(v, dict):
            last_iso = v.get("last_seen")
        elif isinstance(v, str):
            last_iso = v
        try:
            if not last_iso:
                continue
            last = datetime.fromisoformat(last_iso)
        except Exception:
            # if parsing fails, keep the entry
            continue
        if last < cutoff:
            to_delete.append(k)
    for k in to_delete:
        state.pop(k, None)
    return len(to_delete)


def rotate_cycle_logs(outdir: str, retain_days: int):
    """Remove hourly cycle log files older than retain_days."""
    if retain_days <= 0:
        return
    cutoff_ts = time.time() - (retain_days * 24 * 3600)
    try:
        for name in os.listdir(outdir):
            if not name.startswith("ont_cycles_") or not name.lower().endswith(".txt"):
                continue
            path = os.path.join(outdir, name)
            try:
                if os.path.getmtime(path) < cutoff_ts:
                    os.remove(path)
            except Exception:
                # ignore errors
                continue
    except Exception:
        pass


def find_recent_gz_files(folder: str, interval_seconds: int):
    now = time.time()
    cutoff = now - interval_seconds
    results = []
    try:
        for name in os.listdir(folder):
            if not name.lower().endswith(".gz"):
                continue
            path = os.path.join(folder, name)
            try:
                mtime = os.path.getmtime(path)
            except FileNotFoundError:
                # file was removed between listdir and getmtime
                continue
            except Exception:
                # ignore files we cannot stat
                continue
            if mtime >= cutoff:
                results.append(path)
        # sort by mtime desc
        results.sort(key=lambda p: os.path.getmtime(p) if os.path.exists(p) else 0, reverse=True)
    except Exception as ex:
        print(f"Warning: failed to list directory {folder}: {ex}", file=sys.stderr)
    return results


def main(argv=None):
    import argparse

    p = argparse.ArgumentParser(prog="ont_every5", description="Scan recent .gz files every N minutes and track unique Onts.")
    p.add_argument("-d", "--folder", required=True, help="Folder containing .gz files")
    p.add_argument("-o", "--output", required=True, help="Folder to store state file")
    p.add_argument("-i", "--interval", type=int, default=5, help="Interval in minutes (default: 5)")
    p.add_argument("--state-filename", default="ont_state.json", help="State filename (default: ont_state.json)")
    # add extended options before parsing
    p.add_argument("--log-retain-days", type=int, default=7, help="Days to keep hourly ont_cycles logs (default: 7)")
    p.add_argument("--state-ttl-hours", type=int, default=12, help="Hours of inactivity after which ONTs are removed from state (default: 12)")
    args = p.parse_args(argv)

    folder = os.path.abspath(args.folder)
    outdir = os.path.abspath(args.output)
    os.makedirs(outdir, exist_ok=True)
    state_path = os.path.join(outdir, args.state_filename)

    interval_seconds = max(1, args.interval) * 60

    # load previous state (known ONTs -> mapping ont -> iso timestamp)
    known_onts = load_state(state_path)
    print(f"Loaded state. Known Onts: {len(known_onts)}")

    # log retention and TTL params
    log_retain_days = args.log_retain_days
    state_ttl_hours = args.state_ttl_hours

    # path prefix for hourly cycle logs
    # files will be named ont_cycles_YYYYMMDD_HH.txt
    log_dir = outdir

    # workers configuration
    try:
        env_workers = int(os.environ.get("KPA_WORKERS", "0") or 0)
    except Exception:
        env_workers = 0
    default_workers = max(1, min(8, (os.cpu_count() or 1)))
    max_workers = env_workers if env_workers > 0 else default_workers

    use_threads = bool(os.environ.get("KPA_USE_THREADS", "1"))

    cycle = 0
    try:
        while not shutdown_event.is_set():
            cycle += 1
            cycle_start_dt = datetime.now()
            cycle_start_hms = cycle_start_dt.strftime("%H:%M:%S")
            print(f"Cycle {cycle} start ({cycle_start_hms}): scanning for files modified in the last {args.interval} minute(s)")

            new_files = find_recent_gz_files(folder, interval_seconds)
            if not new_files:
                print("No recent files found.")
            else:
                print(f"Found {len(new_files)} file(s) to process")

            futures_map = {}
            if use_threads:
                Executor = ThreadPoolExecutor
            else:
                Executor = ProcessPoolExecutor

            newly_found = set()
            total_found_in_cycle = 0
            found_keys_all = set()
            # snapshot of previously known keys to detect new ones
            prev_keys = set(known_onts.keys())
            prev_total = len(prev_keys)

            if new_files:
                with Executor(max_workers=max_workers) as ex:
                    for f in new_files:
                        if shutdown_event.is_set():
                            break
                        futures_map[ex.submit(extract_onts_from_file, f)] = f

                    processed = 0
                    for fut in as_completed(list(futures_map.keys())):
                        fpath = futures_map.get(fut)
                        try:
                            found_keys = fut.result()
                            if found_keys:
                                total_found_in_cycle += len(found_keys)
                                found_keys_all.update(found_keys)
                            processed += 1
                            # show local date/time without microseconds in a readable form
                            now_local = datetime.now().astimezone()
                            nowstr = now_local.strftime("%Y-%m-%d %H:%M:%S %Z")
                            print(f"{nowstr} processed {processed}/{len(new_files)}: {os.path.basename(fpath)}; found {len(found_keys)} keys")
                            # update known_onts last-seen and last-file per found key
                            if found_keys:
                                file_base = os.path.basename(fpath)
                                seen_iso = datetime.now().isoformat()
                                for k in found_keys:
                                    # set or update last seen/file
                                    known_onts[k] = {"last_seen": seen_iso, "last_file": file_base}
                        except Exception as ex:
                            print(f"Worker failed for {fpath}: {ex}", file=sys.stderr)

            # determine newly found keys (present in this cycle but not previously known)
            newly_found = {k for k in found_keys_all if k not in prev_keys}
            new_found_count = len(newly_found)

            # update last-seen timestamp for all keys seen in this cycle
            now_iso = datetime.now().isoformat()
            for k in found_keys_all:
                entry = known_onts.get(k)
                if isinstance(entry, dict):
                    entry["last_seen"] = now_iso
                    # keep existing last_file
                else:
                    # older format or missing - set to new structure
                    known_onts[k] = {"last_seen": now_iso, "last_file": ""}

            # cleanup old entries by TTL
            deleted_due_to_inactivity = cleanup_state(known_onts, state_ttl_hours)

            # persist known ONTs atomically (mapping ont -> iso timestamp)
            try:
                atomic_write(state_path, {"known_onts": known_onts, "last_updated": datetime.now().isoformat()})
            except Exception as ex:
                print(f"Failed to persist state: {ex}", file=sys.stderr)

            # append cycle summary to an hourly log file
            try:
                date_str = cycle_start_dt.strftime("%Y-%m-%d")
                hour_str = cycle_start_dt.strftime("%H")
                hourly_log = os.path.join(log_dir, f"ont_cycles_{cycle_start_dt.strftime('%Y%m%d')}_{hour_str}.txt")
                total_after = len(known_onts)
                line = f"{date_str} {cycle_start_hms}: {total_after}"
                with open(hourly_log, "a", encoding="utf-8") as lf:
                    lf.write(line + "\n")
                    lf.flush()
                    try:
                        os.fsync(lf.fileno())
                    except Exception:
                        pass
                # rotate old hourly logs
                rotate_cycle_logs(log_dir, log_retain_days)
            except Exception as ex:
                print(f"Failed to write cycle log: {ex}", file=sys.stderr)

            print(f"Cycle {cycle} complete. Unique Onts so far: {len(known_onts):,} (new this cycle: {new_found_count}, deleted due to inactivity: {deleted_due_to_inactivity})")

            # wait until next cycle or shutdown
            start_next = time.time() + interval_seconds
            while not shutdown_event.is_set():
                rem = start_next - time.time()
                if rem <= 0:
                    break
                time.sleep(min(5, rem))

    finally:
        print("Shutting down. Saving final state...")
        try:
            atomic_write(state_path, {"known_onts": known_onts, "last_updated": datetime.now().isoformat()})
        except Exception:
            # fallback: write keys only
            try:
                atomic_write(state_path, {"known_onts": {k: v for k, v in known_onts.items()}, "last_updated": datetime.now().isoformat()})
            except Exception as ex:
                print(f"Failed to save final state: {ex}", file=sys.stderr)
        print(f"Final unique Onts: {len(known_onts):,}. State saved to {state_path}")


if __name__ == "__main__":
    main()
