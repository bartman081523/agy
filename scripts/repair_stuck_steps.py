#!/usr/bin/env python3
"""Mark dangling RUNNING steps (status=2) as completed in agy conversation DBs.

A hard kill (Ctrl+C, crash, OOM) can leave a step in status 2 while later steps
already exist. Resuming then fails with:

    agent executor error: expected pending tool step at index N,
    got status CORTEX_STEP_STATUS_RUNNING

Usage:
  python3 scripts/repair_stuck_steps.py              # report only
  python3 scripts/repair_stuck_steps.py --fix        # backup + set status 3
  python3 scripts/repair_stuck_steps.py --fix --conversation <uuid>
"""
import argparse
import glob
import os
import shutil
import sqlite3
import time

CONV_DIR = os.path.expanduser("~/.gemini/antigravity-cli/conversations")
RUNNING = 2
COMPLETED = 3


def stuck_steps(db_path):
    con = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        rows = con.execute("SELECT idx, step_type FROM steps WHERE status=?", (RUNNING,)).fetchall()
    finally:
        con.close()
    return rows


def repair(db_path, rows):
    backup = f"{db_path}.bak-{int(time.time())}"
    shutil.copy2(db_path, backup)
    con = sqlite3.connect(db_path)
    try:
        con.execute("UPDATE steps SET status=? WHERE status=?", (COMPLETED, RUNNING))
        con.commit()
    finally:
        con.close()
    return backup


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fix", action="store_true")
    ap.add_argument("--conversation", help="conversation UUID (default: all)")
    a = ap.parse_args()

    pattern = os.path.join(CONV_DIR, f"{a.conversation or '*'}.db")
    found = 0
    for db in sorted(glob.glob(pattern)):
        rows = stuck_steps(db)
        if not rows:
            continue
        found += 1
        name = os.path.basename(db)
        print(f"{name}: {len(rows)} hängende(r) Step(s): "
              + ", ".join(f"idx={i}/type={t}" for i, t in rows[:10]))
        if a.fix:
            backup = repair(db, rows)
            print(f"  ✓ repariert (Backup: {os.path.basename(backup)})")
    if not found:
        print("Keine hängenden RUNNING-Steps gefunden.")
    elif not a.fix:
        print("\nNur Bericht — mit --fix reparieren.")


if __name__ == "__main__":
    main()
