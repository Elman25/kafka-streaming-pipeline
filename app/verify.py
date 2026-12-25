"""Recompute window counts from the replay file with Pandas and compare to PostgreSQL."""
import argparse
import sys
import time

import numpy as np
import pandas as pd

from .config import connect, load
from .core import ValidationError, validate


def q(conn, sql, cols):
    with conn.cursor() as cur:
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(), columns=cols)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--timeout", type=int, default=300)
    args = ap.parse_args()
    s = load()

    events, malformed, total = [], 0, 0
    with open(s.data_file) as f:
        for line in f:
            total += 1
            payload = line.rstrip("\n").split("\t", 2)[2]
            try:
                events.append(validate(payload).__dict__)
            except ValidationError:
                malformed += 1
    df = pd.DataFrame(events).drop_duplicates("event_id")
    df["window_start"] = (df["ts"] // s.window * s.window).astype("int64")
    exp = df.groupby(["window_start", "entity_id"]).agg(
        exp_count=("event_id", "count"), exp_avg=("value", "mean"))

    conn = connect()
    deadline = time.time() + args.timeout
    while True:
        with conn.cursor() as cur:
            cur.execute("SELECT (SELECT count(*) FROM accepted_events)+(SELECT count(*) FROM late_events)"
                        "+(SELECT count(*) FROM dead_letters)")
            done = cur.fetchone()[0]
        conn.commit()
        if done >= total or time.time() > deadline:
            break
        print(f"waiting... processed {done}/{total}", flush=True)
        time.sleep(3)

    res = q(conn, "SELECT window_start, entity_id, event_count, avg_value FROM window_results",
            ["window_start", "entity_id", "event_count", "avg_value"]).set_index(["window_start", "entity_id"])
    late = q(conn, "SELECT window_start, entity_id, count(*) FROM late_events GROUP BY 1,2",
             ["window_start", "entity_id", "late_count"]).set_index(["window_start", "entity_id"])
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM dead_letters WHERE reason <> ''")
        dead = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM late_events")
        n_late = cur.fetchone()[0]
    conn.commit()

    m = exp.join(res, how="outer").join(late, how="outer")
    m[["exp_count", "event_count", "late_count"]] = m[["exp_count", "event_count", "late_count"]].fillna(0)
    m["got"] = m["event_count"] + m["late_count"]
    bad = m[m["exp_count"] != m["got"]]
    no_late = m[(m["late_count"] == 0) & (m["exp_count"] > 0)]
    avg_bad = no_late[~np.isclose(no_late["exp_avg"], no_late["avg_value"].astype(float))]

    print(f"windows: {len(m)} | events in file: {total} | malformed: {malformed} | late rows in DB: {n_late}")
    print(f"dead letters in DB: {dead} (expected {malformed})")
    print(f"count mismatches: {len(bad)} | avg mismatches (windows without late events): {len(avg_bad)}")
    if len(bad) or len(avg_bad) or dead != malformed:
        print(bad.head(), avg_bad.head(), sep="\n")
        print("VERIFY FAILED")
        sys.exit(1)
    print("VERIFY OK")


if __name__ == "__main__":
    main()
