#!/usr/bin/env python3
import argparse
import csv
from datetime import datetime, timezone
import os
from pathlib import Path
import re
from urllib.parse import urlparse
from uuid import uuid4

import numpy as np


HISTORIES = (1, 3, 5, 10)
METHODS = ("itemcf", "pop_all", "pop_recent")
DAY_MS = 86_400_000
DATASET = "amazon"

USER_METRICS = """
WITH scored AS (
    SELECT r.uid, r.h, r.method,
           count(t.item) AS hits,
           sum(IF(t.item IS NULL, 0e0, 1e0 / log2(r.rank + 1))) AS dcg,
           count_if(r.used_fallback) AS fallback, count(*) AS slots
    FROM {p}recommendations r
    LEFT JOIN {p}target_status t ON r.uid = t.uid AND r.item = t.item
        AND t.status = 'eligible'
    GROUP BY r.uid, r.h, r.method
)
SELECT c.uid, sizes.h, methods.method, c.activity, c.targets, coalesce(hits, 0),
       coalesce(dcg, 0e0), coalesce(fallback, 0), coalesce(slots, 0)
FROM {p}cohort c CROSS JOIN (VALUES 1, 3, 5, 10) AS sizes(h)
CROSS JOIN (VALUES 'itemcf', 'pop_all', 'pop_recent') AS methods(method)
LEFT JOIN scored s ON c.uid = s.uid AND sizes.h = s.h AND methods.method = s.method
ORDER BY c.uid, sizes.h, methods.method
"""


def bootstrap(deltas, seed, trials=1000):
    rng = np.random.default_rng(seed)
    users, comparisons = deltas.shape
    samples = np.empty((trials, comparisons))
    for trial in range(trials):
        draw = rng.integers(users, size=users)
        samples[trial] = deltas[draw].mean(axis=0)
    return np.quantile(samples, [0.025, 0.975], axis=0)


def write_csv(directory, name, columns, rows):
    with (directory / f"{name}.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(("dataset", *columns.split()))
        writer.writerows((DATASET, *row) for row in rows)


def summarize(query, prefix, directory, seed, catalog_size):
    combos = [(h, method) for h in HISTORIES for method in METHODS]
    rows = dict.fromkeys(combos)
    activities = {}
    ideal = np.r_[0, np.cumsum(1 / np.log2(np.arange(2, 22)))]
    for uid, h, method, activity, targets, hits, dcg, fallback, slots in query(
        USER_METRICS.format(p=prefix)
    ):
        key = h, method
        if rows[key] is None:
            rows[key] = []
        rows[key].append((hits / targets, dcg / ideal[min(targets, 20)], hits > 0,
                          fallback, slots))
        activities[uid] = activity

    if not activities:
        raise ValueError("No eligible users. Verify the input and chronological cutoff.")
    activity = np.array(list(activities.values()))
    values = {key: np.array(group) for key, group in rows.items()}
    coverage = {
        (h, method): (count, average)
        for h, method, count, average in query(f"""
            SELECT r.h, r.method, count(DISTINCT r.item), avg(c.users)
            FROM {prefix}recommendations r JOIN {prefix}catalog c ON r.item = c.item
            GROUP BY r.h, r.method
        """)
    }
    metrics, segments, contrasts, deltas = [], [], [], []
    for h, method in combos:
        group = values[h, method]
        recall, ndcg, hit_rate = group[:, :3].mean(axis=0)
        fallback = group[:, 3]
        slots = group[:, 4].sum()
        count, avg_pop = coverage.get((h, method), (0, None))
        metrics.append((h, method, len(group), recall, ndcg, hit_rate,
                        fallback.sum() / slots if slots else 0,
                        (fallback > 0).mean(), count, count / catalog_size, avg_pop))
        for label, low, high in (("10-19", 10, 20), ("20-49", 20, 50),
                                 ("50-99", 50, 100), ("100+", 100, np.inf)):
            selected = group[(activity >= low) & (activity < high)]
            if len(selected):
                segments.append((h, method, label, len(selected), *selected[:, :2].mean(axis=0)))
        if method != "itemcf":
            for column, metric in enumerate(("recall", "ndcg")):
                contrasts.append((h, method, metric))
                deltas.append(values[h, "itemcf"][:, column] - group[:, column])

    deltas = np.column_stack(deltas)
    low, high = bootstrap(deltas, seed)
    means = deltas.mean(axis=0)
    improvements = [(*key, means[i], low[i], high[i], (deltas[:, i] > 0).mean())
                    for i, key in enumerate(contrasts)]
    switches = []
    for method in METHODS[1:]:
        for metric in ("recall", "ndcg"):
            matching = [i for i, key in enumerate(contrasts) if key[1:] == (method, metric)]
            reliable = next((contrasts[i][0] for i in matching if low[i] > 0), "never")
            positive = next((contrasts[i][0] for i in matching if means[i] > 0), "never")
            switches.append((method, metric, reliable, positive))

    write_csv(directory, "metrics", "h method users recall_at_20 ndcg_at_20 hit_rate "
              "fallback_slot_share fallback_user_share items_recommended coverage_share "
              "avg_popularity_of_recs", metrics)
    write_csv(directory, "segments", "h method activity_segment users recall_at_20 ndcg_at_20",
              segments)
    write_csv(directory, "improvement", "h baseline metric mean_difference ci_low ci_high "
              "share_users_itemcf_better", improvements)
    write_csv(directory, "switchover", "baseline metric switchover_h first_h_itemcf_mean_higher",
              switches)


def cutoff_ms(histogram):
    total = sum(count for _, count in histogram)
    cumulative = 0
    for day, count in histogram:
        cumulative += count
        if cumulative * 10 >= total * 9:
            return (day + 1) * DAY_MS
    raise ValueError("The cleaned input is empty.")


def utc_date(ms):
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).date().isoformat()


def run(query, args, prefix, source):
    histogram = list(query(f"""
        SELECT ts / BIGINT '{DAY_MS}' AS day_number, count(*)
        FROM {source} GROUP BY 1 ORDER BY 1
    """))
    cutoff = args.cutoff if args.cutoff is not None else cutoff_ms(histogram)
    low, high, total, train_events = next(query(f"""
        SELECT min(ts), max(ts), count(*), count_if(ts < {cutoff}) FROM {source}
    """))
    if not 0 < train_events < total:
        raise ValueError("The cutoff must leave at least one event on each side.")
    print(f"Cutoff {utc_date(cutoff)} ({cutoff} ms)", flush=True)

    sql = Path(__file__).with_name("experiment.sql").read_text()
    for statement in sql.format(p=prefix, source=source, cutoff=cutoff,
                                neighbors=args.neighbors).split(";"):
        statement = statement.strip()
        if statement:
            statement_name = re.search(r"CREATE TABLE ([^\s]+)", statement).group(1)
            print(f"Creating {statement_name}", flush=True)
            list(query(statement))
            if statement_name == prefix + "cohort":
                users, = next(query(f"SELECT count(*) FROM {statement_name}"))
                if not users:
                    raise ValueError("No eligible users at this cutoff.")

    stats = dict(
        cutoff_ts=cutoff, cutoff_date=utc_date(cutoff), first_date=utc_date(low),
        last_date=utc_date(high), interactions=total, train=train_events, test=total-train_events,
        train_share=train_events/total, recent_window_days=30, itemcf_top_n=args.neighbors,
        bootstrap_seed=args.seed,
    )
    for name, expression in (
        ("train_items", f"count(*) FROM {prefix}catalog"),
        ("recent_items", f"count_if(recent_users > 0) FROM {prefix}catalog"),
        ("train_user_item_pairs", f"count(*) FROM {prefix}train"),
        ("users_min_train", f"count(*) FROM (SELECT uid FROM {prefix}train GROUP BY uid HAVING count(*) >= 10)"),
        ("users_eligible", f"count(*) FROM {prefix}cohort"),
        ("users_evaluated", f"count(*) FROM {prefix}cohort"),
        ("items_with_neighbors", f"count(DISTINCT i) FROM {prefix}neighbors"),
        ("eligible_users_ooc_targets_excluded",
         f"count(DISTINCT t.uid) FROM {prefix}target_status t JOIN {prefix}cohort c "
         "ON t.uid = c.uid WHERE t.status = 'out_of_catalog'"),
        ("users_only_repeat_tests",
         f"count(*) FROM (SELECT uid FROM {prefix}target_status GROUP BY uid "
         "HAVING count_if(status <> 'repeat') = 0)"),
        ("users_no_catalog_target",
         f"count(*) FROM (SELECT uid FROM {prefix}target_status GROUP BY uid "
         "HAVING count_if(status = 'out_of_catalog') > 0 AND count_if(status = 'eligible') = 0)"),
    ):
        stats[name], = next(query(f"SELECT {expression}"))
    counts = dict(query(f"SELECT status, count(*) FROM {prefix}target_status GROUP BY status"))
    stats["eligible_targets"] = counts.get("eligible", 0)
    stats["targets_not_in_catalog"] = counts.get("out_of_catalog", 0)
    stats["repeat_test_items"] = counts.get("repeat", 0)
    stats["test_targets"] = stats["eligible_targets"] + stats["targets_not_in_catalog"]
    stats["out_of_catalog_share"] = stats["targets_not_in_catalog"] / stats["test_targets"]

    args.output.mkdir(parents=True, exist_ok=False)
    summarize(query, prefix, args.output, args.seed, stats["train_items"])
    write_csv(args.output, "dataset_stats", "statistic value", stats.items())
    write_csv(args.output, "top_items", "list rank item users name city state", (
        ("all_time" if method == "pop_all" else "recent", rank, item, users, "", "", "")
        for method, rank, item, users in query(f"""
            SELECT method, position, item, users FROM {prefix}popularity
            WHERE position <= 20 ORDER BY method, position
        """)
    ))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trino", required=True, help="Coordinator URL including scheme")
    parser.add_argument("--user", required=True)
    parser.add_argument("--schema", required=True, help="Writable Hive catalog.schema")
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--input", help="Absolute hdfs:// URI of AmazonClean output")
    inputs.add_argument("--source-table", help="Hive catalog.schema.table with user_id, item_id, ts")
    parser.add_argument("--output", type=Path, required=True, help="New directory for six CSVs")
    parser.add_argument("--cutoff", type=int, help="Override with a shared epoch-ms cutoff")
    parser.add_argument("--neighbors", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--run-id", default=uuid4().hex[:12])
    args = parser.parse_args()
    name = r"[a-z_][a-z_0-9]*"
    if not re.fullmatch(rf"{name}\.{name}", args.schema):
        parser.error("--schema must be catalog.schema using lowercase SQL identifiers")
    if args.source_table and not re.fullmatch(rf"{name}\.{name}\.{name}", args.source_table):
        parser.error("--source-table must be catalog.schema.table")
    if not re.fullmatch(r"[a-z0-9_]{1,24}", args.run_id):
        parser.error("Invalid --run-id")
    if args.neighbors < 1 or args.seed < 0 or args.output.exists():
        parser.error("Use positive neighbors, a nonnegative seed and a new output directory")
    url = urlparse(args.trino)
    if url.scheme not in {"http", "https"} or not url.hostname:
        parser.error("--trino must be an HTTP(S) coordinator URL")
    if args.input and not args.input.startswith("hdfs://"):
        parser.error("--input must be an absolute hdfs:// URI")

    from trino.auth import BasicAuthentication
    from trino.dbapi import connect

    with connect(host=url.hostname, port=url.port or (443 if url.scheme == "https" else 80),
                 http_scheme=url.scheme, user=args.user) as connection:
        def query(sql):
            cursor = connection.cursor()
            try:
                cursor.execute(sql)
                yield from cursor
            finally:
                cursor.close()

        prefix = f"{args.schema}.amazon_{args.run_id}_"
        print(f"Run table prefix {prefix}", flush=True)
        source = args.source_table
        if not source:
            source = prefix + "input"
            location = args.input.replace("'", "''")
            list(query(f"""
                CREATE TABLE {source} (user_id varchar, item_id varchar, ts bigint)
                WITH (format = 'TEXTFILE', external_location = '{location}',
                      textfile_field_separator = '{chr(9)}')
            """))
        run(query, args, prefix, source)


if __name__ == "__main__":
    main()
