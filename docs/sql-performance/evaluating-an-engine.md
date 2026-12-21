# Evaluating another database engine

How to test whether a new engine, such as a newer MySQL or MariaDB, runs our ETLs correctly and fast
enough. It reuses what the MySQL 5.6 → 8.4 move taught us
([engine comparison](engine-comparison-mysql-5.6-vs-8.4.md)), so most of the work is re-checking known
points rather than starting over.

## Run the comparison

PETL's [compare-engines](../../tools/compare-engines/README.md) runs an ETL's real extract SQL on two
servers holding copies of the same database. It compares each job's row count, checksum and time, and
each statement's time. Nothing from the database leaves the host except counts, checksums, timings and
SQL text. Its README covers building, digests, diffs and the options. In outline:

1. Restore the same site database into two servers: the current engine (A) and the candidate (B).
2. `compare-engines build <etl>`, then `compare-engines compare <etl> <site> --a=… --b=…` (a digest of each server, then their diff).
3. Read `summary.txt`, then every line of `compare.tsv` that isn't `same`.
4. For a `slower` job, rerun just that job with `--jobs=<job>` and read the top of
   `statements-compare.tsv`: the statement that takes the extra time is first.
5. For a `differs` job, check first whether its SQL can give either answer (rules P1, P2, P3 and P10 in
   [sql-patterns.md](sql-patterns.md)). So far every difference has been that, not the engine.

Start with small sites (minutes each), then the biggest, which shows per-row costs. After changing a job's
SQL, rerun just that job (`--jobs=<job>`) on both servers before starting a long run: a statement that
fails or never finishes shows up in minutes, not hours into the run.

To compare MySQL versions across several sites, with the copies made for you, follow
[comparing-mysql-versions.md](comparing-mysql-versions.md).

## Make the comparison fair

Each of these made one side look worse than it is, at some point in the 5.6 → 8.4 work:

- **Same memory and the same cache behaviour.** With a buffer pool smaller than the data, an engine
  that bypasses the OS file cache (`innodb_flush_method=O_DIRECT`, 8.4's default) reads from disk what
  the other finds in memory. Either give both a buffer pool that holds the data, or run both through
  the file cache (`fsync`).
- **Table statistics.** Run `ANALYZE TABLE` on every table after loading a dump into either server.
- **No binary logging** on either copy, unless you are measuring it.
- **Load time is a separate question.** Don't judge query speed on a server still merging a load.
  Compare load times on their own, with the loader you would use in production.
- **The same day.** Jobs that use the current date (ages, "the past year") give different results when
  the two sides run on different days. The harness records the dates and warns.
- **The same time zone.** PETL should run in the host's time zone, as production PETL does. The
  harness does this.
- **Whole-extract times.** A job's time includes the statements that build its temporary tables, not
  just its final query. The harness has measured it this way since this was found.
- **A quiet host.** Timings taken while something else is busy aren't comparable. In our tests,
  differences under about 20% were noise.

## What to re-check first on a new engine

| What | Why it might change | How to check |
|------|---------------------|--------------|
| Statistics after a dump load | Background row counting may differ | After a load, compare `mysql.innodb_table_stats.n_rows` with `COUNT(*)` for the biggest tables |
| `optimizer_search_depth` | Join-order search changes between versions | Time `EXPLAIN` of a large report query with the default and with `0` |
| Binary logging default | 8.x turned it on by default | `SELECT @@log_bin` |
| Change buffer | 8.4 has it off, 9.5 turned it back on, and MariaDB removed it | Time a synthetic `obs` load with a buffer pool smaller than its indexes |
| `innodb_flush_method` | 8.4 defaults to `O_DIRECT` | `SELECT @@innodb_flush_method`, and run the comparison with the same cache behaviour on both sides |
| P3: ordered derived tables | MariaDB also ignores `ORDER BY` in a derived table without `LIMIT` | A comparison run: any `differs` |
| P5: `IN (SELECT max … GROUP BY)` | Subquery strategies differ between engines | `--jobs` on a job with that shape; read `statements-compare.tsv` |
| P7: function calls in an `IN` list or a join condition | Whether the index is used for them | `EXPLAIN`, then time it: 8.4's `EXPLAIN` was wrong for this shape (P8) |
| P8: `DETERMINISTIC` functions | How often a function is called per statement | A synthetic test: count calls with a counter in the function |
| P9: temporary-table join order | Join-order choice | `--jobs=ed_triage` and read `statements-compare.tsv` |
| Login plugin | 9.x removes `mysql_native_password` | Connect with the JDBC driver PETL uses |

Every rule in [sql-patterns.md](sql-patterns.md) says which engines it was measured on. When a new engine
behaves differently, add a line to that rule's "Why" and "Measured effect", rather than writing a
new rule.
