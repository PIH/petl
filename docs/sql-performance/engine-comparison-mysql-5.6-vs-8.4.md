# MySQL 5.6 vs 8.4

What differs between MySQL 5.6 and 8.4 for our ETL work, what each difference costs, and what we do
about it. It covers moving OpenMRS sites from 5.6 to 8.4 and the PETL jobs that read from them.
Server-side details for PIH's hosts (Puppet, restores, the move itself) are in mirebalais-puppet's
`docs/mysql-upgrade/`.

**In short:** 8.4 gives the same results as 5.6 once the SQL follows the rules in
[sql-patterns.md](sql-patterns.md). For the same work it uses more CPU per row. Several of its defaults
make it look much slower than it is until they are set right (below). On every site compared,
including the largest (zl-central), with both copies reading through the file cache, most PETL jobs took
the same time or less on 8.4, and zl-central's whole extract took 37% less time. Production-like memory
settings are still to be measured.

## Server settings

Each of these makes 8.4 look slow, or makes a comparison unfair, without any error.

| Difference | Effect | What we do |
|------------|--------|------------|
| **Table statistics after a dump load.** InnoDB counts a loaded table's rows in the background. A server stopped right after the load (the MySQL Docker image's entrypoint does this) keeps the count a table had when it was empty. | The optimizer plans as if the table had no rows. One PETL job took 3409 s on 8.4 instead of 68 s. | Run `ANALYZE TABLE` on every table after any load from a dump. It takes seconds. |
| **`optimizer_search_depth`** (default 62). 8.4 turns more subqueries into joins, so it has more join orders to consider. | A report joining 30-odd tables spent minutes choosing a plan: 410 s, against under a second with `0`. | `optimizer_search_depth=0` on every 8.4 server. |
| **Binary logging** is on by default in 8.4 and was off in 5.6. | Extra writes on every change, including PETL's temporary tables; slower loads. | Off on restored copies, report sources and comparison copies, and during a load. Whether production keeps it is a separate decision. |
| **The change buffer** is off by default in 8.4 and was on in 5.6. | Loading a dump while the indexes don't fit in the buffer pool: a synthetic 6M-row `obs` load took 446 s on 5.6 and 1638 s on 8.4, and 426 s on 8.4 with it on. | On for a load only, then a slow shutdown (`innodb_fast_shutdown=0`), so the server starts with it empty. MariaDB removed the change buffer over hard-to-reproduce corruption, which is why it isn't left on. |
| **CPU per row.** | Even when everything fits in memory, 8.4 loads take about 1.4× as long as 5.6. It uses about 1.85× the CPU per row inserted, as published benchmarks of 8.x also find. | Load with a parallel loader (MySQL Shell): a real 40 GB database loaded in about 14 minutes, against about 63 minutes with mysqldump. |
| **`innodb_flush_method`** is `O_DIRECT` by default in 8.4; 5.6 used `fsync`. With `O_DIRECT`, InnoDB reads bypass the operating system's file cache. | With a buffer pool smaller than the data, 8.4 reads from disk what 5.6 finds in the file cache. The same plan took 18.7 s on 8.4 and 7.3 s on 5.6, and 2.4 s on 8.4 with `fsync`. | Comparison copies with a small buffer pool run 8.4 with `fsync`. Production keeps `O_DIRECT` and gives the buffer pool most of the memory, which is what `O_DIRECT` expects. |

Evidence: mirebalais-puppet [#506](https://github.com/PIH/mirebalais-puppet/pull/506) (the comparison
copies and the upgrade design); openmrs-contrib-distro-tools
[1b44993](https://github.com/PIH/openmrs-contrib-distro-tools/commit/1b44993a9aa24fd64648554f515bfd023dacb9f1)
(8.4 settings, dump import with `ANALYZE TABLE` and the change buffer).

## SQL behaviour

The SQL differences are written up as rules, each with its measurements:

- Results that depend on row order:
  - auto-increment numbering ([P1](sql-patterns.md#p1-number-rows-in-a-stated-order));
  - `GROUP_CONCAT` and `LIMIT 1` ties ([P2](sql-patterns.md#p2-order-every-group_concat-and-break-limit-1-ties));
  - row picks from ordered derived tables, which 5.7+ ignores ([P3](sql-patterns.md#p3-dont-pick-a-row-with-an-ordered-derived-table));
  - `UPDATE … JOIN` with several matches ([P10](sql-patterns.md#p10-make-an-update-with-a-join-match-one-row)).
- Plans that 8.4 handles worse:
  - `IN (SELECT max … GROUP BY)` ([P5](sql-patterns.md#p5-join-to-a-grouped-derived-table-instead-of-in-select-max));
  - function calls in an `IN` list ([P7](sql-patterns.md#p7-concepts-in-variables-not-function-calls-in-an-in-list));
  - temporary tables without an index on their join column ([P9](sql-patterns.md#p9-index-a-temporary-table-on-the-columns-updates-join-on)).
- Slow on both, slower on 8.4: per-row lookups ([P4](sql-patterns.md#p4-no-subquery-in-a-join-condition),
  [P6](sql-patterns.md#p6-group-once-instead-of-looking-up-per-row)).
- The same on both: functions not declared `DETERMINISTIC` ([P8](sql-patterns.md#p8-declare-lookup-functions-deterministic)).

Also known, and handled elsewhere:
- 8.4's default `sql_mode` includes `ONLY_FULL_GROUP_BY`. We run without it, since our SQL has about
  100 loose `GROUP BY` statements (a column in the `SELECT` that is neither grouped nor aggregated).
  Such a column's value comes from any row of the group, on any engine. There is no rule for it yet:
  none has shown a difference in a comparison so far.
- `@var` row numbering gives different numbers on 5.6 and 8.4
  ([P11](sql-patterns.md#p11-number-rows-without-session-variables)). Several jobs in each ETL still use it;
  in the comparisons so far they gave the same results on both engines.
- `ROW_NUMBER()` and other window functions exist only on 8.x, so SQL that has to run on both can't use them.

## Results

zl-etl's jobs, run by PETL against a 5.6 and an 8.4 copy of the same site database, comparing every
job's rows, checksum and time ([how](evaluating-an-engine.md)). The copies have a 256 MB buffer pool,
and the 8.4 copy runs with `innodb_flush_method=fsync`. Times are whole-extract seconds. zl-central ran
on zl-etl's merged SQL; the other sites ran before the `mch_status` and `ed_triage` fixes below. Each
site links to its result files.

| Site | Jobs | Result | Total 5.6 / 8.4 (s) |
|------|------|--------|---------------------|
| [lacolline](results/2026-12-13-zl-etl-lacolline/) | 57 | 51 same, 5 faster, 1 slower | 1577 / 1137 |
| [thomonde](results/2026-12-13-zl-etl-thomonde/) | 57 | 51 same, 5 faster, 1 slower | 1732 / 1212 |
| [belladere](results/2026-12-13-zl-etl-belladere/) | 57 | 51 same, 5 faster, 1 slower | 1391 / 1121 |
| [boucancarre](results/2026-12-13-zl-etl-boucancarre/) | 57 | 53 same, 4 faster | 225 / 160 |
| [cercalasource](results/2026-12-13-zl-etl-cercalasource/) | 57 | 52 same, 4 faster, 1 slower | 793 / 578 |
| [petiteriviere](results/2026-12-13-zl-etl-petiteriviere/) | 57 | 57 same | 77 / 71 |
| [verrettes](results/2026-12-13-zl-etl-verrettes/) | 57 | 57 same | 70 / 72 |
| [saint_marc_sspe](results/2026-12-13-zl-etl-saint_marc_sspe/) | 57 | 49 same, 6 faster, 1 slower, 1 differs | 1371 / 948 |
| [hiv](results/2026-12-14-zl-etl-hiv/) | 34 | 31 same, 3 faster | 10461 / 7060 |
| [zl-central](results/2026-12-14-zl-etl-zl-central/) | 57 | 51 same, 6 faster | 18230 / 11415 |

"Same" means the same row count and checksum, and a similar time. "Slower" and "faster" also have the
same data, but one side took more than twice as long (and at least a second). "Differs" means a
different row count or checksum.

- The one difference, `mch_status` at saint_marc_sspe, was SQL numbering rows in no stated order. It
  was fixed ([P1](sql-patterns.md#p1-number-rows-in-a-stated-order)) and is the same on a rerun
  ([results](results/2026-12-14-zl-etl-saint_marc_sspe-jobs/)).
- `ed_triage` was slower at lacolline and cercalasource. It was fixed
  ([P9](sql-patterns.md#p9-index-a-temporary-table-on-the-columns-updates-join-on)). A rerun at
  lacolline gave 27.2 s / 27.1 s ([results](results/2026-12-14-zl-etl-lacolline-jobs/)), and at zl-central,
  on the fixed SQL, 323.8 s / 298.8 s. cercalasource hasn't been rerun.
- `adt_encounters` stays slower on 8.4 at three sites, under a second either way (0.4 s / 1.0 s at
  saint_marc_sspe). Its function calls have the same plans and cost under 2 ms each on both engines.
  It was left as it is.
- Earlier runs, before `fsync` on the 8.4 copies, showed 8.4 slower on jobs that read row by row (for
  example `ncd_patient_table_staging` at lacolline, 263 s → 1015 s). With `fsync` that is gone, which is
  why a fair comparison needs it ([evaluating-an-engine.md](evaluating-an-engine.md#make-the-comparison-fair)).
  At zl-central the earlier run took 19097 s on 5.6 and 25569 s on 8.4; with `fsync`, 18230 s and 11415 s.

## Recommendation

PIH's target is **MySQL 8.4 LTS**, decided on 2026-12-08 before these comparisons. The reasons were
support dates, an in-place path to 9.7, and unchanged JDBC and Liquibase behaviour; mirebalais-puppet's
`docs/mysql-upgrade/decisions.md` has the full record. MariaDB stays an option to test.

What the comparisons add so far:
- No difference in results has been an engine fault. Every one was SQL whose answer depended on row
  order, and each is now a rule.
- With the settings above and both copies reading through the file cache, most jobs took the same time
  or less on 8.4 at every site compared, including the largest. One small job (`adt_encounters`) stays
  slower. An earlier Sierra
  Leone test, before these settings, took 1 h 12 min on 8.4 and 1 h 01 min on 5.6.

Still open:
- 8.4 with its production settings (`O_DIRECT` and a buffer pool that holds the data), which these
  comparisons didn't use;
- production settings that need real hardware: buffer pool size, whether to keep binary logging, and
  import time within the outage window.
