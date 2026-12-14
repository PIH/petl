# zl-etl at belladere, 2026-12-13

- **Compared:** all 57 of zl-etl's jobs, run by PETL against a 5.6 and an 8.4 copy of the
  same site database (`haiti_belladere_mysql56` and `haiti_belladere_mysql84`, on the PETL test server).
- **Result:** faster 5, same 51, slower 1. Whole-extract time: 1391 s on 5.6, 1121 s on 8.4.
- **SQL:** zl-etl [08e87db](https://github.com/PIH/zl-etl/commit/08e87dbce2000f17588d3ae616f840977294fe70), before the `mch_status` and `ed_triage` fixes.
- **Engines:** MySQL 5.6.51 and 8.4.13. Both copies have a 256 MB buffer pool; the 8.4 copy runs with
  `innodb_flush_method=fsync`.
- **Tools:** compare-engines and the extract digest from petl [#56](https://github.com/PIH/petl/pull/56).
- **Host:** 2 CPUs, 16 GB of memory; the digests ran on 2026-12-13 (America/New_York).

`summary.txt` lists every server setting that differs between the two copies.
