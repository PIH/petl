# zl-etl at zl-central, 2026-12-14

- **Compared:** all 57 of zl-etl's jobs, run by PETL against a 5.6 and an 8.4 copy of the
  same site database (`haiti_mirebalais_mysql56` and `haiti_mirebalais_mysql84`, on the PETL test server).
- **Result:** faster 6, same 51. Whole-extract time: 18230 s on 5.6, 11415 s on 8.4.
- **SQL:** zl-etl [2ea60f7](https://github.com/PIH/zl-etl/commit/2ea60f7f22ca5f8c248b45c51fae2dc03e67aa70), the last commit of zl-etl [#508](https://github.com/PIH/zl-etl/pull/508).
- **Engines:** MySQL 5.6.51 and 8.4.13. Both copies have a 256 MB buffer pool; the 8.4 copy runs with
  `innodb_flush_method=fsync`.
- **Tools:** compare-engines and the extract digest from petl [#56](https://github.com/PIH/petl/pull/56).
- **Host:** 2 CPUs, 16 GB of memory; the digests ran on 2026-12-14 (America/New_York).

`summary.txt` lists every server setting that differs between the two copies.
