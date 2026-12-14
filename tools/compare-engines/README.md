# compare-engines

Runs the same ETL on two MySQL servers (for example MySQL 5.6 and 8.4) and compares what comes out.
It was built for UHM-3175, the MySQL upgrade. The design, and why it is built this way, is in
[the design document](https://github.com/PIH/mirebalais-puppet/blob/UHM-3175/docs/mysql-upgrade/designs/2026-12-11-petl-sql-comparison.md).

What its comparisons taught us, how to make one fair and what to re-check on a new engine are in
[docs/sql-performance](../../docs/sql-performance/README.md).

There are two ways to compare:

- `compare` runs only the extract queries, as a "digest": for each job it records a row count, a
  checksum and the time taken. It never loads anything. This is the quick one.
- `full` loads one site's tables into a throwaway SQL Server, once per MySQL server, and then
  checksums every warehouse column those jobs wrote. Derived tables are built from every site's imports, so
  they are not part of it. This is the thorough one.

## The data rule

Only counts, checksums, timings, job names and sanitised errors leave the MySQL servers' host. No
data value is ever printed or written to a file by this tool. If you change it, keep that true.
Results are safe to attach to a ticket; the databases themselves are not.

## What you need

Docker, git and Bash on the host. Nothing else is installed on the host: PETL and the ETL run in
images that `setup` builds. Those images are tagged by their content (never `latest`) and are never
pushed.

## Setup

```
compare-engines setup zl-etl [--petl-ref=master] [--etl-ref=main]
```

Checks out PETL and the ETL under `work/src/`, builds the images and writes their tags to
`work/images-<etl>.env` (one file per ETL, so setting up a second ETL keeps the first one's tags). Run it again to pick up new commits.
PETL is built in the `partnersinhealth/petl-maven-build` image, which is not on Docker Hub: the first `setup` on a
host builds it with PETL's `build-docker-image.sh`, which needs `unzip` on the host.

## Compare

```
compare-engines compare zl-etl zl-central \
    --a=localhost:3306:mysql-a --b=localhost:3307 \
    [--user=root] [--password-file=FILE] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]
```

`--a` and `--b` are the two servers, as `host:port` or `host:port:container`. Use the third part
when PETL should start and stop the server's Docker container itself (as it does on petl-test).
The ETL's site names are listed in `etl/zl-etl.conf`. They are PETL's names, which are not always the names
the databases were restored under. For zl-etl, the harness site `zl-central` is the database restored as
site `mirebalais` (container `haiti_mirebalais_mysql`), and `hiv` is the one restored as `haitihiv`
(`haiti_haitihiv_mysql`); the other sites have the same name in both places (`lacolline` is
`haiti_lacolline_mysql`). `--a` and `--b` name the containers and ports, so give the restored name there.

sl-etl, ces-etl and liberia-etl have their own files in `etl/`, with the sites, partitions and load
templates from each ETL's `refresh-<site>.yml`. The digest runs each ETL's own `extract` section from
its import template, so the queries digested are the ones the ETL runs.

The steps are `digest-a`, `digest-b` and `compared`. The results go to
`$COMPARE_ENGINES_HOME/results/<etl>/<site>/<a>-vs-<b>/` (`COMPARE_ENGINES_HOME` defaults to `work/`
beside the tool):

- `digest-a.tsv`, `digest-b.tsv`: one line per job.
- `digest-a-jobs.log`, `digest-b-jobs.log`: PETL's job status lines for the side, cleaned like the
  `full` jobs log below. If a step does not finish, the last ten of them are printed, and the log is kept as
  `.partial-<time>` beside the partial TSV.
- `digest-a-statements.tsv`, `digest-b-statements.tsv`: each extract statement's time, one line per
  statement: job, statement number (from 1), ms, and the start of the statement with comments removed and quoted strings replaced
  by `?`. Empty from a PETL older than these lines.
- `compare.tsv`: one line per job, side by side.
- `statements-compare.tsv`: the statements of both sides joined by job and number, biggest difference in
  time first: job, number, ms on A, ms on B, B minus A, statement. To find which statement makes a job
  slower on one engine, rerun just that job (`--jobs`) and read the top of this file.
- `summary.txt`: counts per status, commits, image tags, server versions, server variables that
  differ, the dates the digests ran on, the host's size and the seconds each step took.
- `digest-a.dates`, `digest-b.dates`: the date each digest started and finished.

PETL runs in the host's time zone, as production PETL does (it runs on the host, not in a container), or
in `PETL_TZ` if that is set. Its job logs are then in that zone too. Results that use the current date (an
age, "the past year") depend on the day the digest ran, so when the digests did not all run on the same
date, the summary and the command's output say so: a difference in such a job is then not the engine's.

`--jobs=hiv_patient,tb_lab_results` digests only those jobs of the site, for a rerun after fixing them,
without the hours the rest take. The jobs are the `tableName` names in the site's load template, and a name
that is not there stops the run before anything else. The harness writes a copy of the load template with
only those jobs, and a job that runs it, under `jobs-only/` in the results directory and mounts both into
the digest container, so the images are the same as for a whole run. The results go to
`<a>-vs-<b>-jobs-<job>+<job>/`, so the whole run's results stay as they are. `full` has no `--jobs`.

## Full

```
compare-engines full zl-etl zl-central --a=localhost:3306:mysql-a --b=localhost:3307
```

Takes the same options as `compare`, and `--sqlserver-memory-mb=N` (default 4096). For each side, one after the other, it:

1. starts a SQL Server container named `compare-engines-sqlserver-a` (or `-b`), on
   `127.0.0.1:14331` (or `14332`), with a password made for this run, and creates the database;
2. runs the site's full jobs (from `etl/zl-etl.conf`: create the partitions, refresh that one site; not the
   derived tables, which need every site) with PETL, from that MySQL server into that
   SQL Server;
3. saves only PETL's job status lines (`JobExecutionTask - Started`, `Succeeded`, `Failed`) as
   `full-a-jobs.log`. Error text can quote data, so each line is cut at its first single or double quote mark. A
   `Failed` line is split at each " - caused by ", and each cause is cut at its first quote mark (single or double) or `(`, so the
   root cause stays; a `?` marks a cut;
4. checksums every column of every table in the warehouse (`templates/warehouse-checksums.sql`) into
   `full-a-warehouse.tsv`;
5. removes the SQL Server container.

The steps are `full-a`, `full-b` and `full-compared`. The comparison is in `full-compare.tsv`, with
the counts per status in `full-summary.txt`. A line there is a `table.column`, and the same
statuses apply as below.

`full` needs memory for one SQL Server at a time. Each is capped at 4096 MB by default (`--sqlserver-memory-mb`, at least 2048); petl-test has 15 GB. It is slow: a whole site's load, twice.

A column's checksum is a sum of a SHA-256 hash of each value, with the count of values that are not
NULL. It compares the values a column holds, not which row holds them: a value that moved to another
row of the same column is not seen (`compare`'s per-row digest is what catches that). Text, ntext,
image and xml columns are cast before they are checksummed, so they are compared too. geography,
geometry and hierarchyid columns are left out.

## What the statuses mean

Each line of `compare.tsv` has a status:

| Status | Meaning |
| --- | --- |
| `same` | Same row count and checksum on both sides, and similar time. |
| `differs` | The row count or the checksum is different. Needs a look. |
| `slower` | Same data, but B took more than twice as long as A (and at least a second). The time is the whole extract: the context statements that build its temporary tables, then its query (`ms_a` and `ms_b`, in milliseconds). Results from a PETL older than that field use the query's time only. |
| `faster` | The reverse of `slower`. |
| `only-a`, `only-b` | The job ran on one side only. |
| `error:a`, `error:b`, `error:both` | The job failed on that side. |
| `,columns-differ` after a status | Only the checksum over the column list differs. For `full`, it means the column's data type changed. |

For `full`, there are no timings, so `slower` and `faster` never appear, and neither do the `error:`
statuses: a job that fails stops the step (PETL retries it first, then ends without its success line),
so `full` gives no comparison until every job of the site loads on both sides. Run `compare` first: its
`error:` lines show which job fails, and on which side.

`same`, `slower` and `faster` pass. `error` on B only is a compatibility problem to fix in the ETL's
SQL or in PETL. A `differs` is checked for nondeterminism first: some queries pick one row out of
several with `ORDER BY ... LIMIT 1` and no unique last sort key, so the two engines can break the tie
differently. The fix for those is to add the tie-breaker to the ETL's SQL, not to change the upgrade.
The design explains this under "Reading the results".

## Stopping and resuming

Each finished step is recorded in the `state` file, and a rerun skips it. A step that did not finish
is redone from its start. If PETL ended without its success line (it failed, ran out of memory or the server stopped), what it printed is kept as `.partial-<time>` (the digest TSV and jobs log, or the jobs log for `full`). If you stop the run yourself with Ctrl-C, nothing of the unfinished step is kept.

- `--stop-at=HH:MM` is a time later today, in 24 hours. Before each step the tool checks the time,
  and if it has passed, prints the steps left and exits with status 3. A step that is already running at
  that time is stopped too: PETL runs under `timeout` for the seconds left, which sends TERM to
  `docker run`. The container's entrypoint shell stops, so the JVM is not shut down cleanly; the tool then
  removes the PETL container (each one is named `compare-engines-<etl>-<site>-<step>-<pid>`) and stops
  the MySQL container given as that side's `:container`, which PETL would otherwise have stopped itself.
  The cut step counts as unfinished: its files are
  kept as `.partial-<time>`, it is not recorded in `state`, and the command exits with status 3 saying it
  stopped at the deadline. Run the same command again to carry on; the cut step is redone from its start.
- To stop a run now, press Ctrl-C. The tool cleans up (removes the config file, the PETL container, the SQL
  Server container, and stops the MySQL container it was given) and exits. A plain `kill -TERM` also works,
  but waits for the current step's
  foreground command to end first.
- The results are for one day, because the nightly refresh replaces the databases. A rerun on
  another day refuses to resume and asks for `--fresh`, which moves the old results aside
  (`<dir>.old-<time>`) and starts over.

## Using it anywhere

Nothing here is specific to petl-test. Any two MySQL servers that the host can reach work:
give them as `--a=host:port` and `--b=host:port`, with `--user` and `--password-file` (the one
account must work on both). Leave out the container part and the servers are not started or stopped
for you.

## Security notes

- When a container is given, the digest (or full) PETL container gets the Docker socket. That is
  Docker control of the host. It is needed so PETL can start and stop the MySQL container, so only
  run this on a host where that is acceptable.
- The MySQL password and the SQL Server password are passed to Docker through the environment, never on a
  command line. They are still visible to `docker inspect` for anyone in the docker group, which is
  root-equivalent anyway.
- The generated `config/application.yml` holds the passwords. It is written with mode 0600, and
  removed when the step ends or the run stops.

## Removing it

Nothing is installed outside Docker and `work/`. To remove it, delete the images `setup` built
(`docker images --format '{{.Repository}}:{{.Tag}}' | grep ':uhm3175-'`, then `docker rmi` each) and remove `work/`
(or `$COMPARE_ENGINES_HOME`), which holds the checkouts, the image tags and the results. Copy anything from
`results/` you want to keep first. A run that was stopped leaves no containers of its own.

## Tests

```
for t in tools/compare-engines/test/test-*.sh; do
    ZL_ETL_DIR=/path/to/zl-etl SL_ETL_DIR=... CES_ETL_DIR=... LIBERIA_ETL_DIR=... "$t"
done
```

The tests run in a throwaway `bash:5` container with `docker` and `git` replaced by stubs, so nothing
is built or run. `ZL_ETL_DIR`, `SL_ETL_DIR`, `CES_ETL_DIR` and `LIBERIA_ETL_DIR` are checkouts of each ETL, for the tests
that compare against them; a test skips any that is not set.
