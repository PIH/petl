# compare-engines

Runs ETL extract queries on MySQL servers (for example MySQL 5.6 and 8.4, or two versions of an ETL on one) and compares what comes out.
It was built for UHM-3175, the MySQL upgrade. The design, and why it is built this way, is in
[the design document](https://github.com/PIH/mirebalais-puppet/blob/UHM-3175/docs/mysql-upgrade/designs/2026-12-11-petl-sql-comparison.md).

What its comparisons taught us, how to make one fair and what to re-check on a new engine are in
[docs/sql-performance](../../docs/sql-performance/README.md).

It works in digests. A digest runs one version of an ETL's extract queries against one MySQL server, and
records for each job a row count, a checksum and the time taken. It never loads anything. Each digest is
kept under a label, and any two can be compared. So one site can be checked several ways (5.6 against 8.4,
the previous release against new SQL, a fix before and after) without rerunning what was already digested.

- `build` builds a version of the ETL (and the PETL it runs on).
- `run` runs one or more versions on one or more servers job by job, and keeps each job's result, so a
  rerun runs only what has no result yet. A statement watchdog ends a hung statement.
- `digest` runs one version against one server and keeps the result under a label.
- `diff` compares two digests.
- `compare` is the short form for one version on two servers: a digest of each, then their diff.
- `full` is the thorough one. It loads one site's tables into a throwaway SQL Server, once per MySQL server,
  and then checksums every warehouse column those jobs wrote. Derived tables are built from every site's
  imports, so they are not part of it.

## The data rule

Only counts, checksums, timings, job names and sanitised errors leave the MySQL servers' host. No
data value is ever printed or written to a file by this tool. If you change it, keep that true.
Results are safe to attach to a ticket; the databases themselves are not.

## What you need

Docker, git and Bash on the host. Nothing else is installed on the host: PETL and the ETL run in
images that `build` makes. Those images are tagged by their content (never `latest`) and are never
pushed.

## Build

```
compare-engines build sl-etl [--etl-ref=<the ETL's default branch>] [--petl-ref=master]
```

Checks out that version of the ETL, and PETL, under `work/src/`, builds the images, and records the build
in `work/builds/<etl>/<ref>.env` (`<ref>+petl-<petl ref>.env` when PETL is not master; a `/` in a ref is
written `_`). The record has the commits each ref resolved to and the image tags. A copy of the ETL's `jobs/`
at that commit is kept beside it, for `--jobs`. The default `--etl-ref` is the ETL's default branch
(`default_ref` in `etl/<etl>.conf`).

A digest uses the recorded build of its `--etl-ref` as it is, without fetching, so every digest of `main`
runs the same commit. Run `build` again to pick up a ref's new commits. A digest of a version that has no
build yet builds it first. On a server where the time between two nightly refreshes is short, run `build`
beforehand, so the window goes to the digests.

PETL is built in the `partnersinhealth/petl-maven-build` image, which is not on Docker Hub: the first build on a
host makes it with PETL's `build-docker-image.sh`, which needs `unzip` on the host.
The PETL image is tagged by a hash of PETL's sources, and `build` reuses an image with that tag, so it builds
PETL only when PETL has changed. The ETL images are rebuilt each time (seconds, from Docker's cache).

## Run

```
compare-engines run zl-etl hiv --server=127.0.0.1:13315:haiti_hiv_mysql56 --server=127.0.0.1:23315:haiti_hiv_mysql84 \
    --data-id=<md5 of the backup> [--refs=1.34.0,main] [--jobs=JOB,...] [--statement-timeout=60m] \
    [--retry-timeouts] [--retry-errors] [--stop-at=HH:MM] [--dry-run] [--user=root] [--password-file=FILE]
    [--petl-ref=master]
```

Runs each job of each ref (`--refs`, default the ETL's `default_ref`) on each server, one PETL run per job,
and stores each job's result. A job's result is reused, not run again, when all four of these match:

- the data: `--data-id`, which you give. Use the md5 of the backup the databases were restored from, so
  both copies of one backup get the same id. The tool never computes it. The first time an id is seen its
  row counts (person, encounter, obs) are recorded; the same id on a server with other counts is refused.
- the job's SQL version: a hash of the files the job runs (the setup job's scripts, the context, its
  query). Changing one query changes only that job's version; changing a setup script changes every job's.
  Two refs with the same SQL for a job share its result, and it runs once per server.
- the server: its container (or host and port) and engine version.
- the digest format: a hash of PETL's digest classes, recorded by `build`.

Everything else (the commits, the host's CPUs and memory, the server's settings) is recorded with the run,
never matched. Results are kept until you remove them.

Before running, `run` checks that the servers hold the same data (exit 2 if not, and nothing runs), then
prints its plan: per server and ref, how many results are reused, and for each job to run, why (`no
earlier run`, `SQL changed`, `data changed`, `server changed`, `digest format changed`, `timeout at a shorter
limit`). `--dry-run` stops there. On each server in turn it runs the jobs whose SQL has no result on any
server first, then the rest. A server's container that was stopped is started for its jobs and stopped
after them, so only one runs at a time.

The watchdog checks the server's process list every minute and ends (`KILL QUERY`) any statement of the
run's user that has run past `--statement-timeout` (default 60 minutes). PETL then logs the job as an
error and the job's result is stored as `timeout`, with the statement's number. A timeout is a result: it
is reused, unless `--retry-timeouts` is given or the new limit is longer. A job that failed (`error`) is
reused too, unless `--retry-errors` is given. A PETL run that ended, or finished without the job's digest
line, stores nothing: the job is still missing, and what PETL printed is kept under `partial/`.

`run` copies each ref's build when it starts and uses only that copy, so building a ref again (for another
site) while a run is going doesn't change the SQL or image of its jobs. Ctrl-C, `kill`, or closing the
terminal or tmux window it runs in stops it cleanly: the copy it started is stopped, and the jobs already
done are kept. If it is killed outright (`kill -9`, out of memory), its watchdog ends by itself within a
minute.

Only one `run` per site at a time: a second one refuses, naming the first's run id.

Exit status: 0 every job of every ref has a result on every server; 4 some are still missing (a PETL run
that didn't finish; run again to retry them); 3 stopped at `--stop-at`; 2 bad options or different data;
1 a failure; 130 Ctrl-C.

The results are under `work/results/<etl>/<site>/`:

```
data/<data id>.facts                      the data's row counts, when first seen
runs/<run id>.log                         the run's plan and outcome
runs/<run id>/<server>.facts              what the server was (engine, CPUs, memory, container limits)
runs/<run id>/<server>-variables.tsv      its settings
sql/<job>/<sql version>/facts, files/     the files of that version, and the refs and commits it was in
jobs/<job>/<run id>-<server>-<sql version>/
    result                                status, rows, checksums, times, and the four keys above
    statements.tsv                        each statement's time
    job.log                               PETL's cleaned job lines
partial/<job>/<run id>-<server>-<sql version>/   what a PETL run that didn't finish printed
```

A run id is `<date>-<time>-<machine>-<pid>`. A job's folder is renamed into place only once it is complete,
so a run that is killed leaves no result that looks finished.

## Digest

```
compare-engines digest sl-etl kgh --server=127.0.0.1:13510:sierraleone_kgh_mysql56 \
    [--etl-ref=main] [--petl-ref=master] [--label=L] \
    [--user=root] [--password-file=FILE] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]
```

`--server` is the MySQL server, as `host:port` or `host:port:container`. Use the third part when PETL should
start and stop the server's Docker container itself (as it does on petl-test). The ETL's site names are listed in
`etl/<etl>.conf`. They are PETL's names, which are not always the names the databases were restored under.
For zl-etl, the site `zl-central` is the database restored as site `mirebalais` (container
`haiti_mirebalais_mysql`), and `hiv` is the one restored as `haitihiv` (`haiti_haitihiv_mysql`); the other
sites have the same name in both places. `--server` names the container and port, so give the restored name
there. Each ETL's file in `etl/` has its sites, partitions and load templates from its `refresh-<site>.yml`.
The digest runs the ETL's own `extract` section from its import template, so the queries digested are the
ones the ETL runs.

Before the digest it reads the server: its version, its global variables and the row counts of `person`,
`encounter` and `obs` (counts only), starting a stopped container for that and stopping it again.

**The label** is `<etl ref>-mysql<major.minor>` unless `--label` gives one, with the version read from the
server: `main-mysql5.6`, `main-mysql8.4`, `1.28.0-mysql5.6`. `+petl-<ref>` is added when PETL is not master,
and `-jobs-<job>+<job>` with `--jobs`. The digest goes to
`$COMPARE_ENGINES_HOME/results/<etl>/<site>/digests/<label>/` (`COMPARE_ENGINES_HOME` defaults to `work/`
beside the tool):

- `digest.tsv`: one line per job.
- `digest-statements.tsv`: each extract statement's time, one line per statement: job, statement number
  (from 1), ms, and the start of the statement with comments removed and quoted strings replaced by `?`.
  Empty from a PETL older than these lines.
- `digest-jobs.log`: PETL's job status lines, cleaned like the `full` jobs log below. If the digest does not
  finish, the last ten of them are printed, and the log is kept as `.partial-<time>` beside the partial TSV.
- `digest.info`: what it ran and on what: the ETL ref and commit, the PETL commit, the images, the server, its
  version, the row counts, the date and time zone, and the host's size.
- `variables.tsv`: the server's global variables.
- `digest.dates`: the dates it started and finished on.
- `finished`: the seconds it took. A digest without it did not finish.

A digest that finished today under the same label, of the same commit on the same server, is not redone.
The same label for another commit or server is refused. A digest from another day is refused too, because
the nightly refresh replaces the databases: `--fresh` moves the old one aside (`<label>.old-<time>`) and
digests again.

Each digest creates its own version's functions and views in the database first (the ETL's load template
starts with `create-source-views-and-functions.yml`), so versions can run one after the other on one
server. Never digest a production database: the functions it creates replace the ones production PETL uses.

PETL runs in the site's time zone, as production PETL does: `PETL_TZ` if that is set, else the `TZ` of the
MySQL container `--server` names (percona-restore.sh sets it to the site's), else the host's. Its job logs
are then in that zone too. In another zone, a datetime that falls in that zone's daylight-saving gap can't
be read, and the job fails with "HOUR_OF_DAY: 2 -> 3" (petl-test, in New York, with Sierra Leone's copies).

`--jobs=hiv_patient,tb_lab_results` digests only those jobs of the site, for a rerun after fixing them,
without the hours the rest take. The jobs are the `tableName` names in the site's load template, and a name
that is not there stops the run before anything else. The digest writes a copy of the load template with
only those jobs, and a job that runs it, under `jobs-only/` in its directory and mounts both into the digest
container, so the images are the same as for a whole run.

## Diff

```
compare-engines diff sl-etl kgh main-mysql5.6 main-mysql8.4 [--allow-different-data]
```

Compares two finished digests of a site, without the servers, into
`results/<etl>/<site>/diffs/<a>-vs-<b>/`:

- `compare.tsv`: one line per job, side by side.
- `statements-compare.tsv`: the statements of both sides joined by job and number, biggest difference in
  time first: job, number, ms on A, ms on B, B minus A, statement. To find which statement makes a job
  slower on one engine, digest just that job again (`--jobs`) on each side and read the top of this file.
- `summary.txt`: counts per status; for each side its label, commits, images, server, version, row counts
  and host; the server variables that differ; the dates the digests ran on; and each digest's seconds.

Two digests are comparable only if they ran on the same data. `diff` refuses two whose row counts in
`person`, `encounter` or `obs` differ (a nightly refresh between them, say) unless given
`--allow-different-data`. Results that use the current date (an age, "the past year") depend on the day the
digest ran, so when the two did not run on the same date, the summary and the command's output say so: a
difference in such a job is then not the engine's.

### Diff from stored results

```
compare-engines diff zl-etl hiv --a=ref=1.34.0,server=haiti_hiv_mysql56 --b=ref=main,server=haiti_hiv_mysql84 \
    --data-id=<md5 of the backup> [--petl-ref=master]
```

Compares what `run` stored. A side is a ref on a server (a container name, or `host:port`). For each job of
the side's ref (its build must exist), the side uses the newest stored result for that job's SQL version,
on that server and that data id, whatever ref the result was stored under: two refs with the same SQL for
a job share its result. The files go to `diffs/<ref a>-<server a>-vs-<ref b>-<server b>/`.
`statements-compare.tsv` has each side's own statement text (`text_a`, `text_b`) after the times, since
the two sides can run different SQL. `summary.txt` and the command's output start with how far the sides
are: `<n> of <m> compared, <t> timeout, <k> missing`. A diff can be run at any time, also while `run` is
still going.

## Compare

```
compare-engines compare zl-etl zl-central \
    --a=localhost:3306:mysql-a --b=localhost:3307 \
    [--label-a=L] [--label-b=L] [--etl-ref=main] [--petl-ref=master] \
    [--user=root] [--password-file=FILE] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]
```

One version of the ETL on two servers: `digest --server=<a>`, `digest --server=<b>`, then `diff`. When the two
servers have the same MySQL version, their labels would be the same: give `--label-a` and `--label-b`.

## Two versions of an ETL, and more

To check that new SQL gives the same results on 5.6 and 8.4, and changes only what it means to against the
release production runs, on one site's two copies:

```
compare-engines build sl-etl --etl-ref=main
compare-engines build sl-etl --etl-ref=1.28.0
S56=127.0.0.1:13510:sierraleone_kgh_mysql56 S84=127.0.0.1:23510:sierraleone_kgh_mysql84
compare-engines digest sl-etl kgh --server=$S56 --etl-ref=main     ...   # main-mysql5.6
compare-engines digest sl-etl kgh --server=$S84 --etl-ref=main     ...   # main-mysql8.4
compare-engines digest sl-etl kgh --server=$S56 --etl-ref=1.28.0   ...   # 1.28.0-mysql5.6
compare-engines diff sl-etl kgh main-mysql5.6 main-mysql8.4
compare-engines diff sl-etl kgh 1.28.0-mysql5.6 main-mysql5.6
```

A job that only one version has is `only-a` or `only-b`. Any number of versions or servers works the same
way: digest each once, then diff the pairs you want.

## Full

```
compare-engines full zl-etl zl-central --a=localhost:3306:mysql-a --b=localhost:3307
```

Takes the same options as `compare` except `--jobs` and the labels, and `--sqlserver-memory-mb=N` (default 4096). Its
results go to `results/<etl>/<site>/full/<a>-vs-<b>/`. For each side, one after the other, it:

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

## Batch

```
compare-engines batch plan.txt [--refs=r1,r2] [--stop-at=HH:MM] [--jobs=JOB,...] [--petl-ref=REF] \
    [--user=U] [--password-file=F] [--allow-different-data] [--dry-run]
```

Digests and diffs many sites in one run. The servers are made beforehand (for MySQL versions, with
[`openmrs-utils copy-mysql`](https://github.com/PIH/openmrs-contrib-distro-tools/blob/main/docs/utilities.md));
the runbook, [Comparing ETLs across MySQL servers](../../docs/sql-performance/comparing-mysql-versions.md),
covers making and removing them. The plan has one server per line, `#` starts a comment:

```
<etl> <site> <side> <host:port[:container]> [password file]
```

The side names the server in the labels (letters, digits, `.`, `_`, `+` and `-`). The password file defaults
to `--password-file`. Every ETL, site, side and server is checked before anything runs, and a site needs at
least two servers. `batch` cannot tell a source from a copy, so give it copies only.

`--refs` lists the ETL versions to digest on every server (default: each ETL's `default_ref`). For each
site, in plan order, it:

1. builds each ref (once per ETL; a ref with a recorded build uses it as it is);
2. digests every ref on every server, ref by ref, under the label `<ref key>-<side>` (with `+petl-<ref>`
   and `-jobs-...` added as for `digest`), always redoing the digest;
3. diffs each ref between the site's first side and each other side;
4. diffs each other ref (as A) against the first ref (as B) on the first side, so `slower` means the first
   ref took more than twice as long as the other, and `only-b` a job only the first ref has.

Like `diff`, the diffs in step 3 (between two servers) are refused when the two digests were made on
different data (rows in `person`, `encounter` or `obs`), and `--allow-different-data` lets them go ahead;
the diffs in step 4 are on one server and never need it. Make the servers from the same data to begin with
(see the runbook). A `--stop-at` that has already passed today exits 2 before any step. `--dry-run`
prints these steps and runs nothing. A failed step ends its site, not the batch; a failed
build fails every site that needs it.

`work/results/batch-<YYYYmmdd-HHMM>.summary` is written before every step, so a killed run shows where it
was. It has one line per site (`<etl> <site>: <step outcome>; ...`, a diff's outcome being its counts per
status), then the site in progress, if any.

Exit status: 0 when every site finished, 1 when any failed, 2 for a bad plan or option, or a `--stop-at` already passed (nothing was run),
3 when stopped at `--stop-at` (the rest were not run), 130 on Ctrl-C, after the usual cleanup and a note
in the summary.

## What the statuses mean

Each line of `compare.tsv` has a status:

| Status | Meaning |
| --- | --- |
| `same` | Same row count and checksum on both sides, and similar time. |
| `differs` | The row count or the checksum is different. Needs a look. |
| `slower` | Same data, but B took more than twice as long as A (and at least a second). The time is the whole extract: the context statements that build its temporary tables, then its query (`ms_a` and `ms_b`, in milliseconds). Results from a PETL older than that field use the query's time only. |
| `faster` | The reverse of `slower`. |
| `only-a`, `only-b` | The job ran on one side only. In a diff of stored results: the job is in one side's ref only. |
| `missing:a`, `missing:b`, `missing:both` | Diff of stored results only: no result yet on that side. `run` it. |
| `timeout:a`, `timeout:b`, `timeout:both` | Diff of stored results only: the watchdog ended a statement of the job on that side (`run`'s `--statement-timeout`). The result file names the statement. |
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

`run` keeps each job's result as it finishes, so after a stop of any kind, run the same command again: it
reruns only what has no result. The rest of this section is about `digest`, `compare` and `full`.

A digest that finished is kept and not redone on a rerun the same day (see Digest), so `compare` carries on
from the digest that did not finish. `full` records each finished step in the `state` file of its directory
and skips it on a rerun. A digest or step that did not finish is redone from its start. If PETL ended
without its success line (it failed, ran out of memory or the server stopped), what it printed is kept as
`.partial-<time>` (the digest TSV and jobs log, or the jobs log for `full`). If you stop the run yourself
with Ctrl-C, nothing of the unfinished digest or step is kept.

- `--stop-at=HH:MM` is a time later today, in 24 hours. Before each digest (or step of `full`) the tool
  checks the time, and if it has passed, says what did not start and exits with status 3. A digest that is
  already running at that time is stopped too: PETL runs under `timeout` for the seconds left, which sends
  TERM to `docker run`. The container's entrypoint shell stops, so the JVM is not shut down cleanly; the
  tool then removes the PETL container (each one is named `compare-engines-<etl>-<site>-<step>-<pid>`) and,
  if the MySQL container given with the server was stopped when the digest began, stops it again, as PETL
  would have done itself. A MySQL container that was already running is left running. The cut
  digest counts as unfinished: its files are kept as `.partial-<time>`, and the command exits with status 3
  saying it stopped at the deadline. Run the same command again to carry on.
- To stop a run now, press Ctrl-C. The tool cleans up (removes the config file, the PETL container, the SQL
  Server container, and stops the MySQL container it was given if that was stopped when the step began)
  and exits. A plain `kill -TERM` also works,
  but waits for the current step's foreground command to end first.
- Results are for one day, because the nightly refresh replaces the databases. A digest from another day
  is not reused: `--fresh` moves it aside (`<dir>.old-<time>`) and starts over. `full` does the same with
  its directory.

## Using it anywhere

Nothing here is specific to petl-test. Any MySQL server that the host can reach works: give it as
`--server=host:port` (or `--a` and `--b`), with `--user` and `--password-file` (for `compare`, the one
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

Nothing is installed outside Docker and `work/`. To remove it, delete the images `build` made
(`docker images --format '{{.Repository}}:{{.Tag}}' | grep ':uhm3175-'`, then `docker rmi` each) and remove `work/`
(or `$COMPARE_ENGINES_HOME`), which holds the checkouts, the builds and the results. Copy anything from
`results/` you want to keep first. A run that was stopped leaves no containers of its own.

## Tests

```
# petl's pull request workflow runs these too
for t in tools/compare-engines/test/test-*.sh; do
    ZL_ETL_DIR=/path/to/zl-etl SL_ETL_DIR=... CES_ETL_DIR=... LIBERIA_ETL_DIR=... "$t"
done
```

The tests run in a throwaway `bash:5` container with `docker` and `git` replaced by stubs, so nothing
is built or run. `ZL_ETL_DIR`, `SL_ETL_DIR`, `CES_ETL_DIR` and `LIBERIA_ETL_DIR` are checkouts of each ETL, for the tests
that compare against them; a test skips any that is not set.
