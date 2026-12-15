# Comparing ETLs across MySQL servers

How to run one or more ETLs' extract SQL on MySQL 5.6 and on 8.4, with the same data, and compare what
comes out. It uses two tools: `openmrs-utils copy-mysql`, which makes the servers, and
[`compare-engines batch`](../../tools/compare-engines/README.md#batch), which digests and diffs them. For
what to look for in a new engine and how to keep a comparison fair, see
[evaluating-an-engine.md](evaluating-an-engine.md).

Nothing here prints data values: the results hold counts, checksums, timings and job names.

## 1. Choose the servers

Pick the host that runs the source MySQL containers, and the sites on it. `copy-mysql` runs on that host,
and reads one source container (and its database, `openmrs` by default) for each copy. Its options, its
output and its two ways of copying (MySQL Shell for 5.7 and later, `mysqldump` for 5.6) are in
[utilities.md](https://github.com/PIH/openmrs-contrib-distro-tools/blob/main/docs/utilities.md).

## 2. Make both sides as copies

Make two copies of each site's source, one on each version, and digest only the copies:

```
export MYSQL_PASSWORD=...     # the source's root password
mkdir -p work/pw
openmrs-utils copy-mysql --from=<source container> --name=site1-mysql56 --port=13306 \
    --image=mysql:5.6 --password-file=work/pw/site1-56
openmrs-utils copy-mysql --from=<source container> --name=site1-mysql84 --port=23306 \
    --image=mysql:8.4 --password-file=work/pw/site1-84
```

Each prints `copied ... in <s>s` and leaves the copy running on `127.0.0.1:<port>`, with its root password
in the password file. Never make the source itself one of the sides:

- A digest creates its ETL version's functions and views in the database it runs on, and production PETL
  on that host would then use them.
- `batch` cannot tell a source from a copy. It digests whatever server the plan names.
- `batch` rejects a site with fewer than two servers, so a site needs both copies in its plan.

## 3. A host with a nightly restore

If the host restores its databases every night, run outside the restore window or pause its schedule
while copying. The copy reads the source while the restore replaces it.

## 4. Disk

Each copy takes about twice its site's data: the data directory, and the dump kept beside it while the
copy is made. Check `df` for the directory you give `--data-dir` (default: `<name>-data` in the current
directory) before you start. If the host cannot hold every copy at once, use section 8.

## 5. Write the plan and run it

One server per line: `<etl> <site> <side> <host:port[:container]> [password file]`. The side names the
server in the labels. A plan for two sites:

```
# etl   site   side      server                         password file
zl-etl  site1  mysql5.6  127.0.0.1:13306:site1-mysql56  work/pw/site1-56
zl-etl  site1  mysql8.4  127.0.0.1:23306:site1-mysql84  work/pw/site1-84
zl-etl  site2  mysql5.6  127.0.0.1:13307:site2-mysql56  work/pw/site2-56
zl-etl  site2  mysql8.4  127.0.0.1:23307:site2-mysql84  work/pw/site2-84
```

The site names are the ones in `etl/<etl>.conf` (PETL's names, not always the database's). With the
container part, PETL starts and stops the container itself, so the copy is left stopped when a digest ends.

Check the steps first, then run it in `tmux`, since it takes hours:

```
tools/compare-engines/compare-engines batch plan.txt --dry-run
tmux new -s compare
tools/compare-engines/compare-engines batch plan.txt [--refs=main,1.28.0] [--stop-at=HH:MM]
```

The README's [Batch](../../tools/compare-engines/README.md#batch) section has the options and the step
order. A failed site does not stop the others; Ctrl-C stops the batch, cleans up and exits 130.

## 6. Read the results

`work/results/batch-<YYYYmmdd-HHMM>.summary` has one line per site: each step's outcome, and each diff's
counts per status. Open a site's `diffs/<a>-vs-<b>/summary.txt` and `compare.tsv` for the jobs behind them.

| Status | Meaning |
| --- | --- |
| `same` | Same row count and checksum on both sides, and similar time. |
| `differs` | The row count or the checksum is different. Check first whether the job's SQL can give either answer (see [sql-patterns.md](sql-patterns.md)). |
| `error:both` | The job failed on both sides: look at the job itself, not the engine. |
| `only-b` | The job ran on side B only (the second label of the diff). |
| `columns-differ` (after a status) | Only the checksum over the column list differs. |

`error:a` or `error:b` is a job that failed on one side: on 8.4 it is a compatibility problem to fix in the
ETL's SQL or in PETL. `slower` and `faster` are the other time-based statuses; the README lists them all.

## 7. Remove the copies

```
docker rm -f site1-mysql56 site1-mysql84
docker run --rm -v "$PWD/site1-mysql56-data:/t" alpine find /t -mindepth 1 -delete
rmdir site1-mysql56-data       # and the same for site1-mysql84-data
rm -f work/pw/site1-56 work/pw/site1-84
```

A data directory belongs to the container's `mysql` user, so a plain `rm -r` may need `sudo`. The
throwaway container above removes its contents without it.

## 8. A host without room for every copy

Do one site at a time: make its two copies, run a one-site plan, remove the copies. Sites are
independent, so this loses nothing but the single summary file (there is one per run).

```
export MYSQL_PASSWORD=...
mkdir -p work/pw
for site in site1 site2 site3; do
    # <source container for $site>: the running container that holds it
    src=<source container for $site>
    openmrs-utils copy-mysql --from="$src" --name="$site-mysql56" --port=13306 \
        --image=mysql:5.6 --password-file="work/pw/$site-56" --replace
    openmrs-utils copy-mysql --from="$src" --name="$site-mysql84" --port=23306 \
        --image=mysql:8.4 --password-file="work/pw/$site-84" --replace
    cat > "work/plan-$site.txt" <<PLAN
zl-etl $site mysql5.6 127.0.0.1:13306:$site-mysql56 work/pw/$site-56
zl-etl $site mysql8.4 127.0.0.1:23306:$site-mysql84 work/pw/$site-84
PLAN
    tools/compare-engines/compare-engines batch "work/plan-$site.txt"
    docker rm -f "$site-mysql56" "$site-mysql84"
    for d in "$site-mysql56-data" "$site-mysql84-data"; do
        docker run --rm -v "$PWD/$d:/t" alpine find /t -mindepth 1 -delete && rmdir "$d"
    done
    rm -f "work/pw/$site-56" "work/pw/$site-84"
done
```

The ports are reused because only one site's copies exist at a time. Put the `--stop-at` and `--refs` you
want on the `batch` line. Add `|| break` after a failed copy or batch if you would rather stop than go on.

## 9. Rehearsing a migration

A copy to 8.4 is also a rehearsal of the migration: its dump and load are the ones a migration uses. The
`in <s>s` on `copy-mysql`'s output line is the time the dump and load take, which is how long the outage
will last for that site's data. Time it on the host that will do the migration, with nothing else running.
