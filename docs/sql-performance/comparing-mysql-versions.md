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

Make two copies of each site's source, one on each version, and digest only the copies. Both copies must
hold the same data: `diff` refuses two digests of different data, and a live source changes between one
copy and the next. So make the 5.6 copy from the source, then the 8.4 copy from the 5.6 copy
(`--from` takes any running container): the data is identical by construction and the source is read
once. (Or copy a source that is not changing.) Give each a `--data-dir` on a disk with room (section 4).
The default is `<name>-data` in the current directory.

Password files go under `tools/compare-engines/work/`, which git ignores; run the commands from the PETL
checkout's root. Never put them elsewhere in the checkout.

```
export MYSQL_PASSWORD=...     # the source's root password
mkdir -p tools/compare-engines/work/pw
openmrs-utils copy-mysql --from=<source container> --name=hinche-mysql56 --port=13306 \
    --image=mysql:5.6 --data-dir=/big-disk/copies/hinche-mysql56 \
    --password-file=tools/compare-engines/work/pw/hinche-56
# the 8.4 copy is of the 5.6 copy, whose root password is in its password file
MYSQL_PASSWORD=$(cat tools/compare-engines/work/pw/hinche-56) \
openmrs-utils copy-mysql --from=hinche-mysql56 --name=hinche-mysql84 --port=23306 \
    --image=mysql:8.4 --data-dir=/big-disk/copies/hinche-mysql84 \
    --password-file=tools/compare-engines/work/pw/hinche-84
```

The `mysql:5.6` copy needs no options file only because the sources are MySQL 5.6: `copy-mysql` refuses an
image of any other major version than the source's, except 8.4, unless given `--options-file`.

Each prints `copied ... in <s>s` and leaves the copy running on `127.0.0.1:<port>`, with its root password
in the password file. Never make the source itself one of the sides:

- A digest creates its ETL version's functions and views in the database it runs on, and production PETL
  on that host would then use them.
- `batch` cannot tell a source from a copy. It digests whatever server the plan names.
- `batch` rejects a site with fewer than two servers, so a site needs both copies in its plan.
- The 5.6 copy is the 8.4 copy's source, so leave it running until the 8.4 copy is made.

## 3. A host with a nightly restore

If the host restores its databases every night, run outside the restore window or pause its schedule
while copying. The copy reads the source while the restore replaces it. Both copies must hold the same
data (section 2), which the 8.4-from-5.6 order gives however the source changes.

## 4. Disk

Each copy takes about twice its site's data: the data directory, and the dump kept beside it while the
copy is made. Check `df` for the disk you give `--data-dir` before you start. If the host cannot hold every copy at once, use section 8.

Memory: a copy's buffer pool defaults to the source's, so the source and the two copies are three full
buffer pools, and running out of memory can get the source's `mysqld` killed. Check `free` for the source
plus twice its buffer pool before you start, or give both copies the same smaller `--buffer-pool` (equal on
both sides keeps the comparison fair).

## 5. Write the plan and run it

One server per line: `<etl> <site> <side> <host:port[:container]> [password file]`. The side names the
server in the labels. A plan for two sites (zl-etl's `hinche` and `lacolline`):

```
# etl   site   side      server                         password file
zl-etl  hinche    mysql5.6  127.0.0.1:13306:hinche-mysql56    tools/compare-engines/work/pw/hinche-56
zl-etl  hinche    mysql8.4  127.0.0.1:23306:hinche-mysql84    tools/compare-engines/work/pw/hinche-84
zl-etl  lacolline mysql5.6  127.0.0.1:13307:lacolline-mysql56 tools/compare-engines/work/pw/lacolline-56
zl-etl  lacolline mysql8.4  127.0.0.1:23307:lacolline-mysql84 tools/compare-engines/work/pw/lacolline-84
```

The site names are the ones in `etl/<etl>.conf` (PETL's names, not always the database's). With the
container part, PETL also takes the copy's time zone from the container. A copy that is stopped is started
for the digest and stopped again; one that is running, as `copy-mysql` leaves it, is left running (though a digest cut
off by Ctrl-C or `--stop-at` stops the container either way).

Save it as `tools/compare-engines/work/plan.txt`. Check the steps first, then run it in `tmux`, since it takes hours:

```
tools/compare-engines/compare-engines batch tools/compare-engines/work/plan.txt --dry-run
tmux new -s compare
tools/compare-engines/compare-engines batch tools/compare-engines/work/plan.txt [--refs=main,1.28.0] [--stop-at=HH:MM]
```

The README's [Batch](../../tools/compare-engines/README.md#batch) section has the options and the step
order. Add `--allow-different-data` only if the two sides were not made from the same data. A failed site does not stop the others; Ctrl-C stops the batch, cleans up and exits 130.

There is no resume: running `batch` again redoes every digest in its plan. After a killed or stopped run,
trim the plan to the sites that are left.

## 6. Read the results

`tools/compare-engines/work/results/batch-<YYYYmmdd-HHMM>.summary` has one line per site: each step's outcome, and each diff's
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

Use the `--data-dir` you gave each copy:

```
docker rm -f hinche-mysql56 hinche-mysql84
for d in /big-disk/copies/hinche-mysql56 /big-disk/copies/hinche-mysql84; do
    docker run --rm -v "$d:/t" alpine:3.21 find /t -mindepth 1 -delete && rmdir "$d"
done
rm -f tools/compare-engines/work/pw/hinche-56 tools/compare-engines/work/pw/hinche-84
```

A data directory belongs to the container's `mysql` user, so a plain `rm -r` may need `sudo`. The
throwaway container above removes its contents without it.

## 8. A host without room for every copy

Do one site at a time: make its two copies (the 8.4 one from the 5.6 one, as in section 2), run a
one-site plan, remove the copies. Sites are
independent, so this loses nothing but a single summary file (each run writes its own).

```
export MYSQL_PASSWORD=...
mkdir -p tools/compare-engines/work/pw
COPIES=/big-disk/copies
for site in hinche lacolline; do
    # EDIT: the running source container of each site
    case "$site" in
        hinche) src="EDIT-source-container-for-hinche" ;;
        lacolline) src="EDIT-source-container-for-lacolline" ;;
        *) echo "no source for $site" >&2; continue ;;
    esac
    openmrs-utils copy-mysql --from="$src" --name="$site-mysql56" --port=13306 \
        --image=mysql:5.6 --data-dir="$COPIES/$site-mysql56" --password-file="tools/compare-engines/work/pw/$site-56" --replace
    MYSQL_PASSWORD=$(cat "tools/compare-engines/work/pw/$site-56") \
    openmrs-utils copy-mysql --from="$site-mysql56" --name="$site-mysql84" --port=23306 \
        --image=mysql:8.4 --data-dir="$COPIES/$site-mysql84" --password-file="tools/compare-engines/work/pw/$site-84" --replace
    cat > "tools/compare-engines/work/plan-$site.txt" <<PLAN
zl-etl $site mysql5.6 127.0.0.1:13306:$site-mysql56 tools/compare-engines/work/pw/$site-56
zl-etl $site mysql8.4 127.0.0.1:23306:$site-mysql84 tools/compare-engines/work/pw/$site-84
PLAN
    tools/compare-engines/compare-engines batch "tools/compare-engines/work/plan-$site.txt"
    docker rm -f "$site-mysql56" "$site-mysql84"
    for d in "$COPIES/$site-mysql56" "$COPIES/$site-mysql84"; do
        docker run --rm -v "$d:/t" alpine:3.21 find /t -mindepth 1 -delete && rmdir "$d"
    done
    rm -f "tools/compare-engines/work/pw/$site-56" "tools/compare-engines/work/pw/$site-84"
done
```

The ports are reused because only one site's copies exist at a time. Put the `--stop-at` and `--refs` you
want on the `batch` line. Add `|| break` after a failed copy or batch if you would rather stop than go on.

## 9. Rehearsing a migration

A copy to 8.4 is also a rehearsal of the migration: its dump and load are the ones a migration uses. The
`in <s>s` on `copy-mysql`'s output line is the time the dump and load take, which is how long the outage
will last for that site's data. Time it on the host that will do the migration, with nothing else running.
