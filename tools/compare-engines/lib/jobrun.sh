# shellcheck shell=bash
# Runs one job on one server into the store. Source this file after lib/run.sh, lib/store.sh and
# lib/watchdog.sh. load_site must have been called for the site.

JOB_TMP=

# Runs PETL once with only <job>, with the watchdog ending any statement past <timeout s>, and stores the
# result in jobs/<job>/<folder>/: result (the given key=value lines, then status rows checksum
# columns_checksum ms ms_to_first_row started error, and for a statement the watchdog ended, status=timeout
# with timeout_limit_s, timeout_statement and timeout_seconds), statements.tsv and job.log.
# Returns 0 when a result was stored, 3 at --stop-at, and 1 when PETL didn't finish: then nothing is
# stored, and what it printed is kept in partial/<job>/<folder>/.
run_one_job() { # <site dir> <build file> <job> <host> <port> <user> <password> <container> <folder> <timeout s> <key=value>...
    local site=$1 build=$2 job=$3 host=$4 port=$5 user=$6 password=$7 container=$8 folder=$9 limit=${10}
    shift 10
    local image rc=0 marker line last
    image=$(build_value "$build" DIGEST_IMAGE)
    JOB_TMP=$(mktemp -d)
    local RESULTS_DIR="$JOB_TMP/out"
    mkdir -p "$RESULTS_DIR"
    marker="$JOB_TMP/timeout"
    write_jobs_only "$build" "$job" "$JOB_TMP/jobs-only" || { rm -rf "$JOB_TMP"; JOB_TMP=; return 1; }
    start_watchdog "$host" "$port" "$user" "$password" "$limit" "$marker"
    # not in a pipe: run_digest_step sets the globals the traps clean up
    run_digest_step "$job" "$image" "$host" "$port" "$user" "$password" "$container" "$JOB_TMP/jobs-only" 2> "$JOB_TMP/err" || rc=$?
    stop_watchdog
    # its messages name its working files; they are kept under partial/ when it didn't finish
    sed "s|$RESULTS_DIR/|$site/partial/$job/$folder/|g" "$JOB_TMP/err" >&2
    if [ "$rc" -ne 0 ]; then
        mkdir -p "$site/partial/$job/$folder" && cp "$RESULTS_DIR"/* "$site/partial/$job/$folder/" 2>/dev/null
        rm -rf "$JOB_TMP"
        JOB_TMP=
        return "$rc"
    fi
    line=$(awk -F '\t' -v job="$job" '$1 == job' "$RESULTS_DIR/$job.tsv" | head -n 1)
    if [ -z "$line" ]; then
        # PETL finished without the job's digest line: the job didn't run, so there is no result to keep
        mkdir -p "$site/partial/$job/$folder" && cp "$RESULTS_DIR"/* "$site/partial/$job/$folder/" 2>/dev/null
        echo "$job: PETL finished without its digest line; what it printed is kept in $site/partial/$job/$folder" >&2
        rm -rf "$JOB_TMP"
        JOB_TMP=
        return 1
    fi
    {
        printf '%s\n' "$@"
        awk -F '\t' '{
            print "status=" $2; print "rows=" $3; print "checksum=" $4; print "columns_checksum=" $5
            print "ms=" ($9 != "" ? $9 : $7); print "ms_to_first_row=" $6; print "error=" $8
        }' <<< "$line"
        echo "started=$(cut -d ' ' -f 1 "$RESULTS_DIR/$job.dates" 2>/dev/null)"
    } > "$JOB_TMP/result"
    if [ -f "$marker" ]; then
        last=$(awk -F '\t' -v job="$job" '$1 == job { n = $2 } END { print n + 0 }' "$RESULTS_DIR/$job-statements.tsv")
        # the timeout lines go first, so they win over the digest's status (result_value reads the first)
        { echo "status=timeout"; echo "timeout_limit_s=$limit"; echo "timeout_statement=$((last + 1))"
          sed -n 's/^seconds=/timeout_seconds=/p' "$marker"; grep -v '^status=' "$JOB_TMP/result"; } > "$JOB_TMP/result.t"
        mv "$JOB_TMP/result.t" "$JOB_TMP/result"
    fi
    write_job_result "$site" "$job" "$folder" "$JOB_TMP/result" "$RESULTS_DIR/$job-statements.tsv" "$RESULTS_DIR/$job-jobs.log" || rc=1
    rm -rf "$JOB_TMP"
    JOB_TMP=
    return "$rc"
}
