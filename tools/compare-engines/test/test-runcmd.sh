#!/usr/bin/env bash
# Tests for lib/runcmd.sh: run only the jobs without a stored result. Run: tools/compare-engines/test/test-runcmd.sh
# docker and git are stubs here: nothing is run or built. Two builds: in ref "new" t1's query differs from
# ref "old"'s; t2 is the same in both; t3 is only in "new"'s template.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"
# shellcheck source=../lib/images.sh
. "$REPO_ROOT/lib/images.sh"
# shellcheck source=../lib/versions.sh
. "$REPO_ROOT/lib/versions.sh"
# shellcheck source=../lib/results.sh
. "$REPO_ROOT/lib/results.sh"
# shellcheck source=../lib/run.sh
. "$REPO_ROOT/lib/run.sh"
# shellcheck source=../lib/store.sh
. "$REPO_ROOT/lib/store.sh"
# shellcheck source=../lib/watchdog.sh
. "$REPO_ROOT/lib/watchdog.sh"
# shellcheck source=../lib/jobrun.sh
. "$REPO_ROOT/lib/jobrun.sh"
# shellcheck source=../lib/runcmd.sh
. "$REPO_ROOT/lib/runcmd.sh"

WORK=$(mktemp -d)
export COMPARE_ENGINES_HOME="$WORK/home"
export STUB_LOG="$WORK/stub.log"
export WATCHDOG_INTERVAL=3600
mkdir -p "$WORK/bin"
export PATH="$WORK/bin:$PATH"
SITE="$COMPARE_ENGINES_HOME/results/zl-etl/zl-central"
ID=0123456789abcdef0123456789abcdef

# docker stub. inspect: running unless the container is named in STUB_STOPPED. start/stop are logged.
# mysql: 3306 is 5.6.51, 3307 is 8.4.3; counts 10 20 30 (STUB_OBS_3307 changes 3307's obs).
# A digest run logs "RUNJOB <job> <port>" for each job in the mounted template and prints its digest line;
# STUB_TIMEOUT_JOB names a job that ends with an error (the test's watchdog marks it as timed out);
# STUB_NO_FINISH_JOB one whose PETL run doesn't finish; STUB_ERROR_JOB one that fails; STUB_NO_DIGEST_JOB one
# that prints no digest line. STUB_SIGNAL sends that signal to the run (the shell whose pid is in runpid). STUB_REBUILD names a build dir that
# is rebuilt (t2 dropped from its template, another image) once the first job has run.
cat > "$WORK/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "$STUB_LOG"
case "$1" in
    inspect)
        for c in ${STUB_STOPPED:-}; do
            [ "$(eval echo \$$#)" = "$c" ] && ! grep -qx "start $c" "$STUB_LOG.state" 2>/dev/null && { echo false; exit 0; }
        done
        echo true; exit 0 ;;
    start) echo "start $2" >> "$STUB_LOG.state"; exit 0 ;;
    stop) sed -i "/^start $2\$/d" "$STUB_LOG.state" 2>/dev/null; exit 0 ;;
    run) ;;
    *) exit 0 ;;
esac
case "$*" in
    *mysql:8.4*)
        case "$*" in *" -P 3306 "*) port=3306 ;; *) port=3307 ;; esac
        case "$*" in
            *@@version*) [ "$port" = 3306 ] && echo "5.6.51" || echo "8.4.3" ;;
            *"SHOW GLOBAL VARIABLES"*) printf 'max_connections\t151\n' ;;
            *"count(*)"*) printf '10\t20\t%s\n' "$([ "$port" = 3307 ] && echo "${STUB_OBS_3307:-30}" || echo 30)" ;;
        esac
        exit 0 ;;
esac
for arg in "$@"; do
    case "$arg" in
        */jobs/jobs-*.yml:ro) template=${arg%%:*} ;;
        *:/home/petl/bin/config/application.yml:ro) port=$(sed -n 's/^ *port: "\(.*\)"/\1/p' "${arg%%:*}") ;;
    esac
done
[ -z "${STUB_SIGNAL:-}" ] || kill -"$STUB_SIGNAL" "$(cat "$STUB_LOG.runpid")"
for job in $(sed -n 's/^ *- tableName: "\([^"]*\)" *$/\1/p' "$template"); do
    echo "RUNJOB $job $port $(echo "$*" | sed -n 's/.* \(zl-etl-digest:[^ ]*\) .*/\1/p')" >> "$STUB_LOG.jobs"
    if [ -n "${STUB_REBUILD:-}" ] && [ ! -e "$STUB_LOG.rebuilt" ]; then
        touch "$STUB_LOG.rebuilt"
        sed -i '/t2/d' "$STUB_REBUILD/jobs/load-common-data-from-openmrs.yml"
        sed -i 's/^DIGEST_IMAGE=.*/DIGEST_IMAGE=zl-etl-digest:rebuilt/' "$STUB_REBUILD.env"
    fi
    printf 'INFO PETL-STATEMENT-DIGEST %s\t1\t20\tselect ?\n' "$job"
    if [ "$job" = "${STUB_NO_DIGEST_JOB:-}" ]; then continue; fi
    if [ "$job" = "${STUB_TIMEOUT_JOB:-}" ] || [ "$job" = "${STUB_ERROR_JOB:-}" ]; then
        printf 'INFO PETL-EXTRACT-DIGEST %s\terror\t\t\t\t\t\tQuery execution was interrupted\n' "$job"
    else
        printf 'INFO PETL-EXTRACT-DIGEST %s\tok\t10\tabc\tcols\t5\t100\t\t130\n' "$job"
    fi
done
# STUB_NO_FINISH_JOB names a job whose run never finishes
if grep -q "tableName: \"${STUB_NO_FINISH_JOB:-none}\"" "$template"; then exit 1; fi
echo "PETL execution completed successfully"
STUB
cat > "$WORK/bin/git" <<'STUB'
#!/bin/sh
exit 0
STUB
chmod +x "$WORK/bin/docker" "$WORK/bin/git"

# Writes a build of zl-etl <ref>: setup, import template, load template with <jobs>, and the SQL files
fake_build() { # <ref> <t1 query> <jobs>...
    local ref=$1 q=$2 dir="$COMPARE_ENGINES_HOME/builds/zl-etl/$1" j
    shift 2
    mkdir -p "$dir/jobs/sql/utils" "$dir/jobs/sql/extractions"
    printf '%s\n' 'type: "job-pipeline"' '        scripts:' '          - "sql/utils/create_functions.sql"' > "$dir/jobs/create-source-views-and-functions.yml"
    printf '%s\n' '    query:  "sql/extractions/${tableName}.sql"' '    context: "sql/utils/context.sql"' > "$dir/jobs/import-to-table-partition.yml"
    echo "create function f" > "$dir/jobs/sql/utils/create_functions.sql"
    echo "set @x = 1" > "$dir/jobs/sql/utils/context.sql"
    printf '%s\n' 'type: "iterating-job"' 'configuration:' '  iterations:' > "$dir/jobs/load-common-data-from-openmrs.yml"
    for j in "$@"; do
        # t3's line ends in spaces, as some ETLs' do
        echo "    - tableName: \"$j\"$([ "$j" != t3 ] || echo '  ')" >> "$dir/jobs/load-common-data-from-openmrs.yml"
        echo "select '$j'" > "$dir/jobs/sql/extractions/$j.sql"
    done
    echo "$q" > "$dir/jobs/sql/extractions/t1.sql"
    printf 'ETL_REF=%s\nETL_COMMIT=c-%s\nPETL_REF=master\nPETL_COMMIT=p1\nDIGEST_IMAGE=zl-etl-digest:%s\nDIGEST_FORMAT=ffffffffffff\n' \
        "$ref" "$ref" "$ref" > "$dir.env"
}

fresh() {
    rm -rf "$COMPARE_ENGINES_HOME" "$STUB_LOG" "$STUB_LOG".*
    fake_build old "select 1" t1 t2
    fake_build new "select 1 from dual" t1 t2 t3
    echo pw > "$WORK/pw"
    sleep() { :; }
    start_watchdog() { WATCHDOG_PID=; [ -z "${STUB_TIMEOUT_JOB:-}" ] || echo "seconds=$5" > "$6"; }
}

run() { # <extra options>...
    run_command zl-etl zl-central --server=127.0.0.1:3306:m56 --server=127.0.0.1:3307:m84 --refs=old,new \
        --data-id=$ID --password-file="$WORK/pw" "$@"
}

ran() { # prints "job port" for each job PETL ran, in order
    sed 's/^RUNJOB //' "$STUB_LOG.jobs" 2>/dev/null | cut -d ' ' -f 1,2
}

test_first_run_runs_every_job_on_each_server() {
    fresh
    ( run > /dev/null 2>&1 ) || fail "run failed: $(run 2>&1 | tail -5)"
    # t1 in two versions, t2 once (same SQL in both refs), t3 once: four per server
    assert_equals 4 "$(ran | grep -c ' 3306$')"
    assert_equals 4 "$(ran | grep -c ' 3307$')"
    # t1: two SQL versions on two servers
    assert_equals 4 "$(ls "$SITE/jobs/t1" | wc -l)"
    [ -f "$SITE/data/$ID.facts" ] || fail "no data facts"
    ls "$SITE"/runs/*.log > /dev/null || fail "no run log"
}

test_second_run_reuses_everything() {
    fresh
    ( run > /dev/null 2>&1 )
    rm -f "$STUB_LOG.jobs"
    local out status=0
    out=$( (run) 2>&1) || status=$?
    assert_equals 0 "$status"
    assert_equals "" "$(ran)"
    assert_contains "$out" "reused"
}

test_identical_sql_in_two_refs_runs_once_per_server() {
    fresh
    ( run > /dev/null 2>&1 )
    assert_equals 1 "$(ran | grep -c '^t2 3306$')"
    assert_equals 1 "$(ran | grep -c '^t2 3307$')"
    assert_equals 2 "$(ls "$SITE/jobs/t2" | wc -l)"
}

test_a_changed_job_runs_first() {
    fresh
    ( run --refs=old > /dev/null 2>&1 )
    rm -f "$STUB_LOG.jobs"
    ( run > /dev/null 2>&1 )
    # on each server: new's t1 and t3 (no result anywhere) before nothing else; old's results are reused
    assert_equals "t1 3306
t3 3306
t1 3307
t3 3307" "$(ran)"
}

test_changed_jobs_go_before_unchanged_ones() {
    fresh
    ( run_command zl-etl zl-central --server=127.0.0.1:3306:m56 --refs=old --data-id=$ID --password-file="$WORK/pw" > /dev/null 2>&1 )
    rm -f "$STUB_LOG.jobs"
    ( run > /dev/null 2>&1 )
    # on 3307 nothing has run; t1 (new version) and t3 have no result anywhere, so they go first
    assert_equals "t1 3307
t3 3307
t1 3307
t2 3307" "$(ran | grep 3307)"
}

test_plan_says_why_each_job_runs() {
    fresh
    ( run --refs=old > /dev/null 2>&1 )
    local out
    out=$( (run --dry-run) 2>&1)
    assert_contains "$out" "t1: SQL changed"
    assert_contains "$out" "t3: no earlier run"
    out=$( (run_command zl-etl zl-central --server=127.0.0.1:3306:m56 --refs=old --data-id=other --password-file="$WORK/pw" --dry-run) 2>&1)
    assert_contains "$out" "t1: data changed"
}

test_dry_run_runs_nothing() {
    fresh
    local out status=0
    out=$( (run --dry-run) 2>&1) || status=$?
    assert_equals 0 "$status"
    assert_equals "" "$(ran)"
    assert_contains "$out" "to run"
    [ ! -d "$SITE/jobs" ] || fail "results written"
}

test_second_run_on_the_same_site_refuses() {
    fresh
    mkdir -p "$SITE"
    echo "20261219-080000-abcdef01-42" > "$SITE/run.lock"
    local out status=0
    exec 9>> "$SITE/run.lock"
    flock -n 9
    out=$( (run) 2>&1) || status=$?
    exec 9>&-
    [ "$status" -ne 0 ] || fail "second run did not refuse"
    assert_contains "$out" "20261219-080000-abcdef01-42"
    assert_equals "" "$(ran)"
}

test_servers_with_different_data_stop_before_anything_runs() {
    fresh
    local out status=0
    out=$(STUB_OBS_3307=31 run 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "127.0.0.1:3306"
    assert_contains "$out" "127.0.0.1:3307"
    assert_equals "" "$(ran)"
}

test_job_in_one_ref_only_is_not_missing() {
    fresh
    local status=0
    ( run > /dev/null 2>&1 ) || status=$?
    assert_equals 0 "$status"
    assert_equals 1 "$(ran | grep -c '^t3 3306$')"
}

test_jobs_option_limits_the_run_and_rejects_unknown_jobs() {
    fresh
    ( run --jobs=t2 > /dev/null 2>&1 )
    assert_equals "t2 3306
t2 3307" "$(ran)"
    local status=0
    ( run --jobs=nope > /dev/null 2>&1 ) || status=$?
    assert_equals 2 "$status"
}

test_server_started_for_its_jobs_and_stopped_after_them() {
    fresh
    export STUB_STOPPED="m56 m84"
    ( run > /dev/null 2>&1 )
    unset STUB_STOPPED
    # each server is started for its jobs and stopped after them, before the next server's
    local seq
    seq=$(grep -E '^docker (start|stop) |^docker run .*zl-etl-digest' "$STUB_LOG" | sed -E 's/^docker run .*zl-etl-digest.*/job/' | uniq)
    assert_contains "$seq" "docker start m56
job
docker stop m56
docker start m84
job
docker stop m84"
}

test_exit_4_when_a_job_is_left_missing() {
    fresh
    local status=0
    ( STUB_NO_FINISH_JOB=t2 run > /dev/null 2>&1 ) || status=$?
    assert_equals 4 "$status"
    # the other jobs still ran
    assert_equals 1 "$(ran | grep -c '^t3 3307$')"
}

test_timeout_is_kept_unless_retry_timeouts() {
    fresh
    ( STUB_TIMEOUT_JOB=t2 run --jobs=t2 --statement-timeout=10m > /dev/null 2>&1 ) || true
    assert_equals timeout "$(result_value "$(ls -d "$SITE"/jobs/t2/* | head -n 1)/result" status)"
    rm -f "$STUB_LOG.jobs"
    ( run --jobs=t2 --statement-timeout=10m > /dev/null 2>&1 )
    assert_equals "" "$(ran)"
    ( run --jobs=t2 --statement-timeout=10m --retry-timeouts > /dev/null 2>&1 )
    assert_equals "t2 3306
t2 3307" "$(ran)"
}

test_a_timeout_is_reported_with_its_statement_and_seconds() {
    fresh
    local out
    out=$( (STUB_TIMEOUT_JOB=t2 run --jobs=t2 --statement-timeout=10m) 2>&1) || true
    assert_contains "$out" "  timeout at statement 2 after 10m 00s (limit 10m 00s)"
    assert_not_contains "$out" "timeout,  ms"
}

test_progress_lines_give_durations_in_hours_minutes_and_seconds() {
    fresh
    local out
    out=$( (run --jobs=t1 --statement-timeout=10m) 2>&1)
    assert_contains "$out" "statement timeout 10m 00s"
    assert_contains "$out" "  ok, 0.1 s"
}

test_a_longer_limit_reruns_a_timeout() {
    fresh
    ( STUB_TIMEOUT_JOB=t2 run --jobs=t2 --statement-timeout=10m > /dev/null 2>&1 ) || true
    rm -f "$STUB_LOG.jobs"
    local out
    out=$( (run --jobs=t2 --statement-timeout=20m --dry-run) 2>&1)
    assert_contains "$out" "t2: timeout at a shorter limit"
}

test_bad_options_exit_2() {
    fresh
    local status=0
    ( run_command zl-etl zl-central --server=127.0.0.1:3306 --refs=old --password-file="$WORK/pw" > /dev/null 2>&1 ) || status=$?
    assert_equals 2 "$status"
    status=0
    ( run --data-id=../x > /dev/null 2>&1 ) || status=$?
    assert_equals 2 "$status"
    status=0
    ( run --statement-timeout=soon > /dev/null 2>&1 ) || status=$?
    assert_equals 2 "$status"
}

test_a_rebuild_during_the_run_does_not_change_what_runs() {
    fresh
    ( STUB_REBUILD="$COMPARE_ENGINES_HOME/builds/zl-etl/old" run --refs=old > /dev/null 2>&1 )
    # the run goes on with the build as it was when it planned: t2 still runs, on the same image
    assert_equals "t1 3306 zl-etl-digest:old
t2 3306 zl-etl-digest:old
t1 3307 zl-etl-digest:old
t2 3307 zl-etl-digest:old" "$(sed 's/^RUNJOB //' "$STUB_LOG.jobs")"
}

test_servers_with_different_data_record_no_data_id() {
    fresh
    ( STUB_OBS_3307=31 run > /dev/null 2>&1 ) || true
    [ ! -e "$SITE/data/$ID.facts" ] || fail "data id recorded: $(cat "$SITE/data/$ID.facts")"
}

test_a_template_line_ending_in_spaces_is_a_job() {
    fresh
    ( run --refs=new > /dev/null 2>&1 )
    assert_equals 1 "$(ran | grep -c '^t3 3306$')"
}

test_hangup_stops_a_server_the_run_started() {
    fresh
    export STUB_STOPPED="m56 m84"
    local status=0
    ( echo "$BASHPID" > "$STUB_LOG.runpid"; STUB_SIGNAL=HUP run > /dev/null 2>&1 ) || status=$?
    unset STUB_STOPPED
    assert_equals 129 "$status"
    assert_equals "" "$(cat "$STUB_LOG.state" 2>/dev/null)"
}

test_no_digest_line_stores_nothing() {
    fresh
    local status=0
    ( STUB_NO_DIGEST_JOB=t2 run --refs=old > /dev/null 2>&1 ) || status=$?
    assert_equals 4 "$status"
    [ ! -e "$SITE/jobs/t2" ] || fail "a result was stored for t2"
}

test_errors_are_kept_unless_retry_errors() {
    fresh
    ( STUB_ERROR_JOB=t2 run --jobs=t2 > /dev/null 2>&1 )
    rm -f "$STUB_LOG.jobs"
    ( run --jobs=t2 > /dev/null 2>&1 )
    assert_equals "" "$(ran)"
    local out
    out=$( (run --jobs=t2 --retry-errors --dry-run) 2>&1)
    assert_contains "$out" "t2: error before (--retry-errors)"
    ( run --jobs=t2 --retry-errors > /dev/null 2>&1 )
    assert_equals "t2 3306
t2 3307" "$(ran)"
}

run_tests
