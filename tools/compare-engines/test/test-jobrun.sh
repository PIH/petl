#!/usr/bin/env bash
# Tests for lib/jobrun.sh: one job on one server into the store. Run: tools/compare-engines/test/test-jobrun.sh
# docker is a stub here, and the watchdog is replaced by a function: nothing is run.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"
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

WORK=$(mktemp -d)
export STUB_LOG="$WORK/stub.log"
mkdir -p "$WORK/bin"
export PATH="$WORK/bin:$PATH"
SITE="$WORK/site"
BUILD="$WORK/builds/zl-etl/main.env"

# docker stub: inspect answers STUB_INSPECT (default true: the server is running); a digest run prints a
# failed-job line with a data-like value, two statement lines and one digest line for job t1
cat > "$WORK/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "$STUB_LOG"
case "$1" in
    inspect) echo "${STUB_INSPECT:-true}"; exit 0 ;;
    run) ;;
    *) exit 0 ;;
esac
for arg in "$@"; do
    case "$arg" in
        */jobs/jobs-*.yml:ro) cp "${arg%%:*}" "$STUB_LOG.template" ;;
        *:/home/petl/bin/config/application.yml:ro) echo "${arg%%:*}" > "$STUB_LOG.config" ;;
    esac
done
# STUB_KILL sends TERM to the run (the shell whose pid is in runpid)
[ -z "${STUB_KILL:-}" ] || kill -TERM "$(cat "$STUB_LOG.runpid")"
echo "INFO  JobExecutionTask - Started job t1.yml"
echo 'WARN  JobExecutionTask - Failed after 1s: For input string: "Jean"'
printf 'INFO PETL-STATEMENT-DIGEST t1\t1\t20\tcreate temporary table t\n'
printf 'INFO PETL-STATEMENT-DIGEST t1\t2\t50\tupdate t set a = ?\n'
if [ -n "${STUB_ERROR:-}" ]; then
    printf 'INFO PETL-EXTRACT-DIGEST t1\terror\t\t\t\t\t\tQuery execution was interrupted\n'
else
    printf 'INFO PETL-EXTRACT-DIGEST t1\tok\t10\tabc\tcols\t5\t100\t\t130\n'
fi
if [ -n "${STUB_NO_FINISH:-}" ]; then exit 1; fi
echo "PETL execution completed successfully"
STUB
chmod +x "$WORK/bin/docker"

fresh() {
    rm -rf "$SITE" "$STUB_LOG" "$STUB_LOG".* "$WORK/builds"
    mkdir -p "${BUILD%.env}/jobs"
    printf 'DIGEST_IMAGE=zl-etl-digest:x\n' > "$BUILD"
    printf '%s\n' 'type: "iterating-job"' 'configuration:' '  iterations:' '    - tableName: "t1"' '    - tableName: "t2"' \
        > "${BUILD%.env}/jobs/load-common-data-from-openmrs.yml"
    load_site zl-etl zl-central
    ETL_NAME=zl-etl
    start_watchdog() { WATCHDOG_PID=; }
    stop_watchdog() { :; }
}

one() { # runs t1 into folder r1-c1 with a 3600 s limit
    run_one_job "$SITE" "$BUILD" t1 127.0.0.1 3306 petl pw c1 r1-c1 3600 job=t1 sql=aaaaaaaaaaaa data=d1 server=c1@8.4.3 digest_format=ffffffffffff run_id=r1
}

value() { # <key>
    result_value "$SITE/jobs/t1/r1-c1/result" "$1"
}

test_one_job_writes_one_complete_result_with_its_statements() {
    fresh
    one > /dev/null 2>&1
    assert_equals ok "$(value status)"
    assert_equals 10 "$(value rows)"
    assert_equals abc "$(value checksum)"
    assert_equals cols "$(value columns_checksum)"
    assert_equals 130 "$(value ms)"
    assert_equals 5 "$(value ms_to_first_row)"
    assert_equals aaaaaaaaaaaa "$(value sql)"
    assert_equals d1 "$(value data)"
    assert_equals r1 "$(value run_id)"
    [ -n "$(value started)" ] || fail "no started"
    assert_equals 2 "$(wc -l < "$SITE/jobs/t1/r1-c1/statements.tsv")"
    # only t1 was in the template PETL ran
    assert_contains "$(cat "$STUB_LOG.template")" 'tableName: "t1"'
    assert_not_contains "$(cat "$STUB_LOG.template")" 't2'
    assert_equals "t1" "$(ls "$SITE/jobs")"
    [ ! -e "$SITE/jobs/t1/r1-c1.tmp" ] || fail "tmp left"
}

test_job_error_is_a_result_with_sanitised_error() {
    fresh
    STUB_ERROR=1 one > /dev/null 2>&1
    assert_equals error "$(value status)"
    assert_equals "Query execution was interrupted" "$(value error)"
    assert_not_contains "$(cat "$SITE/jobs/t1/r1-c1/job.log")" "Jean"
    assert_contains "$(cat "$SITE/jobs/t1/r1-c1/job.log")" "Failed after 1s"
}

test_killed_statement_is_a_timeout_with_its_statement_number() {
    fresh
    start_watchdog() { echo "seconds=3601" > "$6"; WATCHDOG_PID=; }
    STUB_ERROR=1 one > /dev/null 2>&1
    assert_equals timeout "$(value status)"
    assert_equals 3600 "$(value timeout_limit_s)"
    assert_equals 3 "$(value timeout_statement)"
    assert_equals 3601 "$(value timeout_seconds)"
}

test_petl_not_finishing_writes_nothing_and_returns_1() {
    fresh
    local out status=0
    out=$(STUB_NO_FINISH=1 one 2>&1) || status=$?
    assert_equals 1 "$status"
    assert_contains "$out" "did not finish"
    assert_contains "$out" "$SITE/partial/t1/r1-c1"
    [ ! -e "$SITE/jobs/t1" ] || fail "a result was written"
    ls "$SITE/partial/t1/r1-c1"/*partial* > /dev/null || fail "partial files not kept"
}

test_interrupt_leaves_no_result_folder() {
    fresh
    local status=0
    ( echo "$BASHPID" > "$STUB_LOG.runpid"; install_run_traps; STUB_KILL=1 one > /dev/null 2>&1 ) || status=$?
    assert_equals 143 "$status"
    [ ! -e "$(cat "$STUB_LOG.config")" ] || fail "the datasource config (it holds the password) is left"
    [ ! -e "$SITE/jobs/t1" ] || fail "a result folder is there: $(ls -R "$SITE/jobs")"
}

test_a_running_server_is_left_running() {
    fresh
    one > /dev/null 2>&1
    assert_not_contains "$(cat "$STUB_LOG")" "docker stop c1"
}

run_tests
