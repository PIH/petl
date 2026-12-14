#!/usr/bin/env bash
# Tests for lib/run.sh. Run: tools/compare-engines/test/test-run.sh
# docker and git are stubs here: nothing is run or built. The docker stub records its arguments, copies the
# application.yml mounted into a digest run, and answers with fake digest lines and server queries.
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

WORK=$(mktemp -d)
export COMPARE_ENGINES_HOME="$WORK/home"
export STUB_LOG="$WORK/stub.log"
mkdir -p "$WORK/bin"
export PATH="$WORK/bin:$PATH"
RESULTS="$COMPARE_ENGINES_HOME/results/zl-etl/zl-central/mysql-a-vs-localhost-3307"

cat > "$WORK/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "$STUB_LOG"
case "$1" in
    inspect) echo "${STUB_INSPECT:-true}"; exit 0 ;;
    run) ;;
    *) exit 0 ;;
esac
case "$*" in
    *mysql:8.4*)
        echo "$MYSQL_PWD" > "$STUB_LOG.pwd"
        [ -z "${STUB_FAIL_QUERY:-}" ] || exit 1
        case "$*" in *" -P 3306 "*) port=3306 ;; *) port=3307 ;; esac
        case "$*" in
            *@@version*) [ "$port" = 3306 ] && echo "8.0.36" || echo "8.4.3" ;;
            *"SHOW GLOBAL VARIABLES"*)
                printf 'max_connections\t151\n'
                [ "$port" = 3306 ] && printf 'optimizer_search_depth\t62\n' || printf 'optimizer_search_depth\t0\n'
                ;;
        esac
        ;;
    *)
        # a digest run: copy the mounted application.yml (and note its mode), then print log lines for this server
        n=$(grep -c ' zl-etl-digest' "$STUB_LOG")
        for arg in "$@"; do
            case "$arg" in *:/home/petl/bin/config/application.yml:ro)
                cp "${arg%%:*}" "$STUB_LOG.cfg-$n"
                stat -c %a "${arg%%:*}" > "$STUB_LOG.mode-$n" ;;
            esac
        done
        [ -z "${STUB_KILL:-}" ] || kill -TERM "$PPID"
        port=$(sed -n 's/^ *port: "\(.*\)"/\1/p' "$STUB_LOG.cfg-$n")
        echo "INFO some other log line"
        echo "INFO  JobExecutionTask - Started job t1.yml"
        echo 'WARN  JobExecutionTask - Failed after 1s: For input string: "Jean"'
        if [ -n "${STUB_STATEMENTS:-}" ]; then
            printf 'INFO PETL-STATEMENT-DIGEST t1\t2\t%s\tupdate t set a = ?\n' "$([ "$port" = 3306 ] && echo 50 || echo 950)"
            printf 'INFO PETL-STATEMENT-DIGEST t1\t1\t20\tcreate temporary table t\n'
        fi
        printf 'INFO PETL-EXTRACT-DIGEST t1\tok\t10\tabc\tcols\t5\t100\t\n'
        printf 'INFO PETL-EXTRACT-DIGEST t2\tok\t%s\tabc\tcols\t5\t100\t\n' "$([ "$port" = 3306 ] && echo 7 || echo 8)"
        if [ -n "${STUB_NO_FINISH:-}" ]; then exit 1; fi
        echo "PETL execution completed successfully"
        ;;
esac
STUB
cat > "$WORK/bin/git" <<'STUB'
#!/bin/sh
[ "$3" = rev-parse ] && echo "commit-of-$(basename "$2")"
exit 0
STUB
# timeout records its arguments apart from the docker log; STUB_TIMEOUT_CUT makes it act as if the deadline cut the run off
cat > "$WORK/bin/timeout" <<'STUB'
#!/bin/sh
echo "timeout $*" >> "$STUB_LOG.timeout"
[ -z "${STUB_TIMEOUT_CUT:-}" ] || exit 124
shift
exec "$@"
STUB
chmod +x "$WORK/bin/docker" "$WORK/bin/git" "$WORK/bin/timeout"

# A fresh home with the image tags setup would have written
fresh_home() {
    rm -rf "$COMPARE_ENGINES_HOME" "$STUB_LOG" "$STUB_LOG".*
    mkdir -p "$COMPARE_ENGINES_HOME/src/petl" "$COMPARE_ENGINES_HOME/src/zl-etl"
    printf 'PETL_BASE_IMAGE=petl:uhm3175-aaaaaaaaaaaa\nFULL_IMAGE=zl-etl-full:uhm3175-bbbbbbbbbbbb\nDIGEST_IMAGE=zl-etl-digest:uhm3175-cccccccccccc\n' \
        > "$COMPARE_ENGINES_HOME/images-zl-etl.env"
    echo 's3cret"pw' > "$WORK/pw"
    today_ymd() { echo 2026-12-11; }
}

run() { # <extra options>...
    compare_command zl-etl zl-central --a=localhost:3306:mysql-a --b=localhost:3307 --password-file="$WORK/pw" "$@"
}

test_runs_steps_in_order() {
    fresh_home
    run > /dev/null
    local runs
    runs=$(grep '^docker run' "$STUB_LOG" | grep -c 'zl-etl-digest:uhm3175-cccccccccccc compare-zl-central.yml')
    assert_equals 2 "$runs"
    assert_equals "digest-a digest-b compared" "$(awk '{print $1}' "$RESULTS/state" | tr '\n' ' ' | sed 's/ $//')"
    assert_equals 2 "$(wc -l < "$RESULTS/digest-a.tsv")"
    assert_contains "$(cat "$RESULTS/compare.tsv")" "t2"
    assert_contains "$(grep '^docker run' "$STUB_LOG" | head -n 1)" "--network host"
}

test_statement_times_are_kept_per_side_and_compared() {
    local T=$'\t'
    fresh_home
    local out
    out=$(STUB_STATEMENTS=1 run)
    assert_equals "t1${T}1${T}20${T}create temporary table t"$'\n'"t1${T}2${T}50${T}update t set a = ?" "$(cat "$RESULTS/digest-a-statements.tsv")"
    assert_equals "t1${T}2${T}50${T}950${T}900${T}update t set a = ?"$'\n'"t1${T}1${T}20${T}20${T}0${T}create temporary table t" "$(cat "$RESULTS/statements-compare.tsv")"
    assert_contains "$out" "statements-compare.tsv"
}

test_no_statement_lines_means_no_statements_compare() {
    fresh_home
    run > /dev/null
    assert_equals "" "$(cat "$RESULTS/digest-a-statements.tsv")"
    [ ! -e "$RESULTS/statements-compare.tsv" ] || fail "statements-compare.tsv written without statement lines"
}

test_resume_skips_done_steps() {
    fresh_home
    mkdir -p "$RESULTS"
    echo "digest-a 5" > "$RESULTS/state"
    printf 't1\tok\t10\tabc\tcols\t5\t100\t\n' > "$RESULTS/digest-a.tsv"
    run > /dev/null
    assert_equals 1 "$(grep -c 'zl-etl-digest' "$STUB_LOG")"
    assert_contains "$(cat "$RESULTS/state")" "digest-b"
    assert_contains "$(cat "$RESULTS/state")" "compared"
    assert_equals 1 "$(wc -l < "$RESULTS/digest-a.tsv")"
}

test_stop_at_exits_3() {
    fresh_home
    now_epoch() { date -d "2026-12-11 17:00" +%s; }
    local out status=0
    out=$(run --stop-at=17:00 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "digest-a digest-b compared"
    [ ! -f "$STUB_LOG" ] || fail "docker should not have run"
}

test_config_file_has_dashed_site_key() {
    fresh_home
    run > /dev/null
    local cfg
    cfg=$(cat "$STUB_LOG.cfg-1")
    assert_contains "$cfg" "    zl-central:"
    assert_contains "$cfg" 'databaseName: "openmrs"'
    assert_contains "$cfg" 'user: "root"'
    assert_contains "$cfg" 'host: "localhost"'
    assert_contains "$cfg" 'containerName: "mysql-a"'
    assert_contains "$cfg" 'serverTimezone=${user.timezone}'
    # B has no container
    assert_not_contains "$(cat "$STUB_LOG.cfg-2")" "containerName"
    assert_contains "$(cat "$STUB_LOG.cfg-2")" 'port: "3307"'
}


test_rerun_moves_old_tsv_aside() {
    fresh_home
    mkdir -p "$RESULTS"
    echo "old" > "$RESULTS/digest-a.tsv"
    run > /dev/null
    assert_equals "old" "$(cat "$RESULTS"/digest-a.tsv.partial-*)"
    assert_equals 2 "$(wc -l < "$RESULTS/digest-a.tsv")"
}

test_summary_lists_commits_versions_and_differing_variables() {
    fresh_home
    run > /dev/null
    local s
    s=$(cat "$RESULTS/summary.txt")
    assert_contains "$s" "differs: 1"
    assert_contains "$s" "same: 1"
    assert_contains "$s" "petl commit: commit-of-petl"
    assert_contains "$s" "zl-etl commit: commit-of-zl-etl"
    assert_contains "$s" "digest image: zl-etl-digest:uhm3175-cccccccccccc"
    assert_contains "$s" "version a: 8.0.36"
    assert_contains "$s" "version b: 8.4.3"
    assert_contains "$s" "optimizer_search_depth"
    assert_not_contains "$s" "max_connections"
    assert_contains "$s" "nproc:"
    assert_contains "$s" "memory:"
    assert_contains "$s" "digest-a:"
}


# Makes now_epoch return the given times ("YYYY-MM-DD HH:MM"), one per call, then the last one forever
fake_clock() { # <time>...
    printf '%s\n' "$@" > "$WORK/clock"
    now_epoch() {
        local t
        t=$(head -n 1 "$WORK/clock")
        [ "$(wc -l < "$WORK/clock")" -le 1 ] || sed -i 1d "$WORK/clock"
        date -d "$t" +%s
    }
}

# Fails unless the config file mounted into digest run N has been removed
assert_config_removed() { # <n>
    local mounted
    mounted=$(grep ':/home/petl/bin/config/application.yml:ro' "$STUB_LOG" | sed -n "${1}p" | grep -o '[^ ]*:/home/petl/bin/config/application.yml:ro')
    [ -n "$mounted" ] || fail "no digest run $1"
    [ ! -e "${mounted%%:*}" ] || fail "config file not removed"
}

test_stop_at_stops_a_step_that_crosses_midnight() {
    fresh_home
    fake_clock "2026-12-11 23:00" "2026-12-12 00:10"
    local out status=0
    out=$(run --stop-at=23:30 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "Steps left: digest-b compared"
    assert_equals 1 "$(grep -c 'zl-etl-digest' "$STUB_LOG")"
}

test_stop_at_rejects_bad_format() {
    fresh_home
    local out status=0 bad
    for bad in 9:00 25:00 17:60 "17:00pm" ""; do
        status=0
        out=$(run "--stop-at=$bad" 2>&1) || status=$?
        assert_equals 2 "$status"
        assert_contains "$out" "HH:MM"
    done
}

test_container_gets_docker_socket() {
    fresh_home
    run > /dev/null
    assert_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 1p)" "-v /var/run/docker.sock:/var/run/docker.sock"
    assert_not_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 2p)" "docker.sock"
}

test_interrupt_ends_the_run_cleanly() {
    fresh_home
    local status=0
    ( STUB_KILL=1 run > /dev/null 2>&1 ) || status=$?
    assert_equals 143 "$status"
    assert_config_removed 1
    # the PETL container is named, and the trap removes it and stops the endpoint container the step was given
    assert_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 1p)" "--name compare-engines-zl-etl-zl-central-digest-a-"
    assert_contains "$(cat "$STUB_LOG")" "docker rm -f compare-engines-zl-etl-zl-central-digest-a-"
    assert_contains "$(cat "$STUB_LOG")" "docker stop mysql-a"
    [ ! -f "$RESULTS/state" ] || assert_not_contains "$(cat "$RESULTS/state")" "digest-a"
    assert_equals 1 "$(grep -c 'zl-etl-digest' "$STUB_LOG")"
    [ ! -e "$RESULTS/digest-a.tsv.tmp" ] || fail "half-written TSV left"
    [ ! -e "$RESULTS/digest-a.tsv" ] || fail "truncated TSV promoted"
    # nothing of the unfinished step is kept: no temporary jobs log, statements or finished marker either
    assert_equals "" "$(ls -A "$RESULTS" | grep -E '^digest-a.*(\.tmp|\.finished)')"
}

test_unfinished_digest_is_not_done() {
    fresh_home
    local status=0 out
    out=$(STUB_NO_FINISH=1 run 2>&1) || status=$?
    assert_equals 1 "$status"
    assert_contains "$out" "did not finish"
    ls "$RESULTS"/digest-a.tsv.partial-* > /dev/null
    [ ! -e "$RESULTS/digest-a.tsv" ] || fail "unfinished TSV promoted"
    [ ! -f "$RESULTS/state" ] || assert_not_contains "$(cat "$RESULTS/state")" "digest-a"
    assert_equals 1 "$(grep -c 'zl-etl-digest' "$STUB_LOG")"
    assert_config_removed 1
}

test_failed_summary_can_be_redone() {
    fresh_home
    local status=0
    STUB_FAIL_QUERY=1 run > /dev/null 2>&1 || status=$?
    [ "$status" -ne 0 ] || fail "should have failed"
    assert_not_contains "$(cat "$RESULTS/state")" "compared"
    [ ! -e "$RESULTS/summary.txt" ] || fail "partial summary"
    run > /dev/null
    assert_contains "$(cat "$RESULTS/state")" "compared"
    assert_equals 2 "$(grep -c 'zl-etl-digest' "$STUB_LOG")"
    [ -s "$RESULTS/summary.txt" ] || fail "no summary"
}

test_summary_starts_and_stops_a_stopped_container() {
    fresh_home
    STUB_INSPECT=false run > /dev/null
    assert_contains "$(cat "$STUB_LOG")" "docker start mysql-a"
    assert_contains "$(cat "$STUB_LOG")" "docker stop mysql-a"
    fresh_home
    run > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "docker start"
    assert_not_contains "$(cat "$STUB_LOG")" "docker stop"
}

test_resume_on_another_day_needs_fresh() {
    fresh_home
    mkdir -p "$RESULTS"
    echo "digest-a 5" > "$RESULTS/state"
    echo 2026-12-10 > "$RESULTS/run-date"
    local out status=0
    out=$(run 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "--fresh"
    [ ! -f "$STUB_LOG" ] || fail "docker should not have run"
}

test_fresh_moves_results_aside_and_starts_over() {
    fresh_home
    mkdir -p "$RESULTS"
    echo "digest-a 5" > "$RESULTS/state"
    echo 2026-12-10 > "$RESULTS/run-date"
    run --fresh > /dev/null
    [ -f "$RESULTS.old-"*/state ] || fail "old results not kept"
    assert_equals 2 "$(grep -c 'zl-etl-digest' "$STUB_LOG")"
    assert_equals 2026-12-11 "$(cat "$RESULTS/run-date")"
}

test_config_is_mode_0600() {
    fresh_home
    run > /dev/null
    assert_equals 600 "$(cat "$STUB_LOG.mode-1")"
    assert_equals 600 "$(cat "$STUB_LOG.mode-2")"
}

test_password_reaches_only_environment_and_config() {
    fresh_home
    run > /dev/null
    # never in any recorded docker argument, digest or mysql
    assert_not_contains "$(cat "$STUB_LOG")" "s3cret"
    assert_not_contains "$(cat "$STUB_LOG")" '"pw'
    # mysql gets it through the environment, by name
    assert_equals 's3cret"pw' "$(cat "$STUB_LOG.pwd")"
    assert_contains "$(grep 'mysql:8.4' "$STUB_LOG" | head -n 1)" "-e MYSQL_PWD mysql:8.4"
    assert_config_removed 1
}


test_digest_jobs_log_is_kept_and_cleaned() {
    fresh_home
    run > /dev/null
    local log
    log=$(cat "$RESULTS/digest-a-jobs.log")
    assert_contains "$log" "JobExecutionTask - Started job t1.yml"
    assert_contains "$log" "Failed after 1s: For input string: ?"
    assert_not_contains "$log" "Jean"
    assert_not_contains "$log" "some other log line"
    [ -s "$RESULTS/digest-b-jobs.log" ] || fail "no digest-b jobs log"
}

test_unfinished_digest_keeps_jobs_log_and_shows_its_tail() {
    fresh_home
    local out status=0
    out=$(STUB_NO_FINISH=1 run 2>&1) || status=$?
    assert_equals 1 "$status"
    ls "$RESULTS"/digest-a-jobs.log.partial-* > /dev/null
    [ ! -e "$RESULTS/digest-a-jobs.log" ] || fail "unfinished jobs log promoted"
    assert_contains "$out" "Last job lines:"
    assert_contains "$out" "JobExecutionTask - Started job t1.yml"
    assert_not_contains "$out" "Jean"
}

test_rerun_moves_old_jobs_log_aside() {
    fresh_home
    mkdir -p "$RESULTS"
    echo "old" > "$RESULTS/digest-a-jobs.log"
    run > /dev/null
    assert_equals "old" "$(cat "$RESULTS"/digest-a-jobs.log.partial-*)"
}

test_no_stop_at_means_no_timeout() {
    fresh_home
    run > /dev/null
    [ ! -f "$STUB_LOG.timeout" ] || fail "timeout used without --stop-at"
    assert_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 1p)" "docker run --rm --init"
}

test_stop_at_wraps_petl_in_timeout_for_the_seconds_left() {
    fresh_home
    fake_clock "2026-12-11 16:00"
    run --stop-at=17:00 > /dev/null
    assert_equals "timeout 3600 docker run" "$(sed -n 1p "$STUB_LOG.timeout" | cut -d' ' -f1-4)"
    assert_equals 2 "$(wc -l < "$STUB_LOG.timeout")"
    assert_contains "$(cat "$RESULTS/state")" "compared"
}

test_step_cut_by_the_deadline_is_partial_and_exits_3() {
    fresh_home
    # the clock: checked before the step (16:00), when the timeout is worked out (16:00), after the step (17:00)
    fake_clock "2026-12-11 16:00" "2026-12-11 16:00" "2026-12-11 17:00"
    local out status=0
    out=$(STUB_TIMEOUT_CUT=1 run --stop-at=17:00 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "Stopped at the deadline"
    assert_contains "$(cat "$STUB_LOG")" "docker rm -f compare-engines-zl-etl-zl-central-digest-a-"
    assert_contains "$(cat "$STUB_LOG")" "docker stop mysql-a"
    assert_contains "$out" "digest-a"
    ls "$RESULTS"/digest-a.tsv.partial-* > /dev/null
    [ ! -e "$RESULTS/digest-a.tsv" ] || fail "cut TSV promoted"
    [ ! -f "$RESULTS/state" ] || assert_not_contains "$(cat "$RESULTS/state")" "digest-a"
    # the docker stub never ran, so the mounted config path is read from what timeout was given
    local mounted
    mounted=$(grep -o '[^ ]*:/home/petl/bin/config/application.yml:ro' "$STUB_LOG.timeout" | head -n 1)
    [ -n "$mounted" ] && [ ! -e "${mounted%%:*}" ] || fail "config file not removed"
}

test_failure_before_the_deadline_is_not_a_deadline_stop() {
    fresh_home
    fake_clock "2026-12-11 16:00"
    local out status=0
    out=$(STUB_NO_FINISH=1 run --stop-at=17:00 2>&1) || status=$?
    assert_equals 1 "$status"
    assert_not_contains "$out" "Stopped at the deadline"
}

test_setup_images_are_per_etl() {
    fresh_home
    printf 'PETL_BASE_IMAGE=petl:x\nFULL_IMAGE=other-full:x\nDIGEST_IMAGE=other-digest:x\n' > "$COMPARE_ENGINES_HOME/images-other-etl.env"
    assert_equals "zl-etl-digest:uhm3175-cccccccccccc" "$(image_tag zl-etl DIGEST_IMAGE)"
    assert_equals "other-digest:x" "$(image_tag other-etl DIGEST_IMAGE)"
    local out status=0
    out=$(image_tag third-etl DIGEST_IMAGE 2>&1) || status=$?
    assert_equals 1 "$status"
    assert_contains "$out" "compare-engines setup third-etl"
}



test_petl_runs_in_the_given_or_host_time_zone() {
    fresh_home
    PETL_TZ=America/Port-au-Prince run > /dev/null
    assert_equals 2 "$(grep 'zl-etl-digest' "$STUB_LOG" | grep -c -- '-e TZ=America/Port-au-Prince ')"
    fresh_home
    run > /dev/null
    assert_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 1p)" "-e TZ=$(petl_timezone) "
}

# Makes petl_date return the given dates, one per call, then the last one forever
fake_dates() { # <date>...
    printf '%s\n' "$@" > "$WORK/dates"
    petl_date() {
        head -n 1 "$WORK/dates"
        [ "$(wc -l < "$WORK/dates")" -le 1 ] || sed -i 1d "$WORK/dates"
    }
}

test_summary_gives_the_digests_dates() {
    fresh_home
    fake_dates 2026-12-11
    local out
    out=$(run)
    assert_contains "$(cat "$RESULTS/summary.txt")" "Dates the digests ran on ($(petl_timezone)): 2026-12-11"
    assert_not_contains "$(cat "$RESULTS/summary.txt")" "WARNING"
    assert_not_contains "$out" "WARNING"
}

test_digests_on_different_dates_are_warned_about() {
    fresh_home
    fake_dates 2026-12-11 2026-12-11 2026-12-11 2026-12-12
    local out
    out=$(run)
    assert_contains "$(cat "$RESULTS/summary.txt")" "Dates the digests ran on ($(petl_timezone)): 2026-12-11 2026-12-12"
    assert_contains "$(cat "$RESULTS/summary.txt")" "WARNING: the digests did not all run on the same date"
    assert_contains "$out" "WARNING: the digests did not all run on the same date"
}

# zl-central's load template in the fake zl-etl checkout, with three jobs and a line after them
write_load_template() {
    mkdir -p "$COMPARE_ENGINES_HOME/src/zl-etl/jobs"
    printf 'type: "job-pipeline"\r\nconfiguration:\r\n  jobs:\r\n    - path: "create-source-views-and-functions.yml"\r\n        iterations:\r\n          - tableName: "t1"\r\n          - tableName: "t2"\r\n          - tableName: "t3"\r\n    - path: "after.yml"\r\n' \
        > "$COMPARE_ENGINES_HOME/src/zl-etl/jobs/load-common-data-from-openmrs.yml"
}

test_jobs_digests_only_those_jobs_into_their_own_results() {
    fresh_home
    write_load_template
    run --jobs=t1,t3 > /dev/null
    local dir="$RESULTS-jobs-t1+t3" runs
    runs=$(grep '^docker run' "$STUB_LOG" | grep -c 'zl-etl-digest:uhm3175-cccccccccccc compare-jobs-zl-central.yml')
    assert_equals 2 "$runs"
    assert_contains "$(grep '^docker run' "$STUB_LOG" | head -n 1)" "$dir/jobs-only/compare-jobs-zl-central.yml:/home/petl/configurations/jobs/compare-jobs-zl-central.yml:ro"
    assert_contains "$(grep '^docker run' "$STUB_LOG" | head -n 1)" "$dir/jobs-only/jobs-load-common-data-from-openmrs.yml:/home/petl/configurations/jobs/jobs-load-common-data-from-openmrs.yml:ro"
    assert_equals 'type: "job-pipeline"
configuration:
  jobs:
    - path: "create-source-views-and-functions.yml"
        iterations:
          - tableName: "t1"
          - tableName: "t3"
    - path: "after.yml"' "$(cat "$dir/jobs-only/jobs-load-common-data-from-openmrs.yml")"
    assert_contains "$(cat "$dir/jobs-only/compare-jobs-zl-central.yml")" 'path: "jobs-load-common-data-from-openmrs.yml"'
    assert_contains "$(cat "$dir/jobs-only/compare-jobs-zl-central.yml")" 'partitionNum: "6"'
    [ -f "$dir/compare.tsv" ] || fail "no compare.tsv in $dir"
    [ ! -e "$RESULTS" ] || fail "the whole run's results directory was made"
}

test_jobs_only_drops_a_left_out_job_with_its_own_keys() {
    fresh_home
    local LOAD_TEMPLATE=load-common-data-from-openmrs.yml PETL_SITE=s PARTITION=1
    mkdir -p "$COMPARE_ENGINES_HOME/src/zl-etl/jobs"
    printf '%s\n' 'configuration:' '  iterations:' \
        '    - tableName: "a"' \
        '    - tableName: "b"' '      conditional: "select 0"' \
        '    - tableName: "c"' \
        '  after: "x"' > "$COMPARE_ENGINES_HOME/src/zl-etl/jobs/$LOAD_TEMPLATE"
    write_jobs_only zl-etl a,c "$WORK/only"
    assert_equals 'configuration:
  iterations:
    - tableName: "a"
    - tableName: "c"
  after: "x"' "$(cat "$WORK/only/jobs-$LOAD_TEMPLATE")"
}

test_jobs_without_it_runs_the_whole_template() {
    fresh_home
    write_load_template
    run > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "jobs-only"
    assert_equals 2 "$(grep '^docker run' "$STUB_LOG" | grep -c ' compare-zl-central.yml')"
}

test_jobs_unknown_job_stops_before_anything() {
    fresh_home
    write_load_template
    local out status=0
    out=$(run --jobs=t1,nope,t9 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "Not a job in load-common-data-from-openmrs.yml: nope t9"
    [ ! -e "$RESULTS-jobs-t1+nope+t9" ] || fail "results directory made for a misspelt job"
    assert_not_contains "$(cat "$STUB_LOG" 2>/dev/null)" "docker run"
}

test_jobs_rejects_bad_format() {
    fresh_home
    write_load_template
    local out status bad
    for bad in "" "t1," ",t1" "t1 t2" "t1;rm"; do
        status=0
        out=$(run "--jobs=$bad" 2>&1) || status=$?
        assert_equals 2 "$status"
        assert_contains "$out" "--jobs takes job names separated by commas"
    done
}

test_a_finished_step_stops_nothing() {
    fresh_home
    run > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "docker stop"
    assert_not_contains "$(cat "$STUB_LOG")" "docker rm -f"
}


test_setup_checks_out_petl_master_by_default() {
    local refs
    # Only the checkouts are of interest: the image builds are stubbed out in a subshell.
    refs=$(
        checkout_ref() { echo "$3"; }
        build_petl_image() { PETL_BASE_IMAGE=p; }
        build_etl_images() { FULL_IMAGE=f DIGEST_IMAGE=d; }
        setup_command zl-etl 2> /dev/null | grep -v '^Images:'
    )
    assert_equals "master
main" "$refs"
}

run_tests
