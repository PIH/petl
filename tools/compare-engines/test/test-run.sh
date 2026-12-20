#!/usr/bin/env bash
# Tests for lib/run.sh: build, digest, diff and compare. Run: tools/compare-engines/test/test-run.sh
# docker and git are stubs here: nothing is run or built. The docker stub records its arguments, copies the
# application.yml mounted into a digest run, and answers with fake digest lines and server queries.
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

WORK=$(mktemp -d)
export COMPARE_ENGINES_HOME="$WORK/home"
export STUB_LOG="$WORK/stub.log"
mkdir -p "$WORK/bin"
export PATH="$WORK/bin:$PATH"
SITE_DIR="$COMPARE_ENGINES_HOME/results/zl-etl/zl-central"
# The server on 3306 answers as MySQL 8.0.36 and the one on 3307 as 8.4.3, so their digests' labels are:
DA="$SITE_DIR/digests/main-mysql8.0"
DB="$SITE_DIR/digests/main-mysql8.4"
DIFF="$SITE_DIR/diffs/main-mysql8.0-vs-main-mysql8.4"

cat > "$WORK/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "$STUB_LOG"
case "$1" in
    inspect)
        case "$*" in *Config.Env*) [ -z "${STUB_TZ_ENV:-}" ] || echo "TZ=$STUB_TZ_ENV"; exit 0 ;; esac
        echo "${STUB_INSPECT:-true}"; exit 0 ;;
    run) ;;
    # removing a container ends the docker run that is still attached to it (STUB_HANG's)
    rm) [ ! -f "$STUB_LOG.hangpid" ] || kill "$(cat "$STUB_LOG.hangpid")" 2>/dev/null; exit 0 ;;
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
            *"count(*)"*) printf '10\t20\t%s\n' "$([ "$port" = 3307 ] && echo "${STUB_OBS_3307:-30}" || echo 30)" ;;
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
        # STUB_KILL ends the run (the shell whose pid is in runpid) with TERM; STUB_HANG then keeps PETL running
        [ -z "${STUB_HANG:-}" ] || echo $$ > "$STUB_LOG.hangpid"
        [ -z "${STUB_KILL:-}" ] || kill -TERM "$(cat "$STUB_LOG.runpid")"
        port=$(sed -n 's/^ *port: "\(.*\)"/\1/p' "$STUB_LOG.cfg-$n")
        echo "INFO some other log line"
        echo "INFO  JobExecutionTask - Started job t1.yml"
        [ -z "${STUB_HANG:-}" ] || exec sleep 20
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

# Records a build of a zl-etl ref, as build would: <ref> <digest image> [<etl commit>]
fake_build() {
    local dir="$COMPARE_ENGINES_HOME/builds/zl-etl"
    mkdir -p "$dir/${1//\//_}/jobs"
    printf 'ETL_REF=%s\nETL_COMMIT=%s\nPETL_REF=master\nPETL_COMMIT=petl-1\nPETL_BASE_IMAGE=petl:uhm3175-aaaaaaaaaaaa\nFULL_IMAGE=zl-etl-full:uhm3175-bbbbbbbbbbbb\nDIGEST_IMAGE=%s\n' \
        "$1" "${3:-etl-$1}" "$2" > "$dir/${1//\//_}.env"
}

# A fresh home with a build of main
fresh_home() {
    rm -rf "$COMPARE_ENGINES_HOME" "$STUB_LOG" "$STUB_LOG".*
    fake_build main zl-etl-digest:uhm3175-cccccccccccc
    echo 's3cret"pw' > "$WORK/pw"
    today_ymd() { echo 2026-12-11; }
    sleep() { :; }
}

run() { # <extra options>...
    compare_command zl-etl zl-central --a=localhost:3306:mysql-a --b=localhost:3307 --password-file="$WORK/pw" "$@"
}

digest() { # <extra options>...
    digest_command zl-etl zl-central --password-file="$WORK/pw" "$@"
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

# Makes petl_date return the given dates, one per call, then the last one forever
fake_dates() { # <date>...
    printf '%s\n' "$@" > "$WORK/dates"
    petl_date() {
        head -n 1 "$WORK/dates"
        [ "$(wc -l < "$WORK/dates")" -le 1 ] || sed -i 1d "$WORK/dates"
    }
}

# Fails unless the config file mounted into digest run N has been removed
assert_config_removed() { # <n>
    local mounted
    mounted=$(grep ':/home/petl/bin/config/application.yml:ro' "$STUB_LOG" | sed -n "${1}p" | grep -o '[^ ]*:/home/petl/bin/config/application.yml:ro')
    [ -n "$mounted" ] || fail "no digest run $1"
    [ ! -e "${mounted%%:*}" ] || fail "config file not removed"
}

digest_runs() { grep '^docker run' "$STUB_LOG" | grep -c ' zl-etl-digest'; }

# --- compare: a digest on each server, then their diff

test_compare_digests_each_server_then_diffs_them() {
    fresh_home
    run > /dev/null
    assert_equals 2 "$(grep '^docker run' "$STUB_LOG" | grep -c 'zl-etl-digest:uhm3175-cccccccccccc compare-zl-central.yml')"
    assert_equals 2 "$(wc -l < "$DA/digest.tsv")"
    [ -f "$DA/finished" ] && [ -f "$DB/finished" ] || fail "digests not finished"
    assert_contains "$(cat "$DIFF/compare.tsv")" "t2"
    assert_contains "$(grep '^docker run' "$STUB_LOG" | grep zl-etl-digest | head -n 1)" "--network host"
}

test_statement_times_are_kept_per_digest_and_compared() {
    local T=$'\t'
    fresh_home
    local out
    out=$(STUB_STATEMENTS=1 run)
    assert_equals "t1${T}1${T}20${T}create temporary table t"$'\n'"t1${T}2${T}50${T}update t set a = ?" "$(cat "$DA/digest-statements.tsv")"
    assert_equals "t1${T}2${T}50${T}950${T}900${T}update t set a = ?"$'\n'"t1${T}1${T}20${T}20${T}0${T}create temporary table t" "$(cat "$DIFF/statements-compare.tsv")"
    assert_contains "$out" "statements-compare.tsv"
}

test_no_statement_lines_means_no_statements_compare() {
    fresh_home
    run > /dev/null
    assert_equals "" "$(cat "$DA/digest-statements.tsv")"
    [ ! -e "$DIFF/statements-compare.tsv" ] || fail "statements-compare.tsv written without statement lines"
}

test_a_digest_finished_today_is_not_redone() {
    fresh_home
    run > /dev/null
    local out
    out=$(run)
    assert_equals 2 "$(digest_runs)"
    assert_contains "$out" "Already digested today as main-mysql8.0"
    assert_contains "$out" "Already digested today as main-mysql8.4"
    # the stub's servers give job t2 different row counts
    assert_contains "$out" "Differences found"
}

test_compare_refuses_two_sides_with_one_label() {
    fresh_home
    local out status=0
    out=$(compare_command zl-etl zl-central --a=localhost:3307:x --b=localhost:3307:y --password-file="$WORK/pw" 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "Both sides would be labelled main-mysql8.4: give each its own label (--label-a and --label-b)"
    assert_equals 1 "$(digest_runs)"
    # with labels, both run
    fresh_home
    compare_command zl-etl zl-central --a=localhost:3307:x --b=localhost:3307:y --label-a=x --label-b=y --password-file="$WORK/pw" > /dev/null
    [ -f "$SITE_DIR/diffs/x-vs-y/compare.tsv" ] || fail "no diff of x and y"
}

test_stop_at_exits_3() {
    fresh_home
    now_epoch() { date -d "2026-12-11 17:00" +%s; }
    local out status=0
    out=$(run --stop-at=17:00 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "Stopped: --stop-at=17:00 reached before the digest of zl-central on localhost:3306:mysql-a started"
    assert_not_contains "$(cat "$STUB_LOG" 2>/dev/null)" "docker run"
}

test_stop_at_stops_before_the_second_digest() {
    fresh_home
    fake_clock "2026-12-11 23:00" "2026-12-12 00:10"
    local out status=0
    out=$(run --stop-at=23:30 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "before the digest of zl-central on localhost:3307 started"
    assert_equals 1 "$(digest_runs)"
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

test_container_gets_docker_socket() {
    fresh_home
    run > /dev/null
    assert_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 1p)" "-v /var/run/docker.sock:/var/run/docker.sock"
    assert_not_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 2p)" "docker.sock"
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

test_petl_runs_in_the_given_or_host_time_zone() {
    fresh_home
    PETL_TZ=America/Port-au-Prince run > /dev/null
    assert_equals 2 "$(grep 'zl-etl-digest' "$STUB_LOG" | grep -c -- '-e TZ=America/Port-au-Prince ')"
    fresh_home
    run > /dev/null
    assert_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 1p)" "-e TZ=$(petl_timezone) "
}

test_petl_runs_in_the_mysql_containers_time_zone() {
    # petl-test is in America/New_York, its Sierra Leone copies in GMT: kgh's datetimes in New York's
    # daylight-saving gap failed to read in 17 jobs
    fresh_home
    STUB_TZ_ENV=Africa/Freetown run > /dev/null
    assert_equals 1 "$(grep 'zl-etl-digest' "$STUB_LOG" | grep -c -- '-e TZ=Africa/Freetown ')"   # --a names a container, --b does not
    assert_contains "$(cat "$DA/digest.info")" "time_zone=Africa/Freetown"
    fresh_home
    PETL_TZ=America/Port-au-Prince STUB_TZ_ENV=Africa/Freetown run > /dev/null
    assert_equals 2 "$(grep 'zl-etl-digest' "$STUB_LOG" | grep -c -- '-e TZ=America/Port-au-Prince ')"
}

test_a_finished_digest_stops_nothing() {
    fresh_home
    run > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "docker stop"
    assert_not_contains "$(cat "$STUB_LOG")" "docker rm -f"
}

# --- digest

test_digest_records_what_it_ran_on() {
    fresh_home
    digest --server=localhost:3306:mysql-a > /dev/null
    local info
    info=$(cat "$DA/digest.info")
    assert_contains "$info" "label=main-mysql8.0"
    assert_contains "$info" "etl_ref=main"
    assert_contains "$info" "etl_commit=etl-main"
    assert_contains "$info" "petl_commit=petl-1"
    assert_contains "$info" "digest_image=zl-etl-digest:uhm3175-cccccccccccc"
    assert_contains "$info" "server=localhost:3306:mysql-a"
    assert_contains "$info" "mysql_version=8.0.36"
    assert_contains "$info" "data=person=10 encounter=20 obs=30"
    assert_contains "$info" "run_date=2026-12-11"
    assert_contains "$(cat "$DA/variables.tsv")" "optimizer_search_depth"
    [ -s "$DA/finished" ] || fail "no finished"
    [ -s "$DA/digest.dates" ] || fail "no dates"
}

test_digest_label_comes_from_the_etl_ref_and_server_version() {
    fresh_home
    fake_build 1.34.0 zl-etl-digest:uhm3175-dddddddddddd
    fake_build feature/x zl-etl-digest:uhm3175-eeeeeeeeeeee
    digest --server=localhost:3306 --etl-ref=1.34.0 > /dev/null
    digest --server=localhost:3307 --etl-ref=feature/x --jobs=t1 > /dev/null 2>&1 || true
    [ -f "$SITE_DIR/digests/1.34.0-mysql8.0/finished" ] || fail "no 1.34.0-mysql8.0"
    assert_contains "$(grep zl-etl-digest "$STUB_LOG" | sed -n 1p)" "zl-etl-digest:uhm3175-dddddddddddd"
    # a ref's "/" becomes "_"; --jobs adds the jobs (t1 is not in this build's empty jobs/, so it stops before the digest)
    assert_equals "feature_x-mysql8.4-jobs-t1" "$(default_label feature/x master 8.4.3 t1)"
    assert_equals "main-mysql5.6+petl-other" "$(default_label main other 5.6.51-log '')"
}

test_digest_label_can_be_given() {
    fresh_home
    digest --server=localhost:3306 --label=before-fix > /dev/null
    [ -f "$SITE_DIR/digests/before-fix/finished" ] || fail "no before-fix"
    local out status bad
    for bad in "a/b" ".." "a b" ""; do
        status=0
        out=$(digest --server=localhost:3306 "--label=$bad" 2>&1) || status=$?
        assert_equals 2 "$status"
        assert_contains "$out" "bad --label"
    done
}

test_digest_needs_a_server() {
    fresh_home
    local out status=0
    out=$(digest 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "--server is required"
}

test_a_label_already_used_for_another_commit_or_server_is_refused() {
    fresh_home
    digest --server=localhost:3306 --label=x > /dev/null
    local out status=0
    out=$(digest --server=localhost:3307 --label=x 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "x is already a digest of zl-etl main (etl-main) on localhost:3306"
    fake_build main zl-etl-digest:uhm3175-cccccccccccc etl-main-2
    status=0
    out=$(digest --server=localhost:3306 --label=x 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_equals 1 "$(digest_runs)"
}

test_digest_on_another_day_needs_fresh_which_moves_it_aside() {
    fresh_home
    digest --server=localhost:3306 > /dev/null
    today_ymd() { echo 2026-12-12; }
    local out status=0
    out=$(digest --server=localhost:3306 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "is from 2026-12-11"
    assert_contains "$out" "--fresh"
    digest --server=localhost:3306 --fresh > /dev/null
    [ -f "$DA".old-*/finished ] || fail "old digest not kept"
    assert_contains "$(cat "$DA/digest.info")" "run_date=2026-12-12"
    assert_equals 2 "$(digest_runs)"
}

test_rerun_of_an_unfinished_digest_moves_old_files_aside() {
    fresh_home
    mkdir -p "$DA"
    echo "old" > "$DA/digest.tsv"
    echo "old" > "$DA/digest-jobs.log"
    digest --server=localhost:3306 > /dev/null
    assert_equals "old" "$(cat "$DA"/digest.tsv.partial-*)"
    assert_equals "old" "$(cat "$DA"/digest-jobs.log.partial-*)"
    assert_equals 2 "$(wc -l < "$DA/digest.tsv")"
}

test_digest_starts_and_stops_a_stopped_container_to_read_it() {
    fresh_home
    STUB_INSPECT=false digest --server=localhost:3306:mysql-a > /dev/null
    assert_contains "$(cat "$STUB_LOG")" "docker start mysql-a"
    assert_contains "$(cat "$STUB_LOG")" "docker stop mysql-a"
    fresh_home
    digest --server=localhost:3306:mysql-a > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "docker start"
}

test_a_server_that_cannot_be_read_digests_nothing() {
    fresh_home
    local status=0
    STUB_FAIL_QUERY=1 digest --server=localhost:3306 > /dev/null 2>&1 || status=$?
    assert_equals 1 "$status"
    assert_equals 0 "$(digest_runs)"
    [ ! -e "$SITE_DIR/digests" ] || fail "digest directory made"
}

# A run that is sent TERM while PETL runs (STUB_HANG=1: while PETL is in a statement that goes on)
interrupted_run() {
    echo "$BASHPID" > "$STUB_LOG.runpid"
    STUB_KILL=1 run
}

test_interrupt_stops_petl_without_waiting_for_its_statement() {
    fresh_home
    local status=0 start=$SECONDS
    ( STUB_HANG=1 interrupted_run > /dev/null 2>&1 ) || status=$?
    assert_equals 143 "$status"
    [ $((SECONDS - start)) -lt 10 ] || fail "took $((SECONDS - start)) s to stop"
    assert_contains "$(cat "$STUB_LOG")" "docker rm -f compare-engines-zl-etl-zl-central-digest-"
    assert_config_removed 1
}

test_interrupt_ends_the_run_cleanly() {
    fresh_home
    local status=0
    ( interrupted_run > /dev/null 2>&1 ) || status=$?
    assert_equals 143 "$status"
    assert_config_removed 1
    # the PETL container is named, and the trap removes it; the server container was running, so it is left running
    assert_contains "$(grep 'zl-etl-digest' "$STUB_LOG" | sed -n 1p)" "--name compare-engines-zl-etl-zl-central-digest-"
    assert_contains "$(cat "$STUB_LOG")" "docker rm -f compare-engines-zl-etl-zl-central-digest-"
    assert_not_contains "$(cat "$STUB_LOG")" "docker stop mysql-a"
    [ ! -e "$DA/finished" ] || fail "interrupted digest finished"
    assert_equals 1 "$(digest_runs)"
    [ ! -e "$DA/digest.tsv" ] || fail "truncated TSV promoted"
    # nothing of the unfinished digest is kept: no temporary TSV, jobs log, statements or finished marker
    assert_equals "" "$(ls -A "$DA" | grep -E '\.tmp|digest\.finished')"
}

# What the trap stops after it removes the PETL container: only a server container that was stopped when
# the digest began (PETL started it, and would have stopped it had it finished).
stops_after_petl_removed() {
    sed -n '/docker rm -f compare-engines-zl-etl-zl-central-digest-/,$p' "$STUB_LOG" | grep -c 'docker stop mysql-a' || true
}

test_interrupt_stops_a_server_container_only_if_petl_started_it() {
    fresh_home
    ( interrupted_run > /dev/null 2>&1 ) || true
    assert_equals 0 "$(stops_after_petl_removed)"
    fresh_home
    ( STUB_INSPECT=false interrupted_run > /dev/null 2>&1 ) || true
    assert_equals 1 "$(stops_after_petl_removed)"
}

test_unfinished_digest_is_not_done_and_shows_its_jobs() {
    fresh_home
    local status=0 out
    out=$(STUB_NO_FINISH=1 run 2>&1) || status=$?
    assert_equals 1 "$status"
    assert_contains "$out" "did not finish"
    ls "$DA"/digest.tsv.partial-* "$DA"/digest-jobs.log.partial-* > /dev/null
    [ ! -e "$DA/digest.tsv" ] || fail "unfinished TSV promoted"
    [ ! -e "$DA/finished" ] || fail "unfinished digest finished"
    assert_equals 1 "$(digest_runs)"
    assert_config_removed 1
    assert_contains "$out" "Last job lines:"
    assert_contains "$out" "JobExecutionTask - Started job t1.yml"
    assert_not_contains "$out" "Jean"
}

test_digest_jobs_log_is_kept_and_cleaned() {
    fresh_home
    run > /dev/null
    local log
    log=$(cat "$DA/digest-jobs.log")
    assert_contains "$log" "JobExecutionTask - Started job t1.yml"
    assert_contains "$log" "Failed after 1s: For input string: ?"
    assert_not_contains "$log" "Jean"
    assert_not_contains "$log" "some other log line"
    [ -s "$DB/digest-jobs.log" ] || fail "no jobs log for b"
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
    [ -f "$DIFF/summary.txt" ] || fail "no diff"
}

test_digest_cut_by_the_deadline_is_partial_and_exits_3() {
    fresh_home
    # the clock: checked before the digest (16:00), when the timeout is worked out (16:00), after it (17:00)
    fake_clock "2026-12-11 16:00" "2026-12-11 16:00" "2026-12-11 17:00"
    local out status=0
    out=$(STUB_TIMEOUT_CUT=1 run --stop-at=17:00 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "Stopped at the deadline"
    assert_contains "$(cat "$STUB_LOG")" "docker rm -f compare-engines-zl-etl-zl-central-digest-"
    assert_not_contains "$(cat "$STUB_LOG")" "docker stop mysql-a"
    ls "$DA"/digest.tsv.partial-* > /dev/null
    [ ! -e "$DA/digest.tsv" ] || fail "cut TSV promoted"
    [ ! -e "$DA/finished" ] || fail "cut digest finished"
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

# --- diff

test_diff_compares_any_two_digests_without_the_servers() {
    fresh_home
    fake_build 1.34.0 zl-etl-digest:uhm3175-dddddddddddd
    digest --server=localhost:3306:mysql-a > /dev/null
    digest --server=localhost:3307 > /dev/null
    digest --server=localhost:3306:mysql-a --etl-ref=1.34.0 > /dev/null
    : > "$STUB_LOG"
    diff_command zl-etl zl-central main-mysql8.0 main-mysql8.4 > /dev/null
    diff_command zl-etl zl-central 1.34.0-mysql8.0 main-mysql8.0 > /dev/null
    [ -f "$SITE_DIR/diffs/main-mysql8.0-vs-main-mysql8.4/compare.tsv" ] || fail "no first diff"
    [ -f "$SITE_DIR/diffs/1.34.0-mysql8.0-vs-main-mysql8.0/compare.tsv" ] || fail "no second diff"
    assert_equals "" "$(cat "$STUB_LOG")"
}

test_summary_lists_each_side_and_differing_variables() {
    fresh_home
    run > /dev/null
    local s
    s=$(cat "$DIFF/summary.txt")
    assert_contains "$s" "differs: 1"
    assert_contains "$s" "same: 1"
    assert_contains "$s" "a: main-mysql8.0"
    assert_contains "$s" "b: main-mysql8.4"
    assert_contains "$s" "  zl-etl commit: etl-main (main)"
    assert_contains "$s" "  petl commit: petl-1 (master)"
    assert_contains "$s" "  digest image: zl-etl-digest:uhm3175-cccccccccccc"
    assert_contains "$s" "  server: localhost:3306:mysql-a"
    assert_contains "$s" "  version: 8.0.36"
    assert_contains "$s" "  version: 8.4.3"
    assert_contains "$s" "  data: person=10 encounter=20 obs=30"
    assert_contains "$s" "optimizer_search_depth"
    assert_not_contains "$s" "max_connections"
    assert_contains "$s" "nproc"
    assert_contains "$s" "  digest-a: "
    assert_contains "$s" "  digest-b: "
}

test_diff_refuses_digests_of_different_data() {
    fresh_home
    digest --server=localhost:3306 > /dev/null
    STUB_OBS_3307=31 digest --server=localhost:3307 > /dev/null
    local out status=0
    out=$(diff_command zl-etl zl-central main-mysql8.0 main-mysql8.4 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "digested on different data (main-mysql8.0: person=10 encounter=20 obs=30; main-mysql8.4: person=10 encounter=20 obs=31)"
    [ ! -e "$DIFF" ] || fail "diff made"
    diff_command zl-etl zl-central main-mysql8.0 main-mysql8.4 --allow-different-data > /dev/null
    assert_contains "$(cat "$DIFF/summary.txt")" "WARNING: the digests ran on different data"
}

test_diff_needs_two_finished_digests() {
    fresh_home
    digest --server=localhost:3306 > /dev/null
    local out status=0
    out=$(diff_command zl-etl zl-central main-mysql8.0 nope 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "No finished digest nope"
    status=0
    out=$(diff_command zl-etl zl-central main-mysql8.0 ../x 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "Bad label"
}

test_summary_gives_the_digests_dates() {
    fresh_home
    fake_dates 2026-12-11
    local out
    out=$(run)
    assert_contains "$(cat "$DIFF/summary.txt")" "Dates the digests ran on ($(petl_timezone)): 2026-12-11"
    assert_not_contains "$(cat "$DIFF/summary.txt")" "WARNING"
    assert_not_contains "$out" "WARNING"
}

test_digests_on_different_dates_are_warned_about() {
    fresh_home
    fake_dates 2026-12-11 2026-12-11 2026-12-11 2026-12-12
    local out
    out=$(run)
    assert_contains "$(cat "$DIFF/summary.txt")" "Dates the digests ran on ($(petl_timezone)): 2026-12-11 2026-12-12"
    assert_contains "$(cat "$DIFF/summary.txt")" "WARNING: the digests did not all run on the same date"
    assert_contains "$out" "WARNING: the digests did not all run on the same date"
}

# --- build

# A checkout for the checkout_ref stubs: a jobs dir, and for PETL the classes its digest format is read from.
fake_checkout() { # <dir>
    mkdir -p "$1/jobs" "$1/src/main/java/org/pih/petl/job"
    echo "class ResultSetDigest" > "$1/src/main/java/org/pih/petl/job/ResultSetDigest.java"
    echo "class SqlExtractDigestJob" > "$1/src/main/java/org/pih/petl/job/SqlExtractDigestJob.java"
}

test_build_checks_out_the_refs_and_records_the_build() {
    fresh_home
    local out
    out=$(
        checkout_ref() { echo "checkout $2 $3"; fake_checkout "$2"; echo t > "$2/jobs/load.yml"; }
        build_petl_image() { PETL_BASE_IMAGE=p; }
        build_etl_images() { echo "build $1"; FULL_IMAGE=f DIGEST_IMAGE=d; }
        build_command zl-etl --etl-ref=1.34.0
    )
    assert_contains "$out" "checkout $COMPARE_ENGINES_HOME/src/petl master"
    assert_contains "$out" "checkout $COMPARE_ENGINES_HOME/src/zl-etl 1.34.0"
    assert_equals 'ETL_REF=1.34.0
ETL_COMMIT=commit-of-zl-etl
PETL_REF=master
PETL_COMMIT=commit-of-petl
PETL_BASE_IMAGE=p
FULL_IMAGE=f
DIGEST_IMAGE=d
DIGEST_FORMAT='"$(digest_format_of "$COMPARE_ENGINES_HOME/src/petl")" "$(cat "$COMPARE_ENGINES_HOME/builds/zl-etl/1.34.0.env")"
    [ -f "$COMPARE_ENGINES_HOME/builds/zl-etl/1.34.0/jobs/load.yml" ] || fail "jobs not kept with the build"
}

test_build_defaults_to_the_etls_default_ref() {
    fresh_home
    local refs
    refs=$(
        checkout_ref() { echo "$3"; fake_checkout "$2"; }
        build_petl_image() { PETL_BASE_IMAGE=p; }
        build_etl_images() { FULL_IMAGE=f DIGEST_IMAGE=d; }
        build_command zl-etl | grep -v '^Built'
        build_command ces-etl --petl-ref=other | grep -v '^Built'
    )
    assert_equals "master
main
other
master" "$refs"
    [ -f "$COMPARE_ENGINES_HOME/builds/ces-etl/master+petl-other.env" ] || fail "no ces-etl build"
}

test_build_rejects_a_bad_ref() {
    fresh_home
    local out status bad
    for bad in "-x" "a..b" "a b" "a;b"; do
        status=0
        out=$(build_command zl-etl "--etl-ref=$bad" 2>&1) || status=$?
        assert_equals 2 "$status"
        assert_contains "$out" "bad --etl-ref"
    done
}

test_digest_builds_a_version_on_first_use_only() {
    fresh_home
    rm -rf "$COMPARE_ENGINES_HOME/builds"
    local out
    out=$(
        make_build() { echo "make_build $*"; fake_build "$2" zl-etl-digest:uhm3175-ffffffffffff; }
        digest --server=localhost:3306 --etl-ref=1.34.0
        digest --server=localhost:3307 --etl-ref=1.34.0
    )
    assert_equals 1 "$(grep -c '^make_build zl-etl 1.34.0 master' <<<"$out")"
    assert_equals 2 "$(grep '^docker run' "$STUB_LOG" | grep -c 'zl-etl-digest:uhm3175-ffffffffffff')"
}

test_setup_is_build() {
    fresh_home
    local out
    out=$(
        checkout_ref() { fake_checkout "$2"; }
        build_petl_image() { PETL_BASE_IMAGE=p; }
        build_etl_images() { FULL_IMAGE=f DIGEST_IMAGE=d; }
        setup_command zl-etl --etl-ref=main 2>&1
    )
    assert_contains "$out" "setup is now called build"
    assert_contains "$(cat "$COMPARE_ENGINES_HOME/builds/zl-etl/main.env")" "DIGEST_IMAGE=d"
}

# --- --jobs

# zl-central's load template in the build of main, with three jobs and a line after them
write_load_template() {
    printf 'type: "job-pipeline"\r\nconfiguration:\r\n  jobs:\r\n    - path: "create-source-views-and-functions.yml"\r\n        iterations:\r\n          - tableName: "t1"\r\n          - tableName: "t2"\r\n          - tableName: "t3"\r\n    - path: "after.yml"\r\n' \
        > "$COMPARE_ENGINES_HOME/builds/zl-etl/main/jobs/load-common-data-from-openmrs.yml"
}

test_jobs_digests_only_those_jobs_under_their_own_label() {
    fresh_home
    write_load_template
    run --jobs=t1,t3 > /dev/null
    local da="$SITE_DIR/digests/main-mysql8.0-jobs-t1+t3"
    assert_equals 2 "$(grep '^docker run' "$STUB_LOG" | grep -c 'zl-etl-digest:uhm3175-cccccccccccc compare-jobs-zl-central.yml')"
    assert_contains "$(grep zl-etl-digest "$STUB_LOG" | head -n 1)" "$da/jobs-only/compare-jobs-zl-central.yml:/home/petl/configurations/jobs/compare-jobs-zl-central.yml:ro"
    assert_contains "$(grep zl-etl-digest "$STUB_LOG" | head -n 1)" "$da/jobs-only/jobs-load-common-data-from-openmrs.yml:/home/petl/configurations/jobs/jobs-load-common-data-from-openmrs.yml:ro"
    assert_equals 'type: "job-pipeline"
configuration:
  jobs:
    - path: "create-source-views-and-functions.yml"
        iterations:
          - tableName: "t1"
          - tableName: "t3"
    - path: "after.yml"' "$(cat "$da/jobs-only/jobs-load-common-data-from-openmrs.yml")"
    assert_contains "$(cat "$da/jobs-only/compare-jobs-zl-central.yml")" 'path: "jobs-load-common-data-from-openmrs.yml"'
    assert_contains "$(cat "$da/jobs-only/compare-jobs-zl-central.yml")" 'partitionNum: "6"'
    [ -f "$SITE_DIR/diffs/main-mysql8.0-jobs-t1+t3-vs-main-mysql8.4-jobs-t1+t3/compare.tsv" ] || fail "no diff"
    [ ! -e "$DA" ] || fail "the whole digest's directory was made"
}

test_jobs_only_drops_a_left_out_job_with_its_own_keys() {
    fresh_home
    local LOAD_TEMPLATE=load-common-data-from-openmrs.yml PETL_SITE=s PARTITION=1
    printf '%s\n' 'configuration:' '  iterations:' \
        '    - tableName: "a"' \
        '    - tableName: "b"' '      conditional: "select 0"' \
        '    - tableName: "c"' \
        '  after: "x"' > "$COMPARE_ENGINES_HOME/builds/zl-etl/main/jobs/$LOAD_TEMPLATE"
    write_jobs_only "$COMPARE_ENGINES_HOME/builds/zl-etl/main.env" a,c "$WORK/only"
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
    [ ! -e "$SITE_DIR" ] || fail "results made for a misspelt job"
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

run_tests
