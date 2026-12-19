#!/usr/bin/env bash
# Tests for lib/watchdog.sh. Run: tools/compare-engines/test/test-watchdog.sh
# mysql_query is replaced by a function that reads a fake process list: nothing is run.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/watchdog.sh
. "$REPO_ROOT/lib/watchdog.sh"

WORK=$(mktemp -d)
export WATCHDOG_INTERVAL=0

# Each poll appends to polls and prints processlist (id<TAB>time), filtered as the query asks; a poll whose
# number is in fail_polls fails. KILL QUERY appends to kills.
mysql_query() {
    case "$5" in
        "KILL QUERY "*) echo "${5#KILL QUERY } $1:$2 $3" >> "$WORK/kills" ;;
        *processlist*)
            echo poll >> "$WORK/polls"
            if grep -qx "$(wc -l < "$WORK/polls")" "$WORK/fail_polls" 2>/dev/null; then return 1; fi
            echo "$5" > "$WORK/last_query"
            cat "$WORK/processlist"
            ;;
    esac
}

fresh() {
    rm -f "$WORK"/polls "$WORK"/kills "$WORK"/fail_polls "$WORK"/marker "$WORK"/last_query
    : > "$WORK/processlist"
}

# Waits (bounded) until there have been at least N polls
wait_polls() { # <n>
    local i=0
    while [ "$(cat "$WORK/polls" 2>/dev/null | wc -l)" -lt "$1" ]; do
        i=$((i + 1))
        [ "$i" -lt 500 ] || fail "only $(cat "$WORK/polls" 2>/dev/null | wc -l) polls"
        sleep 0.01
    done
}

test_kills_only_queries_past_the_limit_from_the_user() {
    fresh
    printf '41\t3700\n' > "$WORK/processlist"
    start_watchdog h 3306 petl pw 3600 "$WORK/marker"
    wait_polls 2
    stop_watchdog
    assert_equals "41 h:3306 petl" "$(sort -u "$WORK/kills")"
    local q
    q=$(cat "$WORK/last_query")
    assert_contains "$q" "user = 'petl'"
    assert_contains "$q" "command = 'Query'"
    assert_contains "$q" "time >= 3600"
    assert_contains "$q" "id <> CONNECTION_ID()"
}

test_quotes_in_the_user_are_escaped() {
    fresh
    start_watchdog h 3306 "o'neil" pw 60 "$WORK/marker"
    wait_polls 1
    stop_watchdog
    assert_contains "$(cat "$WORK/last_query")" "user = 'o''neil'"
}

test_writes_the_marker_with_seconds() {
    fresh
    printf '41\t3700\n' > "$WORK/processlist"
    start_watchdog h 3306 petl pw 3600 "$WORK/marker"
    wait_polls 2
    stop_watchdog
    assert_equals "seconds=3700" "$(cat "$WORK/marker")"
}

test_nothing_past_the_limit_writes_no_marker() {
    fresh
    start_watchdog h 3306 petl pw 3600 "$WORK/marker"
    wait_polls 3
    stop_watchdog
    [ ! -e "$WORK/marker" ] || fail "marker written"
    [ ! -e "$WORK/kills" ] || fail "something killed"
}

test_failed_read_does_not_stop_it() {
    fresh
    printf '1\n2\n' > "$WORK/fail_polls"
    printf '41\t3700\n' > "$WORK/processlist"
    start_watchdog h 3306 petl pw 3600 "$WORK/marker"
    wait_polls 4
    stop_watchdog
    assert_contains "$(cat "$WORK/kills")" "41 h:3306 petl"
}

test_stop_watchdog_ends_it() {
    fresh
    start_watchdog h 3306 petl pw 3600 "$WORK/marker"
    wait_polls 1
    local pid=$WATCHDOG_PID
    stop_watchdog
    ! kill -0 "$pid" 2>/dev/null || fail "watchdog $pid still running"
    assert_equals "" "$WATCHDOG_PID"
    stop_watchdog
}

test_ends_when_its_run_is_killed_and_does_not_hold_the_lock() {
    fresh
    : > "$WORK/lock"
    (
        exec {RUN_LOCK_FD}>> "$WORK/lock"
        flock -n "$RUN_LOCK_FD"
        start_watchdog h 3306 petl pw 3600 "$WORK/marker"
        echo "$WATCHDOG_PID" > "$WORK/wpid"
        exec sleep 30
    ) &
    local run=$! i=0 pid
    while [ ! -s "$WORK/wpid" ]; do sleep 0.01; done
    pid=$(cat "$WORK/wpid")
    kill -9 "$run"
    wait "$run" 2>/dev/null || true
    while kill -0 "$pid" 2>/dev/null; do
        i=$((i + 1))
        [ "$i" -lt 300 ] || { kill "$pid"; fail "watchdog $pid still running after its run was killed"; }
        sleep 0.01
    done
    flock -n "$WORK/lock" true || fail "the lock is still held"
}

run_tests
