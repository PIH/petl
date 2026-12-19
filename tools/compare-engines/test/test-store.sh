#!/usr/bin/env bash
# Tests for lib/store.sh: data ids, servers, runs and job results. Run: tools/compare-engines/test/test-store.sh
# mysql_query and docker are replaced by functions here: nothing is run.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"
# shellcheck source=../lib/run.sh
. "$REPO_ROOT/lib/run.sh"
# shellcheck source=../lib/store.sh
. "$REPO_ROOT/lib/store.sh"

WORK=$(mktemp -d)
SITE="$WORK/site"
ID=0123456789abcdef0123456789abcdef

# The server's answers: counts from STUB_COUNTS, version 8.4.3, two variables
mysql_query() {
    case "$5" in
        *@@version*) echo "8.4.3" ;;
        *"SHOW GLOBAL VARIABLES"*) printf 'max_connections\t151\ninnodb_buffer_pool_size\t134217728\n' ;;
        *"count(*)"*) printf '%s\n' "${STUB_COUNTS:-10	20	30}" ;;
    esac
}
docker() {
    case "$*" in
        *"{{.HostConfig.NanoCpus}}"*) echo "2000000000 4294967296" ;;
        *) return 0 ;;
    esac
}

fresh() { rm -rf "$SITE"; mkdir -p "$SITE"; }

# Writes a result file under jobs/<job>/<folder>/ with the given key=value lines
put_result() { # <job> <folder> <key=value>...
    local job=$1 folder=$2
    shift 2
    mkdir -p "$SITE/jobs/$job/$folder"
    printf '%s\n' "$@" > "$SITE/jobs/$job/$folder/result"
}
match() { # <folder> <key=value>... : a result for t1; the given lines come first, so they win
    local folder=$1
    shift
    put_result t1 "$folder" "$@" "job=t1" "data=$ID" "sql=aaaaaaaaaaaa" "server=c1@8.4.3" "digest_format=ffffffffffff" "status=ok"
}

test_data_id_must_be_safe() {
    valid_data_id "$ID" || fail "md5 refused"
    valid_data_id "backup_2026-12-19.v1" || fail "dots, dashes and underscores refused"
    ! valid_data_id "" || fail "empty accepted"
    ! valid_data_id "a/b" || fail "slash accepted"
    ! valid_data_id "../x" || fail "dot-dot path accepted"
    ! valid_data_id "a b" || fail "space accepted"
    ! valid_data_id "$(printf 'a%.0s' {1..65})" || fail "65 characters accepted"
}

test_ensure_data_records_counts_once() {
    fresh
    ensure_data "$SITE" "$ID" h 3306 u p
    local facts
    facts=$(cat "$SITE/data/$ID.facts")
    assert_contains "$facts" "id=$ID"
    assert_contains "$facts" "person=10"
    assert_contains "$facts" "encounter=20"
    assert_contains "$facts" "obs=30"
    assert_contains "$facts" "first_seen="
    ensure_data "$SITE" "$ID" h 3306 u p
    assert_equals "$facts" "$(cat "$SITE/data/$ID.facts")"
}

test_same_id_with_other_counts_fails() {
    fresh
    ensure_data "$SITE" "$ID" h 3306 u p
    local out status=0
    out=$(STUB_COUNTS="10	20	31" ensure_data "$SITE" "$ID" h 3307 u p 2>&1) || status=$?
    [ "$status" -ne 0 ] || fail "expected a failure"
    assert_contains "$out" "$ID"
    assert_contains "$out" "h:3307"
}

test_server_key_has_container_and_engine_version() {
    assert_equals "haiti_hiv_mysql84@8.4.3" "$(server_key "127.0.0.1:23315:haiti_hiv_mysql84" 8.4.3)"
    assert_equals "127.0.0.1-3306@5.6.51" "$(server_key "127.0.0.1:3306" 5.6.51)"
    assert_equals "127.0.0.1-3306-5.6.51" "$(server_slug "127.0.0.1-3306@5.6.51")"
}

test_record_server_writes_facts_and_variables() {
    fresh
    record_server "$SITE" r1 "h:3306:c1" h 3306 c1 u p
    assert_equals "c1@8.4.3" "$SERVER_KEY"
    local facts
    facts=$(cat "$SITE/runs/r1/c1-8.4.3.facts")
    assert_contains "$facts" "server=c1@8.4.3"
    assert_contains "$facts" "engine=8.4.3"
    assert_contains "$facts" "cpus="
    assert_contains "$facts" "memory_total_kb="
    assert_contains "$facts" "container_cpus=2000000000"
    assert_contains "$facts" "container_memory=4294967296"
    assert_contains "$(cat "$SITE/runs/r1/c1-8.4.3-variables.tsv")" "max_connections	151"
}

test_new_run_id_has_time_machine_and_pid() {
    local id
    id=$(new_run_id)
    [[ "$id" =~ ^[0-9]{8}-[0-9]{6}-[0-9a-f]{8}-[0-9]+$ ]] || fail "bad run id '$id'"
}

test_result_folder_appears_only_complete() {
    fresh
    echo "status=ok" > "$WORK/result"
    echo "1	5	select" > "$WORK/statements"
    echo "log" > "$WORK/log"
    write_job_result "$SITE" t1 r1-c1 "$WORK/result" "$WORK/statements" "$WORK/log"
    assert_equals "status=ok" "$(cat "$SITE/jobs/t1/r1-c1/result")"
    assert_equals "log" "$(cat "$SITE/jobs/t1/r1-c1/job.log")"
    [ -f "$SITE/jobs/t1/r1-c1/statements.tsv" ] || fail "no statements.tsv"
    local status=0
    ( mv() { return 1; }; write_job_result "$SITE" t1 r2-c1 "$WORK/result" "$WORK/statements" "$WORK/log" ) 2>/dev/null || status=$?
    [ "$status" -ne 0 ] || fail "a failed rename should fail"
    [ ! -e "$SITE/jobs/t1/r2-c1" ] || fail "a half-written folder is there"
}

test_result_folder_is_never_written_into_an_existing_one() {
    fresh
    echo "status=ok" > "$WORK/result"
    : > "$WORK/statements"
    : > "$WORK/log"
    write_job_result "$SITE" t1 r1-c1 "$WORK/result" "$WORK/statements" "$WORK/log"
    echo "status=error" > "$WORK/result"
    local status=0
    write_job_result "$SITE" t1 r1-c1 "$WORK/result" "$WORK/statements" "$WORK/log" 2>/dev/null || status=$?
    [ "$status" -ne 0 ] || fail "writing over a result should fail"
    assert_equals "status=ok" "$(cat "$SITE/jobs/t1/r1-c1/result")"
    assert_equals "" "$(ls -A "$SITE/jobs/t1/r1-c1" | grep tmp)"
    [ ! -e "$SITE/jobs/t1/r1-c1.tmp" ] || fail "tmp left"
}

test_find_result_matches_all_four() {
    fresh
    match r1-c1
    assert_equals "$SITE/jobs/t1/r1-c1" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c1@8.4.3 ffffffffffff)"
}

test_find_result_needs_data_to_match() {
    fresh
    match r1-c1
    assert_equals "" "$(find_result "$SITE" t1 other aaaaaaaaaaaa c1@8.4.3 ffffffffffff)"
}

test_find_result_needs_sql_to_match() {
    fresh
    match r1-c1
    assert_equals "" "$(find_result "$SITE" t1 "$ID" bbbbbbbbbbbb c1@8.4.3 ffffffffffff)"
}

test_find_result_needs_server_to_match() {
    fresh
    match r1-c1
    assert_equals "" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c2@8.4.3 ffffffffffff)"
}

test_find_result_needs_format_to_match() {
    fresh
    match r1-c1
    assert_equals "" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c1@8.4.3 eeeeeeeeeeee)"
}

test_find_result_ignores_folders_still_being_written() {
    fresh
    match r1-c1.tmp
    assert_equals "" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c1@8.4.3 ffffffffffff)"
}

test_find_result_takes_the_newest() {
    fresh
    match 20261218-100000-abcdef01-1-c1
    match 20261219-100000-abcdef01-1-c1
    match 20261217-100000-abcdef01-1-c1
    assert_equals "$SITE/jobs/t1/20261219-100000-abcdef01-1-c1" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c1@8.4.3 ffffffffffff)"
}

test_shorter_timeout_is_not_reused_for_a_longer_limit() {
    fresh
    match r1-c1 status=timeout timeout_limit_s=600
    assert_equals "" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c1@8.4.3 ffffffffffff 3600)"
    assert_equals "$SITE/jobs/t1/r1-c1" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c1@8.4.3 ffffffffffff 600)"
    assert_equals "$SITE/jobs/t1/r1-c1" "$(find_result "$SITE" t1 "$ID" aaaaaaaaaaaa c1@8.4.3 ffffffffffff 300)"
}

run_tests
