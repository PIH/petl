#!/usr/bin/env bash
# Tests for lib/results.sh. Run: tools/compare-engines/test/test-results.sh
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/results.sh
. "$REPO_ROOT/lib/results.sh"

T=$'\t'
WORK=$(mktemp -d)

# digest <label> <status> <rows> <checksum> <columns_checksum> <ms_first> <ms_total> [error]: one result line
digest() { printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$@" "${8:-}"; }

test_durations_are_written_in_hours_minutes_and_seconds() {
    assert_equals "45 s" "$(human_seconds 45)"
    assert_equals "2m 39s" "$(human_seconds 159)"
    assert_equals "1h 00m 00s" "$(human_seconds 3600)"
    assert_equals "9h 02m 20s" "$(human_seconds 32540)"
    assert_equals "0.1 s" "$(human_ms 130)"
    assert_equals "2.1 s" "$(human_ms 2070)"
    assert_equals "12m 44s" "$(human_ms 763993)"
    assert_equals "" "$(human_ms '')"
}

test_extract_keeps_only_marker_lines() {
    printf '%s\n' \
        "2026-12-11 10:00:00 INFO  org.pih.petl.Foo - starting up" \
        "2026-12-11 10:00:01 INFO  org.pih.petl.job.SqlExtractDigestJob - PETL-EXTRACT-DIGEST${T}zeta${T}ok${T}5${T}aa${T}bb${T}1${T}2${T}" \
        "2026-12-11 10:00:02 INFO  org.pih.petl.job.SqlExtractDigestJob - PETL-EXTRACT-DIGEST${T}alpha${T}error${T}${T}${T}${T}${T}3${T}boom" \
        "unrelated line" > "$WORK/log"
    local out
    out=$(extract_results < "$WORK/log")
    assert_equals "alpha${T}error${T}${T}${T}${T}${T}3${T}boom"$'\n'"zeta${T}ok${T}5${T}aa${T}bb${T}1${T}2${T}" "$out"
}

test_extract_writes_statement_lines_sorted_to_the_given_file() {
    local P="2026-12-13 10:00:00 INFO  org.pih.petl.job.SqlExtractDigestJob - "
    printf '%s\n' \
        "${P}PETL-STATEMENT-DIGEST${T}zeta${T}2${T}40${T}select * from t" \
        "${P}PETL-STATEMENT-DIGEST${T}zeta${T}10${T}5${T}drop table t" \
        "${P}PETL-STATEMENT-DIGEST${T}zeta${T}1${T}900${T}create temporary table t (id int)" \
        "${P}PETL-STATEMENT-DIGEST${T}alpha${T}1${T}3${T}select 1" \
        "${P}PETL-EXTRACT-DIGEST${T}zeta${T}ok${T}5${T}aa${T}bb${T}1${T}2${T}${T}945" > "$WORK/log"
    local out
    out=$(extract_results "$WORK/statements" < "$WORK/log")
    assert_equals "zeta${T}ok${T}5${T}aa${T}bb${T}1${T}2${T}${T}945" "$out"
    assert_equals "alpha${T}1${T}3${T}select 1"$'\n'"zeta${T}1${T}900${T}create temporary table t (id int)"$'\n'"zeta${T}2${T}40${T}select * from t"$'\n'"zeta${T}10${T}5${T}drop table t" "$(cat "$WORK/statements")"
    [ ! -e "$WORK/statements.unsorted" ] || fail "statements.unsorted left behind"
    # without a file, statement lines are dropped
    assert_equals "zeta${T}ok${T}5${T}aa${T}bb${T}1${T}2${T}${T}945" "$(extract_results < "$WORK/log")"
}

test_compare_statements_puts_the_biggest_difference_first() {
    printf '%s\n' "j${T}1${T}100${T}create t" "j${T}2${T}50${T}update t" "j${T}3${T}7${T}select" "k${T}1${T}5${T}only in a" > "$WORK/sa"
    printf '%s\n' "j${T}1${T}90${T}create t" "j${T}2${T}950${T}update t" "j${T}3${T}7${T}select" "k${T}2${T}30${T}only in b" > "$WORK/sb"
    local out
    out=$(compare_statements "$WORK/sa" "$WORK/sb")
    assert_equals "j${T}2${T}50${T}950${T}900${T}update t"$'\n'"k${T}2${T}${T}30${T}30${T}only in b"$'\n'"j${T}1${T}100${T}90${T}-10${T}create t"$'\n'"k${T}1${T}5${T}${T}-5${T}only in a"$'\n'"j${T}3${T}7${T}7${T}0${T}select" "$out"
}

test_compare_statements_can_keep_both_texts() {
    printf '%s\n' "j${T}1${T}100${T}select a" > "$WORK/sa"
    printf '%s\n' "j${T}1${T}90${T}select b" > "$WORK/sb"
    assert_equals "j${T}1${T}100${T}90${T}-10${T}select a${T}select b" "$(compare_statements "$WORK/sa" "$WORK/sb" --both-texts)"
}

test_missing_and_timeout_statuses() {
    { digest j1 ok 10 c1 k1 5 100; digest j2 missing; digest j3 timeout; digest j4 ok 10 c1 k1 5 100; digest j5 timeout; } > "$WORK/a"
    { digest j1 missing; digest j2 ok 10 c1 k1 5 100; digest j3 ok 10 c1 k1 5 100; digest j4 timeout; digest j5 timeout; } > "$WORK/b"
    local out status=0
    out=$(compare_results "$WORK/a" "$WORK/b") || status=$?
    assert_equals 1 "$status"
    assert_equals "j1 missing:b
j2 missing:a
j3 timeout:a
j4 timeout:b
j5 timeout:both" "$(awk -F '\t' '{ print $1, $8 }' <<< "$out")"
}

test_same() {
    digest j ok 10 c1 k1 5 100 > "$WORK/a"; digest j ok 10 c1 k1 6 110 > "$WORK/b"
    local out; out=$(compare_results "$WORK/a" "$WORK/b")
    assert_equals "j${T}10${T}10${T}c1${T}c1${T}100${T}110${T}same" "$out"
}

test_differs_on_checksum() {
    digest j ok 10 c1 k1 5 100 > "$WORK/a"; digest j ok 10 c2 k1 5 100 > "$WORK/b"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b" || true)" "${T}differs"
    digest j ok 11 c1 k1 5 100 > "$WORK/b"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b" || true)" "${T}differs"
}

test_error_on_one_side() {
    digest j ok 10 c1 k1 5 100 > "$WORK/a"; digest j error "" "" "" "" 3 boom > "$WORK/b"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b" || true)" "${T}error:b"
    assert_contains "$(compare_results "$WORK/b" "$WORK/a" || true)" "${T}error:a"
    assert_contains "$(compare_results "$WORK/b" "$WORK/b" || true)" "${T}error:both"
}

test_only_in_one() {
    digest j1 ok 1 c k 1 1 > "$WORK/a"; digest j2 ok 1 c k 1 1 > "$WORK/b"
    local out; out=$(compare_results "$WORK/a" "$WORK/b" || true)
    assert_contains "$out" "j1${T}1${T}${T}c${T}${T}1${T}${T}only-a"
    assert_contains "$out" "j2${T}${T}1${T}${T}c${T}${T}1${T}only-b"
}

test_slower_needs_factor_and_minimum() {
    digest j ok 1 c k 1 600 > "$WORK/a"; digest j ok 1 c k 1 1500 > "$WORK/b"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b")" "${T}slower"
    assert_contains "$(compare_results "$WORK/b" "$WORK/a")" "${T}faster"
    digest j ok 1 c k 1 100 > "$WORK/a"; digest j ok 1 c k 1 900 > "$WORK/b"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b")" "${T}same"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b" --slow-min-ms=500)" "${T}slower"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b" --slow-min-ms=500 --slow-factor=10)" "${T}same"
}

test_slower_uses_the_whole_extract_time_when_logged() {
    # the query takes the same time on both; B's context statements (temporary tables) take longer
    printf 'j\tok\t1\tc\tk\t1\t100\t\t600\n' > "$WORK/a"; printf 'j\tok\t1\tc\tk\t1\t100\t\t1500\n' > "$WORK/b"
    assert_equals "j${T}1${T}1${T}c${T}c${T}600${T}1500${T}slower" "$(compare_results "$WORK/a" "$WORK/b")"
    # from a PETL that doesn't log it, the query's time is used
    digest j ok 1 c k 1 600 > "$WORK/a"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b")" "${T}600${T}1500${T}slower"
}

test_skipped_on_both_is_same() {
    digest j skipped "" "" "" "" "" > "$WORK/a"; cp "$WORK/a" "$WORK/b"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b")" "${T}same"
}

test_columns_differ_flag() {
    digest j ok 10 c1 k1 5 100 > "$WORK/a"; digest j ok 10 c1 k2 5 100 > "$WORK/b"
    assert_contains "$(compare_results "$WORK/a" "$WORK/b")" "${T}same,columns-differ"
}

test_exit_status() {
    digest j ok 10 c1 k1 5 100 > "$WORK/a"
    compare_results "$WORK/a" "$WORK/a" > /dev/null || fail "same should exit 0"
    digest j ok 10 c2 k1 5 100 > "$WORK/b"
    ! compare_results "$WORK/a" "$WORK/b" > /dev/null || fail "differs should exit 1"
    digest j ok 10 c1 k1 5 5000 > "$WORK/b"
    compare_results "$WORK/a" "$WORK/b" > /dev/null || fail "slower should exit 0"
    : > "$WORK/b"
    ! compare_results "$WORK/a" "$WORK/b" > /dev/null || fail "only-a should exit 1"
}

test_empty_first_file() {
    : > "$WORK/a"; digest j ok 1 c k 1 1 > "$WORK/b"
    assert_equals "j${T}${T}1${T}${T}c${T}${T}1${T}only-b" "$(compare_results "$WORK/a" "$WORK/b" || true)"
}


test_scan_passes_everything_and_writes_clean_job_lines() {
    local out
    out=$(printf '%s\n' \
        "INFO other: 12345" \
        "INFO  JobExecutionTask - Started job a.yml" \
        "WARN  JobExecutionTask - Failed after 1s: For input string: \"Jean\"" \
        "WARN  JobExecutionTask - Failed after 1s: Duplicate entry 'Jean' for key - caused by X: bad \"Marie\" (12)" \
        "PETL execution completed successfully" | scan_petl_output "$WORK/flag" "$WORK/jobs")
    assert_equals 5 "$(wc -l <<<"$out")"
    assert_equals yes "$(cat "$WORK/flag")"
    assert_equals 3 "$(wc -l < "$WORK/jobs")"
    assert_not_contains "$(cat "$WORK/jobs")" "Jean"
    assert_not_contains "$(cat "$WORK/jobs")" "Marie"
    assert_contains "$(cat "$WORK/jobs")" 'For input string: ?'
    assert_contains "$(cat "$WORK/jobs")" "Duplicate entry ? - caused by X: bad ?"
    assert_not_contains "$(cat "$WORK/jobs")" "12345"
    rm -f "$WORK/flag"
}

test_scan_without_success_line_makes_no_flag_but_an_empty_jobs_file() {
    rm -f "$WORK/flag"
    echo "INFO nothing" | scan_petl_output "$WORK/flag" "$WORK/jobs2" > /dev/null
    [ ! -e "$WORK/flag" ] || fail "flag made"
    [ -f "$WORK/jobs2" ] && [ ! -s "$WORK/jobs2" ] || fail "jobs file should exist and be empty"
}

test_jobs_log_tail_shows_ten_lines() {
    seq 1 15 | sed 's/^/line /' > "$WORK/tail"
    local out
    out=$(show_jobs_log_tail "$WORK/tail" 2>&1)
    assert_contains "$out" "line 15"
    assert_contains "$out" "line 6"
    assert_not_contains "$out" "line 5"
    : > "$WORK/empty"
    assert_equals "" "$(show_jobs_log_tail "$WORK/empty" 2>&1)"
}

run_tests
