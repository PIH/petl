#!/usr/bin/env bash
# Tests for lib/select.sh: diff two sides (a ref on a server) from stored results.
# Run: tools/compare-engines/test/test-select.sh. Nothing is run: the store is filled with write_job_result.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"
# shellcheck source=../lib/versions.sh
. "$REPO_ROOT/lib/versions.sh"
# shellcheck source=../lib/results.sh
. "$REPO_ROOT/lib/results.sh"
# shellcheck source=../lib/run.sh
. "$REPO_ROOT/lib/run.sh"
# shellcheck source=../lib/store.sh
. "$REPO_ROOT/lib/store.sh"
# shellcheck source=../lib/runcmd.sh
. "$REPO_ROOT/lib/runcmd.sh"
# shellcheck source=../lib/select.sh
. "$REPO_ROOT/lib/select.sh"

T=$'\t'
WORK=$(mktemp -d)
export COMPARE_ENGINES_HOME="$WORK/home"
SITE="$COMPARE_ENGINES_HOME/results/zl-etl/zl-central"
ID=0123456789abcdef0123456789abcdef

# A build of zl-etl <ref> whose t1 query is <t1 query>, with the given jobs in its load template
fake_build() { # <ref> <t1 query> <jobs>...
    local ref=$1 q=$2 dir="$COMPARE_ENGINES_HOME/builds/zl-etl/$1" j
    shift 2
    mkdir -p "$dir/jobs/sql/utils" "$dir/jobs/sql/extractions"
    printf '%s\n' '        scripts:' '          - "sql/utils/create_functions.sql"' > "$dir/jobs/create-source-views-and-functions.yml"
    printf '%s\n' '    query:  "sql/extractions/${tableName}.sql"' '    context: "sql/utils/context.sql"' > "$dir/jobs/import-to-table-partition.yml"
    echo "create function f" > "$dir/jobs/sql/utils/create_functions.sql"
    echo "set @x = 1" > "$dir/jobs/sql/utils/context.sql"
    printf '%s\n' 'configuration:' '  iterations:' > "$dir/jobs/load-common-data-from-openmrs.yml"
    for j in "$@"; do
        echo "    - tableName: \"$j\"" >> "$dir/jobs/load-common-data-from-openmrs.yml"
        echo "select '$j'" > "$dir/jobs/sql/extractions/$j.sql"
    done
    echo "$q" > "$dir/jobs/sql/extractions/t1.sql"
    printf 'ETL_REF=%s\nETL_COMMIT=c-%s\nDIGEST_FORMAT=ffffffffffff\n' "$ref" "$ref" > "$dir.env"
}

fresh() {
    rm -rf "$COMPARE_ENGINES_HOME"
    fake_build old "select 1" t1 t2
    fake_build new "select 1 from dual" t1 t2 t3
    load_site zl-etl zl-central
}

# Stores a result of <job> as <ref>'s SQL on <server key>: store <ref> <job> <server key> <status> [<data>] [<rows>] [<statement text>] [<folder>]
store() {
    local ref=$1 job=$2 key=$3 status=$4 data=${5:-$ID} rows=${6:-10} text=${7:-select ?} folder=${8:-r1-$3}
    local v
    v=$(job_sql_version "$COMPARE_ENGINES_HOME/builds/zl-etl/$ref/jobs" zl-etl "$job")
    printf '%s\n' "status=$status" "job=$job" "sql=$v" "data=$data" "server=$key" "digest_format=ffffffffffff" "rows=$rows" \
        "checksum=abc" "columns_checksum=cols" "ms=100" "ms_to_first_row=5" "error=" > "$WORK/result"
    printf '%s\t1\t100\t%s\n' "$job" "$text" > "$WORK/statements"
    : > "$WORK/log"
    write_job_result "$SITE" "$job" "$folder-$v" "$WORK/result" "$WORK/statements" "$WORK/log"
}

diff_out() { # <a> <b>: runs the diff; prints its compare.tsv as "job status" lines
    store_diff zl-etl zl-central --a="$1" --b="$2" --data-id=$ID > "$WORK/out" 2>&1 || true
    awk -F '\t' '{ print $1, $8 }' "$(ls -d "$SITE"/diffs/*/ | head -n 1)compare.tsv"
}

test_ref_side_uses_a_result_recorded_under_another_ref_for_identical_sql() {
    fresh
    # t2 is the same SQL in old and new; its result on m84 was stored by a run of old only
    store old t2 m56@5.6.51 ok
    store old t2 m84@8.4.3 ok
    assert_contains "$(diff_out ref=old,server=m56 ref=new,server=m84)" "t2 same"
}

test_missing_and_timeout_statuses_and_progress_line() {
    fresh
    store old t1 m56@5.6.51 ok
    store old t2 m56@5.6.51 timeout
    store old t2 m84@8.4.3 ok
    local out
    out=$(diff_out ref=old,server=m56 ref=old,server=m84)
    assert_contains "$out" "t1 missing:b"
    assert_contains "$out" "t2 timeout:a"
    assert_contains "$(cat "$WORK/out")" "0 of 2 compared, 1 timeout, 1 missing"
    assert_contains "$(cat "$SITE"/diffs/*/summary.txt)" "0 of 2 compared, 1 timeout, 1 missing"
}

test_job_in_one_ref_only_is_only_b() {
    fresh
    store old t1 m56@5.6.51 ok
    store old t2 m56@5.6.51 ok
    store new t1 m56@5.6.51 ok
    store new t3 m56@5.6.51 ok
    local out
    out=$(diff_out ref=old,server=m56 ref=new,server=m56)
    assert_contains "$out" "t3 only-b"
    assert_contains "$(cat "$WORK/out")" "2 of 3 compared, 0 timeout, 0 missing"
}

test_statements_compare_uses_each_sides_own_text() {
    fresh
    store old t1 m56@5.6.51 ok "$ID" 10 "select old"
    store new t1 m56@5.6.51 ok "$ID" 10 "select new"
    diff_out ref=old,server=m56 ref=new,server=m56 > /dev/null
    assert_contains "$(cat "$SITE"/diffs/*/statements-compare.tsv)" "t1${T}1${T}100${T}100${T}0${T}select old${T}select new"
}

test_results_on_other_data_are_not_used() {
    fresh
    store old t1 m56@5.6.51 ok other
    store old t1 m84@8.4.3 ok
    assert_contains "$(diff_out ref=old,server=m56 ref=old,server=m84)" "t1 missing:a"
}

test_newest_result_is_used() {
    fresh
    store old t1 m56@5.6.51 ok "$ID" 10 "select ?" 20261218-100000-aaaaaaaa-1-m56
    store old t1 m56@5.6.51 ok "$ID" 11 "select ?" 20261219-100000-aaaaaaaa-1-m56
    store old t1 m84@8.4.3 ok "$ID" 11
    assert_contains "$(diff_out ref=old,server=m56 ref=old,server=m84)" "t1 same"
}

test_server_given_as_host_and_port() {
    fresh
    store old t1 127.0.0.1-3306@5.6.51 ok
    store old t1 m84@8.4.3 ok
    assert_contains "$(diff_out ref=old,server=127.0.0.1:3306 ref=old,server=m84)" "t1 same"
}

test_side_without_a_build_fails() {
    fresh
    local out status=0
    out=$(store_diff zl-etl zl-central --a=ref=nope,server=m56 --b=ref=old,server=m84 --data-id=$ID 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "build nope first"
}

test_data_id_is_required() {
    fresh
    local status=0
    store_diff zl-etl zl-central --a=ref=old,server=m56 --b=ref=old,server=m84 > /dev/null 2>&1 || status=$?
    assert_equals 2 "$status"
}

test_diff_command_takes_sides() {
    fresh
    store old t1 m56@5.6.51 ok
    store old t1 m84@8.4.3 ok
    local out
    out=$(diff_command zl-etl zl-central --a=ref=old,server=m56 --b=ref=old,server=m84 --data-id=$ID 2>&1) || true
    assert_contains "$out" "1 of 2 compared, 0 timeout, 1 missing"
    [ -f "$SITE/diffs/old-m56-vs-old-m84/compare.tsv" ] || fail "no compare.tsv"
}

test_label_diff_still_works() {
    fresh
    local d
    for d in a b; do
        mkdir -p "$SITE/digests/$d"
        printf 't1\tok\t10\tabc\tcols\t5\t100\t\n' > "$SITE/digests/$d/digest.tsv"
        : > "$SITE/digests/$d/digest-statements.tsv"
        printf 'label=%s\ndata=person=1\n' "$d" > "$SITE/digests/$d/digest.info"
        : > "$SITE/digests/$d/variables.tsv"
        echo 5 > "$SITE/digests/$d/finished"
    done
    diff_command zl-etl zl-central a b > /dev/null 2>&1 || fail "label diff failed"
    assert_contains "$(cat "$SITE/diffs/a-vs-b/compare.tsv")" "same"
}

run_tests
