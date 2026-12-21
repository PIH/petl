#!/usr/bin/env bash
# Tests for lib/versions.sh: a job's files, its SQL version, and the digest format.
# Run: tools/compare-engines/test/test-versions.sh
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"
# shellcheck source=../lib/versions.sh
. "$REPO_ROOT/lib/versions.sh"

WORK=$(mktemp -d)
JOBS="$WORK/jobs"

# A jobs directory like zl-etl's: the setup job lists two scripts, the import template (CRLF, as zl-etl's
# is) names the query and context, and two extraction queries
make_jobs() {
    rm -rf "$JOBS" "$WORK/site"
    mkdir -p "$JOBS/sql/utils" "$JOBS/sql/extractions"
    printf '%s\n' 'type: "job-pipeline"' 'configuration:' '  jobs:' '    - type: "sql-execution"' \
        '      configuration:' '        scripts:' '          - "sql/utils/create_functions.sql"' \
        '    - type: "sql-execution"' '      configuration:' '        scripts:' '          - "sql/utils/create_views.sql"' \
        > "$JOBS/create-source-views-and-functions.yml"
    printf '%s\r\n' 'type: "sqlserver-bulk-import"' 'configuration:' '  extract:' \
        '    datasource: "openmrs-${siteName}.yml"' '    query:  "sql/extractions/${tableName}.sql"' \
        '    context: "sql/utils/context.sql"' '  load:' '    table: "${tableName}"' \
        > "$JOBS/import-to-table-partition.yml"
    echo "create function f" > "$JOBS/sql/utils/create_functions.sql"
    echo "create view v" > "$JOBS/sql/utils/create_views.sql"
    echo "set @x = 1" > "$JOBS/sql/utils/context.sql"
    echo "select 1" > "$JOBS/sql/extractions/t1.sql"
    echo "select 2" > "$JOBS/sql/extractions/t2.sql"
}

test_job_files_are_setup_scripts_then_context_then_query() {
    make_jobs
    assert_equals "sql/utils/create_functions.sql
sql/utils/create_views.sql
sql/utils/context.sql
sql/extractions/t1.sql" "$(etl_job_files "$JOBS" zl-etl t1)"
}

test_changing_one_jobs_query_changes_only_its_version() {
    make_jobs
    local t1 t2
    t1=$(job_sql_version "$JOBS" zl-etl t1)
    t2=$(job_sql_version "$JOBS" zl-etl t2)
    echo "select 1 from dual" > "$JOBS/sql/extractions/t1.sql"
    [ "$(job_sql_version "$JOBS" zl-etl t1)" != "$t1" ] || fail "t1's version did not change"
    assert_equals "$t2" "$(job_sql_version "$JOBS" zl-etl t2)"
}

test_changing_a_setup_script_changes_every_version() {
    make_jobs
    local t1 t2
    t1=$(job_sql_version "$JOBS" zl-etl t1)
    t2=$(job_sql_version "$JOBS" zl-etl t2)
    echo "create function g" > "$JOBS/sql/utils/create_functions.sql"
    [ "$(job_sql_version "$JOBS" zl-etl t1)" != "$t1" ] || fail "t1's version did not change"
    [ "$(job_sql_version "$JOBS" zl-etl t2)" != "$t2" ] || fail "t2's version did not change"
}

test_version_is_12_hex_and_stable() {
    make_jobs
    local v
    v=$(job_sql_version "$JOBS" zl-etl t1)
    [[ "$v" =~ ^[0-9a-f]{12}$ ]] || fail "bad version '$v'"
    assert_equals "$v" "$(job_sql_version "$JOBS" zl-etl t1)"
}

test_missing_listed_file_fails_naming_it() {
    make_jobs
    rm "$JOBS/sql/utils/create_views.sql"
    local out status=0
    out=$(job_sql_version "$JOBS" zl-etl t1 2>&1) || status=$?
    [ "$status" -ne 0 ] || fail "expected a failure"
    assert_contains "$out" "sql/utils/create_views.sql"
}

test_save_sql_version_records_files_and_each_ref_once() {
    make_jobs
    local v dir
    v=$(job_sql_version "$JOBS" zl-etl t1)
    save_sql_version "$WORK/site" "$JOBS" zl-etl t1 "$v" main c1
    save_sql_version "$WORK/site" "$JOBS" zl-etl t1 "$v" main c1
    save_sql_version "$WORK/site" "$JOBS" zl-etl t1 "$v" 1.34.0 c0
    dir="$WORK/site/sql/t1/$v"
    assert_equals "job=t1" "$(grep '^job=' "$dir/facts")"
    assert_equals 4 "$(grep -c '^file=' "$dir/facts")"
    assert_contains "$(cat "$dir/facts")" "file=sql/extractions/t1.sql $(sha256sum < "$JOBS/sql/extractions/t1.sql" | cut -d ' ' -f 1)"
    assert_equals "seen=main c1
seen=1.34.0 c0" "$(grep '^seen=' "$dir/facts")"
    assert_equals "select 1" "$(cat "$dir/files/sql/extractions/t1.sql")"
}

test_digest_format_changes_only_with_digest_classes() {
    local petl="$WORK/petl" d="$WORK/petl/src/main/java/org/pih/petl/job" f
    rm -rf "$petl"
    mkdir -p "$d"
    echo "class ResultSetDigest" > "$d/ResultSetDigest.java"
    echo "class SqlExtractDigestJob" > "$d/SqlExtractDigestJob.java"
    echo "class Other" > "$d/Other.java"
    f=$(digest_format_of "$petl")
    [[ "$f" =~ ^[0-9a-f]{12}$ ]] || fail "bad format '$f'"
    echo "class Other2" > "$d/Other.java"
    assert_equals "$f" "$(digest_format_of "$petl")"
    echo "class ResultSetDigest2" > "$d/ResultSetDigest.java"
    [ "$(digest_format_of "$petl")" != "$f" ] || fail "format did not change"
}

run_tests
