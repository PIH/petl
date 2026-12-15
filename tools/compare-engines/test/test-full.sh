#!/usr/bin/env bash
# Tests for lib/full.sh. Run: tools/compare-engines/test/test-full.sh
# docker is a stub: nothing is run. It records its arguments, answers a SQL Server start, a sqlcmd call
# (the checksum script or a query) and a full PETL run with fake log lines.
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
# shellcheck source=../lib/full.sh
. "$REPO_ROOT/lib/full.sh"

WORK=$(mktemp -d)
export COMPARE_ENGINES_HOME="$WORK/home"
export STUB_LOG="$WORK/stub.log"
mkdir -p "$WORK/bin"
export PATH="$WORK/bin:$PATH"
RESULTS="$COMPARE_ENGINES_HOME/results/zl-etl/zl-central/full/mysql-a-vs-localhost-3307"

cat > "$WORK/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "$STUB_LOG"
case "$1" in
    rm|stop|start|inspect) exit 0 ;;
    exec)
        # sqlcmd: the checksum script arrives on stdin, anything else is a query. Note the SA password
        # the environment carried.
        echo "$SQLCMDPASSWORD" > "$STUB_LOG.sapwd"
        cat > "$STUB_LOG.stdin"
        case "$*" in
            *-e\ SQLCMDPASSWORD*)
                if grep -q HASHBYTES "$STUB_LOG.stdin"; then
                    # side of this call: the number of sqlserver containers started so far
                    case "$*" in *sqlserver-a*) v=1 ;; *) v=2 ;; esac
                    printf '\nperson.person_id\tok\t10\t%s\tint\t\t\t\n\n' "$v"
                fi ;;
        esac
        exit 0 ;;
    run) ;;
    *) exit 0 ;;
esac
case "$*" in
    *mssql/server*) echo "$MSSQL_SA_PASSWORD" > "$STUB_LOG.sapwd-run"; echo "containerid" ;;
    *mysql:8.4*)
        case "$*" in *@@version*) echo "8.4.3" ;; *"SHOW GLOBAL VARIABLES"*) printf 'max_connections\t151\n' ;; esac ;;
    *)
        # a full PETL run: copy the mounted application.yml, print log lines
        n=$(grep -c ' zl-etl-full' "$STUB_LOG")
        for arg in "$@"; do
            case "$arg" in *:/home/petl/bin/config/application.yml:ro)
                cp "${arg%%:*}" "$STUB_LOG.cfg-$n"
                stat -c %a "${arg%%:*}" > "$STUB_LOG.mode-$n" ;;
            esac
        done
        echo "INFO some other log line with a value: 12345"
        echo "2026-12-11 INFO  JobExecutionTask - Started job a.yml"
        echo "    at some.stack.Trace(Foo.java:1)"
        echo "2026-12-11 INFO  JobExecutionTask - Succeeded in 3s"
        echo "2026-12-11 WARN  JobExecutionTask - Failed after 1s: Duplicate entry 'Jean' for key"
        echo "2026-12-11 WARN  JobExecutionTask - Failed after 1s: The duplicate key value is (Jean, 12)."
        echo '2026-12-11 WARN  JobExecutionTask - Failed after 1s: For input string: "Marie"'
        echo "2026-12-11 WARN  JobExecutionTask - Failed after 0.0s: PetlException: Error in statement 14 of 96 in sql/derivations/update_index_numbers.sql: select encounter_id, ROW_NUMBER() over (PARTITION by patient_id ... - caused by SQLServerException: Invalid object name 'prep_visit'. [SQL error code: 208, SQLState: S0002]"
        echo "2026-12-11 WARN  JobExecutionTask - Failed after 2s: PetlException: load failed - caused by SQLException: Duplicate entry 'Jean' for key 'PRIMARY'"
        [ -z "${STUB_FULL_FAIL:-}" ] || { echo "2026-12-11 ERROR JobExecutionTask - Failed after 1s: boom"; exit 1; }
        echo "PETL execution completed successfully"
        ;;
esac
STUB
cat > "$WORK/bin/git" <<'STUB'
#!/bin/sh
[ "$3" = rev-parse ] && echo "commit-of-$(basename "$2")"
exit 0
STUB
cat > "$WORK/bin/timeout" <<'STUB'
#!/bin/sh
echo "timeout $*" >> "$STUB_LOG.timeout"
[ -z "${STUB_TIMEOUT_CUT:-}" ] || exit 124
shift
exec "$@"
STUB
chmod +x "$WORK/bin/docker" "$WORK/bin/git" "$WORK/bin/timeout"

fresh_home() {
    rm -rf "$COMPARE_ENGINES_HOME" "$STUB_LOG" "$STUB_LOG".*
    mkdir -p "$COMPARE_ENGINES_HOME/src/petl" "$COMPARE_ENGINES_HOME/src/zl-etl"
    mkdir -p "$COMPARE_ENGINES_HOME/builds/zl-etl"
    printf 'ETL_REF=main\nETL_COMMIT=c1\nPETL_REF=master\nPETL_COMMIT=p1\nPETL_BASE_IMAGE=petl:uhm3175-aaaaaaaaaaaa\nFULL_IMAGE=zl-etl-full:uhm3175-bbbbbbbbbbbb\nDIGEST_IMAGE=zl-etl-digest:uhm3175-cccccccccccc\n' \
        > "$COMPARE_ENGINES_HOME/builds/zl-etl/main.env"
    echo 's3cret"pw' > "$WORK/pw"
    today_ymd() { echo 2026-12-11; }
    sleep() { :; }
}

run() { # <extra options>...
    full_command zl-etl zl-central --a=localhost:3306:mysql-a --b=localhost:3307 --password-file="$WORK/pw" "$@"
}

test_full_refuses_jobs() {
    fresh_home
    local out status=0
    out=$(run --jobs=t1 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "full: --jobs is for compare only"
    assert_not_contains "$(cat "$STUB_LOG" 2>/dev/null)" "docker run"
}

test_full_refuses_labels() {
    fresh_home
    local out status=0
    out=$(run --label-a=x 2>&1) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "full: --label-a and --label-b are for compare only"
}

test_full_uses_the_build_of_the_etl_ref() {
    fresh_home
    printf 'ETL_REF=1.34.0\nFULL_IMAGE=zl-etl-full:uhm3175-dddddddddddd\n' > "$COMPARE_ENGINES_HOME/builds/zl-etl/1.34.0.env"
    run --etl-ref=1.34.0 > /dev/null
    assert_contains "$(cat "$STUB_LOG")" "zl-etl-full:uhm3175-dddddddddddd"
    assert_not_contains "$(cat "$STUB_LOG")" "zl-etl-full:uhm3175-bbbbbbbbbbbb"
}

test_full_runs_one_side_at_a_time() {
    fresh_home
    run > /dev/null
    # the order of the main docker calls, after dropping the "rm -f" that comes right before each start
    # (it clears a leftover container)
    local order
    order=$(grep -E 'docker run -d|zl-etl-full|docker rm -f' "$STUB_LOG" \
        | awk '/run -d/ { s = ($0 ~ /sqlserver-a/) ? "start-a" : "start-b"; if (n > 0) n--; list[n++] = s; next }
               /zl-etl-full/ { list[n++] = "petl"; next }
               /rm -f/ { s = ($NF ~ /-a$/) ? "rm-a" : "rm-b"; list[n++] = s; next }
               END { for (i = 0; i < n; i++) printf "%s,", list[i] }')
    assert_equals "start-a,petl,rm-a,start-b,petl,rm-b," "$order"
    assert_equals "full-a full-b full-compared" "$(awk '{print $1}' "$RESULTS/state" | tr '\n' ' ' | sed 's/ $//')"
    assert_contains "$(grep 'mssql/server' "$STUB_LOG" | sed -n 1p)" "127.0.0.1:14331:1433"
    assert_contains "$(grep 'mssql/server' "$STUB_LOG" | sed -n 2p)" "127.0.0.1:14332:1433"
    assert_contains "$(grep 'mssql/server' "$STUB_LOG" | sed -n 1p)" "mcr.microsoft.com/mssql/server:2019-latest"
    # jobs from the conf, with {site} replaced, and the warehouse datasource under datasources.warehouse
    assert_contains "$(grep 'zl-etl-full' "$STUB_LOG" | sed -n 1p)" "zl-etl-full:uhm3175-bbbbbbbbbbbb create-partitions.yml refresh-zl-central.yml"
    local cfg
    cfg=$(cat "$STUB_LOG.cfg-1")
    assert_contains "$cfg" "  warehouse:"
    assert_contains "$cfg" 'port: "14331"'
    assert_contains "$cfg" 'user: "sa"'
    assert_contains "$cfg" '    zl-central:'
    assert_contains "$(cat "$STUB_LOG.cfg-2")" 'port: "14332"'
    assert_equals 600 "$(cat "$STUB_LOG.mode-1")"
    assert_contains "$(cat "$RESULTS/full-compare.tsv")" "person.person_id"
    assert_contains "$(cat "$RESULTS/full-compare.tsv")" "differs"
}

test_jobs_log_keeps_only_status_lines() {
    fresh_home
    run > /dev/null
    local log
    log=$(cat "$RESULTS/full-a-jobs.log")
    assert_contains "$log" "JobExecutionTask - Started job a.yml"
    assert_contains "$log" "JobExecutionTask - Succeeded in 3s"
    assert_not_contains "$log" "12345"
    assert_not_contains "$log" "stack"
    assert_not_contains "$log" "Jean"
    assert_not_contains "$log" ", 12"
    assert_contains "$log" "Failed after 1s: Duplicate entry ?"
    assert_contains "$log" "duplicate key value is ?"
    assert_equals 7 "$(wc -l < "$RESULTS/full-b-jobs.log")"
    assert_not_contains "$log" "Marie"
    assert_contains "$log" "For input string: ?"
    assert_contains "$log" "Failed after 0.0s: PetlException: Error in statement 14 of 96 in sql/derivations/update_index_numbers.sql: select encounter_id, ROW_NUMBER? - caused by SQLServerException: Invalid object name ?"
    assert_contains "$log" "Failed after 2s: PetlException: load failed - caused by SQLException: Duplicate entry ?"
    assert_equals 1 "$(wc -l < "$RESULTS/full-a-warehouse.tsv")"
}

test_sqlserver_removed_after_each_side() {
    fresh_home
    run > /dev/null
    assert_contains "$(grep "rm -f compare-engines-sqlserver-a" "$STUB_LOG")" "sqlserver-a"
    assert_contains "$(tail -n 1 "$STUB_LOG")" "rm -f compare-engines-sqlserver-b"
    # also removed when PETL fails: nothing left running, and the failed step is not recorded
    fresh_home
    local status=0
    STUB_FULL_FAIL=1 run > /dev/null 2>&1 || status=$?
    assert_equals 1 "$status"
    assert_contains "$(tail -n 1 "$STUB_LOG")" "rm -f compare-engines-sqlserver-a"
    [ ! -f "$RESULTS/state" ] || assert_not_contains "$(cat "$RESULTS/state")" "full-a"
    ls "$RESULTS"/full-a-jobs.log.partial-* > /dev/null
}

test_sa_password_only_in_environment_and_config() {
    fresh_home
    run > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "s3cret"
    local sa
    sa=$(cat "$STUB_LOG.sapwd-run")
    [ -n "$sa" ] || fail "no SA password given to SQL Server"
    assert_not_contains "$(cat "$STUB_LOG")" "$sa"
    assert_contains "$(grep 'mssql/server' "$STUB_LOG" | sed -n 1p)" "-e MSSQL_SA_PASSWORD"
    assert_contains "$(grep 'docker exec' "$STUB_LOG" | sed -n 1p)" "-e SQLCMDPASSWORD"
    assert_contains "$(cat "$STUB_LOG.cfg-2")" "password: \"$sa\""
}

test_stop_at_exits_3_before_a_side() {
    fresh_home
    now_epoch() { date -d "2026-12-11 17:00" +%s; }
    local out status=0
    out=$(run --stop-at=17:00 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "full-a full-b full-compared"
    [ ! -f "$STUB_LOG" ] || fail "docker should not have run"
}

test_resume_skips_done_sides() {
    fresh_home
    mkdir -p "$RESULTS"
    echo "full-a 5" > "$RESULTS/state"
    printf 'person.person_id\tok\t10\t1\tint\t\t\t\n' > "$RESULTS/full-a-warehouse.tsv"
    run > /dev/null
    assert_equals 1 "$(grep -c 'zl-etl-full' "$STUB_LOG")"
    assert_contains "$(grep 'mssql/server' "$STUB_LOG")" "14332"
}

test_warehouse_sql_lists_every_column() {
    local sql="$REPO_ROOT/templates/warehouse-checksums.sql"
    local text
    text=$(cat "$sql")
    assert_contains "$text" "SET NOCOUNT ON"
    assert_contains "$text" "INFORMATION_SCHEMA.COLUMNS"
    assert_contains "$text" "BASE TABLE"
    assert_contains "$text" "COUNT(*)"
    # a sum of per-value hashes, with the non-null count: CHECKSUM_AGG XORs, so values that appear an
    # even number of times cancel out
    assert_contains "$text" "HASHBYTES(''SHA2_256'', CONVERT(varbinary(max), "
    assert_contains "$text" "AS decimal(38, 0))), '':'', COUNT("
    assert_not_contains "$text" "CHECKSUM_AGG("
    assert_contains "$text" "'ok'"
    # types that cannot be converted to varbinary are cast, not skipped
    assert_contains "$text" "AS varchar(max)"
    assert_contains "$text" "AS nvarchar(max)"
    assert_contains "$text" "AS varbinary(max)"
    assert_contains "$text" "WHEN 'text'"
    assert_contains "$text" "WHEN 'xml'"
    assert_contains "$text" "WHEN 'image'"
    assert_not_contains "$text" "NOT IN ('text'"
}


test_sqlserver_memory_is_capped() {
    fresh_home
    run > /dev/null
    assert_contains "$(grep 'mssql/server' "$STUB_LOG" | sed -n 1p)" "-e MSSQL_MEMORY_LIMIT_MB=4096"
    fresh_home
    run --sqlserver-memory-mb=6000 > /dev/null
    assert_contains "$(grep 'mssql/server' "$STUB_LOG" | sed -n 2p)" "-e MSSQL_MEMORY_LIMIT_MB=6000"
    local status=0
    run --sqlserver-memory-mb=lots > /dev/null 2>&1 || status=$?
    assert_equals 2 "$status"
}

test_blank_lines_from_sqlcmd_are_dropped() {
    fresh_home
    run > /dev/null
    assert_equals 1 "$(wc -l < "$RESULTS/full-a-warehouse.tsv")"
    assert_equals 0 "$(grep -c '^$' "$RESULTS/full-a-warehouse.tsv" || true)"
    assert_equals 1 "$(wc -l < "$RESULTS/full-compare.tsv")"
}

test_unfinished_full_step_shows_the_tail_of_its_jobs_log() {
    fresh_home
    local out status=0
    out=$(STUB_FULL_FAIL=1 run 2>&1) || status=$?
    assert_equals 1 "$status"
    assert_contains "$out" "Last job lines:"
    assert_contains "$out" "Failed after 1s: boom"
    assert_not_contains "$out" "Marie"
}

test_full_step_cut_by_the_deadline_is_partial_and_exits_3() {
    fresh_home
    fake_clock() {
        printf '%s\n' "2026-12-11 16:00" "2026-12-11 16:00" "2026-12-11 17:00" > "$WORK/clock"
        now_epoch() {
            local t
            t=$(head -n 1 "$WORK/clock")
            [ "$(wc -l < "$WORK/clock")" -le 1 ] || sed -i 1d "$WORK/clock"
            date -d "$t" +%s
        }
    }
    fake_clock
    local out status=0
    out=$(STUB_TIMEOUT_CUT=1 run --stop-at=17:00 2>&1) || status=$?
    assert_equals 3 "$status"
    assert_contains "$out" "Stopped at the deadline"
    assert_contains "$(cat "$STUB_LOG")" "docker rm -f compare-engines-zl-etl-zl-central-full-a-"
    assert_contains "$(cat "$STUB_LOG")" "docker stop mysql-a"
    assert_contains "$(cat "$STUB_LOG.timeout")" "timeout 3600 docker run --rm --init"
    ls "$RESULTS"/full-a-jobs.log.partial-* > /dev/null
    [ ! -f "$RESULTS/state" ] || assert_not_contains "$(cat "$RESULTS/state")" "full-a"
    assert_contains "$(tail -n 1 "$STUB_LOG")" "rm -f compare-engines-sqlserver-a"
}

test_full_petl_runs_in_the_given_time_zone() {
    fresh_home
    PETL_TZ=America/Port-au-Prince run > /dev/null
    assert_equals 2 "$(grep 'zl-etl-full' "$STUB_LOG" | grep -c -- '-e TZ=America/Port-au-Prince ')"
}

run_tests
