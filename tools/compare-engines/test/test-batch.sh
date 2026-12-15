#!/usr/bin/env bash
# Tests for lib/batch.sh: reading and checking a plan, and --dry-run. Run: tools/compare-engines/test/test-batch.sh
# docker is a stub that only records its calls: nothing is run or built.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"
# shellcheck source=../lib/images.sh
. "$REPO_ROOT/lib/images.sh"
# shellcheck source=../lib/results.sh
. "$REPO_ROOT/lib/results.sh"
# shellcheck source=../lib/run.sh
. "$REPO_ROOT/lib/run.sh"
# shellcheck source=../lib/batch.sh
. "$REPO_ROOT/lib/batch.sh"

WORK=$(mktemp -d)
export COMPARE_ENGINES_HOME="$WORK/home"
export STUB_LOG="$WORK/stub.log"
mkdir -p "$WORK/bin"
export PATH="$WORK/bin:$PATH"
cat > "$WORK/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "$STUB_LOG"
case "$1" in
    inspect)
        case "$*" in *Config.Env*) [ -z "${STUB_TZ_ENV:-}" ] || echo "TZ=$STUB_TZ_ENV"; exit 0 ;; esac
        echo "${STUB_INSPECT:-true}"; exit 0 ;;
    run) ;;
    *) exit 0 ;;
esac
case "$*" in
    *mysql:8.4*)
        echo "$MYSQL_PWD" > "$STUB_LOG.pwd"
        [ -z "${STUB_FAIL_QUERY:-}" ] || exit 1
        case "$*" in *" -h ${STUB_FAIL_HOST:-none} "*) exit 1 ;; esac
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
        n=$(grep -c ' sl-etl-digest' "$STUB_LOG")
        for arg in "$@"; do
            case "$arg" in *:/home/petl/bin/config/application.yml:ro)
                cp "${arg%%:*}" "$STUB_LOG.cfg-$n"
                stat -c %a "${arg%%:*}" > "$STUB_LOG.mode-$n" ;;
            esac
        done
        [ -z "${STUB_INT:-}" ] || kill -INT "$(cat "$STUB_LOG.batchpid")"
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

PLAN="$WORK/plan"
two_servers() {
    cat > "$PLAN" <<'PLANEOF'
# a plan
sl-etl kgh mysql56 127.0.0.1:13306:kgh56

sl-etl kgh mysql84 127.0.0.1:13307:kgh84   # trailing comment
PLANEOF
}
batch_run() { ( batch_command "$@" ) 2>&1; }

test_plan_reads_lines_and_comments() {
    local ces_site
    ces_site=$(list_sites ces-etl | head -n 1)
    cat > "$PLAN" <<PLANEOF
# comment
sl-etl kgh mysql56 127.0.0.1:13306:kgh56 /fake/pw

sl-etl kgh mysql84 127.0.0.1:13307
ces-etl $ces_site a 127.0.0.1:1:c
ces-etl $ces_site b 127.0.0.1:2
PLANEOF
    read_batch_plan "$PLAN" 2>&1 || fail "rejected"
    assert_equals 4 "${#PLAN_ETL[@]}"
    assert_equals /fake/pw "${PLAN_PWFILE[0]}"
    assert_equals "" "${PLAN_PWFILE[1]}"
    assert_equals mysql84 "${PLAN_SIDE[1]}"
    assert_equals 127.0.0.1:13307 "${PLAN_SERVER[1]}"
}

test_plan_rejects_unknown_etl() {
    echo "nope-etl kgh a 127.0.0.1:1" > "$PLAN"
    local out
    out=$(read_batch_plan "$PLAN" 2>&1) && fail "accepted"
    assert_contains "$out" "Unknown ETL"
}

test_plan_rejects_bad_side() {
    printf 'sl-etl kgh a/b 127.0.0.1:1\nsl-etl kgh b 127.0.0.1:2\n' > "$PLAN"
    local out
    out=$(read_batch_plan "$PLAN" 2>&1) && fail "accepted"
    assert_contains "$out" "Bad side"
}

test_plan_rejects_a_site_with_one_server() {
    echo "sl-etl kgh a 127.0.0.1:1" > "$PLAN"
    local out
    out=$(read_batch_plan "$PLAN" 2>&1) && fail "accepted"
    assert_contains "$out" "needs at least two servers"
}

test_plan_rejects_duplicate_side() {
    printf 'sl-etl kgh a 127.0.0.1:1\nsl-etl kgh a 127.0.0.1:2\nsl-etl kgh b 127.0.0.1:3\n' > "$PLAN"
    local out
    out=$(read_batch_plan "$PLAN" 2>&1) && fail "accepted"
    assert_contains "$out" "twice"
}

test_plan_rejects_unknown_site_and_bad_columns() {
    local out
    printf 'sl-etl nowhere a 127.0.0.1:1\n' > "$PLAN"
    out=$(read_batch_plan "$PLAN" 2>&1) && fail "accepted"
    assert_contains "$out" "Unknown site"
    printf 'sl-etl kgh a\n' > "$PLAN"
    out=$(read_batch_plan "$PLAN" 2>&1) && fail "accepted"
    assert_contains "$out" "line 1"
}

test_dry_run_lists_steps_and_runs_nothing() {
    two_servers
    rm -f "$STUB_LOG"
    local out status=0 expected
    out=$(batch_run "$PLAN" --refs=main,1.28.0 --dry-run) || status=$?
    assert_equals 0 "$status"
    expected="build sl-etl main
build sl-etl 1.28.0
digest sl-etl kgh main-mysql56
digest sl-etl kgh main-mysql84
digest sl-etl kgh 1.28.0-mysql56
digest sl-etl kgh 1.28.0-mysql84
diff main-mysql56 main-mysql84
diff 1.28.0-mysql56 1.28.0-mysql84
diff 1.28.0-mysql56 main-mysql56"
    assert_equals "$expected" "$(grep -E '^(build|digest|diff) ' <<<"$out")"
    [ ! -e "$STUB_LOG" ] || fail "docker was called: $(cat "$STUB_LOG")"
}

test_dry_run_labels_carry_jobs_suffix() {
    two_servers
    local out
    out=$(batch_run "$PLAN" --refs=main --jobs=t1,t2 --dry-run)
    assert_contains "$out" "digest sl-etl kgh main-mysql56-jobs-t1+t2"
    assert_contains "$out" "diff main-mysql56-jobs-t1+t2 main-mysql84-jobs-t1+t2"
}

test_default_refs_is_the_etls_default_ref() {
    local site out
    two_servers
    out=$(batch_run "$PLAN" --dry-run)
    assert_contains "$out" "build sl-etl main"
    site=$(list_sites ces-etl | head -n 1)
    printf 'ces-etl %s a 127.0.0.1:1\nces-etl %s b 127.0.0.1:2\n' "$site" "$site" > "$PLAN"
    out=$(batch_run "$PLAN" --dry-run)
    assert_contains "$out" "build ces-etl master"
    assert_contains "$out" "diff master-a master-b"
}

test_bad_plan_prints_nothing_and_exits_2() {
    printf 'sl-etl kgh a 127.0.0.1:1\nsl-etl kgh b 127.0.0.1:2\nbogus line\n' > "$PLAN"
    local out status=0
    out=$(batch_run "$PLAN" --dry-run) || status=$?
    assert_equals 2 "$status"
    assert_not_contains "$out" "build "
}

test_bad_options_exit_2() {
    two_servers
    local out status=0
    out=$(batch_run "$PLAN" --refs=main,main --dry-run) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "twice"
    status=0
    out=$(batch_run "$PLAN" --refs=bad..ref --dry-run) || status=$?
    assert_equals 2 "$status"
    status=0
    out=$(batch_run "$PLAN" --bogus --dry-run) || status=$?
    assert_equals 2 "$status"
}

test_plan_sites_lists_each_pair_once() {
    printf 'sl-etl kgh a 127.0.0.1:1\nsl-etl kgh b 127.0.0.1:2\nsl-etl wellbody a 127.0.0.1:3\nsl-etl wellbody b 127.0.0.1:4\n' > "$PLAN"
    read_batch_plan "$PLAN"
    assert_equals $'sl-etl kgh\nsl-etl wellbody' "$(plan_sites)"
}

# ---- running a plan ----

SL_RESULTS="$COMPARE_ENGINES_HOME/results/sl-etl"

# Records a build as make_build would, without checking out or building anything. FAIL_BUILD=<ref> fails it.
make_build() { # <etl> <etl ref> <petl ref>
    echo "make_build $*" >> "$WORK/builds.log"
    [ "${FAIL_BUILD:-}" != "$2" ] || return 1
    local file
    file=$(build_file "$1" "$2" "$3")
    mkdir -p "${file%.env}/jobs"
    printf 'ETL_REF=%s\nETL_COMMIT=etl-%s\nPETL_REF=%s\nPETL_COMMIT=petl-1\nPETL_BASE_IMAGE=petl:aaaaaaaaaaaa\nFULL_IMAGE=sl-etl-full:bbbbbbbbbbbb\nDIGEST_IMAGE=sl-etl-digest:cccccccccccc\n' \
        "$2" "$2" "$3" > "$file"
}

fresh_home() {
    rm -rf "$COMPARE_ENGINES_HOME" "$STUB_LOG" "$STUB_LOG".* "$WORK/builds.log"
    echo 'pw-one' > "$WORK/pw1"
    echo 'pw-two' > "$WORK/pw2"
    today_ymd() { echo 2026-12-11; }
    sleep() { :; }
}

# Two sites of sl-etl, two servers each; site 1 (kgh) is on 127.0.0.1 and site 2 (wellbody) on 127.0.0.2
two_site_plan() {
    cat > "$PLAN" <<PLANEOF
sl-etl kgh mysql56 127.0.0.1:3306:c1 $WORK/pw1
sl-etl kgh mysql84 127.0.0.1:3307:c2 $WORK/pw2
sl-etl wellbody mysql56 127.0.0.2:3306:c3 $WORK/pw1
sl-etl wellbody mysql84 127.0.0.2:3307:c4 $WORK/pw2
PLANEOF
}

digest_count() {
    local n
    n=$(grep -c ' sl-etl-digest' "$STUB_LOG" 2>/dev/null) || true
    echo "${n:-0}"
}

test_batch_digests_every_ref_on_every_server_and_diffs() {
    fresh_home
    two_servers
    local out
    out=$(batch_run "$PLAN" --refs=main,1.28.0 --password-file="$WORK/pw1") || fail "exit $?: $out"
    assert_equals 4 "$(grep '^docker run' "$STUB_LOG" | grep -c ' -e TZ=')"
    [ -f "$SL_RESULTS/kgh/diffs/main-mysql56-vs-main-mysql84/summary.txt" ] || fail "no diff: $out"
    [ -f "$SL_RESULTS/kgh/diffs/1.28.0-mysql56-vs-main-mysql56/summary.txt" ] || fail "no cross-ref diff"
    assert_equals 2 "$(wc -l < "$WORK/builds.log")"
    local summary
    summary=$(cat "$COMPARE_ENGINES_HOME"/results/batch-*.summary)
    assert_contains "$summary" "sl-etl kgh: build sl-etl main: ok; build sl-etl 1.28.0: ok; digest main-mysql56: ok"
    assert_contains "$summary" "diff main-mysql56-vs-main-mysql84: "
}

test_each_server_uses_its_password_file() {
    fresh_home
    two_server_plan_with_files() {
        printf 'sl-etl kgh mysql56 127.0.0.1:3306:c1 %s\nsl-etl kgh mysql84 127.0.0.1:3307:c2 %s\n' "$WORK/pw1" "$WORK/pw2" > "$PLAN"
    }
    two_server_plan_with_files
    batch_run "$PLAN" --refs=main > /dev/null || fail "failed"
    assert_contains "$(cat "$STUB_LOG.cfg-1")" "pw-one"
    assert_contains "$(cat "$STUB_LOG.cfg-2")" "pw-two"
    assert_not_contains "$(cat "$STUB_LOG.cfg-1")" "pw-two"
}

test_a_failed_site_does_not_stop_the_next() {
    fresh_home
    two_site_plan
    local out status=0
    out=$(STUB_FAIL_HOST=127.0.0.1 batch_run "$PLAN" --refs=main) || status=$?
    assert_equals 1 "$status"
    assert_equals 2 "$(digest_count)"
    local summary
    summary=$(cat "$COMPARE_ENGINES_HOME"/results/batch-*.summary)
    assert_contains "$summary" "sl-etl kgh: build sl-etl main: ok; digest main-mysql56: failed"
    assert_contains "$summary" "sl-etl wellbody: digest main-mysql56: ok; digest main-mysql84: ok; diff main-mysql56-vs-main-mysql84"
}

test_a_failed_build_fails_every_site_that_needs_it() {
    fresh_home
    two_site_plan
    local out status=0 summary
    out=$(FAIL_BUILD=main batch_run "$PLAN" --refs=main) || status=$?
    assert_equals 1 "$status"
    assert_equals 0 "$(digest_count)"
    assert_equals 1 "$(wc -l < "$WORK/builds.log")"
    summary=$(cat "$COMPARE_ENGINES_HOME"/results/batch-*.summary)
    assert_contains "$summary" "sl-etl kgh: build sl-etl main: failed"
    assert_contains "$summary" "sl-etl wellbody: skipped, the build of sl-etl main failed"
}

test_multi_site_builds_once_and_groups_by_site() {
    fresh_home
    two_site_plan
    local out
    out=$(batch_run "$PLAN" --refs=main,1.28.0 --dry-run)
    assert_equals 2 "$(grep -c '^build ' <<<"$out")"
    assert_equals "digest sl-etl kgh main-mysql56" "$(grep '^digest' <<<"$out" | head -n 1)"
    assert_equals "digest sl-etl wellbody 1.28.0-mysql84" "$(grep '^digest' <<<"$out" | tail -n 1)"
    # every kgh step comes before the first wellbody step
    assert_equals "kgh kgh kgh kgh wellbody wellbody wellbody wellbody" "$(grep '^digest' <<<"$out" | awk '{printf "%s ", $3}' | sed 's/ $//')"
    batch_run "$PLAN" --refs=main,1.28.0 > /dev/null || fail "failed"
    assert_equals 2 "$(wc -l < "$WORK/builds.log")"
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
real_clock() { now_epoch() { date +%s; }; }

test_stop_at_stops_before_the_next_digest() {
    fresh_home
    two_site_plan
    # before the deadline when batch starts, past it by the first digest
    fake_clock "2026-12-11 08:00" "2026-12-11 23:00"
    local out status=0 summary
    out=$(batch_run "$PLAN" --refs=main --stop-at=12:00) || status=$?
    real_clock
    assert_equals 3 "$status"
    assert_equals 0 "$(digest_count)"
    summary=$(cat "$COMPARE_ENGINES_HOME"/results/batch-*.summary)
    assert_contains "$summary" "stopped at"
    assert_not_contains "$summary" "wellbody:"
}

test_a_past_stop_at_exits_2_before_any_step() {
    fresh_home
    two_site_plan
    fake_clock "2026-12-11 12:00"
    local out status=0
    out=$(batch_run "$PLAN" --refs=main --stop-at=08:00) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "--stop-at=08:00 has already passed"
    [ ! -e "$WORK/builds.log" ] || fail "a build ran"
    assert_equals 0 "$(digest_count)"
    status=0
    out=$(batch_run "$PLAN" --refs=main --stop-at=08:00 --dry-run) || status=$?
    real_clock
    assert_equals 2 "$status"
}

test_cross_side_diffs_need_allow_different_data() {
    fresh_home
    printf 'sl-etl kgh mysql56 127.0.0.1:3306:c1\nsl-etl kgh mysql84 127.0.0.1:3307:c2\n' > "$PLAN"
    local out status=0 summary
    # the server on port 3307 holds a different number of obs
    out=$(STUB_OBS_3307=31 batch_run "$PLAN" --refs=main,1.28.0) || status=$?
    assert_equals 1 "$status"
    assert_contains "$out" "different data"
    summary=$(cat "$COMPARE_ENGINES_HOME"/results/batch-*.summary)
    assert_contains "$summary" "diff main-mysql56-vs-main-mysql84: failed"
    fresh_home
    status=0
    out=$(STUB_OBS_3307=31 batch_run "$PLAN" --refs=main,1.28.0 --allow-different-data) || status=$?
    assert_equals 0 "$status"
    [ -f "$SL_RESULTS/kgh/diffs/main-mysql56-vs-main-mysql84/summary.txt" ] || fail "no cross-side diff: $out"
    [ -f "$SL_RESULTS/kgh/diffs/1.28.0-mysql56-vs-main-mysql56/summary.txt" ] || fail "no cross-ref diff"
}

test_ctrl_c_stops_the_batch() {
    fresh_home
    two_site_plan
    local status=0
    ( echo "$BASHPID" > "$STUB_LOG.batchpid"; STUB_INT=1 batch_command "$PLAN" --refs=main ) > /dev/null 2>&1 || status=$?
    assert_equals 130 "$status"
    assert_equals 1 "$(digest_count)"
    assert_contains "$(cat "$COMPARE_ENGINES_HOME"/results/batch-*.summary)" "interrupted"
    assert_not_contains "$(cat "$STUB_LOG")" "127.0.0.2"
}

test_an_existing_build_is_reused_without_building() {
    fresh_home
    two_servers
    make_build sl-etl main master
    : > "$WORK/builds.log"
    local out
    out=$(batch_run "$PLAN" --refs=main) || fail "exit $?: $out"
    [ ! -s "$WORK/builds.log" ] || fail "built again: $(cat "$WORK/builds.log")"
    assert_not_contains "$(cat "$STUB_LOG")" "docker build"
    assert_contains "$(cat "$COMPARE_ENGINES_HOME"/results/batch-*.summary)" "build sl-etl main: existing; digest main-mysql56: ok"
}

test_a_missing_password_file_exits_2_before_any_step() {
    fresh_home
    printf 'sl-etl kgh a 127.0.0.1:3306 %s/nope\nsl-etl kgh b 127.0.0.1:3307\n' "$WORK" > "$PLAN"
    local out status=0
    out=$(batch_run "$PLAN" --refs=main) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "no password file $WORK/nope"
    [ ! -e "$WORK/builds.log" ] || fail "a build ran"
    out=$(batch_run "$PLAN" --refs=main --dry-run) || fail "dry run failed"
    assert_contains "$out" "warning: no password file"
}

test_petl_ref_is_in_the_label() {
    two_servers
    local out
    out=$(batch_run "$PLAN" --refs=main --petl-ref=feat/x --dry-run)
    assert_contains "$out" "digest sl-etl kgh main-mysql56+petl-feat_x"
    assert_contains "$out" "diff main-mysql56+petl-feat_x main-mysql84+petl-feat_x"
}

test_label_collision_exits_2() {
    printf 'sl-etl kgh b-c 127.0.0.1:1\nsl-etl kgh c 127.0.0.1:2\n' > "$PLAN"
    local out status=0
    out=$(batch_run "$PLAN" --refs=a,a-b --dry-run) || status=$?
    assert_equals 2 "$status"
    assert_contains "$out" "label a-b-c twice"
}

test_no_two_servers_message_for_a_rejected_site() {
    printf 'sl-etl kgh a bad:server\nsl-etl kgh b 127.0.0.1:1\n' > "$PLAN"
    local out
    out=$(read_batch_plan "$PLAN" 2>&1) && fail "accepted"
    assert_contains "$out" "Bad server"
    assert_not_contains "$out" "needs at least two"
}

run_tests
