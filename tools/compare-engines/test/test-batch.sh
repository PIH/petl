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
printf '#!/bin/sh\necho "docker $*" >> "$STUB_LOG"\n' > "$WORK/bin/docker"
chmod +x "$WORK/bin/docker"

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

run_tests
