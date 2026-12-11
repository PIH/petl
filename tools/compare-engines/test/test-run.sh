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
[ "$1" = run ] || exit 0
case "$*" in
    *mysql:8.4*)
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
        # a digest run: copy the mounted application.yml, then print log lines for this server
        n=$(grep -c ' zl-etl-digest' "$STUB_LOG")
        for arg in "$@"; do
            case "$arg" in *:/home/petl/bin/config/application.yml:ro) cp "${arg%%:*}" "$STUB_LOG.cfg-$n" ;; esac
        done
        port=$(sed -n 's/^ *port: "\(.*\)"/\1/p' "$STUB_LOG.cfg-$n")
        echo "INFO some other log line"
        printf 'INFO PETL-EXTRACT-DIGEST t1\tok\t10\tabc\tcols\t5\t100\t\n'
        printf 'INFO PETL-EXTRACT-DIGEST t2\tok\t%s\tabc\tcols\t5\t100\t\n' "$([ "$port" = 3306 ] && echo 7 || echo 8)"
        ;;
esac
STUB
cat > "$WORK/bin/git" <<'STUB'
#!/bin/sh
[ "$3" = rev-parse ] && echo "commit-of-$(basename "$2")"
exit 0
STUB
chmod +x "$WORK/bin/docker" "$WORK/bin/git"

# A fresh home with the image tags setup would have written
fresh_home() {
    rm -rf "$COMPARE_ENGINES_HOME" "$STUB_LOG" "$STUB_LOG".cfg-*
    mkdir -p "$COMPARE_ENGINES_HOME/src/petl" "$COMPARE_ENGINES_HOME/src/zl-etl"
    printf 'PETL_BASE_IMAGE=petl:uhm3175-aaaaaaaaaaaa\nFULL_IMAGE=zl-etl-full:uhm3175-bbbbbbbbbbbb\nDIGEST_IMAGE=zl-etl-digest:uhm3175-cccccccccccc\n' \
        > "$COMPARE_ENGINES_HOME/images.env"
    echo 's3cret"pw' > "$WORK/pw"
    now_hhmm() { echo "11:00"; }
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
    now_hhmm() { echo "17:00"; }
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

test_password_not_on_command_line() {
    fresh_home
    run > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "s3cret"
    assert_contains "$(cat "$STUB_LOG.cfg-1")" 's3cret\"pw'
    assert_not_contains "$(cat "$STUB_LOG")" "-p"
    # the config is gone after the run
    local mounted
    mounted=$(grep -o "[^ ]*:/home/petl/bin/config/application.yml:ro" "$STUB_LOG" | head -n 1)
    [ -n "$mounted" ] && [ ! -e "${mounted%%:*}" ] || fail "config file not removed"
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

run_tests
