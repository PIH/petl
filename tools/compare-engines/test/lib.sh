# shellcheck shell=bash
# Helpers for test/*.sh, after mirebalais-puppet's tests/lib.sh. A test file sources this, calls
# `in_container <image>` (it re-runs itself in a throwaway container with this tool at /repo, read-only),
# defines test_* functions, and ends with run_tests. Run a test file from anywhere: test/<file>.sh
REPO_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

in_container() { # <image>
    [ -n "${IN_TEST_CONTAINER:-}" ] && { REPO_ROOT=/repo; return; }
    local mounts=(-v "$REPO_ROOT:/repo:ro")
    # ETL checkouts (ZL_ETL_DIR, SL_ETL_DIR, CES_ETL_DIR, LIBERIA_ETL_DIR on the host) are mounted read-only,
    # for the tests that compare against them.
    local var dir
    for var in ZL_ETL_DIR SL_ETL_DIR CES_ETL_DIR LIBERIA_ETL_DIR; do
        dir=${!var:-}
        if [ -n "$dir" ] && [ -d "$dir" ]; then
            mounts+=(-v "$dir:/checkouts/$var:ro" -e "$var=/checkouts/$var")
        fi
    done
    exec docker run --rm -e IN_TEST_CONTAINER=1 "${mounts[@]}" "$1" bash "/repo/test/$(basename "$0")"
}

fail() { echo "$*"; return 1; }
assert_equals() { [ "$1" = "$2" ] || fail "expected:"$'\n'"$1"$'\n'"got:"$'\n'"$2"; }
assert_contains() { grep -qF -- "$2" <<<"$1" || fail "expected to contain: $2"$'\n'"got:"$'\n'"$1"; }
assert_not_contains() { ! grep -qF -- "$2" <<<"$1" || fail "expected not to contain: $2"$'\n'"got:"$'\n'"$1"; }

# Runs every test_* function in a subshell with set -e (not in an `if`, where set -e is ignored).
run_tests() {
    local t status failed=0
    for t in $(declare -F | awk '{print $3}' | grep '^test_'); do
        ( set -e; "$t" ) > /tmp/test-output 2>&1
        status=$?
        if [ $status -eq 0 ]; then echo "ok   $t"; else echo "FAIL $t"; sed 's/^/     /' /tmp/test-output; failed=1; fi
    done
    exit $failed
}
