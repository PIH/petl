#!/usr/bin/env bash
# Tests for lib/config.sh and etl/zl-etl.conf. Run: tools/compare-engines/test/test-config.sh
# Set ZL_ETL_DIR to a zl-etl checkout to also check the conf against it.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"

test_conf_matches_zl_etl() {
    if [ -z "${ZL_ETL_DIR:-}" ] || [ ! -d "$ZL_ETL_DIR/jobs" ]; then
        echo "skipped: no zl-etl checkout (set ZL_ETL_DIR)"
        return 0
    fi
    local jobs="$ZL_ETL_DIR/jobs" site file name partition template
    # The conf's sites are exactly the ones refresh-zl-warehouse.yml runs
    assert_equals "$(sed -n 's/.*- siteName: "\(.*\)"/\1/p' "$jobs/refresh-zl-warehouse.yml" | sort)" \
        "$(list_sites zl-etl | sort)"
    for site in $(list_sites zl-etl); do
        file="$jobs/refresh-$site.yml"
        name=$(sed -n 's/.*siteName: "\(.*\)"/\1/p' "$file")
        partition=$(sed -n 's/.*partitionNum: "\(.*\)"/\1/p' "$file")
        template=$(sed -n 's/.*path: "\(load-.*\)"/\1/p' "$file")
        load_site zl-etl "$site"
        assert_equals "$name" "$PETL_SITE"
        assert_equals "$partition" "$PARTITION"
        assert_equals "$template" "$LOAD_TEMPLATE"
    done
}

test_load_site_sets_variables() {
    COMPARE_ENGINES_HOME=/w load_site zl-etl hiv
    assert_equals "hiv 8 load-hiv-data-from-openmrs.yml" "$PETL_SITE $PARTITION $LOAD_TEMPLATE"
    assert_equals "import-to-table-partition.yml" "$IMPORT_TEMPLATE"
    assert_equals "create-partitions.yml refresh-hiv.yml refresh-derived-tables.yml" "$FULL_JOBS"
    assert_equals "/w/results/zl-etl/hiv" "$RESULTS_DIR"
}

test_unknown_site_fails() {
    local out status=0
    out=$(load_site zl-etl nowhere 2>&1) || status=$?
    [ "$status" -ne 0 ] || fail "should have failed"
    assert_contains "$out" "zl-etl.conf"
    assert_contains "$out" "nowhere"
}

run_tests
