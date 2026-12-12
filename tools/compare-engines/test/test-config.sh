#!/usr/bin/env bash
# Tests for lib/config.sh and etl/<etl>.conf. Run: tools/compare-engines/test/test-config.sh
# Set ZL_ETL_DIR, SL_ETL_DIR, CES_ETL_DIR or LIBERIA_ETL_DIR to a checkout to also check that ETL's conf
# against it.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"

# Checks an ETL's conf against a checkout of it: the sites are exactly the ones its sites_from job runs, and
# each site's PETL name, partition and load template are those of the ETL's refresh-<site>.yml.
check_conf_against_checkout() { # <etl> <checkout>
    local etl=$1 jobs="$2/jobs" sites_from site file
    sites_from=$(conf_header "$etl" sites_from)
    assert_equals "$(tr -d '\r' < "$2/$sites_from" | sed -n '/jobTemplate:/q; s/.*- siteName: "\(.*\)"/\1/p' | sort)" \
        "$(list_sites "$etl" | sort)"
    for site in $(list_sites "$etl"); do
        file=$(tr -d '\r' < "$jobs/refresh-$site.yml")
        load_site "$etl" "$site"
        assert_equals "$(sed -n 's/.*siteName: "\(.*\)"/\1/p' <<<"$file")" "$PETL_SITE"
        assert_equals "$(sed -n 's/.*partitionNum: "\(.*\)"/\1/p' <<<"$file")" "$PARTITION"
        assert_equals "$(awk '/jobTemplate:/ { t = 1 } t && /path:/ { sub(/.*path: "/, ""); sub(/".*/, ""); print; exit }' <<<"$file")" "$LOAD_TEMPLATE"
    done
}

test_conf_matches_etl() {
    local etl var dir checked=
    for etl in zl-etl sl-etl ces-etl liberia-etl; do
        [ -f "$(etl_conf_file "$etl")" ] || fail "no conf for $etl"
        var=$(echo "$etl" | tr 'a-z-' 'A-Z_')_DIR
        dir=${!var:-}
        if [ -n "$dir" ] && [ -d "$dir/jobs" ]; then
            check_conf_against_checkout "$etl" "$dir"
            checked="$checked $etl"
        else
            echo "skipped $etl: no checkout (set $var)"
        fi
    done
    echo "checked:$checked"
}
test_load_site_sets_variables() {
    COMPARE_ENGINES_HOME=/w load_site zl-etl hiv
    assert_equals "hiv 8 load-hiv-data-from-openmrs.yml" "$PETL_SITE $PARTITION $LOAD_TEMPLATE"
    assert_equals "import-to-table-partition.yml" "$IMPORT_TEMPLATE"
    assert_equals "create-partitions.yml refresh-hiv.yml" "$FULL_JOBS"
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
