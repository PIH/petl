#!/usr/bin/env bash
# Tests for lib/images.sh and the templates. Run: tools/compare-engines/test/test-images.sh
# docker and ./build.sh are stubs here: nothing is built.
set -uo pipefail
# shellcheck source=lib.sh
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
in_container bash:5
# shellcheck source=../lib/config.sh
. "$REPO_ROOT/lib/config.sh"
# shellcheck source=../lib/images.sh
. "$REPO_ROOT/lib/images.sh"

WORK=$(mktemp -d)
export COMPARE_ENGINES_HOME="$WORK/home"
export STUB_LOG="$WORK/stub.log"
mkdir -p "$WORK/bin"
export PATH="$WORK/bin:$PATH"

# docker stub: records its arguments, and for `docker build` keeps a copy of the build context (1 is the PETL image, 2 the full ETL image, 3 the digest one)
cat > "$WORK/bin/docker" <<'STUB'
#!/bin/sh
echo "docker $*" >> "$STUB_LOG"
# image inspect: the PETL image exists only with HAVE_PETL_IMAGE; the Maven build image unless NO_MAVEN_IMAGE
if [ "$1 $2" = "image inspect" ]; then
    case "$3" in petl:*) [ -n "${HAVE_PETL_IMAGE:-}" ] || exit 1 ;; esac
    [ -z "${NO_MAVEN_IMAGE:-}" ] || exit 1
    exit 0
fi
if [ "$1" = build ] && [ -n "${FAIL_ETL_BUILD:-}" ] && [ "$2" = --build-arg ]; then exit 1; fi
if [ "$1" = build ]; then
    for last in "$@"; do :; done
    n=$(grep -c '^docker build' "$STUB_LOG")
    mkdir -p "$STUB_LOG.ctx/$n"
    cp -R "$last/." "$STUB_LOG.ctx/$n/" 2>/dev/null || true
fi
STUB
chmod +x "$WORK/bin/docker"

# Makes fake checkouts of PETL and zl-etl; $1 is the content of a job file in the ETL
make_checkouts() { # <job file content>
    local home="$COMPARE_ENGINES_HOME"
    rm -rf "$home" "$STUB_LOG" "$STUB_LOG.ctx"
    mkdir -p "$home/src/petl/src" "$home/src/zl-etl/datasources" "$home/src/zl-etl/jobs"
    echo "source" > "$home/src/petl/src/A.java"
    echo "pom" > "$home/src/petl/pom.xml"
    echo "FROM x" > "$home/src/petl/Dockerfile.runtime"
    echo "entry" > "$home/src/petl/docker-entrypoint.sh"
    printf '#!/bin/sh\necho "build.sh $*" >> "$STUB_LOG"\n' > "$home/src/petl/build.sh"
    chmod +x "$home/src/petl/build.sh"
    printf '#!/bin/sh\necho "build-docker-image.sh" >> "$STUB_LOG"\n' > "$home/src/petl/build-docker-image.sh"
    chmod +x "$home/src/petl/build-docker-image.sh"
    echo "ds" > "$home/src/zl-etl/datasources/openmrs-hiv.yml"
    echo "$1" > "$home/src/zl-etl/jobs/import-to-table-partition.yml"
    echo "app" > "$home/src/zl-etl/application-docker.yml"
}

# An import job like the ETLs' import-to-table-partition.yml (zl-etl's has CRLF line endings and a conditional)
IMPORT_JOB=$'type: "sqlserver-bulk-import"\r\ndescription: "Importing ${tableName}"\r\nconfiguration:\r\n  extract:\r\n    datasource: "openmrs-${siteName}.yml"\r\n    query:  "sql/extractions/${tableName}.sql"\r\n    context: "sql/utils/context.sql"\r\n    conditional: "${conditional}"\r\n  load:\r\n    datasource: "warehouse.yml"\r\n    table: "${tableName}"'

# Builds everything and prints the two ETL image tags
build_all() {
    build_petl_image > /dev/null
    build_etl_images zl-etl > /dev/null
    echo "$FULL_IMAGE $DIGEST_IMAGE"
}

test_petl_image_build() {
    make_checkouts "$IMPORT_JOB"
    build_petl_image
    assert_contains "$(cat "$STUB_LOG")" "build.sh package -DskipTests -Dmaven.source.skip=true -Dmaven.javadoc.skip=true"
    assert_contains "$(cat "$STUB_LOG")" "docker build -f Dockerfile.runtime -t $PETL_BASE_IMAGE"
    [[ "$PETL_BASE_IMAGE" =~ ^petl:uhm3175-[0-9a-f]{12}$ ]] || fail "bad tag $PETL_BASE_IMAGE"
}

# Prints the `extract:` section of a job file (from that line to the next key at the same indent, or the
# end of the file), without carriage returns: zl-etl's files have CRLF line endings.
extract_section() { # <file>
    tr -d '\r' < "$1" | awk '
        /^  extract:/ { in_section = 1 }
        in_section && /^  [^ ]/ && !/^  extract:/ { exit }
        in_section { print }
    '
}

test_digest_template_is_the_header_only() {
    local template="$REPO_ROOT/templates/digest-import.yml"
    assert_contains "$(cat "$template")" 'type: "sql-extract-digest"'
    assert_contains "$(cat "$template")" 'label: "${tableName}"'
    assert_not_contains "$(cat "$template")" "load:"
    assert_not_contains "$(grep -v "^#" "$template")" "extract:"
}

test_digest_import_runs_the_etls_own_extract() {
    make_checkouts "$IMPORT_JOB"
    build_all > /dev/null
    local digest="$STUB_LOG.ctx/3/overrides/jobs/import-to-table-partition.yml"
    # the whole section, so the digest runs exactly the extract production runs
    assert_equals "$(extract_section "$COMPARE_ENGINES_HOME/src/zl-etl/jobs/import-to-table-partition.yml")" "$(extract_section "$digest")"
    assert_contains "$(cat "$digest")" 'type: "sql-extract-digest"'
    assert_contains "$(cat "$digest")" 'conditional: "${conditional}"'
    assert_not_contains "$(cat "$digest")" "load:"
    assert_not_contains "$(cat "$digest")" "sqlserver-bulk-import"
    assert_not_contains "$(cat "$digest")" $'\r'
}

test_digest_import_without_conditional_has_none() {
    # sl-etl, ces-etl and liberia-etl have no conditional: PETL would run an unset ${conditional} as SQL
    make_checkouts "$(grep -v conditional <<<"$IMPORT_JOB")"
    build_all > /dev/null
    assert_not_contains "$(grep -v "^#" "$STUB_LOG.ctx/3/overrides/jobs/import-to-table-partition.yml")" "conditional"
}

test_a_version_without_application_docker_yml_gets_the_template() {
    # releases from before application-docker.yml (liberia-etl 1.0.0, ces-etl 1.15.0)
    make_checkouts "$IMPORT_JOB"
    rm "$COMPARE_ENGINES_HOME/src/zl-etl/application-docker.yml"
    build_all > /dev/null || fail "build failed"
    assert_equals "$(cat "$REPO_ROOT/templates/application-docker.yml")" "$(cat "$STUB_LOG.ctx/2/application-docker.yml")"
    assert_equals "$(cat "$REPO_ROOT/templates/application-docker.yml")" "$(cat "$STUB_LOG.ctx/3/application-docker.yml")"
}

test_the_etls_own_application_docker_yml_is_used() {
    make_checkouts "$IMPORT_JOB"
    build_all > /dev/null
    assert_equals "app" "$(cat "$STUB_LOG.ctx/2/application-docker.yml")"
}

test_a_failed_docker_build_fails_the_build() {
    make_checkouts "$IMPORT_JOB"
    build_petl_image > /dev/null
    local out status=0
    FULL_IMAGE= DIGEST_IMAGE=
    out=$(FAIL_ETL_BUILD=1 build_etl_images zl-etl 2>&1) || status=$?
    [ "$status" -ne 0 ] || fail "expected a failure"
    assert_contains "$out" "Building zl-etl-full failed"
}

test_digest_build_fails_without_an_extract_section() {
    make_checkouts "type: \"sql-execution\""
    build_petl_image > /dev/null
    local out status=0
    out=$(build_etl_images zl-etl 2>&1) || status=$?
    [ "$status" -ne 0 ] || fail "expected a failure"
    assert_contains "$out" "no extract section"
}

test_extract_section_comparison_detects_a_change() {
    local job="$WORK/job.yml" altered="$WORK/altered.yml"
    printf '%s\n' "$IMPORT_JOB" > "$job"
    sed 's|sql/utils/context.sql|sql/utils/other.sql|' "$job" > "$altered"
    [ "$(extract_section "$job")" != "$(extract_section "$altered")" ] || fail "a changed line went unnoticed"
}
test_compare_job_per_site() {
    make_checkouts "$IMPORT_JOB"
    build_all > /dev/null
    local ctx="$STUB_LOG.ctx/3/overrides/jobs" site
    for site in $(list_sites zl-etl); do
        [ -f "$ctx/compare-$site.yml" ] || fail "no compare-$site.yml"
    done
    assert_equals "11" "$(ls "$ctx"/compare-*.yml | wc -l | tr -d ' ')"
    assert_contains "$(cat "$ctx/compare-hiv.yml")" 'type: "iterating-job"'
    assert_contains "$(cat "$ctx/compare-hiv.yml")" 'siteName: "hiv"'
    assert_contains "$(cat "$ctx/compare-hiv.yml")" 'partitionNum: "8"'
    assert_contains "$(cat "$ctx/compare-hiv.yml")" 'path: "load-hiv-data-from-openmrs.yml"'
    # and the import template is the digest one
    assert_contains "$(cat "$ctx/import-to-table-partition.yml")" "sql-extract-digest"
    assert_contains "$(cat "$STUB_LOG.ctx/3/Dockerfile")" "COPY overrides/"
}

test_building_keeps_the_loaded_sites_settings() {
    make_checkouts "$IMPORT_JOB"
    load_site zl-etl zl-central
    assert_equals "zl-central 6 load-common-data-from-openmrs.yml" "$PETL_SITE $PARTITION $LOAD_TEMPLATE"
    build_all > /dev/null
    assert_equals "zl-central 6 load-common-data-from-openmrs.yml" "$PETL_SITE $PARTITION $LOAD_TEMPLATE"
    assert_contains "$RESULTS_DIR" "/zl-central"
}

test_same_inputs_same_tag() {
    make_checkouts "$IMPORT_JOB"
    local first second
    first=$(build_all)
    second=$(build_all)
    assert_equals "$first" "$second"
    [[ "$first" =~ ^zl-etl-full:uhm3175-[0-9a-f]{12}\ zl-etl-digest:uhm3175-[0-9a-f]{12}$ ]] || fail "bad tags: $first"
}

test_changed_input_changes_tag() {
    make_checkouts "$IMPORT_JOB"
    local before after third
    before=$(build_all)
    echo "changed" >> "$COMPARE_ENGINES_HOME/src/zl-etl/jobs/import-to-table-partition.yml"
    after=$(build_all)
    [ "${before% *}" != "${after% *}" ] || fail "full tag did not change"
    [ "${before#* }" != "${after#* }" ] || fail "digest tag did not change"
    # a PETL change changes the ETL tags too, since they build on it
    echo "more source" >> "$COMPARE_ENGINES_HOME/src/petl/src/A.java"
    third=$(build_all)
    [ "${after% *}" != "${third% *}" ] || fail "petl change did not change the full tag"
}

test_full_image_has_no_overrides() {
    make_checkouts "$IMPORT_JOB"
    build_all > /dev/null
    local ctx="$STUB_LOG.ctx/2"
    [ -d "$ctx/overrides" ] || fail "no overrides dir"
    assert_equals "0" "$(find "$ctx/overrides" -type f | wc -l | tr -d ' ')"
    assert_equals "$IMPORT_JOB" "$(cat "$ctx/jobs/import-to-table-partition.yml")"
    assert_contains "$(cat "$STUB_LOG")" "-t zl-etl-full:uhm3175-"
}

test_petl_image_not_rebuilt_when_its_tag_exists() {
    make_checkouts "$IMPORT_JOB"
    local out
    out=$(HAVE_PETL_IMAGE=1 build_petl_image)
    assert_contains "$out" "Using petl:uhm3175-"
    assert_not_contains "$(cat "$STUB_LOG")" "build.sh package"
    assert_not_contains "$(cat "$STUB_LOG")" "docker build"
}

test_maven_build_image_built_only_when_missing() {
    make_checkouts "$IMPORT_JOB"
    build_petl_image > /dev/null
    assert_not_contains "$(cat "$STUB_LOG")" "build-docker-image.sh"
    make_checkouts "$IMPORT_JOB"
    NO_MAVEN_IMAGE=1 build_petl_image > /dev/null
    assert_contains "$(cat "$STUB_LOG")" "build-docker-image.sh"
}

run_tests
