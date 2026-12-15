# shellcheck shell=bash
# The compare-engines batch command: reads a plan of servers (the copies are made by something else) and,
# for each site in it, builds the refs, digests every ref on every server and diffs the results. Source
# this file; it has no side effects. Needs lib/config.sh and lib/run.sh sourced first.
# Output is counts, checksums, timings, job names and sanitised errors: never data values.
#
# Plan: one server per line, whitespace-separated, '#' starts a comment, blank lines are ignored:
#   <etl> <site> <side> <host:port[:container]> [password file]
# A side names the server in the labels (<ref>-<side>), so it is letters, digits, '.', '_', '+' and '-'.

# Reads a plan into PLAN_ETL[], PLAN_SITE[], PLAN_SIDE[], PLAN_SERVER[] and PLAN_PWFILE[] (empty when the
# line gives no password file). Checks every line and reports every problem on stderr; returns 1 if any.
read_batch_plan() { # <plan file>
    local file=$1 line fields etl site side server pwfile n=0 bad=0 i j count
    PLAN_ETL=() PLAN_SITE=() PLAN_SIDE=() PLAN_SERVER=() PLAN_PWFILE=()
    [ -f "$file" ] || { echo "No plan file $file" >&2; return 1; }
    while IFS= read -r line || [ -n "$line" ]; do
        n=$((n + 1))
        line=${line%%#*}
        read -r -a fields <<<"$line"
        [ "${#fields[@]}" -gt 0 ] || continue
        if [ "${#fields[@]}" -lt 4 ] || [ "${#fields[@]}" -gt 5 ]; then
            echo "$file line $n: expected '<etl> <site> <side> <host:port[:container]> [password file]'" >&2
            bad=1
            continue
        fi
        etl=${fields[0]} site=${fields[1]} side=${fields[2]} server=${fields[3]} pwfile=${fields[4]:-}
        if [ ! -f "$(etl_conf_file "$etl")" ]; then
            echo "$file line $n: Unknown ETL '$etl'" >&2
            bad=1
            continue
        fi
        if ! (load_site "$etl" "$site" > /dev/null 2>&1); then
            echo "$file line $n: Unknown site '$site' for $etl" >&2
            bad=1
            continue
        fi
        if ! valid_label "$side"; then
            echo "$file line $n: Bad side '$side': letters, digits, '.', '_', '+' and '-'" >&2
            bad=1
            continue
        fi
        if ! [[ "$server" =~ ^[^:]+:[0-9]+(:[^:]+)?$ ]]; then
            echo "$file line $n: Bad server '$server': expected host:port[:container]" >&2
            bad=1
            continue
        fi
        PLAN_ETL+=("$etl") PLAN_SITE+=("$site") PLAN_SIDE+=("$side") PLAN_SERVER+=("$server") PLAN_PWFILE+=("$pwfile")
    done < "$file"

    for ((i = 0; i < ${#PLAN_ETL[@]}; i++)); do
        count=0
        for ((j = 0; j < ${#PLAN_ETL[@]}; j++)); do
            [ "${PLAN_ETL[j]}" = "${PLAN_ETL[i]}" ] && [ "${PLAN_SITE[j]}" = "${PLAN_SITE[i]}" ] || continue
            count=$((count + 1))
            if [ "$j" -gt "$i" ] && [ "${PLAN_SIDE[j]}" = "${PLAN_SIDE[i]}" ]; then
                echo "$file: ${PLAN_ETL[i]} ${PLAN_SITE[i]} lists side '${PLAN_SIDE[i]}' twice" >&2
                bad=1
            fi
        done
        if [ "$count" -lt 2 ]; then
            echo "$file: ${PLAN_ETL[i]} ${PLAN_SITE[i]} needs at least two servers, to have something to diff" >&2
            bad=1
        fi
    done
    if [ "${#PLAN_ETL[@]}" -eq 0 ] && [ "$bad" -eq 0 ]; then
        echo "$file has no servers" >&2
        bad=1
    fi
    [ "$bad" -eq 0 ]
}

# Prints each "<etl> <site>" pair of the plan once, in plan order.
plan_sites() {
    local i
    for ((i = 0; i < ${#PLAN_ETL[@]}; i++)); do
        echo "${PLAN_ETL[i]} ${PLAN_SITE[i]}"
    done | awk '!seen[$0]++'
}

# Prints a digest's label: <ref key>-<side>, plus the -jobs-... suffix default_label gives to --jobs.
batch_label() { # <ref> <side>
    local label
    label="$(ref_key "$1")-$2"
    [ -z "$RUN_JOBS" ] || label="$label-jobs-${RUN_JOBS//,/+}"
    echo "$label"
}

# Builds the ordered list of steps in STEP_KIND[] (build|digest|diff), STEP_ETL[], STEP_SITE[], STEP_A[] and
# STEP_B[], from the plan and BATCH_REFS (comma-separated, or empty for each ETL's default_ref):
#   build:  A = ref
#   digest: A = label, B = ref, STEP_PLAN[] = the plan index of the server
#   diff:   A and B = the labels to diff (the site's results directory is found from the ETL and site)
# Per site: build each ref (once per ETL); digest every ref on every server, ref by ref; diff each ref
# between the site's first side and each other side; then diff the first ref against each other ref on the
# first side. Returns 1, saying why, for a bad ref.
build_batch_steps() {
    local etl site refs ref first_ref other i first side1 j built=" " key
    STEP_KIND=() STEP_ETL=() STEP_SITE=() STEP_A=() STEP_B=() STEP_PLAN=()
    while read -r etl site; do
        if [ -n "$BATCH_REFS" ]; then
            IFS=, read -r -a refs <<<"$BATCH_REFS"
        else
            refs=("$(conf_header "$etl" default_ref)")
            [ -n "${refs[0]}" ] || { echo "batch: no --refs, and no default_ref in $(etl_conf_file "$etl")" >&2; return 1; }
        fi
        first_ref=${refs[0]}
        local indexes=()
        for ((i = 0; i < ${#PLAN_ETL[@]}; i++)); do
            if [ "${PLAN_ETL[i]}" = "$etl" ] && [ "${PLAN_SITE[i]}" = "$site" ]; then indexes+=("$i"); fi
        done
        first=${indexes[0]}
        side1=${PLAN_SIDE[first]}

        for ref in "${refs[@]}"; do
            key="$etl/$ref"
            case "$built" in *" $key "*) continue ;; esac
            built="$built$key "
            STEP_KIND+=(build) STEP_ETL+=("$etl") STEP_SITE+=("$site") STEP_A+=("$ref") STEP_B+=("") STEP_PLAN+=("")
        done
        for ref in "${refs[@]}"; do
            for i in "${indexes[@]}"; do
                STEP_KIND+=(digest) STEP_ETL+=("$etl") STEP_SITE+=("$site")
                STEP_A+=("$(batch_label "$ref" "${PLAN_SIDE[i]}")") STEP_B+=("$ref") STEP_PLAN+=("$i")
            done
        done
        for ref in "${refs[@]}"; do
            for j in "${indexes[@]:1}"; do
                STEP_KIND+=(diff) STEP_ETL+=("$etl") STEP_SITE+=("$site")
                STEP_A+=("$(batch_label "$ref" "$side1")") STEP_B+=("$(batch_label "$ref" "${PLAN_SIDE[j]}")") STEP_PLAN+=("")
            done
        done
        for other in "${refs[@]:1}"; do
            STEP_KIND+=(diff) STEP_ETL+=("$etl") STEP_SITE+=("$site")
            STEP_A+=("$(batch_label "$other" "$side1")") STEP_B+=("$(batch_label "$first_ref" "$side1")") STEP_PLAN+=("")
        done
    done < <(plan_sites)
}

# Prints the steps, one per line, as `batch --dry-run` shows them.
print_batch_steps() {
    local i
    for ((i = 0; i < ${#STEP_KIND[@]}; i++)); do
        case "${STEP_KIND[i]}" in
            build) echo "build ${STEP_ETL[i]} ${STEP_A[i]}" ;;
            digest) echo "digest ${STEP_ETL[i]} ${STEP_SITE[i]} ${STEP_A[i]}" ;;
            diff) echo "diff ${STEP_A[i]} ${STEP_B[i]}" ;;
        esac
    done
}

# Checks --refs: valid refs, none twice (two refs with the same key would share labels).
check_batch_refs() {
    local refs ref keys=" "
    [ -n "$BATCH_REFS" ] || return 0
    IFS=, read -r -a refs <<<"$BATCH_REFS"
    [ "${#refs[@]}" -gt 0 ] || { echo "batch: --refs is empty" >&2; return 1; }
    for ref in "${refs[@]}"; do
        valid_ref "$ref" || { echo "batch: bad ref '$ref' in --refs" >&2; return 1; }
        case "$keys" in *" $(ref_key "$ref") "*) echo "batch: ref '$ref' is in --refs twice" >&2; return 1 ;; esac
        keys="$keys$(ref_key "$ref") "
    done
}

# batch <plan file> [--refs=r1,r2] [--stop-at=HH:MM] [--jobs=JOB,...] [--petl-ref=REF] [--user=U]
#   [--password-file=F] [--dry-run]
# Without --refs each ETL's default_ref is used. The whole plan and the options are checked before
# anything is printed or run; a bad one exits 2.
batch_command() {
    local plan=${1:-} arg rc dry_run=no
    [ -n "$plan" ] && [[ "$plan" != --* ]] || { echo "usage: compare-engines batch <plan file> [--refs=r1,r2] [--stop-at=HH:MM] [--jobs=JOB,...] [--petl-ref=REF] [--user=U] [--password-file=F] [--dry-run]" >&2; return 2; }
    shift
    reset_shared_args
    BATCH_REFS=
    for arg in "$@"; do
        case "$arg" in
            --refs=*) BATCH_REFS=${arg#--refs=} ;;
            --dry-run) dry_run=yes ;;
            --etl-ref=*) echo "batch: use --refs, not --etl-ref" >&2; return 2 ;;
            *)
                rc=0
                parse_shared_arg batch "$arg" || rc=$?
                [ "$rc" -ne 1 ] || { echo "batch: unknown option $arg" >&2; return 2; }
                [ "$rc" -eq 0 ] || return 2 ;;
        esac
    done
    check_batch_refs || return 2
    read_batch_plan "$plan" || return 2
    finish_shared_args batch "${PLAN_ETL[0]}" || return 2
    build_batch_steps || return 2
    if [ "$dry_run" = yes ]; then
        print_batch_steps
        return 0
    fi
    echo "batch: running a plan is not implemented yet; use --dry-run" >&2
    return 2
}
