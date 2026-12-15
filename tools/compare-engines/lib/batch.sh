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
    local file=$1 line fields etl site side server pwfile n=0 bad=0 i j count rejected=" "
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
            bad=1 rejected="$rejected$etl/$site "
            continue
        fi
        if ! (load_site "$etl" "$site" > /dev/null 2>&1); then
            echo "$file line $n: Unknown site '$site' for $etl" >&2
            bad=1 rejected="$rejected$etl/$site "
            continue
        fi
        if ! valid_label "$side"; then
            echo "$file line $n: Bad side '$side': letters, digits, '.', '_', '+' and '-'" >&2
            bad=1 rejected="$rejected$etl/$site "
            continue
        fi
        if ! [[ "$server" =~ ^[^:]+:[0-9]+(:[^:]+)?$ ]]; then
            echo "$file line $n: Bad server '$server': expected host:port[:container]" >&2
            bad=1 rejected="$rejected$etl/$site "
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
        # a site that had a rejected line already has its error: it would only be told it is short
        case "$rejected" in *" ${PLAN_ETL[i]}/${PLAN_SITE[i]} "*) continue ;; esac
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

# Prints a digest's label: <ref key>-<side>, plus the +petl-<ref> and -jobs-... suffixes default_label gives to
# --petl-ref and --jobs, so batches that differ in them never share a label.
batch_label() { # <ref> <side>
    local label
    label="$(ref_key "$1")-$2"
    [ "$RUN_PETL_REF" = master ] || label="$label+petl-$(ref_key "$RUN_PETL_REF")"
    [ -z "$RUN_JOBS" ] || label="$label-jobs-${RUN_JOBS//,/+}"
    echo "$label"
}

# Builds the ordered list of steps in STEP_KIND[] (build|digest|diff), STEP_ETL[], STEP_SITE[], STEP_A[] and
# STEP_B[], from the plan and BATCH_REFS (comma-separated, or empty for each ETL's default_ref):
#   build:  A = ref
#   digest: A = label, B = ref, STEP_PLAN[] = the plan index of the server
#   diff:   A and B = the labels to diff (the site's results directory is found from the ETL and site);
#           STEP_PLAN[] = cross for a diff between two servers, which --allow-different-data covers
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
        local labels=" " label
        for ref in "${refs[@]}"; do
            for i in "${indexes[@]}"; do
                label=$(batch_label "$ref" "${PLAN_SIDE[i]}")
                case "$labels" in *" $label "*) echo "batch: $etl $site: ref and side combinations give the label $label twice" >&2; return 1 ;; esac
                labels="$labels$label "
                STEP_KIND+=(digest) STEP_ETL+=("$etl") STEP_SITE+=("$site")
                STEP_A+=("$label") STEP_B+=("$ref") STEP_PLAN+=("$i")
            done
        done
        for ref in "${refs[@]}"; do
            for j in "${indexes[@]:1}"; do
                STEP_KIND+=(diff) STEP_ETL+=("$etl") STEP_SITE+=("$site")
                STEP_A+=("$(batch_label "$ref" "$side1")") STEP_B+=("$(batch_label "$ref" "${PLAN_SIDE[j]}")") STEP_PLAN+=(cross)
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
#   [--password-file=F] [--allow-different-data] [--dry-run]
# Without --refs each ETL's default_ref is used. --allow-different-data lets the diffs between a site's
# servers go ahead when their data differs (ref-vs-ref diffs on one server never need it). The whole plan
# and the options are checked before anything is printed or run; a bad one, or a --stop-at already
# past, exits 2.
batch_command() {
    local plan=${1:-} arg rc dry_run=no
    BATCH_ALLOW_DIFFERENT=no
    [ -n "$plan" ] && [[ "$plan" != --* ]] || { echo "usage: compare-engines batch <plan file> [--refs=r1,r2] [--stop-at=HH:MM] [--jobs=JOB,...] [--petl-ref=REF] [--user=U] [--password-file=F] [--allow-different-data] [--dry-run]" >&2; return 2; }
    shift
    reset_shared_args
    BATCH_REFS=
    for arg in "$@"; do
        case "$arg" in
            --refs=*) BATCH_REFS=${arg#--refs=} ;;
            --dry-run) dry_run=yes ;;
            --allow-different-data) BATCH_ALLOW_DIFFERENT=yes ;;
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
    if [ -n "$RUN_DEADLINE" ] && [ "$(now_epoch)" -ge "$RUN_DEADLINE" ]; then
        echo "batch: --stop-at=$RUN_STOP_AT has already passed today: nothing was run" >&2
        return 2
    fi
    build_batch_steps || return 2
    check_batch_password_files "$dry_run" || return 2
    if [ "$dry_run" = yes ]; then
        print_batch_steps
        return 0
    fi
    run_batch_steps
}

# Checks the password files: --password-file and the plan's. A missing one is an error (a warning in a
# dry run) so that no step is run before it is found.
check_batch_password_files() { # <dry run: yes|no>
    local f missing=0
    for f in "$RUN_PASSWORD_FILE" "${PLAN_PWFILE[@]}"; do
        [ -n "$f" ] && [ ! -f "$f" ] || continue
        if [ "$1" = yes ]; then echo "warning: no password file $f" >&2; else echo "batch: no password file $f" >&2; missing=1; fi
    done
    [ "$missing" -eq 0 ]
}

# Writes the summary file: one line per finished site, then the site in progress, if any. It is written
# before every step, so a run that is killed leaves it showing where it was.
write_batch_summary() { # [<final line>]
    {
        printf '%s\n' "${BATCH_LINES[@]+"${BATCH_LINES[@]}"}"
        [ -z "$BATCH_CUR" ] || echo "$BATCH_CUR"
        [ -z "${1:-}" ] || echo "$1"
    } | sed '/^$/d' > "$BATCH_SUMMARY"
}

# Prints a finished diff's outcome as "<a>-vs-<b>: <status>:<n> ...", from the Statuses block of its summary.txt.
diff_outcome() { # <label a> <label b>
    local file="$RESULTS_DIR/diffs/$1-vs-$2/summary.txt"
    echo "diff $1-vs-$2: $(awk '/^Statuses:/ { on = 1; next } on && /^  / { sub(/^  /, ""); sub(/: /, ":"); printf "%s%s", sep, $0; sep = " "; next } { on = 0 }' "$file")"
}

# Records an interruption in the summary. Also run by run_digest's own INT and TERM traps.
batch_note_interrupt() {
    BATCH_CUR="$BATCH_CUR; interrupted"
    write_batch_summary
}

batch_interrupted() {
    batch_note_interrupt
    cleanup_run
    exit 130
}

install_batch_traps() {
    trap cleanup_run EXIT
    trap batch_interrupted INT TERM
}

# Runs the steps of build_batch_steps, site by site. A failed step ends its site, never the batch, except
# that --stop-at ends the batch. A failed build fails every site that needs that ETL and ref. Returns 0 if
# every site finished, 1 if any failed, 3 if stopped at --stop-at.
run_batch_steps() {
    local i j rc status=0 stopped=no allow key cur_key= site_failed=no failed_builds=" " etl site pw outcome
    local home="${COMPARE_ENGINES_HOME:-./work}" stamp n=1
    stamp=$(date +%Y%m%d-%H%M)
    BATCH_SUMMARY="$home/results/batch-$stamp.summary"
    while [ -e "$BATCH_SUMMARY" ]; do
        n=$((n + 1))
        BATCH_SUMMARY="$home/results/batch-$stamp-$n.summary"
    done
    mkdir -p "$home/results"
    BATCH_LINES=() BATCH_CUR=
    BATCH_DEFAULT_PWFILE=$RUN_PASSWORD_FILE
    RUN_FRESH=yes   # each digest is redone, and only that label's own results are moved aside
    RUN_INTERRUPT_HOOK=batch_note_interrupt
    install_batch_traps
    write_batch_summary

    for ((i = 0; i < ${#STEP_KIND[@]}; i++)); do
        etl=${STEP_ETL[i]} site=${STEP_SITE[i]} key="${STEP_ETL[i]} ${STEP_SITE[i]}"
        if [ "$key" != "$cur_key" ]; then
            [ -z "$BATCH_CUR" ] || BATCH_LINES+=("$BATCH_CUR")
            cur_key=$key site_failed=no BATCH_CUR="$key:"
            for ((j = i; j < ${#STEP_KIND[@]}; j++)); do
                [ "${STEP_ETL[j]} ${STEP_SITE[j]}" = "$key" ] || break
                if [ "${STEP_KIND[j]}" = digest ] && [[ "$failed_builds" == *" $etl/${STEP_B[j]} "* ]]; then
                    BATCH_CUR="$BATCH_CUR skipped, the build of $etl ${STEP_B[j]} failed"
                    site_failed=yes status=1
                    break
                fi
            done
        fi
        [ "$site_failed" = no ] || continue

        outcome=
        write_batch_summary
        case "${STEP_KIND[i]}" in
            build)
                rc=0
                # a recorded build is used as it is (see use_build): every site digests the same commit
                if [ -f "$(build_file "$etl" "${STEP_A[i]}" "$RUN_PETL_REF")" ]; then
                    outcome="build $etl ${STEP_A[i]}: existing"
                else
                    make_build "$etl" "${STEP_A[i]}" "$RUN_PETL_REF" || rc=$?
                    outcome="build $etl ${STEP_A[i]}: $([ "$rc" -eq 0 ] && echo ok || echo failed)"
                fi
                [ "$rc" -eq 0 ] || failed_builds="$failed_builds$etl/${STEP_A[i]} " ;;
            digest)
                pw=${PLAN_PWFILE[${STEP_PLAN[i]}]}
                [ -n "$pw" ] || pw=$BATCH_DEFAULT_PWFILE
                RUN_PASSWORD_FILE=$pw RUN_ETL_REF=${STEP_B[i]}
                rc=0
                run_digest "$etl" "$site" "${PLAN_SERVER[${STEP_PLAN[i]}]}" "${STEP_A[i]}" || rc=$?
                install_batch_traps   # run_digest installs its own
                case "$rc" in
                    0) outcome="digest ${STEP_A[i]}: ok" ;;
                    3) outcome="digest ${STEP_A[i]}: stopped at --stop-at=$RUN_STOP_AT" ;;
                    *) outcome="digest ${STEP_A[i]}: failed" ;;
                esac ;;
            diff)
                rc=0
                load_site "$etl" "$site" > /dev/null || rc=1
                # only the diffs between servers can meet different data (ref-vs-ref ones are on one server)
                allow=no
                [ "${STEP_PLAN[i]}" != cross ] || allow=$BATCH_ALLOW_DIFFERENT
                [ "$rc" -ne 0 ] || run_diff "${STEP_A[i]}" "${STEP_B[i]}" "$allow" || rc=$?
                if [ "$rc" -eq 0 ]; then outcome=$(diff_outcome "${STEP_A[i]}" "${STEP_B[i]}"); else outcome="diff ${STEP_A[i]}-vs-${STEP_B[i]}: failed"; fi ;;
        esac
        if [[ "$BATCH_CUR" == *: ]]; then BATCH_CUR="$BATCH_CUR $outcome"; else BATCH_CUR="$BATCH_CUR; $outcome"; fi
        if [ "$rc" -eq 3 ]; then
            stopped=yes
            break
        fi
        [ "$rc" -eq 0 ] || { site_failed=yes status=1; }
    done
    [ -z "$BATCH_CUR" ] || BATCH_LINES+=("$BATCH_CUR")
    BATCH_CUR=
    if [ "$stopped" = yes ]; then
        write_batch_summary "stopped at --stop-at=$RUN_STOP_AT: the sites after this one were not run"
        echo "batch: stopped at --stop-at=$RUN_STOP_AT. Summary: $BATCH_SUMMARY" >&2
        return 3
    fi
    write_batch_summary
    echo "batch: $([ "$status" -eq 0 ] && echo "every site finished" || echo "some sites failed"). Summary: $BATCH_SUMMARY"
    return "$status"
}
