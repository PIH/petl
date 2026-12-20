# shellcheck shell=bash
# The run command: runs, job by job, only what the store has no result for. Source this file after
# lib/config.sh, lib/versions.sh, lib/run.sh, lib/store.sh, lib/watchdog.sh and lib/jobrun.sh.
#
# A result is reused when its data id, the job's SQL version, the server (container and engine version) and
# PETL's digest format all match. Everything else (PETL commit, host capacity, settings) is recorded with
# the run and never matched.

RUN_LOCK_FD=
RUN_LOG=
RUN_STARTED=
RUN_SNAPSHOT=

# Prints a line and adds it to the run's log.
say() { # <text>
    echo "$*"
    [ -z "$RUN_LOG" ] || echo "$*" >> "$RUN_LOG"
}

# Prints the jobs of a build's load template for the site, in template order.
template_jobs() { # <build file>
    tr -d '\r' < "$(site_load_template "$1")" | sed -n 's/^ *- tableName: "\([^"]*\)"[[:space:]]*$/\1/p'
}

# Prints "<data> <sql> <server> <digest format> <status> <timeout limit>" for each stored result of a job,
# newest first, preferring results from the given server: those come first.
job_results() { # <site dir> <job> <server key>
    local dir r
    [ -d "$1/jobs/$2" ] || return 0
    for dir in $(ls -1 "$1/jobs/$2" | grep -v '\.tmp$' | LC_ALL=C sort -r); do
        r="$1/jobs/$2/$dir/result"
        [ -f "$r" ] || continue
        printf '%s %s %s %s %s %s\n' "$(result_value "$r" data)" "$(result_value "$r" sql)" "$(result_value "$r" server)" \
            "$(result_value "$r" digest_format)" "$(result_value "$r" status)" "$(result_value "$r" timeout_limit_s)"
    done | awk -v key="$3" '$3 == key { print; next } { rest[++n] = $0 } END { for (i = 1; i <= n; i++) print rest[i] }'
}

# Prints why a job has no reusable result: what differs from its newest earlier result (on this server
# if there is one).
run_reason() { # <site dir> <job> <data id> <sql version> <server key> <digest format>
    local data sql server format status limit reasons=()
    read -r data sql server format status limit <<< "$(job_results "$1" "$2" "$5" | head -n 1)"
    [ -n "$data" ] || { echo "no earlier run"; return 0; }
    [ "$sql" = "$4" ] || reasons+=("SQL changed")
    [ "$data" = "$3" ] || reasons+=("data changed")
    [ "$server" = "$5" ] || reasons+=("server changed")
    [ "$format" = "$6" ] || reasons+=("digest format changed")
    if [ ${#reasons[@]} -eq 0 ]; then
        if [ "$status" = error ]; then
            echo "error before (--retry-errors)"
        elif [ "$status" = timeout ] && [ "$RUN_RETRY_TIMEOUTS" = yes ]; then
            echo "timed out before (--retry-timeouts)"
        else
            echo "timeout at a shorter limit"
        fi
        return 0
    fi
    local IFS=,
    echo "${reasons[*]}" | sed 's/,/, /g'
}

# True when some server has a result for this SQL version of a job, on this data and digest format.
has_any_result() { # <site dir> <job> <data id> <sql version> <digest format>
    job_results "$1" "$2" "" | awk -v d="$3" -v s="$4" -v f="$5" '$1 == d && $2 == s && $4 == f { found = 1 } END { exit !found }'
}

# The timeout to look results up with: a timeout result counts only if its limit was at least this.
# With --retry-timeouts no timeout counts.
lookup_limit() {
    if [ "$RUN_RETRY_TIMEOUTS" = yes ]; then echo 999999999; else echo "$RUN_TIMEOUT_S"; fi
}

# Prints the stored result a job can reuse (find_result), or nothing. With --retry-errors an error is not
# reused.
usable_result() { # <site dir> <job> <data id> <sql version> <server key> <digest format> <timeout s>
    local dir
    dir=$(find_result "$@")
    [ -n "$dir" ] || return 0
    if [ "$RUN_RETRY_ERRORS" = yes ] && [ "$(result_value "$dir/result" status)" = error ]; then
        return 0
    fi
    echo "$dir"
}

# Starts a server's container if it is stopped, noting it in RUN_STARTED so it is stopped again.
run_start_server() { # <index>
    STARTED_CONTAINERS=
    start_if_stopped "${S_CONT[$1]}" "${S_HOST[$1]}" "${S_PORT[$1]}" "$RUN_USER" "$RUN_PASSWORD" || return 1
    RUN_STARTED=${STARTED_CONTAINERS# }
}

# Stops the container run_start_server started, if it did.
run_stop_server() {
    [ -z "$RUN_STARTED" ] || docker stop "$RUN_STARTED" > /dev/null || true
    RUN_STARTED=
}

# Reads the run's options into RUN_* (and the shared ones). Returns 2 on a bad or missing one.
parse_runcmd_args() { # <etl> <args>...
    local etl=$1 arg rc ref
    shift
    reset_shared_args
    S_SPEC=() RUN_REFS='' RUN_TIMEOUT_S=3600 RUN_RETRY_TIMEOUTS=no RUN_RETRY_ERRORS=no RUN_DATA_ID='' RUN_DRY=no
    for arg in "$@"; do
        case "$arg" in
            --server=*) S_SPEC+=("${arg#--server=}") ;;
            --refs=*) RUN_REFS=${arg#--refs=} ;;
            --statement-timeout=*)
                local t=${arg#--statement-timeout=}
                if [[ "$t" =~ ^([1-9][0-9]*)m$ ]]; then RUN_TIMEOUT_S=$((BASH_REMATCH[1] * 60))
                elif [[ "$t" =~ ^([1-9][0-9]*)s$ ]]; then RUN_TIMEOUT_S=${BASH_REMATCH[1]}
                else echo "run: --statement-timeout takes minutes (30m) or seconds (90s), not '$t'" >&2; return 2; fi ;;
            --retry-timeouts) RUN_RETRY_TIMEOUTS=yes ;;
            --retry-errors) RUN_RETRY_ERRORS=yes ;;
            --data-id=*) RUN_DATA_ID=${arg#--data-id=} ;;
            --dry-run) RUN_DRY=yes ;;
            --fresh) echo "run: --fresh is not an option of run: results are kept per data id" >&2; return 2 ;;
            *)
                rc=0
                parse_shared_arg run "$arg" || rc=$?
                [ "$rc" -ne 1 ] || { echo "run: unknown option $arg" >&2; return 2; }
                [ "$rc" -eq 0 ] || return 2 ;;
        esac
    done
    finish_shared_args run "$etl" || return 2
    [ -n "$RUN_REFS" ] || RUN_REFS=$RUN_ETL_REF
    for ref in ${RUN_REFS//,/ }; do
        valid_ref "$ref" || { echo "run: bad ref '$ref' in --refs" >&2; return 2; }
    done
    [ ${#S_SPEC[@]} -gt 0 ] || { echo "run: at least one --server is required" >&2; return 2; }
    [ -n "$RUN_DATA_ID" ] || { echo "run: --data-id is required: the md5 of the backup the databases came from" >&2; return 2; }
    valid_data_id "$RUN_DATA_ID" || { echo "run: bad --data-id '$RUN_DATA_ID': letters, digits, '.', '_' and '-', at most 64" >&2; return 2; }
}

# run <etl> <site> --server=host:port[:container]... --data-id=ID [--refs=r1,r2] [--jobs=...]
#   [--statement-timeout=60m] [--retry-timeouts] [--retry-errors] [--stop-at=HH:MM] [--dry-run] [--user=U] [--password-file=F]
#   [--petl-ref=REF]
# Exit: 0 every job of every ref has a result on every server; 4 some are still missing; 3 stopped at
# --stop-at; 2 bad options or servers with different data; 1 a failure; 130 Ctrl-C.
# Prints one line about a stored result: "<status>, <ms> ms", or for a timeout the statement it ended and
# how long that statement had run.
result_summary() { # <result file>
    if [ "$(result_value "$1" status)" = timeout ]; then
        echo "timeout at statement $(result_value "$1" timeout_statement) after $(human_seconds "$(result_value "$1" timeout_seconds)") (limit $(human_seconds "$(result_value "$1" timeout_limit_s)"))"
    else
        echo "$(result_value "$1" status), $(human_ms "$(result_value "$1" ms)")"
    fi
}

run_command() {
    local etl=${1:-} site=${2:-}
    [ -n "$etl" ] && [ -n "$site" ] || { echo "usage: compare-engines run <etl> <site> --server=host:port[:container]... --data-id=ID [--refs=r1,r2] ..." >&2; return 2; }
    shift 2
    parse_runcmd_args "$etl" "$@" || return 2
    ETL_NAME=$etl
    load_site "$etl" "$site" || return 2
    local sited=$RESULTS_DIR i j ref job v
    mkdir -p "$sited/runs"
    read_password || return 1
    RUN_ID=$(new_run_id)

    # 1. One run per site at a time
    exec {RUN_LOCK_FD}>> "$sited/run.lock"
    if ! flock -n "$RUN_LOCK_FD"; then
        echo "run: another run is going on $etl $site (run id $(head -n 1 "$sited/run.lock")); wait for it, or stop it" >&2
        return 1
    fi
    echo "$RUN_ID" > "$sited/run.lock"
    RUN_LOG="$sited/runs/$RUN_ID.log"
    RUN_INTERRUPT_HOOK=run_stop_server
    install_run_traps
    say "Run $RUN_ID: $etl $site, refs $RUN_REFS, data $RUN_DATA_ID, statement timeout $(human_seconds "$RUN_TIMEOUT_S")"

    # 2. The builds. Each is copied as it is now, and the run uses only the copy: a build of the same ref
    # during the run (another site's) must not change the SQL or image of jobs already planned.
    local refs=(${RUN_REFS//,/ }) builds=() snap
    RUN_SNAPSHOT=$(mktemp -d)
    for ref in "${refs[@]}"; do
        use_build "$etl" "$ref" "$RUN_PETL_REF" || return 1
        if [ -z "$(build_value "$BUILD_FILE" DIGEST_FORMAT)" ]; then
            say "The build of $etl $ref is from before digest formats were recorded: building it again (was commit $(build_value "$BUILD_FILE" ETL_COMMIT))"
            make_build "$etl" "$ref" "$RUN_PETL_REF" || return 1
        fi
        snap="$RUN_SNAPSHOT/$(ref_key "$ref")"
        cp -R "${BUILD_FILE%.env}" "$snap" && cp "$BUILD_FILE" "$snap.env" || { echo "Could not copy the build of $ref" >&2; return 1; }
        say "Ref $ref: commit $(build_value "$snap.env" ETL_COMMIT), image $(build_value "$snap.env" DIGEST_IMAGE)"
        builds+=("$snap.env")
    done

    # 3. The servers: what each is, and that they hold the same data
    S_HOST=() S_PORT=() S_CONT=() S_KEY=()
    local counts first_counts=''
    for i in "${!S_SPEC[@]}"; do
        parse_endpoint "${S_SPEC[$i]}" || return 2
        S_HOST[$i]=$ENDPOINT_HOST S_PORT[$i]=$ENDPOINT_PORT S_CONT[$i]=$ENDPOINT_CONTAINER
        run_start_server "$i" || return 1
        record_server "$sited" "$RUN_ID" "${S_SPEC[$i]}" "${S_HOST[$i]}" "${S_PORT[$i]}" "${S_CONT[$i]}" "$RUN_USER" "$RUN_PASSWORD" || { run_stop_server; return 1; }
        S_KEY[$i]=$SERVER_KEY
        counts=$(data_counts "${S_HOST[$i]}" "${S_PORT[$i]}" "$RUN_USER" "$RUN_PASSWORD") || { run_stop_server; echo "Could not read the row counts on ${S_HOST[$i]}:${S_PORT[$i]}" >&2; return 1; }
        if [ "$i" -gt 0 ] && [ "$counts" != "$first_counts" ]; then
            run_stop_server
            say "Not the same data: ${S_HOST[0]}:${S_PORT[0]} has $first_counts, ${S_HOST[$i]}:${S_PORT[$i]} has $counts. Nothing was run." >&2
            return 2
        fi
        first_counts=${first_counts:-$counts}
        run_stop_server
        say "Server ${S_KEY[$i]} (${S_HOST[$i]}:${S_PORT[$i]}): $counts"
    done
    # only once every server has the same data is the data id recorded (or checked) with its counts
    ensure_data "$sited" "$RUN_DATA_ID" "" "" "" "" "$first_counts" || return 2

    # 4. The jobs of each ref, and their SQL versions
    local E_REF=() E_JOB=() E_SQL=() E_BUILD=() jobs all_jobs=" "
    for j in "${!refs[@]}"; do
        ref=${refs[$j]}
        jobs=$(template_jobs "${builds[$j]}") || return 1
        for job in $jobs; do
            all_jobs="$all_jobs$job "
            if [ -n "$RUN_JOBS" ] && [[ ",$RUN_JOBS," != *",$job,"* ]]; then continue; fi
            v=$(job_sql_version "${builds[$j]%.env}/jobs" "$etl" "$job") || return 1
            save_sql_version "$sited" "${builds[$j]%.env}/jobs" "$etl" "$job" "$v" "$ref" "$(build_value "${builds[$j]}" ETL_COMMIT)" || return 1
            E_REF+=("$ref") E_JOB+=("$job") E_SQL+=("$v") E_BUILD+=("${builds[$j]}")
        done
    done
    for job in ${RUN_JOBS//,/ }; do
        [[ "$all_jobs" == *" $job "* ]] || { say "run: $job is not a job of $LOAD_TEMPLATE in any of $RUN_REFS" >&2; return 2; }
    done

    # 5. The plan: per server and ref, what is reused and what runs, and why
    local limit format key seen first=() rest=() e reused torun lines
    limit=$(lookup_limit)
    local -A PLAN_FIRST=() PLAN_REST=()
    for i in "${!S_SPEC[@]}"; do
        key=${S_KEY[$i]}
        seen=" "
        first=() rest=()
        say "On ${key}:"
        for ref in "${refs[@]}"; do
            reused=0 torun=0 lines=
            for e in "${!E_JOB[@]}"; do
                [ "${E_REF[$e]}" = "$ref" ] || continue
                job=${E_JOB[$e]} v=${E_SQL[$e]}
                format=$(build_value "${E_BUILD[$e]}" DIGEST_FORMAT)
                if [ -n "$(usable_result "$sited" "$job" "$RUN_DATA_ID" "$v" "$key" "$format" "$limit")" ]; then
                    reused=$((reused + 1))
                elif [[ "$seen" == *" $job/$v "* ]]; then
                    lines="$lines"$'\n'"    $job: same SQL as an earlier ref, runs once"
                else
                    seen="$seen$job/$v "
                    torun=$((torun + 1))
                    lines="$lines"$'\n'"    $job: $(run_reason "$sited" "$job" "$RUN_DATA_ID" "$v" "$key" "$format")"
                    if has_any_result "$sited" "$job" "$RUN_DATA_ID" "$v" "$format"; then rest+=("$e"); else first+=("$e"); fi
                fi
            done
            say "  $ref: $reused reused, $torun to run$lines"
        done
        PLAN_FIRST[$i]="${first[*]}"
        PLAN_REST[$i]="${rest[*]}"
    done
    if [ "$RUN_DRY" = yes ]; then
        say "Dry run: nothing was run"
        return 0
    fi

    # 6 and 7. On each server in turn: the jobs with no result anywhere first, then the rest
    local folder rc
    for i in "${!S_SPEC[@]}"; do
        [ -n "${PLAN_FIRST[$i]}${PLAN_REST[$i]}" ] || continue
        key=${S_KEY[$i]}
        run_start_server "$i" || return 1
        for e in ${PLAN_FIRST[$i]} ${PLAN_REST[$i]}; do
            if past_deadline; then
                run_stop_server
                say "Stopped: --stop-at=$RUN_STOP_AT reached"
                return 3
            fi
            job=${E_JOB[$e]}
            # one run can hold two SQL versions of a job (one per ref), so the version is in the name
            folder="$RUN_ID-$(server_slug "$key")-${E_SQL[$e]}"
            say "$(date +%H:%M:%S) $key: $job (${E_REF[$e]})"
            rc=0
            run_one_job "$sited" "${E_BUILD[$e]}" "$job" "${S_HOST[$i]}" "${S_PORT[$i]}" "$RUN_USER" "$RUN_PASSWORD" "${S_CONT[$i]}" \
                "$folder" "$RUN_TIMEOUT_S" "job=$job" "sql=${E_SQL[$e]}" "data=$RUN_DATA_ID" "server=$key" \
                "digest_format=$(build_value "${E_BUILD[$e]}" DIGEST_FORMAT)" "run_id=$RUN_ID" "etl_ref=${E_REF[$e]}" \
                "etl_commit=$(build_value "${E_BUILD[$e]}" ETL_COMMIT)" "petl_commit=$(build_value "${E_BUILD[$e]}" PETL_COMMIT)" || rc=$?
            if [ "$rc" -eq 3 ]; then
                run_stop_server
                say "Stopped: --stop-at=$RUN_STOP_AT reached during $job"
                return 3
            fi
            if [ "$rc" -eq 0 ]; then
                say "  $(result_summary "$sited/jobs/$job/$folder/result")"
            else
                say "  did not finish"
            fi
        done
        run_stop_server
    done

    # 8. What is still missing
    local missing=0
    for i in "${!S_SPEC[@]}"; do
        for e in "${!E_JOB[@]}"; do
            [ -n "$(usable_result "$sited" "${E_JOB[$e]}" "$RUN_DATA_ID" "${E_SQL[$e]}" "${S_KEY[$i]}" "$(build_value "${E_BUILD[$e]}" DIGEST_FORMAT)" "$limit")" ] ||
                missing=$((missing + 1))
        done
    done
    if [ "$missing" -gt 0 ]; then
        say "Done: $missing job results still missing (run again to retry them)"
        return 4
    fi
    say "Done: every job has a result on every server"
}
