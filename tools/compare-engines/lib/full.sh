# shellcheck shell=bash
# The compare-engines full command: the whole ETL load (PETL's full jobs) into a throwaway SQL Server, once
# per MySQL server, then a checksum of every warehouse column on each side. Source this file; it has no
# side effects. Needs lib/config.sh, lib/results.sh and lib/run.sh sourced first.
# Output is counts, checksums, timings, job names and the jobs' own status lines: never data values.

SQLSERVER_IMAGE="mcr.microsoft.com/mssql/server:2019-latest"
WAREHOUSE_DB="openmrs_reporting"
# Memory cap for each throwaway SQL Server, in MB: without one it takes most of the host. Set by
# --sqlserver-memory-mb.
SQLSERVER_MEMORY_MB=4096

# Runs sqlcmd inside the SQL Server container. Which sqlcmd the image has differs between versions: the
# old one (mssql-tools) and the new one (mssql-tools18, which needs -C to accept the container's own
# certificate). The wrapper script picks whichever exists. The password is in the environment
# (SQLCMDPASSWORD, which docker reads by name), never on a command line.
sqlcmd_in() { # <container> <password> <sqlcmd arguments>...
    local container=$1 password=$2
    shift 2
    SQLCMDPASSWORD=$password docker exec -i -e SQLCMDPASSWORD "$container" sh -c '
        dir=/opt/mssql-tools/bin
        extra=
        if [ -x /opt/mssql-tools18/bin/sqlcmd ]; then dir=/opt/mssql-tools18/bin; extra=-C; fi
        exec "$dir/sqlcmd" -S localhost -U sa $extra "$@"
    ' sqlcmd "$@"
}

# Prints a new SA password: random, and with upper case, lower case and a digit, which SQL Server demands.
new_sa_password() {
    local random
    random=$(LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 24) || true
    echo "Aa1$random"
}

# Appends the warehouse datasource to a config written by write_datasource_config. PETL's zl-etl reads
# it as datasources.warehouse (datasources/warehouse.yml: host, port, databaseName, user, password).
append_warehouse_datasource() { # <file> <host> <port> <password>
    {
        echo "  warehouse:"
        echo "    host: \"$2\""
        echo "    port: \"$3\""
        echo "    databaseName: \"$WAREHOUSE_DB\""
        echo "    user: \"sa\""
        echo "    password: \"$(yaml_escape "$4")\""
    } >> "$1"
}

# Starts the throwaway SQL Server for one side, waits (a bounded time) until it answers, and creates the
# warehouse database, which the ETL's jobs expect to exist. FULL_SQLSERVER names the container so that
# cleanup_run removes it if the run stops.
start_sqlserver() { # <side: a|b> <host port> <sa password>
    local name="compare-engines-sqlserver-$1" tries=0
    docker rm -f "$name" > /dev/null 2>&1 || true
    FULL_SQLSERVER=$name
    MSSQL_SA_PASSWORD=$3 docker run -d --name "$name" -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD -e "MSSQL_MEMORY_LIMIT_MB=$SQLSERVER_MEMORY_MB" \
        -p "127.0.0.1:$2:1433" "$SQLSERVER_IMAGE" > /dev/null || return 1
    until sqlcmd_in "$name" "$3" -Q "SELECT 1" < /dev/null > /dev/null 2>&1; do
        tries=$((tries + 1))
        if [ "$tries" -ge 60 ]; then
            echo "SQL Server in $name did not answer within 5 minutes" >&2
            return 1
        fi
        sleep 5
    done
    sqlcmd_in "$name" "$3" -b -Q "CREATE DATABASE $WAREHOUSE_DB" < /dev/null > /dev/null || return 1
}

# Removes the SQL Server container of the side being run.
remove_sqlserver() {
    docker rm -f "$FULL_SQLSERVER" > /dev/null
    FULL_SQLSERVER=
}

# Runs one side: a throwaway SQL Server, PETL's full jobs from the MySQL server into it, then the warehouse
# checksums, written to $RESULTS_DIR/<step>-jobs.log and <step>-warehouse.tsv. Earlier files of the step
# (left by an interrupted run) are moved aside. The jobs log keeps only PETL's job status lines. Like a
# digest run, the step counts as done only if the entrypoint printed its success line; otherwise the log
# is kept as .partial-<time>. A MySQL container is given the Docker socket because PETL starts and stops
# it itself.
run_full_step() { # <step: full-a|full-b> <full image> <host> <port> <user> <password> <container> <sql server port>
    local step=$1 image=$2 host=$3 port=$4 user=$5 password=$6 container=$7 sa_port=$8
    local log="$RESULTS_DIR/$step-jobs.log" tsv="$RESULTS_DIR/$step-warehouse.tsv" finished="$RESULTS_DIR/$step.finished"
    local rc=0 now sa_password side=${1#full-} tab
    local socket=()
    tab=$(printf '\t')
    now=$(date +%Y%m%d-%H%M%S)
    [ ! -f "$log" ] || mv "$log" "$log.partial-$now"
    [ ! -f "$tsv" ] || mv "$tsv" "$tsv.partial-$now"
    rm -f "$finished"

    sa_password=$(new_sa_password)
    # set -e does not apply here (the caller tests this function), so each failure is checked by hand
    start_sqlserver "$side" "$sa_port" "$sa_password" || { remove_sqlserver; return 1; }

    DS_CONFIG=$(mktemp)
    DS_TSV_TMP="$log.tmp"
    write_datasource_config "$DS_CONFIG" "$PETL_SITE" "$host" "$port" "$user" "$password" "$container"
    append_warehouse_datasource "$DS_CONFIG" 127.0.0.1 "$sa_port" "$sa_password"
    if [ -n "$container" ]; then
        socket=(-v /var/run/docker.sock:/var/run/docker.sock)
    fi
    # FULL_JOBS is a list of job files, so it is deliberately not quoted
    # shellcheck disable=SC2086
    docker run --rm --network host "${socket[@]}" -v "$DS_CONFIG:/home/petl/bin/config/application.yml:ro" \
        "$image" $FULL_JOBS 2>&1 \
        | awk -v flag="$finished" '
            # Driver errors quote data ("Duplicate entry '"'"'Jean'"'"'", "duplicate key value is (Jean, 12)"), so a
            # kept line is cut at its first quote; a "?" marks the cut. Tabs and carriage returns are dropped.
            # A Failed line carries a chain of causes after "after Xs: ", joined by " - caused by ". Cutting
            # the whole line at the first quote or "(" would lose the root cause, so each cause is cleaned
            # on its own (cut at its first quote or "("), and the causes are joined again.
            function cut_cause(p,    i, j) {
                i = index(p, "'"'"'")
                j = index(p, "(")
                if (i == 0 || (j > 0 && j < i)) i = j
                if (i > 0) p = substr(p, 1, i - 1) "?"
                return p
            }
            function sanitise(s,    i, rest, out, sep) {
                gsub(/[\r\t]/, "", s)
                if (s ~ /JobExecutionTask - Failed/ && match(s, /after [^:]*: /)) {
                    sep = " - caused by "
                    out = substr(s, 1, RSTART + RLENGTH - 1)
                    rest = substr(s, RSTART + RLENGTH)
                    i = index(rest, sep)
                    while (i > 0) {
                        out = out cut_cause(substr(rest, 1, i - 1)) sep
                        rest = substr(rest, i + length(sep))
                        i = index(rest, sep)
                    }
                    return out cut_cause(rest)
                }
                i = index(s, "'"'"'")
                if (i > 0) s = substr(s, 1, i - 1) "?"
                return s
            }
            /PETL execution completed successfully/ { print "yes" > flag }
            /JobExecutionTask - (Started|Succeeded|Failed)/ { print sanitise($0) }' > "$log.tmp" || rc=$?
    rm -f "$DS_CONFIG"
    DS_CONFIG=
    if [ ! -f "$finished" ]; then
        mv "$log.tmp" "$log.partial-$now"
        DS_TSV_TMP=
        remove_sqlserver
        echo "$step did not finish (PETL exit status $rc); the job status lines are kept in $log.partial-$now. Run the command again to redo this step." >&2
        return 1
    fi
    rm -f "$finished"
    mv "$log.tmp" "$log"
    DS_TSV_TMP=
    if [ "$rc" -ne 0 ]; then
        echo "$step: PETL exit status $rc, but it finished (see Failed lines in $log)" >&2
    fi

    DS_TSV_TMP="$tsv.tmp"
    sqlcmd_in "compare-engines-sqlserver-$side" "$sa_password" -d "$WAREHOUSE_DB" -b -h -1 -W -s "$tab" \
        < "$CONFIG_TOOL_DIR/templates/warehouse-checksums.sql" | awk 'NF' | LC_ALL=C sort -t "$tab" -k1,1 > "$tsv.tmp" || {
        rm -f "$tsv.tmp"
        DS_TSV_TMP=
        remove_sqlserver
        echo "$step: the warehouse checksums failed. Run the command again to redo this step." >&2
        return 1
    }
    mv "$tsv.tmp" "$tsv"
    DS_TSV_TMP=
    remove_sqlserver
}

# full <etl> <site> --a=<host:port[:container]> --b=<host:port[:container]> [--user=U]
#   [--password-file=F] [--stop-at=HH:MM] [--fresh]
# Runs full-a, full-b and full-compared with the same state file, resume, --stop-at and --fresh rules as
# compare. One SQL Server exists at a time, so memory is needed for one.
full_command() {
    local etl=${1:-} site=${2:-}
    [ -n "$etl" ] && [ -n "$site" ] || { echo "usage: compare-engines full <etl> <site> --a=host:port[:container] --b=host:port[:container] [--user=U] [--password-file=F] [--stop-at=HH:MM] [--fresh] [--sqlserver-memory-mb=4096]" >&2; return 2; }
    shift 2
    # --sqlserver-memory-mb is only for full, so it is taken out before the options compare shares
    local args=() arg
    for arg in "$@"; do
        case "$arg" in
            --sqlserver-memory-mb=*)
                SQLSERVER_MEMORY_MB=${arg#--sqlserver-memory-mb=}
                [[ "$SQLSERVER_MEMORY_MB" =~ ^[0-9]+$ ]] && [ "$SQLSERVER_MEMORY_MB" -ge 2048 ] || { echo "full: --sqlserver-memory-mb must be a number of at least 2048 (SQL Server's minimum)" >&2; return 2; } ;;
            *) args+=("$arg") ;;
        esac
    done
    parse_run_args full "${args[@]}" || return 2
    local user=$RUN_USER full_image
    full_image=$(image_tag FULL_IMAGE) || return 1
    FULL_SQLSERVER=
    prepare_run "$etl" "$site" full || return
    local password=$RUN_PASSWORD
    local host_a=$RUN_HOST_A port_a=$RUN_PORT_A container_a=$RUN_CONTAINER_A
    local host_b=$RUN_HOST_B port_b=$RUN_PORT_B container_b=$RUN_CONTAINER_B

    local step started rc
    for step in full-a full-b full-compared; do
        step_done "$step" && continue
        deadline_reached full-a full-b full-compared || return 3
        started=$SECONDS
        echo "Step $step ..."
        case "$step" in
            full-a) run_full_step full-a "$full_image" "$host_a" "$port_a" "$user" "$password" "$container_a" 14331 || return 1 ;;
            full-b) run_full_step full-b "$full_image" "$host_b" "$port_b" "$user" "$password" "$container_b" 14332 || return 1 ;;
            full-compared)
                rc=0
                compare_results "$RESULTS_DIR/full-a-warehouse.tsv" "$RESULTS_DIR/full-b-warehouse.tsv" > "$RESULTS_DIR/full-compare.tsv" || rc=$?
                [ "$rc" -le 1 ] || return "$rc"
                awk -F '\t' '{ n[$8]++ } END { for (s in n) print s ": " n[s] }' "$RESULTS_DIR/full-compare.tsv" \
                    | LC_ALL=C sort > "$RESULTS_DIR/full-summary.txt"
                if [ "$rc" -eq 1 ]; then
                    echo "Differences found: see $RESULTS_DIR/full-compare.tsv and full-summary.txt"
                else
                    echo "No differences: see $RESULTS_DIR/full-summary.txt"
                fi
                ;;
        esac
        echo "$step $((SECONDS - started))" >> "$RESULTS_DIR/state"
    done
}
