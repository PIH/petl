# shellcheck shell=bash
# The compare-engines commands: setup (checkouts and images) and compare (an ETL site's digest pipeline
# against two MySQL servers, resumable). Source this file; it has no side effects. Needs lib/config.sh,
# lib/images.sh (for setup) and lib/results.sh sourced first.
# Output is counts, checksums, timings, job names and server settings: never data values.

# PETL's MySQL connection options, copied from distro-tools' services/petl/env.defaults
# (PETL_MYSQL_OPTIONS). ${user.timezone} is a Spring placeholder: it must reach Spring unexpanded.
PETL_MYSQL_OPTIONS='autoReconnect=true&sessionVariables=default_storage_engine%3DInnoDB&useUnicode=true&characterEncoding=UTF-8&useLegacyDatetimeCode=false&allowPublicKeyRetrieval=true&serverTimezone=${user.timezone}'

PETL_REPO_URL="https://github.com/PIH/petl.git"
MYSQL_CLIENT_IMAGE="mysql:8.4"


# Clones a repository into a directory, or updates it if it is already there, and checks out a ref (a
# branch, tag or commit) detached, so a rerun always lands on the ref's latest commit.
checkout_ref() { # <url> <dir> <ref>
    local url=$1 dir=$2 ref=$3 target
    if [ -d "$dir/.git" ]; then
        git -C "$dir" fetch --tags origin
    else
        mkdir -p "$(dirname "$dir")"
        git clone "$url" "$dir"
    fi
    if git -C "$dir" rev-parse --verify -q "origin/$ref^{commit}" > /dev/null; then
        target="origin/$ref"
    else
        target=$ref
    fi
    git -C "$dir" checkout --detach "$target"
}

# setup <etl> [--petl-ref=UHM-3175] [--etl-ref=main]: checks out src/petl and src/<etl>, builds the
# images and records their tags in images.env, where compare finds them.
setup_command() {
    local etl=${1:-} petl_ref=UHM-3175 etl_ref=main arg home="${COMPARE_ENGINES_HOME:-./work}"
    [ -n "$etl" ] || { echo "usage: compare-engines setup <etl> [--petl-ref=REF] [--etl-ref=REF]" >&2; return 2; }
    shift
    for arg in "$@"; do
        case "$arg" in
            --petl-ref=*) petl_ref=${arg#--petl-ref=} ;;
            --etl-ref=*) etl_ref=${arg#--etl-ref=} ;;
            *) echo "setup: unknown option $arg" >&2; return 2 ;;
        esac
    done
    checkout_ref "$PETL_REPO_URL" "$home/src/petl" "$petl_ref"
    checkout_ref "$(conf_header "$etl" repo)" "$home/src/$etl" "$etl_ref"
    build_petl_image
    build_etl_images "$etl"
    mkdir -p "$home"
    printf 'PETL_BASE_IMAGE=%s\nFULL_IMAGE=%s\nDIGEST_IMAGE=%s\n' \
        "$PETL_BASE_IMAGE" "$FULL_IMAGE" "$DIGEST_IMAGE" > "$home/images.env"
    echo "Images: $PETL_BASE_IMAGE $FULL_IMAGE $DIGEST_IMAGE"
}

# Prints one value from images.env, failing with a hint if setup has not run.
image_tag() { # <key>
    local file="${COMPARE_ENGINES_HOME:-./work}/images.env" value
    [ -f "$file" ] || { echo "No $file: run 'compare-engines setup <etl>' first" >&2; return 1; }
    value=$(sed -n "s/^$1=//p" "$file")
    [ -n "$value" ] || { echo "No $1 in $file: run 'compare-engines setup <etl>' again" >&2; return 1; }
    echo "$value"
}

# Splits an endpoint host:port[:container] into ENDPOINT_HOST, ENDPOINT_PORT and ENDPOINT_CONTAINER, and
# ENDPOINT_NAME (the container, or host-port), which names the side in the results directory.
parse_endpoint() { # <host:port[:container]>
    local rest
    ENDPOINT_HOST=${1%%:*}
    rest=${1#*:}
    [ "$rest" != "$1" ] || { echo "Bad endpoint '$1': expected host:port[:container]" >&2; return 1; }
    ENDPOINT_PORT=${rest%%:*}
    ENDPOINT_CONTAINER=
    [ "$rest" = "$ENDPOINT_PORT" ] || ENDPOINT_CONTAINER=${rest#*:}
    ENDPOINT_NAME=${ENDPOINT_CONTAINER:-$ENDPOINT_HOST-$ENDPOINT_PORT}
}

# Prints a value as a YAML double-quoted string's content: backslashes and double quotes escaped.
yaml_escape() { # <value>
    printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g'
}

# Writes the application.yml that gives PETL one openmrs datasource under the site's own name (a YAML
# key keeps "zl-central" exactly, where Spring's environment-variable names would not). Written with
# mode 0600 because it holds the password.
write_datasource_config() { # <file> <petl site> <host> <port> <user> <password> <container>
    local file=$1 site=$2 host=$3 port=$4 user=$5 password=$6 container=$7
    ( umask 077; : > "$file" )
    {
        echo "datasources:"
        echo "  openmrs:"
        echo "    $site:"
        echo "      host: \"$(yaml_escape "$host")\""
        echo "      port: \"$port\""
        echo "      databaseName: \"openmrs\""
        echo "      user: \"$(yaml_escape "$user")\""
        echo "      password: \"$(yaml_escape "$password")\""
        echo "      options: \"$PETL_MYSQL_OPTIONS\""
        if [ -n "$container" ]; then
            echo "      containerName: \"$(yaml_escape "$container")\""
        fi
    } >> "$file"
}

# Removes what a run leaves behind if it stops: the datasource config (it holds the password) and a
# half-written TSV.
cleanup_run() {
    rm -f "${DS_CONFIG:-}" "${DS_TSV_TMP:-}"
    DS_CONFIG=
    DS_TSV_TMP=
}

# Runs one side's digest job and writes its result lines to $RESULTS_DIR/<step>.tsv. An existing TSV
# (left by an interrupted run) is moved aside first. PETL's log goes only through extract_results.
# The step counts as done only if the entrypoint printed its success line: PETL exits nonzero, or the
# line is missing, when Java ran out of memory, the server stopped or the run was killed. A container
# is given the Docker socket because PETL starts and stops it itself (as it does on petl-test).
run_digest_step() { # <step: digest-a|digest-b> <digest image> <host> <port> <user> <password> <container>
    local step=$1 image=$2 host=$3 port=$4 user=$5 password=$6 container=$7
    local tsv="$RESULTS_DIR/$step.tsv" finished="$RESULTS_DIR/$step.finished" rc=0 now
    local socket=()
    now=$(date +%Y%m%d-%H%M%S)
    if [ -f "$tsv" ]; then
        mv "$tsv" "$tsv.partial-$now"
    fi
    rm -f "$finished"
    DS_CONFIG=$(mktemp)
    DS_TSV_TMP="$tsv.tmp"
    write_datasource_config "$DS_CONFIG" "$PETL_SITE" "$host" "$port" "$user" "$password" "$container"
    if [ -n "$container" ]; then
        socket=(-v /var/run/docker.sock:/var/run/docker.sock)
    fi
    docker run --rm --network host "${socket[@]}" -v "$DS_CONFIG:/home/petl/bin/config/application.yml:ro" \
        "$image" "compare-$PETL_SITE.yml" 2>&1 \
        | awk -v flag="$finished" '/PETL execution completed successfully/ { print "yes" > flag } { print }' \
        | extract_results > "$tsv.tmp" || rc=$?
    rm -f "$DS_CONFIG"
    DS_CONFIG=
    if [ ! -f "$finished" ]; then
        mv "$tsv.tmp" "$tsv.partial-$now"
        DS_TSV_TMP=
        echo "$step did not finish (PETL exit status $rc); what it printed is kept in $tsv.partial-$now. Run the command again to redo this step." >&2
        return 1
    fi
    rm -f "$finished"
    mv "$tsv.tmp" "$tsv"
    DS_TSV_TMP=
    if [ "$rc" -ne 0 ]; then
        echo "$step: PETL exit status $rc, but it finished (see error rows in $tsv)" >&2
    fi
}

# Runs one SQL statement on a server with the mysql client image and prints the tab-separated rows. The
# password goes in the environment (docker reads it by name), never on a command line.
mysql_query() { # <host> <port> <user> <password> <statement>
    MYSQL_PWD=$4 docker run --rm --network host -e MYSQL_PWD "$MYSQL_CLIENT_IMAGE" \
        mysql -h "$1" -P "$2" -u "$3" -N -B -e "$5"
}

# Prints "name<TAB>value-a<TAB>value-b" for every server variable whose value differs between two files
# of "name<TAB>value" lines.
differing_variables() { # <file a> <file b>
    awk -F '\t' -v OFS='\t' 'NR == FNR { a[$1] = $2; next } ($1 in a) && a[$1] != $2 { print $1, a[$1], $2 }' "$1" "$2" \
        | LC_ALL=C sort
}

# Starts a container if it is stopped (PETL stops the ones it started) and waits, for a bounded time, until
# its server answers. Adds the container's name to STARTED_CONTAINERS when it was the one to start it.
start_if_stopped() { # <container> <host> <port> <user> <password>
    local container=$1 tries=0
    [ -n "$container" ] || return 0
    if [ "$(docker inspect -f '{{.State.Running}}' "$container")" = true ]; then
        return 0
    fi
    docker start "$container" > /dev/null
    STARTED_CONTAINERS="$STARTED_CONTAINERS $container"
    until mysql_query "$2" "$3" "$4" "$5" "SELECT 1" > /dev/null 2>&1; do
        tries=$((tries + 1))
        if [ "$tries" -ge 60 ]; then
            echo "$container did not answer within 5 minutes of being started" >&2
            return 1
        fi
        sleep 5
    done
}

# Writes the body of summary.txt to stdout: counts per status, commits, image tags, server versions,
# differing server variables, the host's size and each step's seconds.
summary_body() { # <host a> <port a> <host b> <port b> <user> <password> <compared seconds>
    local src="${COMPARE_ENGINES_HOME:-./work}/src" etl=$ETL_NAME
    local vars_a="$RESULTS_DIR/.vars-a" vars_b="$RESULTS_DIR/.vars-b"
    local version_a version_b
    # set -e does not apply inside a function run from &&, so each query is checked by hand
    mysql_query "$1" "$2" "$5" "$6" "SHOW GLOBAL VARIABLES" > "$vars_a" || return 1
    mysql_query "$3" "$4" "$5" "$6" "SHOW GLOBAL VARIABLES" > "$vars_b" || return 1
    version_a=$(mysql_query "$1" "$2" "$5" "$6" "SELECT @@version") || return 1
    version_b=$(mysql_query "$3" "$4" "$5" "$6" "SELECT @@version") || return 1
    echo "Statuses:"
    awk -F '\t' '{ n[$8]++ } END { for (s in n) print "  " s ": " n[s] }' "$RESULTS_DIR/compare.tsv" | LC_ALL=C sort
    echo "petl commit: $(git -C "$src/petl" rev-parse HEAD)"
    echo "$etl commit: $(git -C "$src/$etl" rev-parse HEAD)"
    echo "petl image: $(image_tag PETL_BASE_IMAGE)"
    echo "full image: $(image_tag FULL_IMAGE)"
    echo "digest image: $(image_tag DIGEST_IMAGE)"
    echo "version a: $version_a"
    echo "version b: $version_b"
    echo "Variables that differ (name, a, b):"
    differing_variables "$vars_a" "$vars_b" | sed 's/^/  /'
    echo "nproc: $(nproc)"
    echo "memory: $(awk '/^MemTotal:/ { print $2 " kB" }' /proc/meminfo)"
    echo "Seconds per step:"
    awk '{ print "  " $1 ": " $2 }' "$RESULTS_DIR/state"
    echo "  compared: $7"
    rm -f "$vars_a" "$vars_b"
}

# Writes summary.txt. A stopped endpoint with a container is started for the queries and stopped again
# afterwards, only if this function started it. summary.txt appears only when the whole body worked.
write_summary() { # <host a> <port a> <container a> <host b> <port b> <container b> <user> <password> <compared seconds>
    local rc=0 container
    STARTED_CONTAINERS=
    {
        start_if_stopped "$3" "$1" "$2" "$7" "$8" &&
        start_if_stopped "$6" "$4" "$5" "$7" "$8" &&
        summary_body "$1" "$2" "$4" "$5" "$7" "$8" "$9" > "$RESULTS_DIR/summary.txt.tmp"
    } || rc=$?
    for container in $STARTED_CONTAINERS; do
        docker stop "$container" > /dev/null || true
    done
    if [ "$rc" -ne 0 ]; then
        rm -f "$RESULTS_DIR/summary.txt.tmp" "$RESULTS_DIR/.vars-a" "$RESULTS_DIR/.vars-b"
        echo "Could not write the summary; run the command again to redo the compared step." >&2
        return 1
    fi
    mv "$RESULTS_DIR/summary.txt.tmp" "$RESULTS_DIR/summary.txt"
}

# True when a step is already recorded as done in the state file.
step_done() { # <step>
    [ -f "$RESULTS_DIR/state" ] && grep -q "^$1 " "$RESULTS_DIR/state"
}

# Prints today's date as YYYY-MM-DD. A function so tests can replace it.
today_ymd() {
    date +%Y-%m-%d
}

# Prints the current time in epoch seconds. A function so tests can replace it.
now_epoch() {
    date +%s
}

# compare <etl> <site> --a=<host:port[:container]> --b=<host:port[:container]> [--user=U]
#   [--password-file=F] [--stop-at=HH:MM] [--fresh]
# Runs digest-a, digest-b and compared, recording each in $RESULTS_DIR/state, and skips the ones already
# done. Before each step it checks --stop-at (today's HH:MM, fixed when the command starts, so a step that
# runs past midnight still stops): when reached it prints what is left and returns 3. The results are
# for one day: the nightly refresh replaces the databases, so resuming on another day needs --fresh,
# which moves the old results aside and starts over.
compare_command() {
    local etl=${1:-} site=${2:-} spec_a= spec_b= user=root password_file= stop_at= fresh=no have_stop=no arg
    [ -n "$etl" ] && [ -n "$site" ] || { echo "usage: compare-engines compare <etl> <site> --a=host:port[:container] --b=host:port[:container] [--user=U] [--password-file=F] [--stop-at=HH:MM] [--fresh]" >&2; return 2; }
    shift 2
    for arg in "$@"; do
        case "$arg" in
            --a=*) spec_a=${arg#--a=} ;;
            --b=*) spec_b=${arg#--b=} ;;
            --user=*) user=${arg#--user=} ;;
            --password-file=*) password_file=${arg#--password-file=} ;;
            --stop-at=*) stop_at=${arg#--stop-at=}; have_stop=yes ;;
            --fresh) fresh=yes ;;
            *) echo "compare: unknown option $arg" >&2; return 2 ;;
        esac
    done
    [ -n "$spec_a" ] && [ -n "$spec_b" ] || { echo "compare: --a and --b are required" >&2; return 2; }
    local deadline=
    if [ "$have_stop" = yes ]; then
        [[ "$stop_at" =~ ^([01][0-9]|2[0-3]):[0-5][0-9]$ ]] || { echo "compare: --stop-at must be HH:MM (24 hours, two digits each), not '$stop_at'" >&2; return 2; }
        deadline=$(date -d "$(today_ymd) $stop_at" +%s) || return 2
    fi

    ETL_NAME=$etl
    load_site "$etl" "$site" || return 1
    parse_endpoint "$spec_a" || return 2
    local host_a=$ENDPOINT_HOST port_a=$ENDPOINT_PORT container_a=$ENDPOINT_CONTAINER name_a=$ENDPOINT_NAME
    parse_endpoint "$spec_b" || return 2
    local host_b=$ENDPOINT_HOST port_b=$ENDPOINT_PORT container_b=$ENDPOINT_CONTAINER name_b=$ENDPOINT_NAME
    RESULTS_DIR="$RESULTS_DIR/$name_a-vs-$name_b"

    if [ "$fresh" = yes ] && [ -d "$RESULTS_DIR" ]; then
        mv "$RESULTS_DIR" "$RESULTS_DIR.old-$(date +%Y%m%d-%H%M%S)"
    fi
    if [ -f "$RESULTS_DIR/run-date" ] && [ "$(cat "$RESULTS_DIR/run-date")" != "$(today_ymd)" ]; then
        echo "Results in $RESULTS_DIR are from $(cat "$RESULTS_DIR/run-date"), and the databases may have been refreshed since. Use --fresh to start over." >&2
        return 2
    fi
    mkdir -p "$RESULTS_DIR"
    [ -f "$RESULTS_DIR/run-date" ] || today_ymd > "$RESULTS_DIR/run-date"

    local password=
    if [ -n "$password_file" ]; then
        [ -f "$password_file" ] || { echo "No password file $password_file" >&2; return 1; }
        password=$(cat "$password_file")
    fi
    local digest_image
    digest_image=$(image_tag DIGEST_IMAGE) || return 1

    # Remove the password-bearing config and a half-written TSV however the run ends. INT and TERM
    # must also end the run: otherwise bash would carry on and start the next step.
    DS_CONFIG=
    DS_TSV_TMP=
    trap cleanup_run EXIT
    trap 'cleanup_run; exit 130' INT
    trap 'cleanup_run; exit 143' TERM

    local step started left s rc
    for step in digest-a digest-b compared; do
        step_done "$step" && continue
        if [ -n "$deadline" ] && [ "$(now_epoch)" -ge "$deadline" ]; then
            left=
            for s in digest-a digest-b compared; do
                step_done "$s" || left="$left $s"
            done
            echo "Stopped: --stop-at=$stop_at reached. Steps left:$left" >&2
            return 3
        fi
        started=$SECONDS
        echo "Step $step ..."
        case "$step" in
            digest-a) run_digest_step digest-a "$digest_image" "$host_a" "$port_a" "$user" "$password" "$container_a" || return 1 ;;
            digest-b) run_digest_step digest-b "$digest_image" "$host_b" "$port_b" "$user" "$password" "$container_b" || return 1 ;;
            compared)
                rc=0
                compare_results "$RESULTS_DIR/digest-a.tsv" "$RESULTS_DIR/digest-b.tsv" > "$RESULTS_DIR/compare.tsv" || rc=$?
                [ "$rc" -le 1 ] || return "$rc"
                # The step is recorded only after the summary is written, so a failed query can be redone
                write_summary "$host_a" "$port_a" "$container_a" "$host_b" "$port_b" "$container_b" \
                    "$user" "$password" "$((SECONDS - started))" || return 1
                if [ "$rc" -eq 1 ]; then
                    echo "Differences found: see $RESULTS_DIR/compare.tsv and summary.txt"
                else
                    echo "No differences: see $RESULTS_DIR/summary.txt"
                fi
                ;;
        esac
        echo "$step $((SECONDS - started))" >> "$RESULTS_DIR/state"
    done
}
