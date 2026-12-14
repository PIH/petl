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

# setup <etl> [--petl-ref=master] [--etl-ref=main]: checks out src/petl and src/<etl>, builds the
# images and records their tags in images-<etl>.env, where compare and full find them.
setup_command() {
    local etl=${1:-} petl_ref=master etl_ref=main arg home="${COMPARE_ENGINES_HOME:-./work}"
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
        "$PETL_BASE_IMAGE" "$FULL_IMAGE" "$DIGEST_IMAGE" > "$home/images-$etl.env"
    echo "Images: $PETL_BASE_IMAGE $FULL_IMAGE $DIGEST_IMAGE"
}

# Prints one value from an ETL's images-<etl>.env, failing with a hint if setup has not run for it. One file
# per ETL, so setting up a second ETL does not overwrite the first one's tags.
image_tag() { # <etl> <key>
    local file="${COMPARE_ENGINES_HOME:-./work}/images-$1.env" value
    [ -f "$file" ] || { echo "No $file: run 'compare-engines setup $1' first" >&2; return 1; }
    value=$(sed -n "s/^$2=//p" "$file")
    [ -n "$value" ] || { echo "No $2 in $file: run 'compare-engines setup $1' again" >&2; return 1; }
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

# Stops what a PETL run started, when the run is cut off or interrupted: the PETL container, by the name
# the step gave it (timeout runs docker in its own process group, so Ctrl-C and TERM never reach it), and
# the MySQL endpoint container the step was given, which PETL starts itself and would have stopped in its
# own cleanup, had it been allowed to finish. Both quietly, and only if they exist.
stop_petl_run() {
    if [ -n "${PETL_CONTAINER:-}" ]; then
        docker rm -f "$PETL_CONTAINER" > /dev/null 2>&1 || true
    fi
    if [ -n "${STEP_ENDPOINT_CONTAINER:-}" ]; then
        docker stop "$STEP_ENDPOINT_CONTAINER" > /dev/null 2>&1 || true
    fi
    PETL_CONTAINER=
    STEP_ENDPOINT_CONTAINER=
}

# Removes what a run leaves behind if it stops: the datasource config (it holds the password), the
# unfinished step's temporary files (DS_TSV_TMP and its siblings: jobs log, statements, finished marker),
# and the throwaway SQL Server container of a full run (FULL_SQLSERVER, empty otherwise).
cleanup_run() {
    stop_petl_run
    rm -f "${DS_CONFIG:-}" "${DS_TSV_TMP:-}" "${DS_STEP_TMP[@]+"${DS_STEP_TMP[@]}"}"
    DS_CONFIG=
    DS_TSV_TMP=
    DS_STEP_TMP=()
    if [ -n "${FULL_SQLSERVER:-}" ]; then
        docker rm -f "$FULL_SQLSERVER" > /dev/null 2>&1 || true
        FULL_SQLSERVER=
    fi
}

# Sets PETL_TIMEOUT to the command words that cut a PETL run off at the --stop-at deadline (timeout
# <seconds left>), or to nothing when there is no deadline. At least one second, so an already reached
# deadline cannot give timeout a zero, which means "no limit".
set_petl_timeout() {
    local left
    PETL_TIMEOUT=()
    [ -n "${RUN_DEADLINE:-}" ] || return 0
    left=$((RUN_DEADLINE - $(now_epoch)))
    [ "$left" -ge 1 ] || left=1
    PETL_TIMEOUT=(timeout "$left")
}

# Names the PETL container of a step (unique to this run, so stop_petl_run can remove it) and notes the
# endpoint container the step was given. Sets PETL_CONTAINER and STEP_ENDPOINT_CONTAINER.
begin_petl_run() { # <step> <endpoint container>
    PETL_CONTAINER="compare-engines-$ETL_NAME-$PETL_SITE-$1-$$"
    STEP_ENDPOINT_CONTAINER=$2
}

# True when --stop-at was given and has been reached. Used after a step that did not finish, to tell a run
# cut off by the deadline from one that failed.
past_deadline() {
    [ -n "${RUN_DEADLINE:-}" ] && [ "$(now_epoch)" -ge "$RUN_DEADLINE" ]
}

# Says that a step was stopped at the deadline, which run_digest_step and run_full_step return as 3.
report_deadline_stop() { # <step> <kept file>
    echo "Stopped at the deadline: --stop-at=$RUN_STOP_AT was reached while $1 was running, so it was stopped; what it printed is kept in $2. Run the command again to redo this step." >&2
}

# Prints the time zone PETL runs in: PETL_TZ, else the host's, else UTC. Production PETL runs on the host,
# so its JVM is in the host's zone; in a container it would be in UTC, and with serverTimezone=${user.timezone}
# the driver would then take the database to be in UTC too. A function so tests can replace it.
petl_timezone() {
    local zone=${PETL_TZ:-}
    [ -n "$zone" ] || zone=$(cat /etc/timezone 2> /dev/null) || true
    [ -n "$zone" ] || zone=$(readlink /etc/localtime 2> /dev/null | sed -n 's#.*/zoneinfo/##p')
    echo "${zone:-UTC}"
}

# Prints today's date (YYYY-MM-DD) in PETL's time zone, the zone the databases are in. A function so tests
# can replace it.
petl_date() {
    TZ=$(petl_timezone) date +%Y-%m-%d
}

# Prints the distinct dates the digest steps ran on, as recorded in digest-a.dates and digest-b.dates.
# Results that use the current date (an age, "the past year") can differ when there is more than one.
digest_dates() {
    cat "$RESULTS_DIR/digest-a.dates" "$RESULTS_DIR/digest-b.dates" 2> /dev/null | tr ' ' '\n' | sed '/^$/d' \
        | LC_ALL=C sort -u | tr '\n' ' ' | sed 's/ $//'
}

# Runs one side's digest job and writes its result lines to $RESULTS_DIR/<step>.tsv, each extract
# statement's time to <step>-statements.tsv, and PETL's cleaned job status lines to <step>-jobs.log. Earlier files of the step (left by an interrupted run) are moved
# aside. PETL's log goes only through scan_petl_output and extract_results. The step counts as done only
# if the entrypoint printed its success line: PETL exits nonzero, or the line is missing, when Java ran
# out of memory, the server stopped or the run was killed. Then both files are kept as .partial-<time>
# and the last job lines are shown. With --stop-at the run is also cut off at the deadline (timeout sends
# TERM, which docker passes to the container; --init makes PETL's JVM receive it) and the step returns 3.
# A container is given the Docker socket because PETL starts and stops it itself (as it does on petl-test).
# The site's load template in the ETL checkout the images were built from (load_site sets LOAD_TEMPLATE).
site_load_template() { # <etl>
    printf '%s\n' "${COMPARE_ENGINES_HOME:-./work}/src/$1/jobs/$LOAD_TEMPLATE"
}

# Fails, naming them, if any of the jobs (comma-separated) is not a `- tableName: "<job>"` line of the
# site's load template: a misspelt job would otherwise give an empty comparison that looks like a pass.
check_jobs_in_template() { # <etl> <jobs>
    local template job missing=()
    template=$(site_load_template "$1")
    [ -f "$template" ] || { echo "No load template $template (run setup first)" >&2; return 1; }
    for job in ${2//,/ }; do
        tr -d '\r' < "$template" | grep -q "^ *- tableName: \"$job\"\$" || missing+=("$job")
    done
    [ ${#missing[@]} -eq 0 ] || { echo "Not a job in $LOAD_TEMPLATE: ${missing[*]}" >&2; return 1; }
}

# For --jobs: writes jobs-<load template>, the site's load template with only those jobs' tableName lines
# left, and compare-jobs-<site>.yml, which runs it as compare-<site>.yml runs the whole template. Both are
# mounted into the digest container, so the images stay as they are.
write_jobs_only() { # <etl> <jobs> <directory>
    local template
    template=$(site_load_template "$1")
    mkdir -p "$3"
    # A left-out job's item is dropped whole: its `- tableName` line and the more-indented lines under it
    # (any other keys of that item), so they cannot attach to the item before it.
    tr -d '\r' < "$template" | awk -v jobs=",$2," '
        { indent = match($0, /[^ ]/) - 1 }
        skipping && indent > skip_indent { next }
        { skipping = 0 }
        /^ *- tableName: "/ {
            name = $0
            sub(/^ *- tableName: "/, "", name)
            sub(/".*/, "", name)
            if (index(jobs, "," name ",") == 0) { skipping = 1; skip_indent = indent; next }
        }
        { print }
    ' > "$3/jobs-$LOAD_TEMPLATE" || return 1
    cat > "$3/compare-jobs-$PETL_SITE.yml" <<YML || return 1
type: "iterating-job"
description: "Digest the extractions $2 for $PETL_SITE"
configuration:
  iterations:
    - siteName: "$PETL_SITE"
      partitionNum: "$PARTITION"
  jobTemplate:
    path: "jobs-$LOAD_TEMPLATE"
YML
}

run_digest_step() { # <step: digest-a|digest-b> <digest image> <host> <port> <user> <password> <container>
    local step=$1 image=$2 host=$3 port=$4 user=$5 password=$6 container=$7
    local tsv="$RESULTS_DIR/$step.tsv" log="$RESULTS_DIR/$step-jobs.log" finished="$RESULTS_DIR/$step.finished" rc=0 now started_on
    local statements="$RESULTS_DIR/$step-statements.tsv"
    local socket=()
    now=$(date +%Y%m%d-%H%M%S)
    [ ! -f "$tsv" ] || mv "$tsv" "$tsv.partial-$now"
    [ ! -f "$log" ] || mv "$log" "$log.partial-$now"
    [ ! -f "$statements" ] || mv "$statements" "$statements.partial-$now"
    rm -f "$finished"
    DS_CONFIG=$(mktemp)
    DS_TSV_TMP="$tsv.tmp"
    DS_STEP_TMP=("$log.tmp" "$statements.tmp" "$statements.tmp.unsorted" "$finished")
    write_datasource_config "$DS_CONFIG" "$PETL_SITE" "$host" "$port" "$user" "$password" "$container"
    if [ -n "$container" ]; then
        socket=(-v /var/run/docker.sock:/var/run/docker.sock)
    fi
    # With --jobs, the two job files written by write_jobs_only are mounted beside the image's, and run instead
    local job="compare-$PETL_SITE.yml" jobs_only=()
    if [ -n "${JOBS_ONLY_DIR:-}" ]; then
        job="compare-jobs-$PETL_SITE.yml"
        jobs_only=(-v "$JOBS_ONLY_DIR/$job:/home/petl/configurations/jobs/$job:ro"
            -v "$JOBS_ONLY_DIR/jobs-$LOAD_TEMPLATE:/home/petl/configurations/jobs/jobs-$LOAD_TEMPLATE:ro")
    fi
    set_petl_timeout
    begin_petl_run "$step" "$container"
    started_on=$(petl_date)
    "${PETL_TIMEOUT[@]}" docker run --rm --init --name "$PETL_CONTAINER" --network host -e "TZ=$(petl_timezone)" "${socket[@]}" -v "$DS_CONFIG:/home/petl/bin/config/application.yml:ro" \
        "${jobs_only[@]}" "$image" "$job" 2>&1 \
        | scan_petl_output "$finished" "$log.tmp" \
        | extract_results "$statements.tmp" > "$tsv.tmp" || rc=$?
    rm -f "$DS_CONFIG"
    DS_CONFIG=
    # a step cut off by the deadline leaves its containers running (timeout only signals docker); stop them
    if [ ! -f "$finished" ] && past_deadline; then
        stop_petl_run
    fi
    PETL_CONTAINER=
    STEP_ENDPOINT_CONTAINER=
    if [ ! -f "$finished" ]; then
        mv "$tsv.tmp" "$tsv.partial-$now"
        mv "$log.tmp" "$log.partial-$now"
        mv "$statements.tmp" "$statements.partial-$now" 2> /dev/null || true
        DS_TSV_TMP=
        DS_STEP_TMP=()
        if past_deadline; then
            report_deadline_stop "$step" "$tsv.partial-$now"
            show_jobs_log_tail "$log.partial-$now"
            return 3
        fi
        echo "$step did not finish (PETL exit status $rc); what it printed is kept in $tsv.partial-$now and $log.partial-$now. Run the command again to redo this step." >&2
        show_jobs_log_tail "$log.partial-$now"
        return 1
    fi
    rm -f "$finished"
    mv "$tsv.tmp" "$tsv"
    mv "$log.tmp" "$log"
    mv "$statements.tmp" "$statements"
    echo "$started_on $(petl_date)" > "$RESULTS_DIR/$step.dates"
    DS_TSV_TMP=
    DS_STEP_TMP=()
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
    echo "petl image: $(image_tag "$etl" PETL_BASE_IMAGE)"
    echo "full image: $(image_tag "$etl" FULL_IMAGE)"
    echo "digest image: $(image_tag "$etl" DIGEST_IMAGE)"
    echo "version a: $version_a"
    echo "version b: $version_b"
    echo "Variables that differ (name, a, b):"
    differing_variables "$vars_a" "$vars_b" | sed 's/^/  /'
    echo "nproc: $(nproc)"
    echo "memory: $(awk '/^MemTotal:/ { print $2 " kB" }' /proc/meminfo)"
    echo "Dates the digests ran on ($(petl_timezone)): $(digest_dates)"
    if [ "$(digest_dates | wc -w)" -gt 1 ]; then
        echo "WARNING: the digests did not all run on the same date, so results that use the current date can differ"
    fi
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

# Reads the options compare and full share into RUN_SPEC_A, RUN_SPEC_B, RUN_USER, RUN_PASSWORD_FILE,
# RUN_STOP_AT, RUN_DEADLINE (epoch seconds, or empty) and RUN_FRESH. Returns 2 on a bad or missing one.
# --stop-at is today's HH:MM, turned into a deadline when the command starts, so a step that runs past
# midnight still stops.
parse_run_args() { # <command name> <args>...
    local name=$1 arg have_stop=no
    shift
    RUN_SPEC_A= RUN_SPEC_B= RUN_USER=root RUN_PASSWORD_FILE= RUN_STOP_AT= RUN_DEADLINE= RUN_FRESH=no RUN_JOBS=
    for arg in "$@"; do
        case "$arg" in
            --a=*) RUN_SPEC_A=${arg#--a=} ;;
            --b=*) RUN_SPEC_B=${arg#--b=} ;;
            --user=*) RUN_USER=${arg#--user=} ;;
            --password-file=*) RUN_PASSWORD_FILE=${arg#--password-file=} ;;
            --stop-at=*) RUN_STOP_AT=${arg#--stop-at=}; have_stop=yes ;;
            --fresh) RUN_FRESH=yes ;;
            --jobs=*)
                RUN_JOBS=${arg#--jobs=}
                [[ "$RUN_JOBS" =~ ^[A-Za-z0-9_]+(,[A-Za-z0-9_]+)*$ ]] || { echo "$name: --jobs takes job names separated by commas, not '$RUN_JOBS'" >&2; return 2; } ;;
            *) echo "$name: unknown option $arg" >&2; return 2 ;;
        esac
    done
    [ -n "$RUN_SPEC_A" ] && [ -n "$RUN_SPEC_B" ] || { echo "$name: --a and --b are required" >&2; return 2; }
    if [ "$have_stop" = yes ]; then
        [[ "$RUN_STOP_AT" =~ ^([01][0-9]|2[0-3]):[0-5][0-9]$ ]] || { echo "$name: --stop-at must be HH:MM (24 hours, two digits each), not '$RUN_STOP_AT'" >&2; return 2; }
        RUN_DEADLINE=$(date -d "$(today_ymd) $RUN_STOP_AT" +%s) || return 2
    fi
}

# Loads the site and the two endpoints (RUN_HOST_A, RUN_PORT_A, RUN_CONTAINER_A, and the same for B),
# points RESULTS_DIR at <site>/<a>-vs-<b> and handles --fresh and the run date, reads the password into
# RUN_PASSWORD, and installs the traps that remove the password-bearing config and half-written TSV
# however the run ends. INT and TERM must also end the run: otherwise bash would carry on and start the
# next step. Results are for one day: the nightly refresh replaces the databases, so resuming on another
# day needs --fresh, which moves the old results aside and starts over.
prepare_run() { # <etl> <site> <command name>
    local etl=$1 site=$2 name_a name_b
    ETL_NAME=$etl
    load_site "$etl" "$site" || return 1
    parse_endpoint "$RUN_SPEC_A" || return 2
    RUN_HOST_A=$ENDPOINT_HOST RUN_PORT_A=$ENDPOINT_PORT RUN_CONTAINER_A=$ENDPOINT_CONTAINER name_a=$ENDPOINT_NAME
    parse_endpoint "$RUN_SPEC_B" || return 2
    RUN_HOST_B=$ENDPOINT_HOST RUN_PORT_B=$ENDPOINT_PORT RUN_CONTAINER_B=$ENDPOINT_CONTAINER name_b=$ENDPOINT_NAME
    RESULTS_DIR="$RESULTS_DIR/$name_a-vs-$name_b"
    JOBS_ONLY_DIR=
    if [ -n "$RUN_JOBS" ]; then
        # Checked before the results directory is made, so a misspelt job leaves nothing behind
        check_jobs_in_template "$etl" "$RUN_JOBS" || return 2
        RESULTS_DIR="$RESULTS_DIR-jobs-${RUN_JOBS//,/+}"
    fi

    if [ "$RUN_FRESH" = yes ] && [ -d "$RESULTS_DIR" ]; then
        mv "$RESULTS_DIR" "$RESULTS_DIR.old-$(date +%Y%m%d-%H%M%S)"
    fi
    if [ -f "$RESULTS_DIR/run-date" ] && [ "$(cat "$RESULTS_DIR/run-date")" != "$(today_ymd)" ]; then
        echo "Results in $RESULTS_DIR are from $(cat "$RESULTS_DIR/run-date"), and the databases may have been refreshed since. Use --fresh to start over." >&2
        return 2
    fi
    mkdir -p "$RESULTS_DIR"
    [ -f "$RESULTS_DIR/run-date" ] || today_ymd > "$RESULTS_DIR/run-date"
    if [ -n "$RUN_JOBS" ]; then
        JOBS_ONLY_DIR="$RESULTS_DIR/jobs-only"
        write_jobs_only "$etl" "$RUN_JOBS" "$JOBS_ONLY_DIR" || return 1
    fi

    RUN_PASSWORD=
    if [ -n "$RUN_PASSWORD_FILE" ]; then
        [ -f "$RUN_PASSWORD_FILE" ] || { echo "No password file $RUN_PASSWORD_FILE" >&2; return 1; }
        RUN_PASSWORD=$(cat "$RUN_PASSWORD_FILE")
    fi

    DS_CONFIG=
    DS_TSV_TMP=
    DS_STEP_TMP=()
    trap cleanup_run EXIT
    trap 'cleanup_run; exit 130' INT
    trap 'cleanup_run; exit 143' TERM
}

# Returns 3, saying which of the given steps are left, if --stop-at has been reached; else 0.
deadline_reached() { # <steps>...
    local s left=
    [ -n "$RUN_DEADLINE" ] && [ "$(now_epoch)" -ge "$RUN_DEADLINE" ] || return 0
    for s in "$@"; do
        step_done "$s" || left="$left $s"
    done
    echo "Stopped: --stop-at=$RUN_STOP_AT reached. Steps left:$left" >&2
    return 3
}

# compare <etl> <site> --a=<host:port[:container]> --b=<host:port[:container]> [--user=U]
#   [--password-file=F] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]
# Runs digest-a, digest-b and compared, recording each in $RESULTS_DIR/state, and skips the ones already
# done. Before each step it checks --stop-at: when reached it prints what is left and returns 3.
compare_command() {
    local etl=${1:-} site=${2:-}
    [ -n "$etl" ] && [ -n "$site" ] || { echo "usage: compare-engines compare <etl> <site> --a=host:port[:container] --b=host:port[:container] [--user=U] [--password-file=F] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]" >&2; return 2; }
    shift 2
    parse_run_args compare "$@" || return 2
    local user=$RUN_USER
    local digest_image
    # Checked before prepare_run, which would create the results directory
    digest_image=$(image_tag "$etl" DIGEST_IMAGE) || return 1
    prepare_run "$etl" "$site" compare || return
    local password=$RUN_PASSWORD
    local host_a=$RUN_HOST_A port_a=$RUN_PORT_A container_a=$RUN_CONTAINER_A
    local host_b=$RUN_HOST_B port_b=$RUN_PORT_B container_b=$RUN_CONTAINER_B

    local step started rc
    for step in digest-a digest-b compared; do
        step_done "$step" && continue
        deadline_reached digest-a digest-b compared || return 3
        started=$SECONDS
        echo "Step $step ..."
        case "$step" in
            digest-a) run_digest_step digest-a "$digest_image" "$host_a" "$port_a" "$user" "$password" "$container_a" || return $? ;;
            digest-b) run_digest_step digest-b "$digest_image" "$host_b" "$port_b" "$user" "$password" "$container_b" || return $? ;;
            compared)
                rc=0
                compare_results "$RESULTS_DIR/digest-a.tsv" "$RESULTS_DIR/digest-b.tsv" > "$RESULTS_DIR/compare.tsv" || rc=$?
                [ "$rc" -le 1 ] || return "$rc"
                # The step is recorded only after the summary is written, so a failed query can be redone
                write_summary "$host_a" "$port_a" "$container_a" "$host_b" "$port_b" "$container_b" \
                    "$user" "$password" "$((SECONDS - started))" || return 1
                # A PETL from before per-statement lines leaves both files empty, and gets no statements-compare.tsv
                if [ -s "$RESULTS_DIR/digest-a-statements.tsv" ] && [ -s "$RESULTS_DIR/digest-b-statements.tsv" ]; then
                    compare_statements "$RESULTS_DIR/digest-a-statements.tsv" "$RESULTS_DIR/digest-b-statements.tsv" \
                        > "$RESULTS_DIR/statements-compare.tsv"
                    echo "Statement times, biggest difference first: $RESULTS_DIR/statements-compare.tsv"
                fi
                if [ "$rc" -eq 1 ]; then
                    echo "Differences found: see $RESULTS_DIR/compare.tsv and summary.txt"
                else
                    echo "No differences: see $RESULTS_DIR/summary.txt"
                fi
                if [ "$(digest_dates | wc -w)" -gt 1 ]; then
                    echo "WARNING: the digests did not all run on the same date ($(digest_dates)), so results that use the current date can differ"
                fi
                ;;
        esac
        echo "$step $((SECONDS - started))" >> "$RESULTS_DIR/state"
    done
}
