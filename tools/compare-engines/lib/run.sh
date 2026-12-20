# shellcheck shell=bash
# The compare-engines commands: build (an ETL version's images), digest (one site's extracts on one server,
# saved under a label), diff (two digests), and compare (a digest on each of two servers, then their diff).
# Source this file; it has no side effects. Needs lib/config.sh, lib/images.sh and lib/results.sh sourced
# first. Output is counts, checksums, timings, job names and server settings: never data values.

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

# A build is one version of an ETL and the PETL it runs on: the images, and the commits they were built
# from. Each is recorded in builds/<etl>/<key>.env, with a copy of the ETL's jobs/ at that commit in
# builds/<etl>/<key>/jobs (the load templates --jobs reads). <key> is the ETL ref, then "+petl-<ref>" when
# PETL is not master; a "/" in a ref is written "_".

# True when a ref (a branch, tag or commit) is safe in a file name and on a git command line.
valid_ref() { # <ref>
    [[ "$1" =~ ^[A-Za-z0-9._/-]+$ ]] && [[ "$1" != -* ]] && [[ "$1" != *..* ]]
}

# Prints a ref as it appears in file names and labels.
ref_key() { # <ref>
    printf '%s\n' "${1//\//_}"
}

# Prints the file a build of an ETL version is recorded in.
build_file() { # <etl> <etl ref> <petl ref>
    local key
    key=$(ref_key "$2")
    [ "$3" = master ] || key="$key+petl-$(ref_key "$3")"
    echo "${COMPARE_ENGINES_HOME:-./work}/builds/$1/$key.env"
}

# Prints one value from a build's file (ETL_REF, ETL_COMMIT, PETL_REF, PETL_COMMIT, PETL_BASE_IMAGE,
# FULL_IMAGE, DIGEST_IMAGE).
build_value() { # <build file> <key>
    sed -n "s/^$2=//p" "$1" | head -n 1
}

# Checks out an ETL version and PETL, builds their images and records the build. Running it again for the
# same refs picks up their new commits.
make_build() { # <etl> <etl ref> <petl ref>
    local etl=$1 etl_ref=$2 petl_ref=$3 home="${COMPARE_ENGINES_HOME:-./work}" file dir
    file=$(build_file "$etl" "$etl_ref" "$petl_ref")
    dir=${file%.env}
    checkout_ref "$PETL_REPO_URL" "$home/src/petl" "$petl_ref" || return 1
    checkout_ref "$(conf_header "$etl" repo)" "$home/src/$etl" "$etl_ref" || return 1
    build_petl_image || return 1
    build_etl_images "$etl" || return 1
    mkdir -p "$dir"
    rm -rf "$dir/jobs"
    cp -R "$home/src/$etl/jobs" "$dir/jobs" || return 1
    local format
    format=$(digest_format_of "$home/src/petl") || return 1
    printf 'ETL_REF=%s\nETL_COMMIT=%s\nPETL_REF=%s\nPETL_COMMIT=%s\nPETL_BASE_IMAGE=%s\nFULL_IMAGE=%s\nDIGEST_IMAGE=%s\nDIGEST_FORMAT=%s\n' \
        "$etl_ref" "$(git -C "$home/src/$etl" rev-parse HEAD)" "$petl_ref" "$(git -C "$home/src/petl" rev-parse HEAD)" \
        "$PETL_BASE_IMAGE" "$FULL_IMAGE" "$DIGEST_IMAGE" "$format" > "$file.tmp" || return 1
    mv "$file.tmp" "$file"
    echo "Built $etl $etl_ref (commit $(build_value "$file" ETL_COMMIT)) on PETL $petl_ref: $FULL_IMAGE $DIGEST_IMAGE"
}

# Sets BUILD_FILE to the recorded build of an ETL version, building it first if there is none. A recorded
# build is used as it is, without fetching, so every digest of a ref runs the same commit until `build` is
# run again for it.
use_build() { # <etl> <etl ref> <petl ref>
    BUILD_FILE=$(build_file "$1" "$2" "$3")
    [ -f "$BUILD_FILE" ] && return 0
    echo "No build of $1 $2 on PETL $3 yet: building it"
    make_build "$1" "$2" "$3" || { echo "Building $1 $2 on PETL $3 failed" >&2; return 1; }
}

# build <etl> [--etl-ref=<the ETL's default_ref>] [--petl-ref=master]: checks out and builds that version,
# so a digest needs no build of its own (and none happens in the time between two nightly refreshes).
build_command() {
    local etl=${1:-} etl_ref= petl_ref=master arg
    [ -n "$etl" ] || { echo "usage: compare-engines build <etl> [--etl-ref=REF] [--petl-ref=REF]" >&2; return 2; }
    shift
    [ -f "$(etl_conf_file "$etl")" ] || { echo "No config file $(etl_conf_file "$etl")" >&2; return 2; }
    for arg in "$@"; do
        case "$arg" in
            --etl-ref=*) etl_ref=${arg#--etl-ref=} ;;
            --petl-ref=*) petl_ref=${arg#--petl-ref=} ;;
            *) echo "build: unknown option $arg" >&2; return 2 ;;
        esac
    done
    [ -n "$etl_ref" ] || etl_ref=$(conf_header "$etl" default_ref)
    valid_ref "$etl_ref" || { echo "build: bad --etl-ref '$etl_ref'" >&2; return 2; }
    valid_ref "$petl_ref" || { echo "build: bad --petl-ref '$petl_ref'" >&2; return 2; }
    make_build "$etl" "$etl_ref" "$petl_ref"
}

# setup: the old name of build.
setup_command() {
    echo "compare-engines setup is now called build" >&2
    build_command "$@"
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
# the MySQL endpoint container, only if it was stopped when the step began: PETL starts a stopped one itself
# and would have stopped it in its own cleanup, had it been allowed to finish. A container that was already
# running is left running. Both quietly, and only if they exist.
stop_petl_run() {
    if [ -n "${PETL_CONTAINER:-}" ]; then
        docker rm -f "$PETL_CONTAINER" > /dev/null 2>&1 || true
    fi
    # with its container gone, the pipe reading PETL's output ends; wait for it before its files are removed
    if [ -n "${PETL_PIPE_PID:-}" ]; then
        wait "$PETL_PIPE_PID" 2> /dev/null || true
        PETL_PIPE_PID=
    fi
    if [ -n "${STEP_ENDPOINT_CONTAINER:-}" ]; then
        docker stop "$STEP_ENDPOINT_CONTAINER" > /dev/null 2>&1 || true
    fi
    PETL_CONTAINER=
    STEP_ENDPOINT_CONTAINER=
}

# The pid of the background pipe that runs PETL and reads its output. Bash runs a trap only once the
# foreground command has ended, and PETL can take minutes to end a statement, so the pipe runs in the
# background and the step waits for it: a trapped Ctrl-C or TERM ends the wait at once, and the trap
# removes the PETL container.
PETL_PIPE_PID=

# Waits for the PETL pipe started in the background, and returns its status.
wait_petl_pipe() { # <pid>
    local rc=0
    PETL_PIPE_PID=$1
    wait "$1" || rc=$?
    PETL_PIPE_PID=
    return "$rc"
}

# Removes what a run leaves behind if it stops: the datasource config (it holds the password), the
# unfinished step's temporary files (DS_TSV_TMP and its siblings: jobs log, statements, finished marker),
# the throwaway SQL Server container of a full run (FULL_SQLSERVER, empty otherwise), and a job run's
# watchdog and working directory (JOB_TMP), and run's copy of its builds (RUN_SNAPSHOT).
cleanup_run() {
    ! declare -F stop_watchdog > /dev/null || stop_watchdog
    stop_petl_run
    [ -z "${JOB_TMP:-}" ] || rm -rf "$JOB_TMP"
    JOB_TMP=
    [ -z "${RUN_SNAPSHOT:-}" ] || rm -rf "$RUN_SNAPSHOT"
    RUN_SNAPSHOT=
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
# endpoint container the step was given if it is stopped now, so PETL will be the one to start it. Sets
# PETL_CONTAINER and STEP_ENDPOINT_CONTAINER (empty for a container that is already running).
begin_petl_run() { # <step> <endpoint container>
    PETL_CONTAINER="compare-engines-$ETL_NAME-$PETL_SITE-$1-$$"
    STEP_ENDPOINT_CONTAINER=
    if [ -n "$2" ] && [ "$(docker inspect -f '{{.State.Running}}' "$2" 2> /dev/null)" != true ]; then
        STEP_ENDPOINT_CONTAINER=$2
    fi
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

# Prints a MySQL container's time zone (its TZ variable; percona-restore.sh sets it to the site's), or
# nothing. PETL runs in that zone, as it does in production: in another zone, a datetime in that zone's
# daylight-saving gap fails to read ("HOUR_OF_DAY: 2 -> 3").
container_timezone() { # <container>
    docker inspect --type container --format '{{range .Config.Env}}{{println .}}{{end}}' "$1" 2> /dev/null \
        | sed -n 's/^TZ=//p' | head -n 1
}

# Prints the time zone PETL runs in: PETL_TZ, else the host's, else UTC. Production PETL runs on the host,
# so its JVM is in the host's zone; in a container it would be in UTC, and with serverTimezone=${user.timezone}
# the driver would then take the database to be in UTC too. A function so tests can replace it.
petl_timezone() {
    local zone=${PETL_TZ:-}
    [ -n "$zone" ] || zone=${ENDPOINT_TZ:-}
    [ -n "$zone" ] || zone=$(cat /etc/timezone 2> /dev/null) || true
    [ -n "$zone" ] || zone=$(readlink /etc/localtime 2> /dev/null | sed -n 's#.*/zoneinfo/##p')
    echo "${zone:-UTC}"
}

# Prints today's date (YYYY-MM-DD) in PETL's time zone, the zone the databases are in. A function so tests
# can replace it.
petl_date() {
    TZ=$(petl_timezone) date +%Y-%m-%d
}

# The site's load template in a build's copy of the ETL's jobs (load_site sets LOAD_TEMPLATE).
site_load_template() { # <build file>
    printf '%s\n' "${1%.env}/jobs/$LOAD_TEMPLATE"
}

# Fails, naming them, if any of the jobs (comma-separated) is not a `- tableName: "<job>"` line of the
# site's load template in a build: a misspelt job would otherwise give an empty comparison that looks like a pass.
check_jobs_in_template() { # <build file> <jobs>
    local template job missing=()
    template=$(site_load_template "$1")
    [ -f "$template" ] || { echo "No load template $template in the build" >&2; return 1; }
    for job in ${2//,/ }; do
        tr -d '\r' < "$template" | grep -q "^ *- tableName: \"$job\"[[:space:]]*\$" || missing+=("$job")
    done
    [ ${#missing[@]} -eq 0 ] || { echo "Not a job in $LOAD_TEMPLATE: ${missing[*]}" >&2; return 1; }
}

# For --jobs: writes jobs-<load template>, the site's load template with only those jobs' tableName lines
# left, and compare-jobs-<site>.yml, which runs it as compare-<site>.yml runs the whole template. Both are
# mounted into the digest container, so the images stay as they are.
write_jobs_only() { # <build file> <jobs> <directory>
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

# Runs one side's digest job and writes its result lines to $RESULTS_DIR/<step>.tsv, each extract
# statement's time to <step>-statements.tsv, and PETL's cleaned job status lines to <step>-jobs.log. Earlier files of the step (left by an interrupted run) are moved
# aside. PETL's log goes only through scan_petl_output and extract_results. The step counts as done only
# if the entrypoint printed its success line: PETL exits nonzero, or the line is missing, when Java ran
# out of memory, the server stopped or the run was killed. Then both files are kept as .partial-<time>
# and the last job lines are shown. With --stop-at the run is also cut off at the deadline (timeout sends
# TERM, which docker passes to the container; --init makes PETL's JVM receive it) and the step returns 3.
# A container is given the Docker socket because PETL starts and stops it itself (as it does on petl-test).
run_digest_step() { # <step> <digest image> <host> <port> <user> <password> <container> [<jobs-only dir>]
    local step=$1 image=$2 host=$3 port=$4 user=$5 password=$6 container=$7 jobs_only_dir=${8:-}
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
    if [ -n "$jobs_only_dir" ]; then
        job="compare-jobs-$PETL_SITE.yml"
        jobs_only=(-v "$jobs_only_dir/$job:/home/petl/configurations/jobs/$job:ro"
            -v "$jobs_only_dir/jobs-$LOAD_TEMPLATE:/home/petl/configurations/jobs/jobs-$LOAD_TEMPLATE:ro")
    fi
    set_petl_timeout
    begin_petl_run "$step" "$container"
    started_on=$(petl_date)
    # in the background, so that a trapped Ctrl-C or TERM is acted on at once (see PETL_PIPE_PID)
    { "${PETL_TIMEOUT[@]}" docker run --rm --init --name "$PETL_CONTAINER" --network host -e "TZ=$(petl_timezone)" "${socket[@]}" -v "$DS_CONFIG:/home/petl/bin/config/application.yml:ro" \
        "${jobs_only[@]}" "$image" "$job" 2>&1 \
        | scan_petl_output "$finished" "$log.tmp" \
        | extract_results "$statements.tmp" > "$tsv.tmp"; } &
    wait_petl_pipe $! || rc=$?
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

# Reads the options compare and full take: --a and --b (the servers), --label-a and --label-b (compare's
# labels) and the shared ones (parse_shared_arg), into RUN_SPEC_A, RUN_SPEC_B, RUN_LABEL_A, RUN_LABEL_B and
# the RUN_* those set. Returns 2 on a bad or missing one.
parse_run_args() { # <command name> <etl> <args>...
    local name=$1 etl=$2 arg rc
    shift 2
    reset_shared_args
    RUN_SPEC_A= RUN_SPEC_B= RUN_LABEL_A= RUN_LABEL_B=
    for arg in "$@"; do
        case "$arg" in
            --a=*) RUN_SPEC_A=${arg#--a=} ;;
            --b=*) RUN_SPEC_B=${arg#--b=} ;;
            --label-a=* | --label-b=*)
                local label=${arg#--label-?=}
                valid_label "$label" || { echo "$name: bad ${arg%%=*} '$label': letters, digits, '.', '_', '+' and '-'" >&2; return 2; }
                if [ "${arg:0:9}" = --label-a ]; then RUN_LABEL_A=$label; else RUN_LABEL_B=$label; fi ;;
            *)
                rc=0
                parse_shared_arg "$name" "$arg" || rc=$?
                [ "$rc" -ne 1 ] || { echo "$name: unknown option $arg" >&2; return 2; }
                [ "$rc" -eq 0 ] || return 2 ;;
        esac
    done
    [ -n "$RUN_SPEC_A" ] && [ -n "$RUN_SPEC_B" ] || { echo "$name: --a and --b are required" >&2; return 2; }
    if [ -n "$RUN_LABEL_A" ] && [ "$RUN_LABEL_A" = "$RUN_LABEL_B" ]; then
        echo "$name: --label-a and --label-b must differ" >&2
        return 2
    fi
    finish_shared_args "$name" "$etl"
}

# For full: loads the site and the two endpoints (RUN_HOST_A, RUN_PORT_A, RUN_CONTAINER_A, and the same for B),
# points RESULTS_DIR at <site>/full/<a>-vs-<b> and handles --fresh and the run date, reads the password into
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
    RESULTS_DIR="$RESULTS_DIR/full/$name_a-vs-$name_b"

    if [ "$RUN_FRESH" = yes ] && [ -d "$RESULTS_DIR" ]; then
        mv "$RESULTS_DIR" "$RESULTS_DIR.old-$(date +%Y%m%d-%H%M%S)"
    fi
    if [ -f "$RESULTS_DIR/run-date" ] && [ "$(cat "$RESULTS_DIR/run-date")" != "$(today_ymd)" ]; then
        echo "Results in $RESULTS_DIR are from $(cat "$RESULTS_DIR/run-date"), and the databases may have been refreshed since. Use --fresh to start over." >&2
        return 2
    fi
    mkdir -p "$RESULTS_DIR"
    [ -f "$RESULTS_DIR/run-date" ] || today_ymd > "$RESULTS_DIR/run-date"

    read_password || return 1
    install_run_traps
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

# Resets the options the run commands share (see parse_shared_arg).
reset_shared_args() {
    RUN_USER=root RUN_PASSWORD_FILE= RUN_STOP_AT= RUN_HAVE_STOP=no RUN_DEADLINE= RUN_FRESH=no RUN_JOBS=
    RUN_ETL_REF= RUN_PETL_REF=master
}

# Reads one option that digest, compare and full share into RUN_USER, RUN_PASSWORD_FILE, RUN_STOP_AT,
# RUN_FRESH, RUN_JOBS, RUN_ETL_REF or RUN_PETL_REF. Returns 1 when it is none of them, 2 when it is bad.
parse_shared_arg() { # <command name> <arg>
    local name=$1 arg=$2
    case "$arg" in
        --user=*) RUN_USER=${arg#--user=} ;;
        --password-file=*) RUN_PASSWORD_FILE=${arg#--password-file=} ;;
        --stop-at=*) RUN_STOP_AT=${arg#--stop-at=}; RUN_HAVE_STOP=yes ;;
        --fresh) RUN_FRESH=yes ;;
        --jobs=*)
            RUN_JOBS=${arg#--jobs=}
            [[ "$RUN_JOBS" =~ ^[A-Za-z0-9_]+(,[A-Za-z0-9_]+)*$ ]] || { echo "$name: --jobs takes job names separated by commas, not '$RUN_JOBS'" >&2; return 2; } ;;
        --etl-ref=*)
            RUN_ETL_REF=${arg#--etl-ref=}
            valid_ref "$RUN_ETL_REF" || { echo "$name: bad --etl-ref '$RUN_ETL_REF'" >&2; return 2; } ;;
        --petl-ref=*)
            RUN_PETL_REF=${arg#--petl-ref=}
            valid_ref "$RUN_PETL_REF" || { echo "$name: bad --petl-ref '$RUN_PETL_REF'" >&2; return 2; } ;;
        *) return 1 ;;
    esac
}

# After the options are read: turns --stop-at (today's HH:MM) into RUN_DEADLINE, epoch seconds, when the
# command starts, so a step that runs past midnight still stops; and defaults --etl-ref to the ETL's
# default_ref.
finish_shared_args() { # <command name> <etl>
    if [ "$RUN_HAVE_STOP" = yes ]; then
        [[ "$RUN_STOP_AT" =~ ^([01][0-9]|2[0-3]):[0-5][0-9]$ ]] || { echo "$1: --stop-at must be HH:MM (24 hours, two digits each), not '$RUN_STOP_AT'" >&2; return 2; }
        RUN_DEADLINE=$(date -d "$(today_ymd) $RUN_STOP_AT" +%s) || return 2
    fi
    [ -f "$(etl_conf_file "$2")" ] || { echo "No config file $(etl_conf_file "$2")" >&2; return 2; }
    [ -n "$RUN_ETL_REF" ] || RUN_ETL_REF=$(conf_header "$2" default_ref)
    [ -n "$RUN_ETL_REF" ] || { echo "$1: no --etl-ref, and no default_ref in $(etl_conf_file "$2")" >&2; return 2; }
}

# Reads the password from RUN_PASSWORD_FILE, if given, into RUN_PASSWORD.
read_password() {
    RUN_PASSWORD=
    if [ -n "$RUN_PASSWORD_FILE" ]; then
        [ -f "$RUN_PASSWORD_FILE" ] || { echo "No password file $RUN_PASSWORD_FILE" >&2; return 1; }
        RUN_PASSWORD=$(cat "$RUN_PASSWORD_FILE")
    fi
}

# Installs the traps that remove the password-bearing config and half-written files however a run ends.
# INT and TERM must also end the run: otherwise bash would carry on and start the next step.
# RUN_INTERRUPT_HOOK, if set, names a command run first on INT or TERM (batch records the interruption).
install_run_traps() {
    DS_CONFIG=
    DS_TSV_TMP=
    DS_STEP_TMP=()
    trap cleanup_run EXIT
    trap '${RUN_INTERRUPT_HOOK:-:}; cleanup_run; exit 130' INT
    trap '${RUN_INTERRUPT_HOOK:-:}; cleanup_run; exit 143' TERM
    # closing the terminal (or tmux window) the run is in
    trap '${RUN_INTERRUPT_HOOK:-:}; cleanup_run; exit 129' HUP
}

# True when a label is safe as a directory name.
valid_label() { # <label>
    [[ "$1" =~ ^[A-Za-z0-9._+-]+$ ]] && [ "$1" != . ] && [ "$1" != .. ]
}

# Prints the label a digest gets when none is given: what it ran, from its parameters and the server.
#   <etl ref>-mysql<major.minor>[+petl-<petl ref>][-jobs-<job>+<job>], e.g. main-mysql8.4, 1.28.0-mysql5.6
default_label() { # <etl ref> <petl ref> <server version> <jobs>
    local label
    label="$(ref_key "$1")-mysql$(sed -E 's/^([0-9]+\.[0-9]+).*/\1/' <<<"$3")"
    [ "$2" = master ] || label="$label+petl-$(ref_key "$2")"
    [ -z "$4" ] || label="$label-jobs-${4//,/+}"
    echo "$label"
}

# Prints one value from a digest's digest.info.
info_value() { # <digest dir> <key>
    sed -n "s/^$2=//p" "$1/digest.info" 2> /dev/null | head -n 1
}

# Reads a server's version, its global variables (into a file) and the size of its OpenMRS data (the rows
# in person, encounter and obs: counts only). A stopped container is started for it and stopped again, as
# PETL starts and stops it itself. Sets SERVER_VERSION and SERVER_DATA.
server_info() { # <host> <port> <container> <user> <password> <variables file>
    local rc=0 c counts
    STARTED_CONTAINERS=
    {
        start_if_stopped "$3" "$1" "$2" "$4" "$5" &&
        SERVER_VERSION=$(mysql_query "$1" "$2" "$4" "$5" "SELECT @@version") &&
        mysql_query "$1" "$2" "$4" "$5" "SHOW GLOBAL VARIABLES" > "$6" &&
        counts=$(mysql_query "$1" "$2" "$4" "$5" "SELECT (SELECT count(*) FROM openmrs.person), (SELECT count(*) FROM openmrs.encounter), (SELECT count(*) FROM openmrs.obs)")
    } || rc=$?
    for c in $STARTED_CONTAINERS; do
        docker stop "$c" > /dev/null || true
    done
    [ "$rc" -eq 0 ] || { echo "Could not read the server's version, settings and row counts on $1:$2" >&2; return 1; }
    SERVER_DATA=$(awk -F '\t' 'NR == 1 { print "person=" $1 " encounter=" $2 " obs=" $3 }' <<<"$counts")
}

# Digests a site on one server, with the RUN_* options set: uses (or makes) the build of RUN_ETL_REF,
# reads the server, then runs the digest into results/<etl>/<site>/digests/<label>/ (digest.tsv,
# digest-statements.tsv, digest-jobs.log, digest.dates, digest.info, variables.tsv, and finished, with the
# seconds it took). Sets DIGEST_LABEL. A digest finished today under the same label, of the same commit on
# the same server, is kept and not redone; --fresh moves it aside and redoes it. Results are for one day:
# the nightly refresh replaces the databases, so one from another day needs --fresh. Returns 3 when
# --stop-at is reached. <not label> is a label the digest must not get (compare's other side).
run_digest() { # <etl> <site> <server> [<label>] [<not label>]
    local etl=$1 site=$2 spec=$3 label=${4:-} not_label=${5:-} host port container dir vars etl_commit jobs_dir= started
    ETL_NAME=$etl
    load_site "$etl" "$site" || return 1
    parse_endpoint "$spec" || return 2
    host=$ENDPOINT_HOST port=$ENDPOINT_PORT container=$ENDPOINT_CONTAINER
    ENDPOINT_TZ=
    [ -z "$container" ] || ENDPOINT_TZ=$(container_timezone "$container")
    [ -z "$label" ] || valid_label "$label" || { echo "Bad label '$label': letters, digits, '.', '_', '+' and '-'" >&2; return 2; }
    if [ -n "$RUN_DEADLINE" ] && [ "$(now_epoch)" -ge "$RUN_DEADLINE" ]; then
        echo "Stopped: --stop-at=$RUN_STOP_AT reached before the digest of $site on $spec started" >&2
        return 3
    fi
    use_build "$etl" "$RUN_ETL_REF" "$RUN_PETL_REF" || return 1
    if [ -n "$RUN_JOBS" ]; then
        check_jobs_in_template "$BUILD_FILE" "$RUN_JOBS" || return 2
    fi
    read_password || return 1

    vars=$(mktemp)
    server_info "$host" "$port" "$container" "$RUN_USER" "$RUN_PASSWORD" "$vars" || { rm -f "$vars"; return 1; }
    [ -n "$label" ] || label=$(default_label "$RUN_ETL_REF" "$RUN_PETL_REF" "$SERVER_VERSION" "$RUN_JOBS")
    if [ -n "$not_label" ] && [ "$label" = "$not_label" ]; then
        rm -f "$vars"
        echo "Both sides would be labelled $label: give each its own label (--label-a and --label-b)" >&2
        return 2
    fi
    DIGEST_LABEL=$label
    dir="$RESULTS_DIR/digests/$label"
    etl_commit=$(build_value "$BUILD_FILE" ETL_COMMIT)

    if [ -f "$dir/finished" ] && [ "$RUN_FRESH" != yes ]; then
        rm -f "$vars"
        if [ "$(info_value "$dir" run_date)" != "$(today_ymd)" ]; then
            echo "The digest $label in $dir is from $(info_value "$dir" run_date), and the databases may have been refreshed since. Use --fresh to redo it." >&2
            return 2
        fi
        if [ "$(info_value "$dir" etl_commit)" != "$etl_commit" ] || [ "$(info_value "$dir" server)" != "$spec" ]; then
            echo "$label is already a digest of $etl $(info_value "$dir" etl_ref) ($(info_value "$dir" etl_commit)) on $(info_value "$dir" server). Give this one another label, or --fresh to replace it." >&2
            return 2
        fi
        echo "Already digested today as $label: $dir (--fresh to redo it)"
        return 0
    fi
    if [ "$RUN_FRESH" = yes ] && [ -d "$dir" ]; then
        mv "$dir" "$dir.old-$(date +%Y%m%d-%H%M%S)"
    fi
    mkdir -p "$dir"
    mv "$vars" "$dir/variables.tsv"
    {
        echo "etl=$etl"
        echo "site=$site"
        echo "label=$label"
        echo "etl_ref=$RUN_ETL_REF"
        echo "etl_commit=$etl_commit"
        echo "petl_ref=$RUN_PETL_REF"
        echo "petl_commit=$(build_value "$BUILD_FILE" PETL_COMMIT)"
        echo "petl_image=$(build_value "$BUILD_FILE" PETL_BASE_IMAGE)"
        echo "digest_image=$(build_value "$BUILD_FILE" DIGEST_IMAGE)"
        echo "server=$spec"
        echo "mysql_version=$SERVER_VERSION"
        echo "data=$SERVER_DATA"
        echo "jobs=$RUN_JOBS"
        echo "run_date=$(today_ymd)"
        echo "time_zone=$(petl_timezone)"
        echo "nproc=$(nproc)"
        echo "memory=$(awk '/^MemTotal:/ { print $2 " kB" }' /proc/meminfo)"
    } > "$dir/digest.info"

    install_run_traps
    if [ -n "$RUN_JOBS" ]; then
        jobs_dir="$dir/jobs-only"
        write_jobs_only "$BUILD_FILE" "$RUN_JOBS" "$jobs_dir" || return 1
    fi
    echo "Digesting $site on $spec as $label ..."
    started=$SECONDS
    RESULTS_DIR=$dir run_digest_step digest "$(build_value "$BUILD_FILE" DIGEST_IMAGE)" "$host" "$port" "$RUN_USER" "$RUN_PASSWORD" "$container" "$jobs_dir" || return $?
    echo "$((SECONDS - started))" > "$dir/finished"
    echo "Digested $site on $spec as $label: $dir"
}

# digest <etl> <site> --server=<host:port[:container]> [--etl-ref=<default_ref>] [--petl-ref=master]
#   [--label=L] [--user=root] [--password-file=F] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]
digest_command() {
    local etl=${1:-} site=${2:-} server= label= arg rc
    [ -n "$etl" ] && [ -n "$site" ] || { echo "usage: compare-engines digest <etl> <site> --server=host:port[:container] [--etl-ref=REF] [--petl-ref=REF] [--label=L] [--user=U] [--password-file=F] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]" >&2; return 2; }
    shift 2
    reset_shared_args
    for arg in "$@"; do
        case "$arg" in
            --server=*) server=${arg#--server=} ;;
            --label=*) label=${arg#--label=}; valid_label "$label" || { echo "digest: bad --label '$label': letters, digits, '.', '_', '+' and '-'" >&2; return 2; } ;;
            *)
                rc=0
                parse_shared_arg digest "$arg" || rc=$?
                [ "$rc" -ne 1 ] || { echo "digest: unknown option $arg" >&2; return 2; }
                [ "$rc" -eq 0 ] || return 2 ;;
        esac
    done
    [ -n "$server" ] || { echo "digest: --server is required" >&2; return 2; }
    finish_shared_args digest "$etl" || return 2
    run_digest "$etl" "$site" "$server" "$label"
}

# Prints the distinct dates two digests ran on, from their digest.dates. Results that use the current date
# (an age, "the past year") can differ when there is more than one.
digest_dates() { # <digest dir> <digest dir>
    cat "$1/digest.dates" "$2/digest.dates" 2> /dev/null | tr ' ' '\n' | sed '/^$/d' \
        | LC_ALL=C sort -u | tr '\n' ' ' | sed 's/ $//'
}

# Writes the body of a diff's summary.txt to stdout, from the two digests' own records: counts per status,
# what each side ran and on what, the server variables that differ, the dates and each digest's seconds.
diff_summary() { # <digest dir a> <digest dir b> <diff dir>
    local side dir dates
    echo "Statuses:"
    awk -F '\t' '{ n[$8]++ } END { for (s in n) print "  " s ": " n[s] }' "$3/compare.tsv" | LC_ALL=C sort
    for side in a b; do
        if [ "$side" = a ]; then dir=$1; else dir=$2; fi
        echo "$side: $(info_value "$dir" label)"
        echo "  $(info_value "$dir" etl) commit: $(info_value "$dir" etl_commit) ($(info_value "$dir" etl_ref))"
        echo "  petl commit: $(info_value "$dir" petl_commit) ($(info_value "$dir" petl_ref))"
        echo "  petl image: $(info_value "$dir" petl_image)"
        echo "  digest image: $(info_value "$dir" digest_image)"
        echo "  server: $(info_value "$dir" server)"
        echo "  version: $(info_value "$dir" mysql_version)"
        echo "  data: $(info_value "$dir" data)"
        echo "  host: nproc $(info_value "$dir" nproc), memory $(info_value "$dir" memory)"
    done
    echo "Variables that differ (name, a, b):"
    differing_variables "$1/variables.tsv" "$2/variables.tsv" | sed 's/^/  /'
    dates=$(digest_dates "$1" "$2")
    echo "Dates the digests ran on ($(info_value "$1" time_zone)): $dates"
    if [ "$(wc -w <<<"$dates")" -gt 1 ]; then
        echo "WARNING: the digests did not all run on the same date, so results that use the current date can differ"
    fi
    if [ "$(info_value "$1" data)" != "$(info_value "$2" data)" ]; then
        echo "WARNING: the digests ran on different data (--allow-different-data)"
    fi
    echo "Seconds per step:"
    echo "  digest-a: $(cat "$1/finished")"
    echo "  digest-b: $(cat "$2/finished")"
}

# Compares two finished digests of a site into results/<etl>/<site>/diffs/<a>-vs-<b>/: compare.tsv,
# statements-compare.tsv and summary.txt. Refuses digests of different data (different row counts in
# person, encounter or obs: a nightly refresh between them) unless allowed. Needs load_site run first.
run_diff() { # <label a> <label b> <allow different data: yes|no>
    local a=$1 b=$2 da="$RESULTS_DIR/digests/$1" db="$RESULTS_DIR/digests/$2" out rc=0 label dates
    for label in "$a" "$b"; do
        valid_label "$label" || { echo "Bad label '$label'" >&2; return 2; }
        [ -f "$RESULTS_DIR/digests/$label/finished" ] || { echo "No finished digest $label in $RESULTS_DIR/digests: digest it first" >&2; return 2; }
    done
    if [ "$(info_value "$da" data)" != "$(info_value "$db" data)" ] && [ "$3" != yes ]; then
        echo "$a and $b were digested on different data ($a: $(info_value "$da" data); $b: $(info_value "$db" data)). The databases changed between them, perhaps a nightly refresh: digest both again on the same data, or pass --allow-different-data." >&2
        return 2
    fi
    out="$RESULTS_DIR/diffs/$a-vs-$b"
    mkdir -p "$out"
    compare_results "$da/digest.tsv" "$db/digest.tsv" > "$out/compare.tsv" || rc=$?
    [ "$rc" -le 1 ] || return "$rc"
    rm -f "$out/statements-compare.tsv"
    # A PETL from before per-statement lines leaves both files empty, and gets no statements-compare.tsv
    if [ -s "$da/digest-statements.tsv" ] && [ -s "$db/digest-statements.tsv" ]; then
        compare_statements "$da/digest-statements.tsv" "$db/digest-statements.tsv" > "$out/statements-compare.tsv"
        echo "Statement times, biggest difference first: $out/statements-compare.tsv"
    fi
    diff_summary "$da" "$db" "$out" > "$out/summary.txt.tmp" || { rm -f "$out/summary.txt.tmp"; return 1; }
    mv "$out/summary.txt.tmp" "$out/summary.txt"
    if [ "$rc" -eq 1 ]; then
        echo "Differences found: see $out/compare.tsv and summary.txt"
    else
        echo "No differences: see $out/summary.txt"
    fi
    dates=$(digest_dates "$da" "$db")
    if [ "$(wc -w <<<"$dates")" -gt 1 ]; then
        echo "WARNING: the digests did not all run on the same date ($dates), so results that use the current date can differ"
    fi
}

# diff <etl> <site> <label a> <label b> [--allow-different-data]
# diff <etl> <site> --a=ref=<ref>,server=<server> --b=... --data-id=ID: from stored results (store_diff)
diff_command() {
    if [[ "${3:-}" == --a=* ]]; then
        store_diff "$@"
        return
    fi
    local etl=${1:-} site=${2:-} a=${3:-} b=${4:-} allow=no arg
    [ -n "$etl" ] && [ -n "$site" ] && [ -n "$a" ] && [ -n "$b" ] || { echo "usage: compare-engines diff <etl> <site> <label a> <label b> [--allow-different-data]" >&2; return 2; }
    shift 4
    for arg in "$@"; do
        case "$arg" in
            --allow-different-data) allow=yes ;;
            *) echo "diff: unknown option $arg" >&2; return 2 ;;
        esac
    done
    load_site "$etl" "$site" || return 1
    run_diff "$a" "$b" "$allow"
}

# compare <etl> <site> --a=<host:port[:container]> --b=<host:port[:container]> [--label-a=L] [--label-b=L]
#   and digest's other options: one version of the ETL on two servers. A digest of each, then a diff of the
#   two. A digest already finished today is not redone.
compare_command() {
    local etl=${1:-} site=${2:-} label_a
    [ -n "$etl" ] && [ -n "$site" ] || { echo "usage: compare-engines compare <etl> <site> --a=host:port[:container] --b=host:port[:container] [--label-a=L] [--label-b=L] [--etl-ref=REF] [--petl-ref=REF] [--user=U] [--password-file=F] [--stop-at=HH:MM] [--fresh] [--jobs=JOB,...]" >&2; return 2; }
    shift 2
    parse_run_args compare "$etl" "$@" || return 2
    run_digest "$etl" "$site" "$RUN_SPEC_A" "$RUN_LABEL_A" || return $?
    label_a=$DIGEST_LABEL
    run_digest "$etl" "$site" "$RUN_SPEC_B" "$RUN_LABEL_B" "$label_a" || return $?
    load_site "$etl" "$site" || return 1
    run_diff "$label_a" "$DIGEST_LABEL" no
}
