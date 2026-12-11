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

# Prints the current time as HH:MM. A function so tests can replace it.
now_hhmm() {
    date +%H:%M
}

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

# Runs one side's digest job and writes its result lines to $RESULTS_DIR/<step>.tsv. An existing TSV
# (left by an interrupted run) is moved aside first. PETL's log goes only through extract_results.
run_digest_step() { # <step: digest-a|digest-b> <digest image> <host> <port> <user> <password> <container>
    local step=$1 image=$2 host=$3 port=$4 user=$5 password=$6 container=$7
    local tsv="$RESULTS_DIR/$step.tsv" config rc=0
    if [ -f "$tsv" ]; then
        mv "$tsv" "$tsv.partial-$(date +%Y%m%d-%H%M%S)"
    fi
    config=$(mktemp)
    DS_CONFIG=$config
    write_datasource_config "$config" "$PETL_SITE" "$host" "$port" "$user" "$password" "$container"
    docker run --rm --network host -v "$config:/home/petl/bin/config/application.yml:ro" \
        "$image" "compare-$PETL_SITE.yml" 2>&1 | extract_results > "$tsv.tmp" || rc=$?
    rm -f "$config"
    DS_CONFIG=
    mv "$tsv.tmp" "$tsv"
    if [ ! -s "$tsv" ]; then
        echo "$step produced no digest lines (PETL exit status $rc)" >&2
        return 1
    fi
    if [ "$rc" -ne 0 ]; then
        echo "$step: PETL reported errors (see error rows in $tsv)" >&2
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

# Writes summary.txt: counts per status, commits, image tags, server versions, differing server variables,
# the host's size and each step's seconds.
write_summary() { # <host a> <port a> <host b> <port b> <user> <password>
    local out="$RESULTS_DIR/summary.txt" src="${COMPARE_ENGINES_HOME:-./work}/src" etl=$ETL_NAME
    local vars_a="$RESULTS_DIR/.vars-a" vars_b="$RESULTS_DIR/.vars-b"
    mysql_query "$1" "$2" "$5" "$6" "SHOW GLOBAL VARIABLES" > "$vars_a"
    mysql_query "$3" "$4" "$5" "$6" "SHOW GLOBAL VARIABLES" > "$vars_b"
    {
        echo "Statuses:"
        awk -F '\t' '{ n[$8]++ } END { for (s in n) print "  " s ": " n[s] }' "$RESULTS_DIR/compare.tsv" | LC_ALL=C sort
        echo "petl commit: $(git -C "$src/petl" rev-parse HEAD)"
        echo "$etl commit: $(git -C "$src/$etl" rev-parse HEAD)"
        echo "petl image: $(image_tag PETL_BASE_IMAGE)"
        echo "full image: $(image_tag FULL_IMAGE)"
        echo "digest image: $(image_tag DIGEST_IMAGE)"
        echo "version a: $(mysql_query "$1" "$2" "$5" "$6" "SELECT @@version")"
        echo "version b: $(mysql_query "$3" "$4" "$5" "$6" "SELECT @@version")"
        echo "Variables that differ (name, a, b):"
        differing_variables "$vars_a" "$vars_b" | sed 's/^/  /'
        echo "nproc: $(nproc)"
        echo "memory: $(awk '/^MemTotal:/ { print $2 " kB" }' /proc/meminfo)"
        echo "Seconds per step:"
        awk '{ print "  " $1 ": " $2 }' "$RESULTS_DIR/state"
    } > "$out"
    rm -f "$vars_a" "$vars_b"
}

# True when a step is already recorded as done in the state file.
step_done() { # <step>
    [ -f "$RESULTS_DIR/state" ] && grep -q "^$1 " "$RESULTS_DIR/state"
}

# compare <etl> <site> --a=<host:port[:container]> --b=<host:port[:container]> [--user=U]
#   [--password-file=F] [--stop-at=HH:MM]
# Runs digest-a, digest-b and compared, recording each in $RESULTS_DIR/state, and skips the ones already
# done. Before each step it checks --stop-at: when reached it prints what is left and returns 3.
compare_command() {
    local etl=${1:-} site=${2:-} spec_a= spec_b= user=root password_file= stop_at= arg
    [ -n "$etl" ] && [ -n "$site" ] || { echo "usage: compare-engines compare <etl> <site> --a=host:port[:container] --b=host:port[:container] [--user=U] [--password-file=F] [--stop-at=HH:MM]" >&2; return 2; }
    shift 2
    for arg in "$@"; do
        case "$arg" in
            --a=*) spec_a=${arg#--a=} ;;
            --b=*) spec_b=${arg#--b=} ;;
            --user=*) user=${arg#--user=} ;;
            --password-file=*) password_file=${arg#--password-file=} ;;
            --stop-at=*) stop_at=${arg#--stop-at=} ;;
            *) echo "compare: unknown option $arg" >&2; return 2 ;;
        esac
    done
    [ -n "$spec_a" ] && [ -n "$spec_b" ] || { echo "compare: --a and --b are required" >&2; return 2; }

    ETL_NAME=$etl
    load_site "$etl" "$site" || return 1
    parse_endpoint "$spec_a" || return 2
    local host_a=$ENDPOINT_HOST port_a=$ENDPOINT_PORT container_a=$ENDPOINT_CONTAINER name_a=$ENDPOINT_NAME
    parse_endpoint "$spec_b" || return 2
    local host_b=$ENDPOINT_HOST port_b=$ENDPOINT_PORT container_b=$ENDPOINT_CONTAINER name_b=$ENDPOINT_NAME
    RESULTS_DIR="$RESULTS_DIR/$name_a-vs-$name_b"
    mkdir -p "$RESULTS_DIR"

    local password=
    if [ -n "$password_file" ]; then
        [ -f "$password_file" ] || { echo "No password file $password_file" >&2; return 1; }
        password=$(cat "$password_file")
    fi
    local digest_image
    digest_image=$(image_tag DIGEST_IMAGE) || return 1

    # A digest run's config holds the password: remove it if we are interrupted.
    DS_CONFIG=
    trap 'rm -f "${DS_CONFIG:-}"' EXIT INT TERM

    local step started left rc
    for step in digest-a digest-b compared; do
        step_done "$step" && continue
        if [ -n "$stop_at" ] && [[ ! "$(now_hhmm)" < "$stop_at" ]]; then
            left=
            for s in digest-a digest-b compared; do
                step_done "$s" || left="$left $s"
            done
            echo "Stopped at $(now_hhmm) (--stop-at=$stop_at). Steps left:$left" >&2
            return 3
        fi
        started=$SECONDS
        echo "Step $step ..."
        case "$step" in
            digest-a) run_digest_step digest-a "$digest_image" "$host_a" "$port_a" "$user" "$password" "$container_a" ;;
            digest-b) run_digest_step digest-b "$digest_image" "$host_b" "$port_b" "$user" "$password" "$container_b" ;;
            compared)
                rc=0
                compare_results "$RESULTS_DIR/digest-a.tsv" "$RESULTS_DIR/digest-b.tsv" > "$RESULTS_DIR/compare.tsv" || rc=$?
                [ "$rc" -le 1 ] || return "$rc"
                # The summary reads the seconds of the earlier steps from state, so record this one first
                echo "$step $((SECONDS - started))" >> "$RESULTS_DIR/state"
                write_summary "$host_a" "$port_a" "$host_b" "$port_b" "$user" "$password"
                if [ "$rc" -eq 1 ]; then
                    echo "Differences found: see $RESULTS_DIR/compare.tsv and summary.txt"
                else
                    echo "No differences: see $RESULTS_DIR/summary.txt"
                fi
                continue
                ;;
        esac
        echo "$step $((SECONDS - started))" >> "$RESULTS_DIR/state"
    done
}
