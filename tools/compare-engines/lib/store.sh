# shellcheck shell=bash
# The result store: one folder per site (results/<etl>/<site>/) holding what each data id, server, run and
# job result was. Source this file (after lib/run.sh, for mysql_query); it has no side effects.
#   data/<data id>.facts                     the data's row counts, when first seen
#   runs/<run id>/<server slug>.facts        what a server was in a run; <server slug>-variables.tsv its settings
#   runs/<run id>.log                        a run's plan and outcome
#   sql/<job>/<sql version>/                 a job's SQL version (lib/versions.sh)
#   jobs/<job>/<run id>-<server slug>-<sql version>/   one job's result on one server: result (job sql data
#       server digest_format run_id etl_ref etl_commit petl_commit status rows checksum columns_checksum ms
#       ms_to_first_row error started, and for a timeout timeout_limit_s timeout_statement timeout_seconds),
#       statements.tsv and job.log
# Only counts, checksums, timings, job names and sanitised text are written (the data rule).

# A data id names files, so it must be safe as one: letters, digits, '.', '_' and '-', at most 64
# characters, and not starting with '.'.
valid_data_id() { # <id>
    [[ "$1" =~ ^[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}$ ]]
}

# Prints "person=N encounter=N obs=N" for a server's openmrs database.
data_counts() { # <host> <port> <user> <password>
    local counts
    counts=$(mysql_query "$1" "$2" "$3" "$4" "SELECT (SELECT count(*) FROM openmrs.person), (SELECT count(*) FROM openmrs.encounter), (SELECT count(*) FROM openmrs.obs)") || return 1
    awk -F '\t' 'NR == 1 { print "person=" $1 " encounter=" $2 " obs=" $3 }' <<< "$counts"
}

# Records a data id's row counts the first time it is seen. The id is given (the backup's md5), never
# computed; the counts catch the same id given for different data, which fails. Counts already read
# ("person=N encounter=N obs=N") can be given instead of reading them from the server again.
ensure_data() { # <site dir> <data id> <host> <port> <user> <password> [<counts>]
    local site=$1 id=$2 file counts=${7:-} recorded
    valid_data_id "$id" || { echo "Bad data id '$id'" >&2; return 1; }
    file="$site/data/$id.facts"
    [ -n "$counts" ] || counts=$(data_counts "$3" "$4" "$5" "$6") || { echo "Could not read the row counts on $3:$4" >&2; return 1; }
    if [ -f "$file" ]; then
        recorded=$(grep -E '^(person|encounter|obs)=' "$file" | tr '\n' ' ')
        [ "${recorded% }" = "$counts" ] || {
            echo "Data id $id was recorded with ${recorded% }, but ${3:+$3:$4 }has $counts now: not the same data" >&2
            return 1
        }
        return 0
    fi
    mkdir -p "$site/data" || return 1
    { echo "id=$id"; tr ' ' '\n' <<< "$counts"; echo "first_seen=$(date -u +%Y-%m-%dT%H:%M:%SZ)"; } > "$file.tmp" &&
        mv "$file.tmp" "$file"
}

# Prints the key a server's results are reused under: its container (or host-port) and engine version.
server_key() { # <host:port[:container]> <engine version>
    parse_endpoint "$1" || return 1
    echo "$ENDPOINT_NAME@$2"
}

# Prints a server key as a file name.
server_slug() { # <server key>
    echo "${1//@/-}" | tr -c 'A-Za-z0-9._\n-' '_'
}

# Prints the host's CPUs, total and free memory, and free disk under the store, as key=value lines.
host_facts() { # <dir>
    echo "cpus=$(nproc 2>/dev/null || echo unknown)"
    awk '/^MemTotal:/ { print "memory_total_kb=" $2 } /^MemAvailable:/ { print "memory_free_kb=" $2 }' /proc/meminfo 2>/dev/null
    echo "disk_free_kb=$(df -Pk "$1" 2>/dev/null | awk 'NR == 2 { print $4 }')"
}

# Records what a server was in a run (engine, host and container capacity, settings) and sets SERVER_KEY.
record_server() { # <site dir> <run id> <spec> <host> <port> <container> <user> <password>
    local site=$1 run=$2 spec=$3 host=$4 port=$5 container=$6 user=$7 password=$8 engine slug dir limits
    engine=$(mysql_query "$host" "$port" "$user" "$password" "SELECT @@version") || { echo "Could not read the version on $host:$port" >&2; return 1; }
    SERVER_KEY=$(server_key "$spec" "$engine") || return 1
    slug=$(server_slug "$SERVER_KEY")
    dir="$site/runs/$run"
    mkdir -p "$dir" || return 1
    mysql_query "$host" "$port" "$user" "$password" "SHOW GLOBAL VARIABLES" > "$dir/$slug-variables.tsv" ||
        { echo "Could not read the settings on $host:$port" >&2; return 1; }
    {
        echo "server=$SERVER_KEY"
        echo "engine=$engine"
        host_facts "$site"
        if [ -n "$container" ]; then
            limits=$(docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' "$container" 2>/dev/null)
            echo "container_cpus=${limits%% *}"
            echo "container_memory=${limits##* }"
        fi
    } > "$dir/$slug.facts"
}

# Prints a new run id: time, a short hash of the machine, and the process id (BASHPID: unique for a
# subshell too, where $$ is its parent's).
new_run_id() {
    local machine
    machine=$(cat /etc/machine-id 2>/dev/null || hostname)
    echo "$(date +%Y%m%d-%H%M%S)-$(printf '%s' "$machine" | sha256sum | cut -c 1-8)-$BASHPID"
}

# Stores a job's result. It is written into <folder>.tmp and renamed, so a run killed part way leaves no
# folder that looks finished. A folder that is there already is never written over (or into).
write_job_result() { # <site dir> <job> <folder name> <result file> <statements file> <log file>
    local dir="$1/jobs/$2/$3"
    [ ! -e "$dir" ] || { echo "A result is already stored in $dir" >&2; return 1; }
    rm -rf "$dir.tmp"
    mkdir -p "$dir.tmp" &&
        cp "$4" "$dir.tmp/result" &&
        cp "$5" "$dir.tmp/statements.tsv" &&
        cp "$6" "$dir.tmp/job.log" &&
        mv "$dir.tmp" "$dir" || { rm -rf "$dir.tmp"; echo "Could not store the result of $2 in $dir" >&2; return 1; }
}

# Prints a value from a result file.
result_value() { # <result file> <key>
    sed -n "s/^$2=//p" "$1" | head -n 1
}

# Prints the newest stored result of a job with the same data, SQL version, server and digest format, or
# nothing. A timeout is reused only when its limit was at least <timeout s>: a longer limit may finish.
find_result() { # <site dir> <job> <data id> <sql version> <server key> <digest format> [<timeout s>]
    local site=$1 job=$2 data=$3 sql=$4 server=$5 format=$6 limit=${7:-0} dir r tl
    [ -d "$site/jobs/$job" ] || return 0
    for dir in $(ls -1 "$site/jobs/$job" | grep -v '\.tmp$' | LC_ALL=C sort -r); do
        r="$site/jobs/$job/$dir/result"
        [ -f "$r" ] || continue
        [ "$(result_value "$r" data)" = "$data" ] || continue
        [ "$(result_value "$r" sql)" = "$sql" ] || continue
        [ "$(result_value "$r" server)" = "$server" ] || continue
        [ "$(result_value "$r" digest_format)" = "$format" ] || continue
        if [ "$(result_value "$r" status)" = timeout ]; then
            tl=$(result_value "$r" timeout_limit_s)
            [[ "$tl" =~ ^[0-9]+$ ]] && [ "$tl" -ge "$limit" ] || continue
        fi
        echo "$site/jobs/$job/$dir"
        return 0
    done
}
