# shellcheck shell=bash
# A statement watchdog: while a job runs, it ends any of the user's statements that has run past a limit, so
# one hung statement costs that limit, not the night. Source this file (mysql_query comes from lib/run.sh).
# It ends the statement, not the connection (KILL QUERY): PETL logs the job as an error and goes on.

WATCHDOG_PID=

# Starts polling the server's process list in the background every WATCHDOG_INTERVAL seconds (default 60).
# Each statement of <user> running for at least <limit s> is ended, and its time written to the marker
# file as seconds=<time>. A poll that can't reach the server is skipped; the next one tries again. It ends
# itself once the process that started it is gone (killed with SIGKILL, say, when no trap runs), and it
# doesn't hold run's lock.
start_watchdog() { # <host> <port> <user> <password> <limit s> <marker file>
    local host=$1 port=$2 user=$3 password=$4 limit=$5 marker=$6 query parent=$BASHPID
    query="SELECT id, time FROM information_schema.processlist WHERE user = '${user//\'/\'\'}' AND command = 'Query' AND time >= $limit AND id <> CONNECTION_ID()"
    (
        trap - EXIT INT TERM HUP
        [ -z "${RUN_LOCK_FD:-}" ] || exec {RUN_LOCK_FD}>&-
        local rows id seconds
        while kill -0 "$parent" 2>/dev/null; do
            sleep "${WATCHDOG_INTERVAL:-60}"
            kill -0 "$parent" 2>/dev/null || break
            rows=$(mysql_query "$host" "$port" "$user" "$password" "$query" 2>/dev/null) || continue
            while IFS=$'\t' read -r id seconds; do
                [[ "$id" =~ ^[0-9]+$ ]] || continue
                if mysql_query "$host" "$port" "$user" "$password" "KILL QUERY $id" > /dev/null 2>&1; then
                    echo "seconds=$seconds" > "$marker"
                fi
            done <<< "$rows"
        done
    ) &
    WATCHDOG_PID=$!
}

# Stops the watchdog, if one is running.
stop_watchdog() {
    [ -n "${WATCHDOG_PID:-}" ] || return 0
    kill "$WATCHDOG_PID" 2>/dev/null || true
    wait "$WATCHDOG_PID" 2>/dev/null || true
    WATCHDOG_PID=
}
