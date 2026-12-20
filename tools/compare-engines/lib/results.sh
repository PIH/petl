# shellcheck shell=bash
# Digest result lines from PETL's sql-extract-digest job: pull them out of a log, and compare two runs
# (engine A against engine B) job by job. Source this file; it has no side effects. Only the digest
# fields are ever printed (label, status, counts, checksums, timings, error), never data values.

DIGEST_MARKER="PETL-EXTRACT-DIGEST"
STATEMENT_MARKER="PETL-STATEMENT-DIGEST"

# Reads a log on stdin and prints one tab-separated line per digest result, sorted by label, with the
# log prefix and the marker removed. Sorting makes the later comparison independent of job order.
# Fields: label status rows checksum columns_checksum ms_to_first_row ms_total error [ms_extract]
# Given a file, it also writes there the per-statement lines (a PETL from before them logs none):
#   label number ms statement
# sorted by label then number. The statement is the start of its SQL with quoted strings replaced by ?.
extract_results() { # [statements file]
    local statements=${1:-} unsorted=/dev/null tab
    tab=$(printf '\t')
    [ -z "$statements" ] || unsorted="$statements.unsorted"
    awk -v marker="$DIGEST_MARKER" -v smarker="$STATEMENT_MARKER" -v statements="$unsorted" '
        BEGIN { printf "" > statements }
        {
            i = index($0, marker)
            if (i > 0) { print substr($0, i + length(marker) + 1); next }
            i = index($0, smarker)
            if (i > 0) print substr($0, i + length(smarker) + 1) > statements
        }
    ' | LC_ALL=C sort -t "$tab" -k1,1
    if [ -n "$statements" ]; then
        LC_ALL=C sort -t "$tab" -k1,1 -k2,2n "$unsorted" > "$statements"
        rm -f "$unsorted"
    fi
}

# Joins two statement files made by extract_results, and prints one line per statement (label and
# number) found in either, the biggest difference in time first:
#   label number ms_a ms_b ms_b-ms_a statement
# A statement missing on one side has an empty time there and counts as 0. The statement text is side
# A's, or B's when A has none. Statements are matched by position, so both sides must run the same SQL.
# With --both-texts each side's text is printed (text_a, text_b), for sides that run different SQL.
compare_statements() { # <statements a> <statements b> [--both-texts]
    local tab both=no
    [ "${3:-}" != --both-texts ] || both=yes
    tab=$(printf '\t')
    awk -F '\t' -v OFS='\t' -v both="$both" '
        $1 == "a" { k = $2 SUBSEP $3; seen[k] = 1; a[k] = $4; text[k] = $5; ta[k] = $5 }
        $1 == "b" { k = $2 SUBSEP $3; seen[k] = 1; b[k] = $4; if (!(k in text)) text[k] = $5; tb[k] = $5 }
        END {
            for (k in seen) {
                split(k, p, SUBSEP)
                d = b[k] - a[k]
                if (both == "yes") print (d < 0 ? -d : d), p[1], p[2], a[k], b[k], d, ta[k], tb[k]
                else print (d < 0 ? -d : d), p[1], p[2], a[k], b[k], d, text[k]
            }
        }
    ' <(sed "s/^/a$tab/" "$1"; sed "s/^/b$tab/" "$2") | LC_ALL=C sort -t "$tab" -k1,1nr -k2,2 -k3,3n | cut -f 2-
}

# Compares two files made by extract_results, and prints one line per label found in either:
#   label rows_a rows_b checksum_a checksum_b ms_a ms_b status
# ms is the job's time: ms_extract, the whole extract (the context statements that build its temporary
# tables, then its query), or, from a PETL that doesn't log ms_extract, ms_total, its query only. A job
# is "slower" when B takes more than --slow-factor times A and at least --slow-min-ms; "faster" is the
# reverse. The status ",columns-differ" is appended when only the columns checksum differs. Returns 1 if
# any job is only-*, missing:*, timeout:*, error:* or differs, so a caller can stop. A side's status is
# "missing" or "timeout" only in a diff of stored results (store_diff).
compare_results() {
    local file_a=$1 file_b=$2
    shift 2
    local factor=2 min_ms=1000 arg
    for arg in "$@"; do
        case "$arg" in
            --slow-factor=*) factor=${arg#--slow-factor=} ;;
            --slow-min-ms=*) min_ms=${arg#--slow-min-ms=} ;;
            *) echo "compare_results: unknown option $arg" >&2; return 2 ;;
        esac
    done

    local report tab
    tab=$(printf '\t')
    report=$(awk -F '\t' -v OFS='\t' -v factor="$factor" -v min_ms="$min_ms" '
        # Each input line starts with its side (a or b), so an empty file A cannot be mistaken for B.
        $1 == "a" { l = $2; seen[l] = 1; in_a[l] = 1; st_a[l] = $3; rows_a[l] = $4; sum_a[l] = $5; col_a[l] = $6; ms_a[l] = ($10 != "" ? $10 : $8) }
        $1 == "b" { l = $2; seen[l] = 1; in_b[l] = 1; st_b[l] = $3; rows_b[l] = $4; sum_b[l] = $5; col_b[l] = $6; ms_b[l] = ($10 != "" ? $10 : $8) }
        END {
            for (l in seen) {
                status = "same"
                if (!(l in in_b)) status = "only-a"
                else if (!(l in in_a)) status = "only-b"
                else if (st_a[l] == "missing" && st_b[l] == "missing") status = "missing:both"
                else if (st_a[l] == "missing") status = "missing:a"
                else if (st_b[l] == "missing") status = "missing:b"
                else if (st_a[l] == "timeout" && st_b[l] == "timeout") status = "timeout:both"
                else if (st_a[l] == "timeout") status = "timeout:a"
                else if (st_b[l] == "timeout") status = "timeout:b"
                else if (st_a[l] == "error" && st_b[l] == "error") status = "error:both"
                else if (st_a[l] == "error") status = "error:a"
                else if (st_b[l] == "error") status = "error:b"
                else if (rows_a[l] != rows_b[l] || sum_a[l] != sum_b[l]) status = "differs"
                else if (ms_b[l] + 0 > factor * ms_a[l] && ms_b[l] + 0 >= min_ms) status = "slower"
                else if (ms_a[l] + 0 > factor * ms_b[l] && ms_a[l] + 0 >= min_ms) status = "faster"
                if (status !~ /^(only|missing|timeout|error|differs)/ && col_a[l] != col_b[l]) status = status ",columns-differ"
                print l, rows_a[l], rows_b[l], sum_a[l], sum_b[l], ms_a[l], ms_b[l], status
            }
        }
    ' <(sed "s/^/a$tab/" "$file_a"; sed "s/^/b$tab/" "$file_b") | LC_ALL=C sort -t "$tab" -k1,1)

    if [ -n "$report" ]; then
        printf '%s\n' "$report"
    fi
    # Any line whose status (the 8th field) is only-*, missing:*, timeout:*, error:* or differs makes the
    # comparison fail.
    printf '%s\n' "$report" | awk -F '\t' '$8 ~ /^(only-|missing:|timeout:|error:|differs)/ { bad = 1 } END { exit bad }'
}

# The awk functions that clean one PETL job status line. Driver errors quote data ("Duplicate entry
# 'Jean'", `For input string: "Jean"`, "duplicate key value is (Jean, 12)"), so a kept line is cut at its
# first single or double quote, and a "?" marks the cut. Tabs and carriage returns are dropped. A Failed
# line carries a chain of causes after "after Xs: ", joined by " - caused by ". Cutting the whole line at
# the first quote or "(" would lose the root cause, so each cause is cleaned on its own (cut at its first
# quote or "("), and the causes are joined again.
JOBS_LOG_AWK_FUNCTIONS='
    function first_quote(p,    i, j) {
        i = index(p, sq)
        j = index(p, dq)
        if (i == 0 || (j > 0 && j < i)) i = j
        return i
    }
    function cut_cause(p,    i, j) {
        i = first_quote(p)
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
        i = first_quote(s)
        if (i > 0) s = substr(s, 1, i - 1) "?"
        return s
    }'

# Reads PETL's output on stdin and passes every line through unchanged, while noting two things: it
# creates the flag file when PETL printed its success line, and it writes the cleaned job status lines
# (JobExecutionTask - Started, Succeeded, Failed) to the jobs file. Digest and full steps both use it, so
# a step that does not finish still leaves its job lines to read, and only cleaned lines reach a file.
# The jobs file is flushed after each line, so it can be followed with tail -f while a step runs.
scan_petl_output() { # <flag file> <jobs file>
    awk -v flag="$1" -v jobs="$2" -v sq="'" -v dq='"' "$JOBS_LOG_AWK_FUNCTIONS"'
        BEGIN { printf "" > jobs }
        /PETL execution completed successfully/ { print "yes" > flag }
        /JobExecutionTask - (Started|Succeeded|Failed)/ { print sanitise($0) > jobs; fflush(jobs) }
        { print }'
}

# Prints the last lines of a cleaned jobs log to stderr, so a step that did not finish shows where it
# stopped. Prints nothing if the file is missing or empty.
show_jobs_log_tail() { # <file>
    [ -s "$1" ] || return 0
    echo "Last job lines:" >&2
    tail -n 10 "$1" | sed 's/^/  /' >&2
}

# Prints a number of seconds for people: "45 s", "2m 39s" or "9h 02m 20s".
human_seconds() { # <seconds>
    local s=$1
    if [ "$s" -lt 60 ]; then echo "$s s"
    elif [ "$s" -lt 3600 ]; then printf '%dm %02ds\n' $((s / 60)) $((s % 60))
    else printf '%dh %02dm %02ds\n' $((s / 3600)) $((s % 3600 / 60)) $((s % 60))
    fi
}

# Prints milliseconds for people: under a minute as seconds with one decimal ("2.1 s"), else as
# human_seconds. Prints nothing for an empty value.
human_ms() { # <ms>
    [ -n "$1" ] || return 0
    if [ "$1" -lt 60000 ]; then awk -v ms="$1" 'BEGIN { printf "%.1f s\n", ms / 1000 }'
    else human_seconds $(( ($1 + 500) / 1000 ))
    fi
}
