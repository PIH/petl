# shellcheck shell=bash
# Digest result lines from PETL's sql-extract-digest job: pull them out of a log, and compare two runs
# (engine A against engine B) job by job. Source this file; it has no side effects. Only the digest
# fields are ever printed (label, status, counts, checksums, timings, error), never data values.

DIGEST_MARKER="PETL-EXTRACT-DIGEST"

# Reads a log on stdin and prints one tab-separated line per digest result, sorted by label, with the
# log prefix and the marker removed. Sorting makes the later comparison independent of job order.
# Fields: label status rows checksum columns_checksum ms_to_first_row ms_total error
extract_results() {
    awk -v marker="$DIGEST_MARKER" '
        {
            i = index($0, marker)
            if (i > 0) print substr($0, i + length(marker) + 1)
        }
    ' | LC_ALL=C sort -t "$(printf '\t')" -k1,1
}

# Compares two files made by extract_results, and prints one line per label found in either:
#   label rows_a rows_b checksum_a checksum_b ms_a ms_b status
# ms is the job's total time. A job is "slower" when B takes more than --slow-factor times A and at
# least --slow-min-ms; "faster" is the reverse. The status ",columns-differ" is appended when only the
# columns checksum differs. Returns 1 if any job is only-*, error:* or differs, so a caller can stop.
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
        $1 == "a" { l = $2; seen[l] = 1; in_a[l] = 1; st_a[l] = $3; rows_a[l] = $4; sum_a[l] = $5; col_a[l] = $6; ms_a[l] = $8 }
        $1 == "b" { l = $2; seen[l] = 1; in_b[l] = 1; st_b[l] = $3; rows_b[l] = $4; sum_b[l] = $5; col_b[l] = $6; ms_b[l] = $8 }
        END {
            for (l in seen) {
                status = "same"
                if (!(l in in_b)) status = "only-a"
                else if (!(l in in_a)) status = "only-b"
                else if (st_a[l] == "error" && st_b[l] == "error") status = "error:both"
                else if (st_a[l] == "error") status = "error:a"
                else if (st_b[l] == "error") status = "error:b"
                else if (rows_a[l] != rows_b[l] || sum_a[l] != sum_b[l]) status = "differs"
                else if (ms_b[l] + 0 > factor * ms_a[l] && ms_b[l] + 0 >= min_ms) status = "slower"
                else if (ms_a[l] + 0 > factor * ms_b[l] && ms_a[l] + 0 >= min_ms) status = "faster"
                if (status !~ /^(only|error|differs)/ && col_a[l] != col_b[l]) status = status ",columns-differ"
                print l, rows_a[l], rows_b[l], sum_a[l], sum_b[l], ms_a[l], ms_b[l], status
            }
        }
    ' <(sed "s/^/a$tab/" "$file_a"; sed "s/^/b$tab/" "$file_b") | LC_ALL=C sort -t "$tab" -k1,1)

    if [ -n "$report" ]; then
        printf '%s\n' "$report"
    fi
    # Any line whose status (the 8th field) is only-*, error:* or differs makes the comparison fail.
    printf '%s\n' "$report" | awk -F '\t' '$8 ~ /^(only-|error:|differs)/ { bad = 1 } END { exit bad }'
}
