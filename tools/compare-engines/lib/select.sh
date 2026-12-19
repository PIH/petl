# shellcheck shell=bash
# Diffs two sides from the store, where a side is a ref on a server. Source this file after lib/config.sh,
# lib/versions.sh, lib/results.sh, lib/run.sh, lib/store.sh and lib/runcmd.sh (for template_jobs).

# Prints the newest stored result folder of a job for a SQL version, data id, digest format and server,
# where the server is a container name or host-port and matches the result's server key up to its '@'.
side_result() { # <site dir> <job> <data id> <sql version> <server> <digest format>
    local dir r
    [ -d "$1/jobs/$2" ] || return 0
    for dir in $(ls -1 "$1/jobs/$2" | grep -v '\.tmp$' | LC_ALL=C sort -r); do
        r="$1/jobs/$2/$dir/result"
        [ -f "$r" ] || continue
        [ "$(result_value "$r" data)" = "$3" ] || continue
        [ "$(result_value "$r" sql)" = "$4" ] || continue
        [ "$(result_value "$r" digest_format)" = "$6" ] || continue
        [ "$(result_value "$r" server | sed 's/@.*//')" = "$5" ] || continue
        echo "$1/jobs/$2/$dir"
        return 0
    done
}

# Writes one side's digest lines (as extract_results prints them, with "missing" for a job that has no
# result) and statement lines, for every job of the ref's build.
write_side() { # <site dir> <build file> <etl> <server> <data id> <tsv> <statements>
    local site=$1 build=$2 etl=$3 server=$4 data=$5 job v format dir r
    format=$(build_value "$build" DIGEST_FORMAT)
    : > "$6"
    : > "$7"
    for job in $(template_jobs "$build"); do
        v=$(job_sql_version "${build%.env}/jobs" "$etl" "$job") || return 1
        dir=$(side_result "$site" "$job" "$data" "$v" "$server" "$format")
        if [ -z "$dir" ]; then
            printf '%s\tmissing\t\t\t\t\t\t\t\n' "$job" >> "$6"
            continue
        fi
        r="$dir/result"
        printf '%s\t%s\t%s\t%s\t%s\t%s\t\t%s\t%s\n' "$job" "$(result_value "$r" status)" "$(result_value "$r" rows)" \
            "$(result_value "$r" checksum)" "$(result_value "$r" columns_checksum)" "$(result_value "$r" ms_to_first_row)" \
            "$(result_value "$r" error)" "$(result_value "$r" ms)" >> "$6"
        cat "$dir/statements.tsv" >> "$7"
    done
}

# diff <etl> <site> --a=ref=<ref>,server=<container or host:port> --b=... --data-id=ID [--petl-ref=master]
# Compares, job by job, each side's newest stored result for its ref's SQL, on its server and that data,
# into diffs/<a>-vs-<b>/: compare.tsv, statements-compare.tsv (each side's own statement text) and
# summary.txt. Returns 0 when nothing differs, 1 when something does or is missing, 2 on a bad option.
store_diff() {
    local etl=${1:-} site=${2:-} arg side_a= side_b= data= petl_ref=master
    shift 2
    for arg in "$@"; do
        case "$arg" in
            --a=*) side_a=${arg#--a=} ;;
            --b=*) side_b=${arg#--b=} ;;
            --data-id=*) data=${arg#--data-id=} ;;
            --petl-ref=*) petl_ref=${arg#--petl-ref=} ;;
            *) echo "diff: unknown option $arg" >&2; return 2 ;;
        esac
    done
    [ -n "$side_a" ] && [ -n "$side_b" ] || { echo "diff: --a and --b are required (ref=<ref>,server=<container or host:port>)" >&2; return 2; }
    [ -n "$data" ] || { echo "diff: --data-id is required" >&2; return 2; }
    valid_data_id "$data" || { echo "diff: bad --data-id '$data'" >&2; return 2; }
    load_site "$etl" "$site" || return 2
    local sited=$RESULTS_DIR tmp side spec part ref server build slugs=() refs=() servers=() builds=()
    for spec in "$side_a" "$side_b"; do
        ref= server=
        for part in ${spec//,/ }; do
            case "$part" in
                ref=*) ref=${part#ref=} ;;
                server=*) server=${part#server=} ;;
                *) echo "diff: a side is ref=<ref>,server=<server>, not '$spec'" >&2; return 2 ;;
            esac
        done
        [ -n "$ref" ] && [ -n "$server" ] || { echo "diff: a side is ref=<ref>,server=<server>, not '$spec'" >&2; return 2; }
        valid_ref "$ref" || { echo "diff: bad ref '$ref'" >&2; return 2; }
        # host:port is stored as host-port
        [[ "$server" != *:* ]] || server="${server%%:*}-${server#*:}"
        valid_label "$server" || { echo "diff: bad server '$server'" >&2; return 2; }
        build=$(build_file "$etl" "$ref" "$petl_ref")
        [ -f "$build" ] || { echo "diff: no build of $etl $ref: build $ref first (compare-engines build $etl --etl-ref=$ref)" >&2; return 2; }
        refs+=("$ref") servers+=("$server") builds+=("$build")
        slugs+=("$(ref_key "$ref")-$server")
    done
    local out="$sited/diffs/${slugs[0]}-vs-${slugs[1]}" rc=0
    mkdir -p "$out"
    tmp=$(mktemp -d)
    for side in 0 1; do
        write_side "$sited" "${builds[$side]}" "$etl" "${servers[$side]}" "$data" "$tmp/$side.tsv" "$tmp/$side-statements.tsv" ||
            { rm -rf "$tmp"; return 1; }
    done
    compare_results "$tmp/0.tsv" "$tmp/1.tsv" > "$out/compare.tsv" || rc=$?
    [ "$rc" -le 1 ] || { rm -rf "$tmp"; return "$rc"; }
    compare_statements "$tmp/0-statements.tsv" "$tmp/1-statements.tsv" --both-texts > "$out/statements-compare.tsv"
    rm -rf "$tmp"
    local progress
    progress=$(awk -F '\t' '
        { m++ }
        $8 !~ /^(only|missing|timeout)/ { n++ }
        $8 ~ /^timeout:/ { t++ }
        $8 ~ /^missing:/ { k++ }
        END { printf "%d of %d compared, %d timeout, %d missing\n", n, m, t, k }' "$out/compare.tsv")
    {
        echo "$progress"
        echo "Data: $data"
        echo "Statuses:"
        awk -F '\t' '{ n[$8]++ } END { for (s in n) print "  " s ": " n[s] }' "$out/compare.tsv" | LC_ALL=C sort
        for side in 0 1; do
            echo "$([ "$side" = 0 ] && echo a || echo b): $etl ${refs[$side]} (commit $(build_value "${builds[$side]}" ETL_COMMIT)) on ${servers[$side]}"
        done
    } > "$out/summary.txt.tmp" && mv "$out/summary.txt.tmp" "$out/summary.txt"
    echo "$progress"
    if [ "$rc" -eq 1 ]; then
        echo "Differences or gaps: see $out/compare.tsv and summary.txt"
    else
        echo "No differences: see $out/summary.txt"
    fi
    return "$rc"
}
