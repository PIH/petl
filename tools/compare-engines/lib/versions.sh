# shellcheck shell=bash
# A job's SQL version and PETL's digest format. Source this file (after lib/config.sh); it has no side effects.
# A job's files are the setup job's scripts (setup_job in the conf), then the import template's context, then
# its query. Its SQL version is a hash over those files' paths and contents, so changing one job's query
# changes only that job's version, and changing a setup script changes every job's.

# Prints the files a job runs, relative to the jobs dir, in the order they run.
etl_job_files() { # <jobs dir> <etl> <job>
    local jobs=$1 etl=$2 job=$3 setup template line
    setup=$(conf_header "$etl" setup_job) || return 1
    template=$(conf_header "$etl" import_template) || return 1
    [ -n "$setup" ] || { echo "No setup_job in $(etl_conf_file "$etl")" >&2; return 1; }
    [ -f "$jobs/$setup" ] || { echo "No setup job $setup in $jobs" >&2; return 1; }
    [ -f "$jobs/$template" ] || { echo "No import template $template in $jobs" >&2; return 1; }
    # Script entries of the setup job: list items ending in .sql
    tr -d '\r' < "$jobs/$setup" | sed -n 's/^[[:space:]]*-[[:space:]]*"\{0,1\}\([^"#]*\.sql\)"\{0,1\}[[:space:]]*$/\1/p'
    line=$(tr -d '\r' < "$jobs/$template" | sed -n 's/^[[:space:]]*context:[[:space:]]*"\{0,1\}\([^"]*\)"\{0,1\}[[:space:]]*$/\1/p' | head -n 1)
    [ -n "$line" ] && echo "$line"
    line=$(tr -d '\r' < "$jobs/$template" | sed -n 's/^[[:space:]]*query:[[:space:]]*"\{0,1\}\([^"]*\)"\{0,1\}[[:space:]]*$/\1/p' | head -n 1)
    [ -n "$line" ] || { echo "No query in $template" >&2; return 1; }
    echo "${line//\$\{tableName\}/$job}"
}

# Prints "<path> <sha256>" for each of a job's files; fails naming the first missing one.
job_file_hashes() { # <jobs dir> <etl> <job>
    local jobs=$1 files f
    files=$(etl_job_files "$@") || return 1
    while IFS= read -r f; do
        [ -f "$jobs/$f" ] || { echo "Missing file for job $3: $f" >&2; return 1; }
        echo "$f $(sha256sum < "$jobs/$f" | cut -d ' ' -f 1)"
    done <<< "$files"
}

# Prints a job's SQL version: 12 hex characters.
job_sql_version() { # <jobs dir> <etl> <job>
    local hashes
    hashes=$(job_file_hashes "$@") || return 1
    sha256sum <<< "$hashes" | cut -c 1-12
}

# Records a SQL version under <site dir>/sql/<job>/<version>: facts (job, each file and its hash, each
# ref and commit it was seen in, once) and a copy of its files.
save_sql_version() { # <site dir> <jobs dir> <etl> <job> <version> <ref> <commit>
    local site=$1 jobs=$2 etl=$3 job=$4 version=$5 ref=$6 commit=$7 dir hashes f
    dir="$site/sql/$job/$version"
    if [ ! -f "$dir/facts" ]; then
        hashes=$(job_file_hashes "$jobs" "$etl" "$job") || return 1
        rm -rf "$dir.tmp"
        mkdir -p "$dir.tmp/files" || return 1
        { echo "job=$job"; sed 's/^/file=/' <<< "$hashes"; } > "$dir.tmp/facts"
        while read -r f _; do
            mkdir -p "$dir.tmp/files/$(dirname "$f")" && cp "$jobs/$f" "$dir.tmp/files/$f" || return 1
        done <<< "$hashes"
        mkdir -p "$(dirname "$dir")"
        mv "$dir.tmp" "$dir" || return 1
    fi
    grep -qxF "seen=$ref $commit" "$dir/facts" || echo "seen=$ref $commit" >> "$dir/facts"
}

# Prints the digest format of a PETL checkout: a hash of the classes that write digest lines. Results
# from different formats are never compared or reused.
digest_format_of() { # <petl checkout>
    local d="$1/src/main/java/org/pih/petl/job" f
    for f in ResultSetDigest.java SqlExtractDigestJob.java; do
        [ -f "$d/$f" ] || { echo "No $f in $1" >&2; return 1; }
    done
    cat "$d/ResultSetDigest.java" "$d/SqlExtractDigestJob.java" | sha256sum | cut -c 1-12
}
