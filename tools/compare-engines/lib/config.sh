# shellcheck shell=bash
# Per-ETL settings: reads etl/<etl>.conf. Source this file; it has no side effects.
# COMPARE_ENGINES_HOME (default ./work) holds src/, results/ and the rest of the tool's working files.

CONFIG_TOOL_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

# Prints the path of an ETL's conf file.
etl_conf_file() { # <etl>
    echo "$CONFIG_TOOL_DIR/etl/$1.conf"
}

# Reads a header line (key=value) from an ETL's conf file and prints the value.
conf_header() { # <etl> <key>
    local conf
    conf=$(etl_conf_file "$1")
    [ -f "$conf" ] || { echo "No config file $conf" >&2; return 1; }
    sed -n "s/^$2=//p" "$conf" | head -n 1
}

# Sets PETL_SITE, PARTITION, LOAD_TEMPLATE, IMPORT_TEMPLATE, FULL_JOBS and RESULTS_DIR for one site of
# an ETL. Fails, naming the conf file, if the ETL has no such site. FULL_JOBS has {site} replaced by the
# site's PETL site name.
load_site() { # <etl> <site>
    local etl=$1 site=$2 conf line name petl_site partition template
    conf=$(etl_conf_file "$etl")
    [ -f "$conf" ] || { echo "No config file $conf" >&2; return 1; }

    line=$(awk -v site="$site" '$1 == site && NF == 4 && $1 !~ /=/ { print; exit }' "$conf")
    if [ -z "$line" ]; then
        echo "Unknown site '$site' in $conf" >&2
        return 1
    fi
    read -r name petl_site partition template <<<"$line"

    PETL_SITE=$petl_site
    PARTITION=$partition
    LOAD_TEMPLATE=$template
    IMPORT_TEMPLATE=$(conf_header "$etl" import_template)
    FULL_JOBS=$(conf_header "$etl" full_jobs | sed "s/{site}/$petl_site/g")
    RESULTS_DIR="${COMPARE_ENGINES_HOME:-./work}/results/$etl/$name"
}

# Prints the site names of an ETL, one per line.
list_sites() { # <etl>
    awk 'NF == 4 && $1 !~ /^#/ && $1 !~ /=/ { print $1 }' "$(etl_conf_file "$1")"
}
