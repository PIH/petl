# shellcheck shell=bash
# Builds the PETL image and an ETL's two images (full and digest) on the host, tagged by content:
# <name>:uhm3175-<12 hex of a sha256 over the build's inputs>. Never latest, never pushed.
# Source this file; it has no side effects. Needs lib/config.sh sourced first.
# src/petl and src/<etl> live under COMPARE_ENGINES_HOME (default ./work).

IMAGE_TAG_PREFIX="uhm3175"

# Prints a sha256 of a directory's files: their paths and contents, in a fixed order. Used so a tag
# changes only when an input does.
hash_tree() { # <dir>
    (
        cd "$1"
        find . -type f | LC_ALL=C sort | while read -r f; do
            echo "$f"
            sha256sum < "$f"
        done | sha256sum | cut -d' ' -f1
    )
}

# Prints the 12-hex tag suffix for a list of hex hashes.
short_hash() { # <string>...
    printf '%s\n' "$@" | sha256sum | cut -c1-12
}

# PETL builds its jar with ./build.sh, in the partnersinhealth/petl-maven-build image. That image is not on
# Docker Hub: PETL's build-docker-image.sh builds it locally (it needs unzip on the host), so it is built here
# when the host does not have it yet.
ensure_maven_build_image() { # <PETL checkout>
    docker image inspect partnersinhealth/petl-maven-build > /dev/null 2>&1 && return 0
    command -v unzip > /dev/null || { echo "Building partnersinhealth/petl-maven-build needs unzip on the host" >&2; return 1; }
    echo "Building partnersinhealth/petl-maven-build (once per host)"
    (cd "$1" && ./build-docker-image.sh)
}

# Builds the PETL jar and runtime image from src/petl, tags it petl:uhm3175-<hex> and sets
# PETL_BASE_IMAGE. The tag comes from the pom, the runtime files and the sources, so unchanged
# sources give the same tag, and an image that already has the tag is used without building.
build_petl_image() {
    local dir="${COMPARE_ENGINES_HOME:-./work}/src/petl" hash
    [ -d "$dir" ] || { echo "No PETL checkout at $dir" >&2; return 1; }

    hash=$(short_hash "$(hash_tree "$dir/src")" \
        "$(sha256sum < "$dir/pom.xml")" \
        "$(sha256sum < "$dir/Dockerfile.runtime")" \
        "$(sha256sum < "$dir/docker-entrypoint.sh")")
    PETL_BASE_IMAGE="petl:$IMAGE_TAG_PREFIX-$hash"
    if docker image inspect "$PETL_BASE_IMAGE" > /dev/null 2>&1; then
        echo "Using $PETL_BASE_IMAGE: PETL's sources are unchanged since it was built"
        return 0
    fi
    ensure_maven_build_image "$dir" || return 1

    (
        cd "$dir"
        ./build.sh package -DskipTests -Dmaven.source.skip=true -Dmaven.javadoc.skip=true
        docker build -f Dockerfile.runtime -t "$PETL_BASE_IMAGE" .
    )
}

# Writes one compare-<site>.yml per site of the ETL into a directory: an iterating job with the one
# site and partition, running the site's load template. In a subshell: load_site would otherwise leave
# the last site's settings in place of those of the site being run.
write_compare_jobs() { # <etl> <directory>
    local etl=$1 out=$2 site
    mkdir -p "$out"
    (for site in $(list_sites "$etl"); do
        load_site "$etl" "$site"
        cat > "$out/compare-$site.yml" <<YML
type: "iterating-job"
description: "Digest the extractions for $site"
configuration:
  iterations:
    - siteName: "$PETL_SITE"
      partitionNum: "$PARTITION"
  jobTemplate:
    path: "$LOAD_TEMPLATE"
YML
    done)
}

# Builds one image from a context directory, tagged <name>:uhm3175-<hex of the context and the PETL
# image> and sets the named variable to the tag. The context is removed afterwards.
build_from_context() { # <context dir> <name> <variable>
    local context=$1 name=$2 variable=$3 hash tag
    hash=$(short_hash "$(hash_tree "$context")" "$PETL_BASE_IMAGE")
    tag="$name:$IMAGE_TAG_PREFIX-$hash"
    if ! docker build --build-arg "PETL_BASE_IMAGE=$PETL_BASE_IMAGE" -t "$tag" "$context"; then
        rm -rf "$context"
        echo "Building $name failed" >&2
        return 1
    fi
    rm -rf "$context"
    printf -v "$variable" '%s' "$tag"
}

# Writes the digest job that replaces an ETL's import template: templates/digest-import.yml, then the
# `extract:` section of the ETL's own import template (to the next key at its indent), without carriage
# returns. So the digest runs exactly the extract production runs, with or without a conditional (an unset
# ${conditional} would be left as it is, and run as SQL).
write_digest_import() { # <ETL import template> <output file>
    local extract
    extract=$(tr -d '\r' < "$1" | awk '
        /^  extract:/ { in_section = 1 }
        in_section && /^  [^ ]/ && !/^  extract:/ { exit }
        in_section { print }
    ')
    [ -n "$extract" ] || { echo "$1 has no extract section; the digest needs one" >&2; return 1; }
    { cat "$CONFIG_TOOL_DIR/templates/digest-import.yml"; printf '%s\n' "$extract"; } > "$2"
}

# Copies what the ETL's images are built from into a context directory: its datasources, jobs and
# application-docker.yml, or for a version from before that file, templates/application-docker.yml.
copy_etl_config() { # <ETL checkout> <context dir>
    local src=$1 context=$2
    cp -R "$src/datasources" "$src/jobs" "$context/" || return 1
    if [ -f "$src/application-docker.yml" ]; then
        cp "$src/application-docker.yml" "$context/" || return 1
    else
        echo "No application-docker.yml in this version; using compare-engines' templates/application-docker.yml"
        cp "$CONFIG_TOOL_DIR/templates/application-docker.yml" "$context/" || return 1
    fi
    cp "$CONFIG_TOOL_DIR/templates/Dockerfile" "$context/Dockerfile"
}

# Builds the ETL's two images on PETL_BASE_IMAGE: FULL_IMAGE with the ETL as it is, and DIGEST_IMAGE with
# its import template replaced by the digest one and a compare-<site>.yml per site added.
build_etl_images() { # <etl>
    local etl=$1 src="${COMPARE_ENGINES_HOME:-./work}/src/$1" context
    [ -d "$src" ] || { echo "No $etl checkout at $src" >&2; return 1; }
    [ -n "${PETL_BASE_IMAGE:-}" ] || { echo "PETL_BASE_IMAGE is not set; run build_petl_image first" >&2; return 1; }
    local import_template
    import_template=$(conf_header "$etl" import_template)

    context=$(mktemp -d)
    copy_etl_config "$src" "$context" || { rm -rf "$context"; return 1; }
    mkdir -p "$context/overrides"
    build_from_context "$context" "$etl-full" FULL_IMAGE || return 1

    context=$(mktemp -d)
    copy_etl_config "$src" "$context" || { rm -rf "$context"; return 1; }
    mkdir -p "$context/overrides/jobs"
    write_digest_import "$src/jobs/$import_template" "$context/overrides/jobs/$import_template" || { rm -rf "$context"; return 1; }
    write_compare_jobs "$etl" "$context/overrides/jobs"
    build_from_context "$context" "$etl-digest" DIGEST_IMAGE || return 1
}
