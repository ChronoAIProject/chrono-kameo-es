#!/bin/sh
set -eu

# The generated workflow runs on ubuntu-24.04. Local setup already provides mise.
if ! command -v mise >/dev/null 2>&1; then
    : "${RUNNER_TEMP:?install mise to use the checks locally}"
    manager_dir=$(mktemp -d "$RUNNER_TEMP/template-mise.XXXXXXXX")
    curl --fail --silent --show-error --location \
        https://github.com/jdx/mise/releases/download/v2026.11.12/mise-v2026.11.12-linux-x64 \
        --output "$manager_dir/mise"
    (cd "$manager_dir" && printf '%s  mise\n' \
        9c12c24f5eac6b6357e5265e2629166cc3005459037f5d747680a99e375ff2ab | sha256sum -c -)
    chmod 700 "$manager_dir/mise"
    export PATH="$manager_dir:$PATH"
    printf '%s\n' "$manager_dir" >> "${GITHUB_PATH:?missing Actions path file}"
fi

case "$#:${1:-}" in
    0:) verified= ;;
    2:--verified) verified=${2:?missing verified tool directory} ;;
    *) echo 'expected no arguments or --verified DIRECTORY' >&2; exit 2 ;;
esac
programs=$(jq -er '.tools[].program | select(startswith(".chrono-harness/bin/"))' .chrono-harness/config.json)
[ -n "$programs" ] || { echo "Missing registered host tools." >&2; exit 2; }
if [ -z "$verified" ] && [ "${GITHUB_ACTIONS:-}" = true ]; then
    mise trust
    # Verus needs the pinned Rust toolchain. Bind the host programs from its check profile.
    set -- rust http:verus http:chrono-diagnostics
    while IFS= read -r program; do
        name=${program#".chrono-harness/bin/"}
        case "$name" in */*|""|.|..) echo "Invalid registered tool path: $program" >&2; exit 1 ;; esac
        set -- "$@" "http:$name"
    done <<EOF
$programs
EOF
    mise install "$@"
fi

bin=.chrono-harness/bin
if [ -L "$bin" ]; then
    echo "Cannot bind installed tools through symbolic link $bin" >&2
    exit 1
fi
mkdir -p "$bin"
# Only the executables declared as host-local entry points need links.
while IFS= read -r program; do
    case "${program#"$bin"/}" in */*|""|.|..) echo "Invalid tool path: $program" >&2; exit 1 ;; esac
    name=${program##*/}
    if [ -e "$program" ] && [ ! -L "$program" ]; then
        echo "A file already occupies the registered tool path: $program" >&2
        exit 1
    fi
    if [ -z "$verified" ]; then
        installed=$(mise which "$name")
    elif [ -f "$verified/$name.path" ]; then
        installed=$(cat "$verified/$name.path")
    else
        # A disabled tool has no entry in this installation.
        if [ -L "$program" ]; then rm "$program"; fi
        continue
    fi
    ln -sfn "$installed" "$program"
done <<EOF
$programs
EOF
if [ -z "$verified" ] && [ -n "${GITHUB_PATH:-}" ]; then
    mise bin-paths >> "$GITHUB_PATH"
fi
