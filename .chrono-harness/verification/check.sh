#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
stage=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/chrono-template-proof.XXXXXXXX")
trap 'rm -rf -- "$stage"' EXIT
trap 'exit 1' HUP INT TERM

mise exec -- verus --no-cheating --no-external-by-default --compile --edition=2021 \
    -o "$stage/template-setup" .chrono-harness/verification/template_setup.rs
"$stage/template-setup" > "$stage/setup.sh"
"$stage/template-setup" --mise > "$stage/template-bootstrap.toml"
"$stage/template-setup" --host-check > "$stage/check-template-host.sh"

case "${1:-}" in
    '')
        diff -u .chrono-harness/setup.sh "$stage/setup.sh"
        diff -u .config/mise/conf.d/template-bootstrap.toml "$stage/template-bootstrap.toml"
        diff -u .chrono-harness/check-template-host.sh "$stage/check-template-host.sh"
        ;;
    --write)
        cp "$stage/setup.sh" .chrono-harness/setup.sh
        cp "$stage/template-bootstrap.toml" .config/mise/conf.d/template-bootstrap.toml
        cp "$stage/check-template-host.sh" .chrono-harness/check-template-host.sh
        ;;
    *)
        echo 'usage: sh .chrono-harness/verification/check.sh [--write]' >&2
        exit 2
        ;;
esac
