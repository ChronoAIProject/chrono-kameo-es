#!/bin/sh
case "$(/usr/bin/uname -sm)" in
    'Linux x86_64') platform=linux-x86_64 digest=7f48b10ff1ca7ca46b5c1557a5b34b6ed0970050722d9f6c4805d8178a7f545c ;;
    'Darwin arm64') platform=macos-aarch64 digest=b43a3ac1f5e486c7f7cd2d4887bd7bb86742424a91b39510c661f32e4c2f9e78 ;;
    *) echo 'Unsupported installation platform.' >&2; exit 1 ;;
esac
entry=$(command -p realpath -- "$0") || exit $?
installer=${entry%/*}/installer
. "$installer/fetch.sh"
CHRONO_PUBLIC_SH_ENTRY=$0 run_release_tool distribution v0.1.15 "chrono-distribution-$platform" "$digest" \
    install-mise --host-root . --request-root "$installer" --request request.json
