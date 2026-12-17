#!/usr/bin/env bash
#
# Build one integration-test binary for an explicit target triple and copy it
# to a stable destination path.
#
# Do NOT glob for the binary under target/<triple>/debug/deps/: the artifact
# layout is an implementation detail and has changed across Cargo versions
# (recent Cargo places test executables under
# target/<triple>/debug/build/<pkg>/<hash>/out/). Instead, ask Cargo for the
# path via --message-format=json and use the compiler-artifact "executable"
# field.
#
# Usage:
#   scripts/build-test-binary.sh <test-name> <target-triple> <destination>
#
# Example:
#   scripts/build-test-binary.sh kerberos_multi \
#       x86_64-unknown-linux-musl target/test-bin/kerberos_multi
#
set -euo pipefail
IFS=$'\n\t'

if [ "$#" -ne 3 ]; then
    echo "usage: $0 <test-name> <target-triple> <destination>" >&2
    exit 2
fi

TEST_NAME="$1"
TARGET="$2"
DEST="$3"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

JSON_LOG="$(mktemp)"
ERR_LOG="$(mktemp)"
trap 'rm -f "$JSON_LOG" "$ERR_LOG"' EXIT

echo "  Building test '${TEST_NAME}' for ${TARGET}..."
if ! cargo test --no-run \
        --target "$TARGET" \
        --features integration_tests \
        --test "$TEST_NAME" \
        --message-format=json-render-diagnostics \
        >"$JSON_LOG" 2>"$ERR_LOG"; then
    echo "ERROR: cargo test --no-run failed for '${TEST_NAME}' (${TARGET})" >&2
    cat "$ERR_LOG" >&2
    exit 1
fi

# One JSON message per line. The compiler-artifact message for the test target
# carries the exact executable path, e.g.
#   {"reason":"compiler-artifact",...,"target":{"name":"kerberos_multi",...},
#    "executable":"target/x86_64-unknown-linux-musl/debug/build/.../out/kerberos_multi-...",...}
EXE="$(
    grep -F "\"name\":\"${TEST_NAME}\"" "$JSON_LOG" \
        | grep -o '"executable":"[^"]*"' \
        | tail -n 1 \
        | cut -d'"' -f4
)" || EXE=""

if [ -z "${EXE}" ] || [ ! -f "${EXE}" ]; then
    echo "ERROR: cargo did not report a usable executable for '${TEST_NAME}' (${TARGET})" >&2
    echo "       (looked for compiler-artifact messages with a non-null \"executable\")" >&2
    exit 1
fi

mkdir -p "$(dirname "$DEST")"
cp -v "${EXE}" "$DEST"
echo "  test binary ready: $DEST"
