#!/usr/bin/env bash
# Build the optional Cloud helper separately. Codex's unpublished client needs newer
# Rustls and two upstream websocket forks that the main relay does not use.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p target
stage=$(mktemp -d "$PWD/target/cloud-build.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/tools" "$stage/target"
cp -R tools/cloud-history "$stage/tools/"

fetch_source() {
    local repo=$1 commit=$2 checksum=$3 name=$4
    local dest="$stage/target/$name" archive="$stage/$name.tar.gz"
    curl --fail --silent --show-error --location --retry 3 \
        "https://codeload.github.com/$repo/tar.gz/$commit" -o "$archive"
    if command -v sha256sum >/dev/null 2>&1; then
        echo "$checksum  $archive" | sha256sum -c -
    else
        echo "$checksum  $archive" | shasum -a 256 -c -
    fi
    mkdir "$dest"
    tar -xzf "$archive" -C "$dest" --strip-components=1
}

fetch_source openai/codex f8cc658d4616a071489aa0d2d67a04b57cb20412 \
    81a189695c6e99687800a143ec8949ec5375caee698511b37ca01fe2a50fbd76 cloud-source
fetch_source openai-oss-forks/tokio-tungstenite 7a920470d62138955446b64220c7609e46ad770e \
    ea6410ef7cba8901fc7c42f07b6dd7cc093e6ca7a361837b7c4da6151db26486 cloud-ws
fetch_source openai-oss-forks/tungstenite-rs e19950ef7828cb311e6d51a6bedcebf0192e055c \
    25029c40f0cbbf0b1cc152aca78fe01312c2415b7c90c8d68b3d79b7b2b962c1 cloud-ws-core

# Resolve the fork's own git dependency to the same verified archive.
ws="$stage/target/cloud-ws/Cargo.toml"
sed -e 's|^git = "https://github.com/openai-oss-forks/tungstenite-rs"$|path = "../cloud-ws-core"|' \
    -e '/^rev = "e19950ef7828cb311e6d51a6bedcebf0192e055c"$/d' "$ws" > "$ws.tmp"
mv "$ws.tmp" "$ws"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
manifest="$stage/tools/cloud-history/Cargo.toml"
# The integration smoke test builds and runs the actual helper, so one
# Cargo invocation produces both the executable and its test results.
runner=mbx
if ! command -v mbx >/dev/null 2>&1; then
    echo "mbx unavailable, using cargo" >&2
    runner=cargo
fi
"$runner" test --locked --manifest-path "$manifest"
test -x "$CARGO_TARGET_DIR/debug/comradex-cloud-history"
echo "$CARGO_TARGET_DIR/debug/comradex-cloud-history"
