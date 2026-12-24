#!/usr/bin/env bash
# Run SwiftPM for the menu app with its build output outside the checkout.
# Usage: swiftpm.sh build|test|run [SwiftPM options]
#        swiftpm.sh --print-output
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
REPO=$(cd "$ROOT/../.." && pwd -P)
if [[ $# -eq 0 ]]; then
  echo "Usage: $0 build|test|run [SwiftPM options]" >&2
  exit 2
fi

# By default use the Swift build cache other projects on this Mac already share. A link
# whose drive is missing still counts, so the build stops instead of writing elsewhere.
CACHE_ROOT=${COMRADEX_BUILD_CACHE_ROOT:-}
if [[ -z "$CACHE_ROOT" ]]; then
  CACHE_ROOT="$HOME/Library/Caches/mdnb"
  [[ -d "$CACHE_ROOT" || -L "$CACHE_ROOT" ]] || CACHE_ROOT="$HOME/Library/Caches/comradex-build"
fi
if [[ "$CACHE_ROOT" != /* ]]; then
  echo "COMRADEX_BUILD_CACHE_ROOT must be an absolute path: $CACHE_ROOT" >&2
  exit 2
fi

# Each checkout has its own directory, so parallel builds never share mutable output.
name=$(basename "$REPO" | LC_ALL=C tr -c 'A-Za-z0-9._\n-' '_')
identity=$(printf '%s' "$REPO" | shasum -a 256 | cut -c 1-12)
output="$CACHE_ROOT/swiftpm-scratch/$name-$identity-comradex-menu"
mkdir -p "$output"
# The shared cache's cleanup reads these to expire idle builds and those whose checkout is gone.
printf '%s\n' "$REPO" > "$output/.mdnb-scratch-owner"
touch "$output/.mdnb-scratch-last-used"

if [[ "$1" == "--print-output" ]]; then
  printf '%s\n' "$output"
  exit 0
fi
command=$1
shift
exec swift "$command" --package-path "$ROOT" --scratch-path "$output" "$@"
