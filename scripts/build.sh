#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
build_dir="${BUILD_DIR:-build}"
options=(-S . -B "$build_dir" -G Ninja -DCMAKE_BUILD_TYPE=RelWithDebInfo)
if [[ "$(uname -s)" == Darwin ]] && command -v brew >/dev/null 2>&1; then
  options+=("-DCMAKE_PREFIX_PATH=$(brew --prefix)")
  # Use the installed default SDK, avoiding a newer SDK selected by xcrun
  # that may be incompatible with the installed Command Line Tools linker.
  default_sdk="$(xcode-select -p)/SDKs/MacOSX.sdk"
  if [[ -d "$default_sdk" ]]; then options+=("-DCMAKE_OSX_SYSROOT=$default_sdk"); fi
fi
cmake "${options[@]}" "$@"
cmake --build "$build_dir" --parallel 4
ctest --test-dir "$build_dir" --output-on-failure
