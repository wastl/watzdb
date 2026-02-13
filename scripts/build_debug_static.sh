#!/usr/bin/env bash
set -euo pipefail

# Simple one-shot builder for fully static Debug binaries.
# - Builds Boost, Zlib, Brotli, Zstd statically in Debug mode
# - Configures CMake in Debug mode
# - Builds watzmann, watzlet and watzup targets

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
source "${ROOT_DIR}/scripts/common_build.sh"

build_static_watzdb "Debug" "cmake-build-debug"

echo "Done. Debug binaries are at: ${BUILD_DIR}/watzmann, ${BUILD_DIR}/watzlet and ${BUILD_DIR}/watzup"
