#!/usr/bin/env bash
set -euo pipefail

# Simple one-shot builder for fully static Release binaries.
# - Builds Boost, Zlib, Brotli, Zstd statically
# - Configures CMake
# - Builds watzmann, watzlet and watzup targets

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
source "${ROOT_DIR}/scripts/common_build.sh"

build_static_watzdb "Release" "cmake-build-release"

# 5) Build container image with Podman and push to registry
REGISTRY="watzdb"
IMAGE_NAME="${REGISTRY}/watzdb:latest"
IMAGE_TOOL="${IMAGE_TOOL:-podman}"

if ! command -v "${IMAGE_TOOL}" >/dev/null 2>&1; then
  echo "Error: ${IMAGE_TOOL} not found. Please install Podman or set IMAGE_TOOL to a compatible CLI (e.g., docker)." >&2
  exit 1
fi

echo "Building image ${IMAGE_NAME} using ${IMAGE_TOOL} ..."
cp "${BUILD_DIR}/watzmann" "${ROOT_DIR}/watzmann"
cp "${BUILD_DIR}/watzlet" "${ROOT_DIR}/watzlet"
cp "${BUILD_DIR}/watzup" "${ROOT_DIR}/watzup"

(cd "${ROOT_DIR}" && "${IMAGE_TOOL}" build -t "${IMAGE_NAME}" .)

# Skip image push during local development/verification
# echo "Pushing image ${IMAGE_NAME} using ${IMAGE_TOOL} ..."
# "${IMAGE_TOOL}" push "${IMAGE_NAME}"

rm -f "${ROOT_DIR}/watzmann" "${ROOT_DIR}/watzlet" "${ROOT_DIR}/watzup"

echo "Done. Binaries are at: ${BUILD_DIR}/watzmann, ${BUILD_DIR}/watzlet and ${BUILD_DIR}/watzup"
echo "Image pushed to: ${IMAGE_NAME}"

podman image scp localhost/watzdb/watzdb:latest master.cluster.wastl.net::
podman image scp localhost/watzdb/watzdb:latest worker01.cluster.wastl.net::
podman image scp localhost/watzdb/watzdb:latest worker02.cluster.wastl.net::

echo "Images copied to Kubernetes cluster"
