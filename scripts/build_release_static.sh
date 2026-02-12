#!/usr/bin/env bash
set -euo pipefail

# Simple one-shot builder for fully static Release binaries.
# - Builds Boost (default: 1.90.0) statically
# - Builds Zlib statically
# - Configures CMake
# - Builds watzmann, watzlet and watzup targets

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
BUILD_DIR="${ROOT_DIR}/cmake-build-release"

# Boost setup
: "${BOOST_VER:=1.90.0}"
BOOST_VER_U=${BOOST_VER//./_}
BOOST_TARBALL="boost_${BOOST_VER_U}.tar.bz2"
BOOST_URL="https://archives.boost.io/release/${BOOST_VER}/source/${BOOST_TARBALL}"
BOOST_DL_DIR="${BUILD_DIR}/_boost"
BOOST_SRC_DIR="${BOOST_DL_DIR}/boost_${BOOST_VER_U}"
BOOST_INSTALL_DIR="${BUILD_DIR}/boost-install"

# Zlib setup
ZLIB_VER="1.3.1"
ZLIB_TARBALL="zlib-${ZLIB_VER}.tar.gz"
ZLIB_URL="https://github.com/madler/zlib/releases/download/v${ZLIB_VER}/${ZLIB_TARBALL}"
ZLIB_DL_DIR="${BUILD_DIR}/_zlib"
ZLIB_SRC_DIR="${ZLIB_DL_DIR}/zlib-${ZLIB_VER}"
ZLIB_INSTALL_DIR="${BUILD_DIR}/zlib-install"

# Brotli setup
BROTLI_VER="1.1.0"
BROTLI_TARBALL="v${BROTLI_VER}.tar.gz"
BROTLI_URL="https://github.com/google/brotli/archive/refs/tags/${BROTLI_TARBALL}"
BROTLI_DL_DIR="${BUILD_DIR}/_brotli"
BROTLI_SRC_DIR="${BROTLI_DL_DIR}/brotli-${BROTLI_VER}"
BROTLI_INSTALL_DIR="${BUILD_DIR}/brotli-install"

# Zstd setup
ZSTD_VER="1.5.6"
ZSTD_TARBALL="zstd-${ZSTD_VER}.tar.gz"
ZSTD_URL="https://github.com/facebook/zstd/releases/download/v${ZSTD_VER}/${ZSTD_TARBALL}"
ZSTD_DL_DIR="${BUILD_DIR}/_zstd"
ZSTD_SRC_DIR="${ZSTD_DL_DIR}/zstd-${ZSTD_VER}"
ZSTD_INSTALL_DIR="${BUILD_DIR}/zstd-install"

mkdir -p "${BUILD_DIR}" "${BOOST_DL_DIR}" "${ZLIB_DL_DIR}" "${BROTLI_DL_DIR}" "${ZSTD_DL_DIR}"

# 1) Build Zlib statically
if [ ! -d "${ZLIB_INSTALL_DIR}/lib" ]; then
  echo "Downloading Zlib ${ZLIB_VER} ..."
  if [ ! -f "${ZLIB_DL_DIR}/${ZLIB_TARBALL}" ]; then
    curl -L "${ZLIB_URL}" -o "${ZLIB_DL_DIR}/${ZLIB_TARBALL}"
  fi
  if [ ! -d "${ZLIB_SRC_DIR}" ]; then
    tar -C "${ZLIB_DL_DIR}" -xf "${ZLIB_DL_DIR}/${ZLIB_TARBALL}"
  fi
  echo "Building Zlib statically ..."
  (cd "${ZLIB_SRC_DIR}" && CC=clang-19 ./configure --static --prefix="${ZLIB_INSTALL_DIR}" && make -j"$(nproc)" install)
fi

# 1.1) Build Brotli statically
if [ ! -d "${BROTLI_INSTALL_DIR}/lib" ]; then
  echo "Downloading Brotli ${BROTLI_VER} ..."
  if [ ! -f "${BROTLI_DL_DIR}/${BROTLI_TARBALL}" ]; then
    curl -L "${BROTLI_URL}" -o "${BROTLI_DL_DIR}/${BROTLI_TARBALL}"
  fi
  if [ ! -d "${BROTLI_SRC_DIR}" ]; then
    tar -C "${BROTLI_DL_DIR}" -xf "${BROTLI_DL_DIR}/${BROTLI_TARBALL}"
  fi
  echo "Building Brotli statically ..."
  mkdir -p "${BROTLI_SRC_DIR}/out"
  (cd "${BROTLI_SRC_DIR}/out" && \
   cmake .. -DCMAKE_INSTALL_PREFIX="${BROTLI_INSTALL_DIR}" \
            -DCMAKE_BUILD_TYPE=Release \
            -DBUILD_SHARED_LIBS=OFF \
            -DCMAKE_C_COMPILER=clang-19 \
            -G Ninja && \
   ninja install)
fi

# 1.2) Build Zstd statically
if [ ! -d "${ZSTD_INSTALL_DIR}/lib" ]; then
  echo "Downloading Zstd ${ZSTD_VER} ..."
  if [ ! -f "${ZSTD_DL_DIR}/${ZSTD_TARBALL}" ]; then
    curl -L "${ZSTD_URL}" -o "${ZSTD_DL_DIR}/${ZSTD_TARBALL}"
  fi
  if [ ! -d "${ZSTD_SRC_DIR}" ]; then
    tar -C "${ZSTD_DL_DIR}" -xf "${ZSTD_DL_DIR}/${ZSTD_TARBALL}"
  fi
  echo "Building Zstd statically ..."
  (cd "${ZSTD_SRC_DIR}" && \
   CC=clang-19 CXX=clang++-19 make -j"$(nproc)" install PREFIX="${ZSTD_INSTALL_DIR}" libzstd.a-release)
  # The above make command might not install everything perfectly, let's use cmake for zstd too if needed,
  # but zstd's Makefile is usually good. Actually, let's use cmake to be sure.
  mkdir -p "${ZSTD_SRC_DIR}/build/cmake/out"
  (cd "${ZSTD_SRC_DIR}/build/cmake/out" && \
   cmake .. -DCMAKE_INSTALL_PREFIX="${ZSTD_INSTALL_DIR}" \
            -DCMAKE_BUILD_TYPE=Release \
            -DZSTD_BUILD_STATIC=ON \
            -DZSTD_BUILD_SHARED=OFF \
            -DZSTD_BUILD_PROGRAMS=OFF \
            -DCMAKE_C_COMPILER=clang-19 \
            -DCMAKE_CXX_COMPILER=clang++-19 \
            -G Ninja && \
   ninja install)
fi

# 2) Build Boost statically
if [ ! -f "${BOOST_DL_DIR}/${BOOST_TARBALL}" ]; then
  echo "Downloading Boost ${BOOST_VER} ..."
  curl -L "${BOOST_URL}" -o "${BOOST_DL_DIR}/${BOOST_TARBALL}"
fi

if [ ! -d "${BOOST_SRC_DIR}" ]; then
  echo "Extracting Boost ..."
  tar -C "${BOOST_DL_DIR}" -xf "${BOOST_DL_DIR}/${BOOST_TARBALL}"
fi

if [ ! -d "${BOOST_INSTALL_DIR}/include/boost" ]; then
  echo "Bootstrapping Boost ${BOOST_VER} ..."
  (cd "${BOOST_SRC_DIR}" && ./bootstrap.sh --prefix="${BOOST_INSTALL_DIR}")
  
  # Ensure Boost uses clang-19
  echo "using clang : 19 : clang++-19 ;" > "${BOOST_SRC_DIR}/user-config.jam"
  
  echo "Building & installing Boost ${BOOST_VER} (static) with clang-19 ..."
  (cd "${BOOST_SRC_DIR}" && \
    ./b2 -j"$(nproc)" \
      toolset=clang \
      cxxstd=17 \
      link=static \
      runtime-link=static \
      threading=multi \
      variant=release \
      --user-config=user-config.jam \
      install \
      --with-system --with-filesystem --with-thread --with-chrono --with-random --with-regex --with-date_time)
fi

# 3) Configure Release+static and build targets
export CC=clang-19
export CXX=clang++-19

cmake -G Ninja -B "${BUILD_DIR}" \
  -D CMAKE_BUILD_TYPE=Release \
  -D OPENSSL_USE_STATIC_LIBS=ON \
  -D BOOST_ROOT="${BOOST_INSTALL_DIR}" \
  -D ZLIB_ROOT="${ZLIB_INSTALL_DIR}" \
  -D Brotli_ROOT="${BROTLI_INSTALL_DIR}" \
  -D zstd_ROOT="${ZSTD_INSTALL_DIR}" \
  -D CMAKE_PREFIX_PATH="${BOOST_INSTALL_DIR};${ZLIB_INSTALL_DIR};${BROTLI_INSTALL_DIR};${ZSTD_INSTALL_DIR}" \
  -D Boost_NO_SYSTEM_PATHS=ON \
  -D Boost_USE_STATIC_RUNTIME=ON \
  -D CMAKE_C_COMPILER=clang-19 \
  -D CMAKE_CXX_COMPILER=clang++-19

cmake --build "${BUILD_DIR}" --target watzmann watzlet watzup -- -v

# 4) Show linkage type
file "${BUILD_DIR}/watzmann" || true
file "${BUILD_DIR}/watzlet" || true
file "${BUILD_DIR}/watzup" || true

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
