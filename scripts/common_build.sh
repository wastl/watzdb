#!/usr/bin/env bash
# Common build logic for WatzDB static builds

function build_static_watzdb() {
  local build_type=$1  # Release or Debug
  local build_dir_name=$2
  
  ROOT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
  BUILD_DIR="${ROOT_DIR}/${build_dir_name}"
  
  # Boost setup
  : "${BOOST_VER:=1.90.0}"
  local BOOST_VER_U=${BOOST_VER//./_}
  local BOOST_TARBALL="boost_${BOOST_VER_U}.tar.bz2"
  local BOOST_URL="https://archives.boost.io/release/${BOOST_VER}/source/${BOOST_TARBALL}"
  local BOOST_DL_DIR="${BUILD_DIR}/_boost"
  local BOOST_SRC_DIR="${BOOST_DL_DIR}/boost_${BOOST_VER_U}"
  local BOOST_INSTALL_DIR="${BUILD_DIR}/boost-install"
  
  # Zlib setup
  local ZLIB_VER="1.3.1"
  local ZLIB_TARBALL="zlib-${ZLIB_VER}.tar.gz"
  local ZLIB_URL="https://github.com/madler/zlib/releases/download/v${ZLIB_VER}/${ZLIB_TARBALL}"
  local ZLIB_DL_DIR="${BUILD_DIR}/_zlib"
  local ZLIB_SRC_DIR="${ZLIB_DL_DIR}/zlib-${ZLIB_VER}"
  local ZLIB_INSTALL_DIR="${BUILD_DIR}/zlib-install"
  
  # Brotli setup
  local BROTLI_VER="1.1.0"
  local BROTLI_TARBALL="v${BROTLI_VER}.tar.gz"
  local BROTLI_URL="https://github.com/google/brotli/archive/refs/tags/${BROTLI_TARBALL}"
  local BROTLI_DL_DIR="${BUILD_DIR}/_brotli"
  local BROTLI_SRC_DIR="${BROTLI_DL_DIR}/brotli-${BROTLI_VER}"
  local BROTLI_INSTALL_DIR="${BUILD_DIR}/brotli-install"
  
  # Zstd setup
  local ZSTD_VER="1.5.6"
  local ZSTD_TARBALL="zstd-${ZSTD_VER}.tar.gz"
  local ZSTD_URL="https://github.com/facebook/zstd/releases/download/v${ZSTD_VER}/${ZSTD_TARBALL}"
  local ZSTD_DL_DIR="${BUILD_DIR}/_zstd"
  local ZSTD_SRC_DIR="${ZSTD_DL_DIR}/zstd-${ZSTD_VER}"
  local ZSTD_INSTALL_DIR="${BUILD_DIR}/zstd-install"
  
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
    echo "Building Brotli statically (${build_type}) ..."
    mkdir -p "${BROTLI_SRC_DIR}/out"
    (cd "${BROTLI_SRC_DIR}/out" && \
     cmake .. -DCMAKE_INSTALL_PREFIX="${BROTLI_INSTALL_DIR}" \
              -DCMAKE_BUILD_TYPE="${build_type}" \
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
    echo "Building Zstd statically (${build_type}) ..."
    mkdir -p "${ZSTD_SRC_DIR}/build/cmake/out"
    (cd "${ZSTD_SRC_DIR}/build/cmake/out" && \
     cmake .. -DCMAKE_INSTALL_PREFIX="${ZSTD_INSTALL_DIR}" \
              -DCMAKE_BUILD_TYPE="${build_type}" \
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
    
    local boost_variant=$(echo "${build_type}" | tr '[:upper:]' '[:lower:]')
    echo "Building & installing Boost ${BOOST_VER} (static, ${boost_variant}) with clang-19 ..."
    (cd "${BOOST_SRC_DIR}" && \
      ./b2 -j"$(nproc)" \
        --user-config=user-config.jam \
        toolset=clang-19 \
        cxxstd=17 \
        link=static \
        runtime-link=static \
        threading=multi \
        variant="${boost_variant}" \
        install \
        --with-system --with-filesystem --with-thread --with-chrono --with-random --with-regex --with-date_time)
  fi
  
  # 3) Configure and build targets
  export CC=clang-19
  export CXX=clang++-19
  
  cmake -G Ninja -B "${BUILD_DIR}" \
    -D CMAKE_BUILD_TYPE="${build_type}" \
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
}
