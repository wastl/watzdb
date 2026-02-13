# Force static linking globally
set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
set(CMAKE_FIND_LIBRARY_SUFFIXES ".a" CACHE STRING "" FORCE)
set(ZLIB_USE_STATIC_LIBS ON CACHE BOOL "" FORCE)
set(OPENSSL_USE_STATIC_LIBS ON CACHE BOOL "" FORCE)
set(Boost_USE_STATIC_LIBS ON CACHE BOOL "" FORCE)
set(Boost_USE_STATIC_RUNTIME ON CACHE BOOL "" FORCE)

# gRPC providers: force 'module' to build bundled static versions
set(gRPC_ZLIB_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_BROTLI_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_ZSTD_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_CARES_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_RE2_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_SSL_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_PROTOBUF_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_ABSL_PROVIDER package CACHE STRING "" FORCE)

# RocksDB
set(ROCKSDB_BUILD_SHARED OFF CACHE BOOL "" FORCE)
set(ROCKSDB_BUILD_STATIC ON CACHE BOOL "" FORCE)

# Transitive static bias: NuRaft and gRPC might use pkg-config.
set(PKG_CONFIG_ARGN "--static")

# Aggressively strip system library paths from transitive finds
# set(CMAKE_SYSTEM_IGNORE_PATH "/usr/lib;/usr/local/lib;/lib;/usr/lib/x86_64-linux-gnu")
# set(CMAKE_IGNORE_PATH "/usr/lib;/usr/local/lib;/lib;/usr/lib/x86_64-linux-gnu")

# Pre-define static targets for Brotli to prevent ANY other project from finding shared libs
# We use the provided ROOT paths if available
find_package(Brotli QUIET MODULE)
if(NOT Brotli_FOUND AND Brotli_ROOT)
    foreach(lib common encoder decoder)
        if("${lib}" STREQUAL "common")
            set(_loc "${Brotli_ROOT}/lib/libbrotlicommon.a")
            set(_tgt "Brotli::common")
            set(_alias "brotlicommon")
        elseif("${lib}" STREQUAL "encoder")
            set(_loc "${Brotli_ROOT}/lib/libbrotlienc.a")
            set(_tgt "Brotli::encoder")
            set(_alias "brotlienc")
        else()
            set(_loc "${Brotli_ROOT}/lib/libbrotlidec.a")
            set(_tgt "Brotli::decoder")
            set(_alias "brotlidec")
        endif()

        if(NOT TARGET ${_tgt})
            add_library(${_tgt} STATIC IMPORTED GLOBAL)
            set_target_properties(${_tgt} PROPERTIES IMPORTED_LOCATION "${_loc}" INTERFACE_INCLUDE_DIRECTORIES "${Brotli_ROOT}/include")
        endif()
        if(NOT TARGET ${_alias})
            add_library(${_alias} STATIC IMPORTED GLOBAL)
            set_target_properties(${_alias} PROPERTIES IMPORTED_LOCATION "${_loc}" INTERFACE_INCLUDE_DIRECTORIES "${Brotli_ROOT}/include")
        endif()
    endforeach()
endif()

# Pre-define static target for Zstd
if(zstd_ROOT)
    if(NOT TARGET zstd::libzstd_static)
        add_library(zstd::libzstd_static STATIC IMPORTED GLOBAL)
        set_target_properties(zstd::libzstd_static PROPERTIES IMPORTED_LOCATION "${zstd_ROOT}/lib/libzstd.a" INTERFACE_INCLUDE_DIRECTORIES "${zstd_ROOT}/include")
    endif()
    if(NOT TARGET zstd)
        add_library(zstd STATIC IMPORTED GLOBAL)
        set_target_properties(zstd PROPERTIES IMPORTED_LOCATION "${zstd_ROOT}/lib/libzstd.a" INTERFACE_INCLUDE_DIRECTORIES "${zstd_ROOT}/include")
    endif()
endif()

# Pre-define static target for Zlib
if(ZLIB_ROOT)
    if(NOT TARGET ZLIB::ZLIB)
        add_library(ZLIB::ZLIB STATIC IMPORTED GLOBAL)
        set_target_properties(ZLIB::ZLIB PROPERTIES IMPORTED_LOCATION "${ZLIB_ROOT}/lib/libz.a" INTERFACE_INCLUDE_DIRECTORIES "${ZLIB_ROOT}/include")
    endif()
    if(NOT TARGET z)
        add_library(z STATIC IMPORTED GLOBAL)
        set_target_properties(z PROPERTIES IMPORTED_LOCATION "${ZLIB_ROOT}/lib/libz.a" INTERFACE_INCLUDE_DIRECTORIES "${ZLIB_ROOT}/include")
    endif()
endif()
