include(FetchContent)

# ========== Abseil ==========
set(ABSL_PROPAGATE_CXX_STD ON CACHE BOOL "" FORCE)
set(ABSL_ENABLE_INSTALL ON CACHE BOOL "" FORCE)
FetchContent_Declare(
    absl
    GIT_REPOSITORY https://github.com/abseil/abseil-cpp.git
    GIT_TAG 20260107.0
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(absl)

# ========== gRPC ==========
set(gRPC_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(gRPC_INSTALL OFF CACHE BOOL "" FORCE)
set(gRPC_ABSL_PROVIDER "package" CACHE STRING "" FORCE)
set(gRPC_CARES_PROVIDER "module" CACHE STRING "" FORCE)
set(gRPC_PROTOBUF_PROVIDER "module" CACHE STRING "" FORCE)
set(gRPC_SSL_PROVIDER "module" CACHE STRING "" FORCE)
set(gRPC_ZLIB_PROVIDER "module" CACHE STRING "" FORCE)
set(gRPC_RE2_PROVIDER "module" CACHE STRING "" FORCE)

FetchContent_Declare(
    grpc
    GIT_REPOSITORY https://github.com/grpc/grpc.git
    GIT_TAG v1.78.0
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(grpc)

# ========== RocksDB ==========
set(WITH_TOOLS OFF CACHE BOOL "" FORCE)
set(WITH_TESTS OFF CACHE BOOL "" FORCE)
set(WITH_BENCHMARK_TOOLS OFF CACHE BOOL "" FORCE)
set(WITH_GFLAGS OFF CACHE BOOL "" FORCE)
FetchContent_Declare(
    rocksdb_fc
    GIT_REPOSITORY https://github.com/facebook/rocksdb.git
    GIT_TAG v10.10.1
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(rocksdb_fc)

# ========== prometheus-cpp ==========
set(ENABLE_TESTING OFF CACHE BOOL "" FORCE)
set(ENABLE_PUSH OFF CACHE BOOL "" FORCE)
set(ENABLE_PULL ON CACHE BOOL "" FORCE)
set(ENABLE_COMPRESSION OFF CACHE BOOL "" FORCE)
FetchContent_Declare(
    prometheus_cpp
    GIT_REPOSITORY https://github.com/jupp0r/prometheus-cpp.git
    GIT_TAG v1.3.0
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(prometheus_cpp)

# ========== cpp-httplib ==========
FetchContent_Declare(
    cpphttplib
    GIT_REPOSITORY https://github.com/yhirose/cpp-httplib.git
    GIT_TAG v0.18.6
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(cpphttplib)

# ========== NuRaft ==========
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
# NuRaft might try to find OpenSSL. Since we want to use BoringSSL, we need to make sure
# gRPC (which provides BoringSSL) is already available.
FetchContent_Declare(
    nuraft
    GIT_REPOSITORY https://github.com/eBay/NuRaft.git
    GIT_TAG v3.0.0
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(nuraft)

# ========== ctemplate ==========
FetchContent_Declare(
    ctemplate
    GIT_REPOSITORY https://github.com/OlafvdSpek/ctemplate.git
    GIT_TAG ctemplate-2.4
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(ctemplate)

# ========== rapidcsv ==========
FetchContent_Declare(
    rapidcsv
    GIT_REPOSITORY https://github.com/d99kris/rapidcsv.git
    GIT_TAG v8.90
)
FetchContent_MakeAvailable(rapidcsv)

# ========== cachemere ==========
FetchContent_Declare(
    cachemere
    GIT_REPOSITORY https://github.com/coveooss/cachemere.git
    GIT_TAG main
)
FetchContent_Populate(cachemere)
include_directories(${cachemere_SOURCE_DIR}/include)
