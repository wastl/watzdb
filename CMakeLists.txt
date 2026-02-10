cmake_minimum_required(VERSION 3.20)
project(WatzDB)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Option to build statically linked executables to simplify deployment
option(WATZDB_STATIC_LINK "Link WatzDB executables statically" ON)
# Prefer static libraries when static linking is requested
if (WATZDB_STATIC_LINK)
    set(BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
endif()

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

# ========== gRPC (pointing to already available Abseil) ==========
set(gRPC_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(gRPC_INSTALL OFF CACHE BOOL "" FORCE)
set(gRPC_ABSL_PROVIDER package CACHE STRING "" FORCE)
set(gRPC_CARES_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_RE2_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_SSL_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_PROTOBUF_PROVIDER module CACHE STRING "" FORCE)
set(gRPC_ZLIB_PROVIDER module CACHE STRING "" FORCE)
FetchContent_Declare(
    grpc
    GIT_REPOSITORY https://github.com/grpc/grpc.git
    GIT_TAG v1.78.0
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(grpc)

# Expose protoc path for our custom commands
set(Protobuf_PROTOC_EXECUTABLE $<TARGET_FILE:protobuf::protoc>)
# Resolve grpc++ target and plugin target names depending on build type
if (TARGET gRPC::grpc++)
    set(GRPCXX_TARGET gRPC::grpc++)
elseif (TARGET grpc++)
    set(GRPCXX_TARGET grpc++)
else()
    message(FATAL_ERROR "grpc++ library target not found")
endif()

if (TARGET gRPC::grpc_cpp_plugin)
    set(GRPC_CPP_PLUGIN_EXECUTABLE $<TARGET_FILE:gRPC::grpc_cpp_plugin>)
elseif (TARGET grpc_cpp_plugin)
    set(GRPC_CPP_PLUGIN_EXECUTABLE $<TARGET_FILE:grpc_cpp_plugin>)
else()
    message(FATAL_ERROR "grpc_cpp_plugin target not found")
endif()

# ========== RocksDB ==========
if (WATZDB_STATIC_LINK)
    set(ROCKSDB_BUILD_SHARED OFF CACHE BOOL "" FORCE)
    set(ROCKSDB_BUILD_STATIC ON CACHE BOOL "" FORCE)
else()
    set(ROCKSDB_BUILD_SHARED ON CACHE BOOL "" FORCE)
    set(ROCKSDB_BUILD_STATIC OFF CACHE BOOL "" FORCE)
endif()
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
# The target is usually 'rocksdb'

# ========== prometheus-cpp ==========
set(ENABLE_TESTING OFF CACHE BOOL "" FORCE)
set(ENABLE_PUSH OFF CACHE BOOL "" FORCE)
set(ENABLE_PULL ON CACHE BOOL "" FORCE)
FetchContent_Declare(
    prometheus_cpp
    GIT_REPOSITORY https://github.com/jupp0r/prometheus-cpp.git
    GIT_TAG v1.3.0
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(prometheus_cpp)

# ========== cpprestsdk (Casablanca) ==========
set(BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(BUILD_SAMPLES OFF CACHE BOOL "" FORCE)
set(CPPREST_EXCLUDE_WEBSOCKETS ON CACHE BOOL "" FORCE)
set(CPPREST_EXCLUDE_COMPRESSION ON CACHE BOOL "" FORCE)
set(CPPREST_EXCLUDE_OAUTH ON CACHE BOOL "" FORCE)
set(CPPREST_EXCLUDE_BROTLI ON CACHE BOOL "" FORCE)
# Use system OpenSSL to avoid conflicts with gRPC's BoringSSL
set(CPPREST_FORCE_HTTP_CLIENT_ASIO OFF CACHE BOOL "" FORCE)
set(CPPREST_FORCE_HTTP_LISTENER_ASIO OFF CACHE BOOL "" FORCE)
# Force use of system OpenSSL if possible
if (WATZDB_STATIC_LINK)
    set(OPENSSL_USE_STATIC_LIBS ON CACHE BOOL "" FORCE)
else()
    set(OPENSSL_USE_STATIC_LIBS OFF CACHE BOOL "" FORCE)
endif()
FetchContent_Declare(
    cpprestsdk
    GIT_REPOSITORY https://github.com/microsoft/cpprestsdk.git
    GIT_TAG master
    GIT_SHALLOW TRUE
    PATCH_COMMAND sed -i "s/oauth1.cpp//" Release/src/CMakeLists.txt
)
FetchContent_MakeAvailable(cpprestsdk)

# ========== NuRaft ==========
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
set(ASIO_STANDALONE ON CACHE BOOL "" FORCE)
FetchContent_Declare(
    nuraft
    GIT_REPOSITORY https://github.com/eBay/NuRaft.git
    GIT_TAG v3.0.0
    GIT_SHALLOW TRUE
)
FetchContent_MakeAvailable(nuraft)

# Proto generation helper
set(PROTO_SRC_DIR ${CMAKE_CURRENT_SOURCE_DIR}/proto)
set(PROTO_GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/proto_gen)
file(MAKE_DIRECTORY ${PROTO_GEN_DIR})

set(PROTO_FILES
    ${PROTO_SRC_DIR}/common.proto
    ${PROTO_SRC_DIR}/watzlet.proto
    ${PROTO_SRC_DIR}/watzmann.proto
    ${PROTO_SRC_DIR}/raft.proto
    ${PROTO_SRC_DIR}/config.proto
)

# GRPC_CPP_PLUGIN_EXECUTABLE resolved above

foreach(proto ${PROTO_FILES})
    get_filename_component(proto_name ${proto} NAME_WE)
    
    add_custom_command(
        OUTPUT "${PROTO_GEN_DIR}/${proto_name}.pb.cc"
               "${PROTO_GEN_DIR}/${proto_name}.pb.h"
               "${PROTO_GEN_DIR}/${proto_name}.grpc.pb.cc"
               "${PROTO_GEN_DIR}/${proto_name}.grpc.pb.h"
        COMMAND ${Protobuf_PROTOC_EXECUTABLE}
        ARGS --cpp_out=${PROTO_GEN_DIR}
             --grpc_out=${PROTO_GEN_DIR}
             --plugin=protoc-gen-grpc=${GRPC_CPP_PLUGIN_EXECUTABLE}
             -I ${PROTO_SRC_DIR}
             ${proto}
        DEPENDS ${proto}
    )
    list(APPEND PROTO_GEN_FILES "${PROTO_GEN_DIR}/${proto_name}.pb.cc" "${PROTO_GEN_DIR}/${proto_name}.grpc.pb.cc")
endforeach()

# Ensure proto files are generated before compiling any target that includes the generated headers
add_custom_target(watzdb_proto_gen DEPENDS ${PROTO_GEN_FILES})

add_library(watzdb_proto ${PROTO_GEN_FILES})
target_include_directories(watzdb_proto PUBLIC ${PROTO_GEN_DIR})
target_link_libraries(watzdb_proto PUBLIC ${GRPCXX_TARGET} protobuf::libprotobuf)

# Include directories
include_directories(${CMAKE_CURRENT_SOURCE_DIR})

# Subdirectories
add_executable(watzlet 
    services/watzlet/watzlet_main.cc 
    services/watzlet/watzlet_service.cc
)
target_link_libraries(watzlet PRIVATE 
    watzdb_proto 
    rocksdb 
    nuraft
    prometheus-cpp::pull
    absl::flags_parse
    absl::log 
    absl::strings
)
add_dependencies(watzlet watzdb_proto_gen)
if (WATZDB_STATIC_LINK)
    target_link_options(watzlet PRIVATE -static)
endif()

# Resolve cpprestsdk target name
if (TARGET cpprestsdk::cpprest)
    set(CPPREST_TARGET cpprestsdk::cpprest)
elseif (TARGET cpprest)
    set(CPPREST_TARGET cpprest)
else()
    message(FATAL_ERROR "cpprestsdk library target not found")
endif()

add_executable(watzmann 
    services/watzmann/watzmann_main.cc 
    services/watzmann/watzmann_service.cc
)
target_link_libraries(watzmann PRIVATE 
    watzdb_proto 
    ${CPPREST_TARGET}
    prometheus-cpp::pull
    absl::flags_parse
    absl::log 
    absl::strings
)
add_dependencies(watzmann watzdb_proto_gen)
if (WATZDB_STATIC_LINK)
    target_link_options(watzmann PRIVATE -static)
endif()

# add_subdirectory(services/watzmann)
add_executable(watzdb_cpp_client clients/cpp/client_main.cc)
target_link_libraries(watzdb_cpp_client PRIVATE watzdb_proto)
add_dependencies(watzdb_cpp_client watzdb_proto_gen)
if (WATZDB_STATIC_LINK)
    target_link_options(watzdb_cpp_client PRIVATE -static)
endif()
# Tests
enable_testing()
find_package(GTest REQUIRED)

add_executable(watzlet_test 
    tests/unit/watzlet_test.cc 
    services/watzlet/watzlet_service.cc
    services/watzmann/watzmann_service.cc
)
target_link_libraries(watzlet_test PRIVATE 
    GTest::gtest_main 
    watzdb_proto 
    rocksdb 
    nuraft 
    prometheus-cpp::pull
)
add_dependencies(watzlet_test watzdb_proto_gen)
add_test(NAME WatzletTest COMMAND watzlet_test)

add_executable(single_cluster_test 
    tests/integration/single_cluster_test.cc 
    services/watzlet/watzlet_service.cc
    services/watzmann/watzmann_service.cc
)
target_link_libraries(single_cluster_test PRIVATE 
    GTest::gtest_main 
    watzdb_proto 
    rocksdb 
    nuraft 
    prometheus-cpp::pull
)
add_dependencies(single_cluster_test watzdb_proto_gen)
add_test(NAME SingleClusterTest COMMAND single_cluster_test)

add_executable(multi_cluster_test 
    tests/integration/multi_cluster_test.cc 
    services/watzlet/watzlet_service.cc
    services/watzmann/watzmann_service.cc
)
target_link_libraries(multi_cluster_test PRIVATE 
    GTest::gtest_main 
    watzdb_proto 
    rocksdb 
    nuraft 
    prometheus-cpp::pull
)
add_dependencies(multi_cluster_test watzdb_proto_gen)
add_executable(streaming_test 
    tests/integration/streaming_test.cc 
    services/watzlet/watzlet_service.cc
    services/watzmann/watzmann_service.cc
)
target_link_libraries(streaming_test PRIVATE 
    GTest::gtest_main 
    watzdb_proto 
    rocksdb 
    nuraft 
    prometheus-cpp::pull
)
add_dependencies(streaming_test watzdb_proto_gen)
add_test(NAME StreamingTest COMMAND streaming_test)
