cmake_minimum_required(VERSION 3.20)
project(WatzDB)

# Generate a random build version hash to identify this build
string(RANDOM LENGTH 16 ALPHABET "0123456789abcdef" WATZDB_BUILD_VERSION)
configure_file(
    "${CMAKE_SOURCE_DIR}/cmake/build_version.h.in"
    "${CMAKE_BINARY_DIR}/build_version.h"
    @ONLY
)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(MSVC)
    add_compile_options(/wd4996)
else()
    add_compile_options(-Wno-deprecated-declarations)
endif()


# 1. Custom Find modules and global options
list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")
set(CMAKE_MODULE_PATH "${CMAKE_MODULE_PATH}" CACHE STRING "" FORCE)
set(CMAKE_FIND_PACKAGE_PREFER_CONFIG OFF CACHE BOOL "" FORCE)

# Define gRPC providers BEFORE including Dependencies.cmake
set(gRPC_SSL_PROVIDER module CACHE STRING "" FORCE)

# Transitive static bias: NuRaft and gRPC might use pkg-config.
# Force it to only see static libs if possible, or just out-prioritize system.
# We include StaticOptions.cmake early to set these globally.
include(StaticOptions)

# NuRaft uses OpenSSL. 
# Since gRPC/BoringSSL is used, we should use its crypto/ssl targets if available.
# We define them BEFORE Dependencies.cmake so they are already targets when NuRaft is configured via FetchContent.
# Actually, they are NOT yet targets. BoringSSL is defined in Dependencies.cmake.

# 4. Dependencies
set(BUILD_TESTING OFF CACHE BOOL "" FORCE)
include(Dependencies)

find_package(ZLIB REQUIRED)
find_package(Brotli REQUIRED MODULE)
find_package(zstd REQUIRED MODULE)

find_package(OpenSSL REQUIRED)

find_package(Threads REQUIRED)

# 5. Protobuf / gRPC Generation
include(ProtoBuf)

# 5.5 HTML to String generation
file(GLOB TEMPLATE_FILES "templates/*.html")
set(TEMPLATE_HEADERS "")
foreach(TEMPLATE_FILE ${TEMPLATE_FILES})
    get_filename_component(TEMPLATE_NAME ${TEMPLATE_FILE} NAME_WE)
    set(HEADER_FILE "${CMAKE_CURRENT_BINARY_DIR}/templates/${TEMPLATE_NAME}.h")
    list(APPEND TEMPLATE_HEADERS ${HEADER_FILE})

    add_custom_command(
            OUTPUT ${HEADER_FILE}
            COMMAND ${CMAKE_COMMAND} -E make_directory "${CMAKE_CURRENT_BINARY_DIR}/templates"
            COMMAND python3 "${CMAKE_CURRENT_SOURCE_DIR}/scripts/gen_template.py" "${TEMPLATE_FILE}" "${HEADER_FILE}" "${TEMPLATE_NAME}"
            DEPENDS ${TEMPLATE_FILE} "${CMAKE_CURRENT_SOURCE_DIR}/scripts/gen_template.py"
            COMMENT "Generating header for ${TEMPLATE_FILE}"
    )
endforeach()

add_custom_target(generate_templates DEPENDS ${TEMPLATE_HEADERS})

# 6. Include directories
include_directories(${CMAKE_CURRENT_SOURCE_DIR})
include_directories(${CMAKE_CURRENT_BINARY_DIR})
include_directories(${CMAKE_BINARY_DIR}/_deps/grpc-src/third_party/opentelemetry-cpp/third_party/nlohmann-json/single_include)

# Shared common logic
add_library(watzdb_common STATIC
        services/common/system_info.cc
        services/common/log/file_log_sink.cc
        services/watzup/sql_engine.cc
        services/common/sql/SqlParser.cc
        services/common/sql/SqlEngine.cc
        services/common/sql/parse.cc
        services/common/sql/lex.cc
)
target_include_directories(watzdb_common PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_BINARY_DIR}/proto_gen
        ${CMAKE_CURRENT_SOURCE_DIR}/services/common/sql
)
target_link_libraries(watzdb_common PUBLIC
        watzdb_proto
        rocksdb
        absl::strings
        absl::log
        absl::debugging_internal
        absl::symbolize
        absl::failure_signal_handler
)

add_library(watzdb_monitoring STATIC
        services/common/monitoring/metrics.cc
)
target_include_directories(watzdb_monitoring PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_monitoring PUBLIC
        prometheus-cpp::core
        absl::log
        watzdb_common
)

add_library(watzdb_interceptor STATIC
        services/common/interceptor/interceptor.cc
        services/common/interceptor/rpc_log_interceptor.cc
)
target_include_directories(watzdb_interceptor PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_interceptor PUBLIC
        watzdb_monitoring
        watzdb_status
        grpc++
        absl::log
        absl::strings
)

add_library(watzdb_config STATIC
        services/common/config/config_utils.cc
)
target_include_directories(watzdb_config PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_config PUBLIC
        watzdb_proto
        absl::status
        absl::strings
)

add_library(watzdb_raft STATIC
        services/common/raft/log_store.cc
        services/common/raft/state_manager.cc
        services/common/raft/state_machine.cc
        services/common/raft/raft_node.cc
        services/common/raft/raft_config.cc
        services/common/raft/grpc_transport.cc
        services/common/raft/distributed_lock.cc
)
target_include_directories(watzdb_raft PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_raft PUBLIC
        watzdb_proto
        nuraft
        grpc++
        absl::log
        absl::status
        absl::strings
        prometheus-cpp::core
)

add_library(watzdb_http STATIC
        services/common/http/http_server.cc
        services/common/http/http_log_sink.cc
        services/common/monitoring/prometheus_http_module.cc
)
target_include_directories(watzdb_http PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_http PUBLIC
        watzdb_common
        prometheus-cpp::pull
        httplib::httplib
        ctemplate
        absl::log
        absl::strings
)
add_dependencies(watzdb_http generate_templates watzdb_proto_gen)

add_library(watzdb_status STATIC
        services/common/status/status_http_module.cc
        services/common/status/status_types.h
        services/common/status/system_module.cc
        services/common/status/threads_module.cc
        services/common/status/rpc_module.cc
        services/common/status/raft_module.cc
        services/common/status/log_module.cc
        services/common/status/rpc_trace.cc
        services/common/status/storage_module.cc
        services/common/status/monitoring_module.cc
)
target_include_directories(watzdb_status PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_status PUBLIC
        watzdb_common
        watzdb_http
)
add_dependencies(watzdb_status generate_templates watzdb_proto_gen)


# 7. Targets
# Watzlet
add_executable(watzlet
        services/watzlet/watzlet_main.cc
        services/watzlet/watzlet_service.cc
        services/watzlet/watzlet_server.cc
        services/watzlet/watzlet_status_module.cc
)
target_link_libraries(watzlet PRIVATE
        watzdb_proto
        watzdb_common
        watzdb_monitoring
        watzdb_interceptor
        watzdb_config
        watzdb_raft
        watzdb_status
        rocksdb
        static_lib
        prometheus-cpp::pull
        absl::flags_parse
        absl::log
        absl::strings
        Threads::Threads
        dl resolv
        Brotli::common Brotli::encoder Brotli::decoder
        ZLIB::ZLIB
        zstd::libzstd_static
        -lm
)
target_link_options(watzlet PRIVATE -static)
add_dependencies(watzlet watzdb_proto_gen)

# Watzmann
add_executable(watzmann
        services/watzmann/watzmann_main.cc
        services/watzmann/watzmann_service.cc
        services/watzmann/watzmann_server.cc
        services/watzmann/cluster_status_module.cc
)
target_link_libraries(watzmann PRIVATE
        watzdb_proto
        watzdb_common
        watzdb_monitoring
        watzdb_interceptor
        watzdb_config
        watzdb_raft
        watzdb_status
        httplib::httplib
        static_lib
        prometheus-cpp::pull
        absl::flags_parse
        absl::log
        absl::strings
        Threads::Threads
        dl resolv
        Brotli::common Brotli::encoder Brotli::decoder
        ZLIB::ZLIB
        zstd::libzstd_static
        -lm
)
target_link_options(watzmann PRIVATE -static)
add_dependencies(watzmann watzdb_proto_gen)

# Watzup
add_executable(watzup
        services/watzup/watzup_main.cc
        services/watzup/watzup_service.cc
        services/watzup/watzup_server.cc
        services/watzup/watzup_rest_service.cc
        services/watzup/watzup_status_module.cc
        services/watzup/query_status_module.cc
        services/watzup/sql_query_status_module.cc
        services/watzup/watzup_raft_node.cc
)
target_link_libraries(watzup PRIVATE
        watzdb_proto
        watzdb_common
        watzdb_monitoring
        watzdb_interceptor
        watzdb_config
        watzdb_raft
        watzdb_status
        httplib::httplib
        absl::flags_parse
        absl::log
        absl::strings
        Threads::Threads
        dl resolv
        Brotli::common Brotli::encoder Brotli::decoder
        ZLIB::ZLIB
        zstd::libzstd_static
        -lm
)
target_link_options(watzup PRIVATE -static)
add_dependencies(watzup watzdb_proto_gen)

# CPP Client
add_executable(watzdb_cpp_client clients/cpp/client_main.cc)
target_link_libraries(watzdb_cpp_client PRIVATE watzdb_proto)
target_link_options(watzdb_cpp_client PRIVATE -static)
add_dependencies(watzdb_cpp_client watzdb_proto_gen)

# C++ CSV Importer
add_executable(import_csv_cpp clients/cpp/import_csv.cc)
target_link_libraries(import_csv_cpp PRIVATE watzdb_proto absl::flags_parse rapidcsv)
add_dependencies(import_csv_cpp watzdb_proto_gen)

# 8. Tests
enable_testing()
find_package(GTest REQUIRED)

set(TEST_COMMON_SRCS
        tests/integration/test_utils.cc
        services/watzlet/watzlet_service.cc
        services/watzmann/watzmann_service.cc
        services/watzup/watzup_service.cc
        services/watzup/watzup_rest_service.cc
        services/watzlet/watzlet_server.cc
        services/watzlet/watzlet_status_module.cc
        services/watzmann/watzmann_server.cc
        services/watzup/watzup_server.cc
        services/watzmann/cluster_status_module.cc
        services/watzup/watzup_status_module.cc
        services/watzup/query_status_module.cc
        services/watzup/sql_query_status_module.cc
        services/watzup/watzup_raft_node.cc
)

macro(add_watz_test_target target_name)
    set(target_sources ${ARGN})
    add_executable(${target_name} ${target_sources} ${TEST_COMMON_SRCS})
    target_link_libraries(${target_name} PRIVATE
            watzdb_raft
            watzdb_status
            watzdb_http
            watzdb_common
            watzdb_monitoring
            watzdb_interceptor
            watzdb_config
            GTest::gtest_main
            GTest::gmock
            watzdb_proto
            rocksdb
            static_lib
            prometheus-cpp::pull
            absl::log
            absl::strings
    )
    add_dependencies(${target_name} watzdb_proto_gen)
    add_test(NAME ${target_name} COMMAND ${target_name})
endmacro()

# ConfigTests
add_watz_test_target(ConfigTests tests/config/config_utils_test.cc)

# RaftTests
add_watz_test_target(RaftTests
        tests/raft/log_store_raft_test.cc
        tests/raft/state_machine_raft_test.cc
        tests/raft/state_manager_raft_test.cc
        tests/raft/node_raft_test.cc
        tests/raft/cluster_raft_test.cc
        tests/raft/persistence_raft_test.cc
        tests/raft/corner_raft_test.cc
        tests/raft/snapshot_raft_test.cc
        tests/raft/stress_raft_test.cc
        tests/raft/distributed_lock_raft_test.cc
)

# StatusTests
add_watz_test_target(StatusTests tests/status/status_codes_unit_test.cc)

# CacheTests
add_watz_test_target(CacheTests tests/common/cache_test.cc)

# WatzmannTests
add_watz_test_target(WatzmannTests
        tests/watzmann/watzmann_service_unit_test.cc
        tests/watzmann/watzmann_web_unit_test.cc
        tests/watzmann/watzmann_core_unit_test.cc
)

# WatzletTests
add_watz_test_target(WatzletTests
        tests/watzlet/watzlet_core_unit_test.cc
        tests/watzlet/watzlet_service_unit_test.cc
        tests/watzlet/watzlet_extra_unit_test.cc
        tests/watzlet/watzlet_witness_unit_test.cc
)

# WatzupTests
add_watz_test_target(WatzupTests
        tests/watzup/watzup_service_unit_test.cc
        tests/watzup/watzup_core_unit_test.cc
        tests/watzup/watzup_rest_unit_test.cc
)

# IntegrationTests
set(INTEGRATION_TEST_SRCS
        tests/integration/watzdb_single_cluster_integration_test.cc
        tests/integration/watzdb_multi_cluster_integration_test.cc
        tests/integration/watzmann_basic_integration_test.cc
        tests/integration/watzmann_raft_integration_test.cc
        tests/integration/health_check_integration_test.cc
        tests/integration/table_isolation_integration_test.cc
        tests/integration/watzup_basic_integration_test.cc
        tests/integration/watzdb_reliability_integration_test.cc
)

foreach(src ${INTEGRATION_TEST_SRCS})
    get_filename_component(name_base ${src} NAME_WE)
    add_watz_test_target(${name_base} ${src})
endforeach()

# Special targets for streaming and other heavy tests
add_watz_test_target(WatzletStreamingIntegrationTests tests/integration/watzlet_streaming_integration_test.cc)

# SQL Tests
add_watz_test_target(SqlTests tests/sql/sql_test.cc)
add_watz_test_target(SqlParserTests tests/sql/sql_parser_test.cc)
