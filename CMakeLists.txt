cmake_minimum_required(VERSION 3.20)
project(WatzDB)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_definitions(-DBOOST_ASIO_DISABLE_THREAD_PRIORITY)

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

# 3. Third-party ExternalProjects
include(ExternalProject)
set(BOOST_EP_VERSION 1.90.0)
set(BOOST_EP_DIR ${CMAKE_BINARY_DIR}/_boost_ep)
set(BOOST_EP_PREFIX ${CMAKE_BINARY_DIR}/boost-install)
set(BOOST_EP_URL https://archives.boost.io/release/${BOOST_EP_VERSION}/source/boost_1_90_0.tar.bz2)

ExternalProject_Add(boost_ep
        PREFIX ${BOOST_EP_DIR}
        URL ${BOOST_EP_URL}
        CONFIGURE_COMMAND ./bootstrap.sh --prefix=${BOOST_EP_PREFIX}
        BUILD_COMMAND ./b2 -j8 cxxstd=17 link=static runtime-link=static threading=multi variant=release install --with-system --with-filesystem --with-thread --with-chrono --with-random --with-regex --with-date_time
        BUILD_IN_SOURCE 1
        INSTALL_COMMAND ""
        LOG_DOWNLOAD 1
        LOG_BUILD 1
)
set(BOOST_ROOT_HINT ${BOOST_EP_PREFIX} CACHE PATH "Path to boost install produced by boost_ep")

# 4. Dependencies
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

# Shared common logic
add_library(watzdb_common STATIC
        services/common/system_info.cc
        services/common/metrics.cc
)
target_include_directories(watzdb_common PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_common PUBLIC
        watzdb_proto
        absl::strings
        absl::log
        absl::debugging_internal
        absl::symbolize
        absl::failure_signal_handler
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

add_library(watzdb_status STATIC
        services/common/status_page.cc
        services/common/status/status_base.cc
        services/common/status/system_module.cc
        services/common/status/rpc_module.cc
        services/common/status/raft_module.cc
        services/common/status/cluster_module.cc
        services/common/status/log_module.cc
        services/common/status/watzup_module.cc
        services/common/status/query_module.cc
        services/common/status/status_page.cc
)
target_include_directories(watzdb_status PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_status PUBLIC
        watzdb_common
        prometheus-cpp::pull
        httplib::httplib
        ctemplate
)
add_dependencies(watzdb_status generate_templates)

add_library(watzdb_raft STATIC
        services/common/raft/raft_node.cc
        services/common/raft/log_store.cc
        services/common/raft/state_manager.cc
        services/common/raft/state_machine.cc
        services/common/raft/raft_server.cc
        services/common/raft/raft_config.cc
)
target_include_directories(watzdb_raft PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_raft PUBLIC
        watzdb_common
        watzdb_proto
        static_lib
        prometheus-cpp::pull
)

# 7. Targets
# Watzlet
add_executable(watzlet
        services/watzlet/watzlet_main.cc
        services/watzlet/watzlet_service.cc
        services/watzlet/watzlet_server.cc
)
target_link_libraries(watzlet PRIVATE
        watzdb_proto
        watzdb_common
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
# target_link_options(watzlet PRIVATE -static)
add_dependencies(watzlet watzdb_proto_gen)

# Watzmann
add_executable(watzmann
        services/watzmann/watzmann_main.cc
        services/watzmann/watzmann_service.cc
        services/watzmann/watzmann_server.cc
)
target_link_libraries(watzmann PRIVATE
        watzdb_proto
        watzdb_common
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
# target_link_options(watzmann PRIVATE -static)
add_dependencies(watzmann watzdb_proto_gen)

# Watzup
add_executable(watzup
        services/watzup/watzup_main.cc
        services/watzup/watzup_service.cc
        services/watzup/watzup_server.cc
)
target_link_libraries(watzup PRIVATE
        watzdb_proto
        watzdb_common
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
# target_link_options(watzup PRIVATE -static)
add_dependencies(watzup watzdb_proto_gen)

# CPP Client
add_executable(watzdb_cpp_client clients/cpp/client_main.cc)
target_link_libraries(watzdb_cpp_client PRIVATE watzdb_proto)
# target_link_options(watzdb_cpp_client PRIVATE -static)
add_dependencies(watzdb_cpp_client watzdb_proto_gen)

# 8. Tests
enable_testing()
find_package(GTest REQUIRED)

set(TEST_COMMON_SRCS
        services/watzlet/watzlet_service.cc
        services/watzmann/watzmann_service.cc
        services/watzup/watzup_service.cc
)

macro(add_watz_test name src)
    add_executable(${name} ${src} ${TEST_COMMON_SRCS} services/watzmann/watzmann_server.cc services/watzlet/watzlet_server.cc services/watzup/watzup_server.cc)
    target_link_libraries(${name} PRIVATE
            watzdb_raft
            watzdb_status
            watzdb_common
            watzdb_config
            GTest::gtest_main
            GTest::gmock
            watzdb_proto
            watzdb_common
            rocksdb
            static_lib
            prometheus-cpp::pull
    )
    add_dependencies(${name} watzdb_proto_gen)
    add_test(NAME ${name} COMMAND ${name})
endmacro()

add_watz_test(exec_cluster_test tests/integration/exec_cluster_test.cc)
add_watz_test(robust_turnup_test tests/integration/robust_turnup_test.cc)
add_watz_test(watzlet_test tests/unit/watzlet_test.cc)
add_watz_test(single_cluster_test tests/integration/single_cluster_test.cc)
add_watz_test(multi_cluster_test tests/integration/multi_cluster_test.cc)
add_watz_test(streaming_test tests/integration/streaming_test.cc)
add_watz_test(watzmann_raft_test tests/integration/watzmann_raft_test.cc)
add_watz_test(watzup_test tests/integration/watzup_test.cc)
add_watz_test(config_utils_test tests/config/config_utils_test.cc)

# Raft Tests
add_watz_test(raft_log_store_test tests/raft/log_store_test.cc)
add_watz_test(raft_state_machine_test tests/raft/state_machine_test.cc)
add_watz_test(raft_state_manager_test tests/raft/state_manager_test.cc)
add_watz_test(raft_server_test tests/raft/raft_server_test.cc)
add_watz_test(raft_node_test tests/raft/raft_node_test.cc)
add_watz_test(raft_integration_test tests/raft/raft_integration_test.cc)
add_watz_test(raft_persistence_test tests/raft/raft_persistence_test.cc)
add_watz_test(raft_corner_test tests/raft/raft_corner_test.cc)

add_custom_target(RaftTests
        DEPENDS raft_log_store_test raft_state_machine_test raft_state_manager_test raft_server_test raft_node_test raft_integration_test raft_persistence_test raft_corner_test
)
add_watz_test(watzmann_unit_test tests/unit/watzmann_unit_test.cc)
add_watz_test(watzlet_unit_test tests/unit/watzlet_unit_test.cc)
add_watz_test(watzup_unit_test tests/unit/watzup_unit_test.cc)
add_watz_test(reliability_test tests/integration/reliability_test.cc)
add_watz_test(watzmann_multi_node_test tests/integration/watzmann_multi_node_test.cc)

add_executable(watzmann_web_test tests/watzmann_web_test.cc services/watzmann/watzmann_server.cc services/watzmann/watzmann_service.cc)
target_link_libraries(watzmann_web_test PRIVATE
        GTest::gtest_main
        GTest::gmock
        watzdb_proto
        watzdb_common
        static_lib
        prometheus-cpp::pull
        absl::log
        absl::strings
)
add_dependencies(watzmann_web_test watzdb_proto_gen)
add_test(NAME watzmann_web_test COMMAND watzmann_web_test)
