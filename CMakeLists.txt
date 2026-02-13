cmake_minimum_required(VERSION 3.20)
project(WatzDB)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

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

# Force ZLIB to use our static archive and NOT the system one
set(ZLIB_LIBRARY "${ZLIB_ROOT}/lib/libz.a" CACHE FILEPATH "" FORCE)
set(ZLIB_INCLUDE_DIR "${ZLIB_ROOT}/include" CACHE PATH "" FORCE)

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
find_package(ZLIB REQUIRED)
find_package(Brotli REQUIRED MODULE)
find_package(zstd REQUIRED MODULE)

# Manually fix Brotli dependency: encoder/decoder depend on common
if(TARGET Brotli::encoder)
    set_target_properties(Brotli::encoder PROPERTIES INTERFACE_LINK_LIBRARIES "Brotli::common")
endif()
if(TARGET Brotli::decoder)
    set_target_properties(Brotli::decoder PROPERTIES INTERFACE_LINK_LIBRARIES "Brotli::common")
endif()

include(Dependencies)

# NuRaft uses OpenSSL. 
# Since gRPC/BoringSSL is used, we should use its crypto/ssl targets if available.
if(TARGET crypto AND TARGET ssl)
    message(STATUS "Using gRPC's BoringSSL targets for OpenSSL")
    # Instead of ALIAS, we create IMPORTED INTERFACE targets that point to BoringSSL targets.
    if(NOT TARGET OpenSSL::SSL)
        add_library(OpenSSL::SSL INTERFACE IMPORTED GLOBAL)
        set_target_properties(OpenSSL::SSL PROPERTIES INTERFACE_LINK_LIBRARIES ssl)
    endif()
    if(NOT TARGET OpenSSL::Crypto)
        add_library(OpenSSL::Crypto INTERFACE IMPORTED GLOBAL)
        set_target_properties(OpenSSL::Crypto PROPERTIES INTERFACE_LINK_LIBRARIES crypto)
    endif()
    set(OPENSSL_FOUND TRUE)
    set(OPENSSL_LIBRARIES OpenSSL::SSL OpenSSL::Crypto)
    set(OPENSSL_INCLUDE_DIR "")
    set(OpenSSL_FOUND TRUE)
    set(OpenSSL_LIBRARIES OpenSSL::SSL OpenSSL::Crypto)
    
    # NURAFT_INCLUDE_DIRS and NURAFT_LIBRARIES might be set by find_package(nuraft)
    # We want to use the FetchContent nuraft, so we avoid find_package(nuraft)
else()
    set(OPENSSL_CRYPTO_LIBRARY /usr/lib/x86_64-linux-gnu/libcrypto.a CACHE FILEPATH "" FORCE)
    set(OPENSSL_SSL_LIBRARY /usr/lib/x86_64-linux-gnu/libssl.a CACHE FILEPATH "" FORCE)
    find_package(OpenSSL REQUIRED)
endif()

find_package(Threads REQUIRED)

# 5. Protobuf / gRPC Generation
include(ProtoBuf)

# 6. Include directories
include_directories(${CMAKE_CURRENT_SOURCE_DIR})

# Shared common logic
add_library(watzdb_common STATIC
    services/common/system_info.cc
    services/common/status_page.cc
    services/common/metrics.cc
)
target_include_directories(watzdb_common PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(watzdb_common PUBLIC
    watzdb_proto
    prometheus-cpp::pull
    httplib::httplib
    absl::strings
    absl::log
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
)
target_link_libraries(watzmann PRIVATE 
    watzdb_proto 
    watzdb_common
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
)
target_link_libraries(watzup PRIVATE
    watzdb_proto
    watzdb_common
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

# 8. Tests
enable_testing()
find_package(GTest REQUIRED)

set(TEST_COMMON_SRCS 
    services/watzlet/watzlet_service.cc
    services/watzmann/watzmann_service.cc
    services/watzup/watzup_service.cc
)

macro(add_watz_test name src)
    add_executable(${name} ${src} ${TEST_COMMON_SRCS})
    target_link_libraries(${name} PRIVATE 
        GTest::gtest_main 
        watzdb_proto 
        watzdb_common
        rocksdb 
        static_lib 
        prometheus-cpp::pull
    )
    add_dependencies(${name} watzdb_proto_gen)
    add_test(NAME ${name} COMMAND ${name})
endmacro()

add_watz_test(watzlet_test tests/unit/watzlet_test.cc)
add_watz_test(single_cluster_test tests/integration/single_cluster_test.cc)
add_watz_test(multi_cluster_test tests/integration/multi_cluster_test.cc)
add_watz_test(streaming_test tests/integration/streaming_test.cc)
add_watz_test(watzmann_raft_test tests/integration/watzmann_raft_test.cc)
add_watz_test(watzup_test tests/integration/watzup_test.cc)
add_watz_test(reliability_test tests/integration/reliability_test.cc)
