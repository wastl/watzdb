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
    ${PROTO_SRC_DIR}/watzup.proto
    ${PROTO_SRC_DIR}/sql.proto
)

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

add_custom_target(watzdb_proto_gen DEPENDS ${PROTO_GEN_FILES})

add_library(watzdb_proto ${PROTO_GEN_FILES})
target_include_directories(watzdb_proto PUBLIC ${PROTO_GEN_DIR})
target_link_libraries(watzdb_proto PUBLIC ${GRPCXX_TARGET} protobuf::libprotobuf)
