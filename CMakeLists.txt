cmake_minimum_required(VERSION 3.22)

project(distributed_kv_cpp
  VERSION 0.1.0
  DESCRIPTION "Sharded distributed KV store with multi-Raft"
  LANGUAGES CXX
)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ENABLE_WARNINGS "Enable compiler warnings" ON)
option(ENABLE_SANITIZERS "Enable address/undefined sanitizers in Debug" ON)
option(BUILD_TESTS "Build tests" ON)

list(APPEND CMAKE_MODULE_PATH "${CMAKE_CURRENT_SOURCE_DIR}/cmake")

include(CompilerWarnings)
include(Sanitizers)
include(Dependencies)

set(PROTO_SRC_DIR "${CMAKE_CURRENT_SOURCE_DIR}/proto")
set(PROTO_GEN_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
file(MAKE_DIRECTORY "${PROTO_GEN_DIR}")

set(PROTO_FILE "${PROTO_SRC_DIR}/kv.proto")
get_filename_component(PROTO_FILE_ABS "${PROTO_FILE}" ABSOLUTE)
get_filename_component(PROTO_FILE_WE "${PROTO_FILE}" NAME_WE)

  if(TARGET protobuf::protoc)
    set(_PROTOC "$<TARGET_FILE:protobuf::protoc>")
  else()
    find_program(_PROTOC protoc REQUIRED)
  endif()

  if(TARGET gRPC::grpc_cpp_plugin)
    set(_GRPC_CPP_PLUGIN "$<TARGET_FILE:gRPC::grpc_cpp_plugin>")
  else()
    find_program(_GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)
  endif()

  set(PROTO_SRCS "${PROTO_GEN_DIR}/${PROTO_FILE_WE}.pb.cc")
  set(PROTO_HDRS "${PROTO_GEN_DIR}/${PROTO_FILE_WE}.pb.h")
  set(GRPC_SRCS "${PROTO_GEN_DIR}/${PROTO_FILE_WE}.grpc.pb.cc")
  set(GRPC_HDRS "${PROTO_GEN_DIR}/${PROTO_FILE_WE}.grpc.pb.h")

add_custom_command(
  OUTPUT "${PROTO_SRCS}" "${PROTO_HDRS}" "${GRPC_SRCS}" "${GRPC_HDRS}"
  COMMAND "${_PROTOC}"
  ARGS
    --grpc_out "${PROTO_GEN_DIR}"
    --cpp_out "${PROTO_GEN_DIR}"
    -I "${PROTO_SRC_DIR}"
    --plugin=protoc-gen-grpc="${_GRPC_CPP_PLUGIN}"
    "${PROTO_FILE_ABS}"
  DEPENDS "${PROTO_FILE_ABS}"
)

add_library(dkv_proto
  "${PROTO_SRCS}"
  "${GRPC_SRCS}"
)
target_include_directories(dkv_proto PUBLIC "${PROTO_GEN_DIR}")
target_link_libraries(dkv_proto PUBLIC protobuf::libprotobuf gRPC::grpc++ gRPC::grpc)
dkv_apply_warnings(dkv_proto)
dkv_enable_sanitizers(dkv_proto)

add_library(dkv_common
  src/common/config.cpp
  src/raft/log.cpp
  src/raft/raft_node.cpp
  src/distributed/node_server.cpp
  src/distributed/shard_controller_server.cpp
)
target_include_directories(dkv_common
  PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/src"
)
target_link_libraries(dkv_common
  PUBLIC
    protobuf::libprotobuf
)
target_link_libraries(dkv_common PUBLIC dkv_proto gRPC::grpc++ gRPC::grpc)
dkv_apply_warnings(dkv_common)
dkv_enable_sanitizers(dkv_common)

add_executable(kvnode src/main/kvnode_main.cpp)
target_link_libraries(kvnode PRIVATE dkv_common)
dkv_apply_warnings(kvnode)
dkv_enable_sanitizers(kvnode)

add_executable(shardctl src/main/shardctl_main.cpp)
target_link_libraries(shardctl PRIVATE dkv_common)
dkv_apply_warnings(shardctl)
dkv_enable_sanitizers(shardctl)

add_executable(kvcli src/main/kvcli_main.cpp)
target_link_libraries(kvcli PRIVATE dkv_common)
dkv_apply_warnings(kvcli)
dkv_enable_sanitizers(kvcli)

if(BUILD_TESTS)
  include(CTest)
  if(BUILD_TESTING)
    enable_testing()
    add_subdirectory(tests)
  endif()
endif()
