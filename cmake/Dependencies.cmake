include(FetchContent)

find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
  message(STATUS "Protobuf not found via package manager; using FetchContent fallback")
  FetchContent_Declare(
    protobuf
    GIT_REPOSITORY https://github.com/protocolbuffers/protobuf.git
    GIT_TAG v27.2
  )
  set(protobuf_BUILD_TESTS OFF CACHE BOOL "" FORCE)
  set(protobuf_BUILD_SHARED_LIBS OFF CACHE BOOL "" FORCE)
  FetchContent_MakeAvailable(protobuf)
endif()

find_package(gRPC CONFIG QUIET)
if(NOT gRPC_FOUND)
  message(FATAL_ERROR "gRPC not found. Install gRPC to run distributed mode.")
endif()

find_package(RocksDB CONFIG QUIET)
if(NOT RocksDB_FOUND)
  message(STATUS "RocksDB not found (optional until storage layer is added).")
endif()
