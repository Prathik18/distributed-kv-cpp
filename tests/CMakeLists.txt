find_package(GTest CONFIG QUIET)
if(NOT GTest_FOUND)
  message(STATUS "GTest not found; skipping tests target")
  return()
endif()

add_executable(dkv_unit_tests
  unit/test_config.cpp
  unit/test_raft_node.cpp
)
target_link_libraries(dkv_unit_tests
  PRIVATE
    dkv_common
    GTest::gtest_main
)
dkv_apply_warnings(dkv_unit_tests)
dkv_enable_sanitizers(dkv_unit_tests)

include(GoogleTest)
gtest_discover_tests(dkv_unit_tests)
