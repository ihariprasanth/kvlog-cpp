cmake_minimum_required(VERSION 3.16)
project(kvlog_cpp VERSION 2.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(kvlog STATIC src/kvlog.cpp src/lsm.cpp)
target_include_directories(kvlog PUBLIC include)
if(MSVC)
  target_compile_options(kvlog PRIVATE /W4 /O2)
else()
  target_compile_options(kvlog PRIVATE -Wall -Wextra -Wpedantic -O2)
endif()

add_executable(kvlog_cli src/main.cpp)
target_link_libraries(kvlog_cli PRIVATE kvlog)

add_executable(kvlog_bench src/bench.cpp)
target_link_libraries(kvlog_bench PRIVATE kvlog)

enable_testing()
add_executable(kvlog_tests tests/test_kvlog.cpp)
target_link_libraries(kvlog_tests PRIVATE kvlog)
add_test(NAME kvlog_unit_tests COMMAND kvlog_tests)
add_test(NAME kvlog_cli_scans
         COMMAND ${CMAKE_COMMAND} -DCLI=$<TARGET_FILE:kvlog_cli>
                 -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_cli_scans.cmake)

add_executable(kvlog_lsm_wal_tests tests/test_lsm_wal.cpp)
target_link_libraries(kvlog_lsm_wal_tests PRIVATE kvlog)
foreach(test_case IN ITEMS rotation tail open_error rotation_error compact_error)
  add_test(NAME kvlog_lsm_wal_${test_case} COMMAND kvlog_lsm_wal_tests ${test_case})
endforeach()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND EXISTS "/dev/full")
  add_test(NAME kvlog_lsm_wal_write_error COMMAND kvlog_lsm_wal_tests write_error)
endif()
