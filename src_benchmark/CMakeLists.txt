SET(BENCH_TARGET ${CMAKE_PROJECT_NAME}_benchmark)

file(GLOB_RECURSE BENCH_SOURCES "*.c" "*.cpp" "*.c" "**.cpp")
add_executable(${BENCH_TARGET} ${BENCH_SOURCES})

target_include_directories(${BENCH_TARGET} PRIVATE "${PROJECT_SOURCE_DIR}/src/")
target_link_libraries(${BENCH_TARGET} PRIVATE fuse_mqtt_warnings fuse_mqtt_options fuse_mqtt_libs)

set(BENCHMARK_ENABLE_GTEST_TESTS OFF)
set(BENCHMARK_ENABLE_TESTING OFF)
ADD_LIB(LIB_ID          benchmark::benchmark
        PACKAGE         benchmark
        SUBDIR_NAME     "benchmark"
        GIT_REPOSITORY  https://github.com/google/benchmark.git
        GIT_TAG         57b2bfa)
target_link_libraries(${BENCH_TARGET} PRIVATE benchmark::benchmark)

target_link_libraries(${BENCH_TARGET} PRIVATE murdoa::fuse_mqtt)