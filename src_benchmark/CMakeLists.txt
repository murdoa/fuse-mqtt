# Throughput and memory comparison with Boost.MQTT5, against a local mosquitto.
set(BENCH_TARGET ${CMAKE_PROJECT_NAME}_benchmark)
add_executable(${BENCH_TARGET}
  benchmark.cpp
  "${PROJECT_SOURCE_DIR}/tests/integration/broker.cpp"
  "${PROJECT_SOURCE_DIR}/tests/integration/alloc_counter.cpp"
  "${PROJECT_SOURCE_DIR}/tests/integration/tls_certs.cpp")
target_include_directories(${BENCH_TARGET} PRIVATE "${PROJECT_SOURCE_DIR}/tests/integration")
target_link_libraries(${BENCH_TARGET} PRIVATE fuse_mqtt_warnings fuse_mqtt_options fuse_mqtt::fuse_mqtt)
