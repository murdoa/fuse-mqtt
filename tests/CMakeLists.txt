include(CTest)

ADD_LIB(LIB_ID          Catch2::Catch2
        PACKAGE         Catch2
        SUBDIR_NAME     "Catch2"
        GIT_REPOSITORY  https://github.com/catchorg/Catch2.git
        GIT_TAG         b9baae6d938133ff2fdc938053e88ccf51dd3afe)

# The core's tests alone: no Asio, OpenSSL or threads (FUSE_MQTT_CORE_ONLY).
set(CORE_TEST_SOURCES test_arena.cpp test_codec.cpp test_codec5.cpp test_wire.cpp test_topic.cpp
    test_outbound_queue.cpp test_subscription_table.cpp test_session.cpp)
if(FUSE_MQTT_CORE_ONLY)
  add_executable(fuse_mqtt_core_tests ${CORE_TEST_SOURCES})
  target_link_libraries(fuse_mqtt_core_tests PRIVATE fuse_mqtt_warnings fuse_mqtt_options Catch2::Catch2WithMain fuse_mqtt::fuse_mqtt)
  add_test(NAME fuse_mqtt_core_tests COMMAND fuse_mqtt_core_tests)
endif()

# Unit tests: everything outside integration/
file(GLOB_RECURSE TEST_SOURCES CONFIGURE_DEPENDS "*.cpp")
list(FILTER TEST_SOURCES EXCLUDE REGEX "/integration/|/core_rules/")
if(NOT FUSE_MQTT_CORE_ONLY)
  add_executable(fuse_mqtt_tests ${TEST_SOURCES})
  target_link_libraries(fuse_mqtt_tests PRIVATE fuse_mqtt_warnings fuse_mqtt_options Catch2::Catch2WithMain fuse_mqtt::fuse_mqtt)
  add_test(NAME fuse_mqtt_tests COMMAND fuse_mqtt_tests)
endif()

# The core's rules (MCU-ready: no heap, exceptions, RTTI, threads or platform
# headers): core_rules.cpp uses every core part and is built the way a
# microcontroller build would be; the check inspects its includes and symbols.
add_library(fuse_mqtt_core_rules OBJECT core_rules/core_rules.cpp)
target_include_directories(fuse_mqtt_core_rules PRIVATE "${PROJECT_SOURCE_DIR}/include/")
target_link_libraries(fuse_mqtt_core_rules PRIVATE fuse_mqtt_warnings Boost::headers)
target_compile_features(fuse_mqtt_core_rules PRIVATE cxx_std_20)
target_compile_options(fuse_mqtt_core_rules PRIVATE -fno-exceptions -fno-rtti -Os)
add_test(NAME fuse_mqtt_core_rules
  COMMAND ${CMAKE_COMMAND} "-DCORE_DIR=${PROJECT_SOURCE_DIR}/include/fuse-mqtt/core" "-DNM=${CMAKE_NM}"
          "-DOBJECTS=$<JOIN:$<TARGET_OBJECTS:fuse_mqtt_core_rules>,,>"
          -P "${CMAKE_CURRENT_SOURCE_DIR}/core_rules/check_core.cmake")

if(FUSE_MQTT_CORE_ONLY)
  return()
endif()

# Integration tests: run against a real mosquitto, and replace global
# operator new to count allocations, so they live in their own binary.
file(GLOB INTEGRATION_SOURCES CONFIGURE_DEPENDS "integration/*.cpp")
add_executable(fuse_mqtt_integration_tests ${INTEGRATION_SOURCES})
target_include_directories(fuse_mqtt_integration_tests PRIVATE "${PROJECT_SOURCE_DIR}/include/")
target_link_libraries(fuse_mqtt_integration_tests PRIVATE fuse_mqtt_warnings fuse_mqtt_options Catch2::Catch2WithMain fuse_mqtt::fuse_mqtt)
# Sanitizers own malloc, so the counter falls back to operator new under them.
if(ENABLE_SANITIZER_ADDRESS OR ENABLE_SANITIZER_LEAK OR ENABLE_SANITIZER_MEMORY OR ENABLE_SANITIZER_THREAD)
  target_compile_definitions(fuse_mqtt_integration_tests PRIVATE FUSE_MQTT_ALLOC_COUNTER_NEW_ONLY)
endif()

# TLS with openssl_pool installed: it must be installed before OpenSSL is first
# used, so these tests have their own binary and main().
add_executable(fuse_mqtt_openssl_pool_tests
  integration/pool/main.cpp integration/pool/test_tls_pool.cpp
  integration/alloc_counter.cpp integration/broker.cpp integration/tls_certs.cpp)
target_link_libraries(fuse_mqtt_openssl_pool_tests PRIVATE fuse_mqtt_warnings fuse_mqtt_options Catch2::Catch2 fuse_mqtt::fuse_mqtt)
if(ENABLE_SANITIZER_ADDRESS OR ENABLE_SANITIZER_LEAK OR ENABLE_SANITIZER_MEMORY OR ENABLE_SANITIZER_THREAD)
  target_compile_definitions(fuse_mqtt_openssl_pool_tests PRIVATE FUSE_MQTT_ALLOC_COUNTER_NEW_ONLY)
endif()

find_program(MOSQUITTO_EXECUTABLE mosquitto)
if(MOSQUITTO_EXECUTABLE)
  # Each integration binary runs twice: MQTT 3.1.1, then MQTT 5.
  foreach(protocol 311 5)
    add_test(NAME fuse_mqtt_integration_tests_v${protocol} COMMAND fuse_mqtt_integration_tests --durations yes)
    set_tests_properties(fuse_mqtt_integration_tests_v${protocol} PROPERTIES
      ENVIRONMENT "MOSQUITTO=${MOSQUITTO_EXECUTABLE};FUSE_MQTT_PROTOCOL=${protocol}" TIMEOUT 600)
    add_test(NAME fuse_mqtt_openssl_pool_tests_v${protocol} COMMAND fuse_mqtt_openssl_pool_tests --durations yes)
    set_tests_properties(fuse_mqtt_openssl_pool_tests_v${protocol} PROPERTIES
      ENVIRONMENT "MOSQUITTO=${MOSQUITTO_EXECUTABLE};FUSE_MQTT_PROTOCOL=${protocol}" TIMEOUT 300)
  endforeach()
else()
  message(STATUS "mosquitto not found: integration tests will not be registered with CTest")
endif()
