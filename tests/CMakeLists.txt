include(CTest)

ADD_LIB(LIB_ID          Catch2::Catch2
        PACKAGE         Catch2
        SUBDIR_NAME     "Catch2"
        GIT_REPOSITORY  https://github.com/catchorg/Catch2.git
        GIT_TAG         b9baae6d938133ff2fdc938053e88ccf51dd3afe)

# Unit tests: everything outside integration/
file(GLOB_RECURSE TEST_SOURCES CONFIGURE_DEPENDS "*.cpp")
list(FILTER TEST_SOURCES EXCLUDE REGEX "/integration/")
add_executable(fuse_mqtt_tests ${TEST_SOURCES})
target_include_directories(fuse_mqtt_tests PUBLIC "${PROJECT_SOURCE_DIR}/src/" "${PROJECT_SOURCE_DIR}/include/")
target_link_libraries(fuse_mqtt_tests PRIVATE fuse_mqtt_warnings fuse_mqtt_options Catch2::Catch2WithMain murdoa::fuse_mqtt)
add_test(NAME fuse_mqtt_tests COMMAND fuse_mqtt_tests)

# Integration tests: run against a real mosquitto, and replace global
# operator new to count allocations, so they live in their own binary.
file(GLOB INTEGRATION_SOURCES CONFIGURE_DEPENDS "integration/*.cpp")
add_executable(fuse_mqtt_integration_tests ${INTEGRATION_SOURCES})
target_include_directories(fuse_mqtt_integration_tests PRIVATE "${PROJECT_SOURCE_DIR}/include/")
target_link_libraries(fuse_mqtt_integration_tests PRIVATE fuse_mqtt_warnings fuse_mqtt_options Catch2::Catch2WithMain murdoa::fuse_mqtt)

find_program(MOSQUITTO_EXECUTABLE mosquitto)
if(MOSQUITTO_EXECUTABLE)
  add_test(NAME fuse_mqtt_integration_tests COMMAND fuse_mqtt_integration_tests --durations yes)
  set_tests_properties(fuse_mqtt_integration_tests PROPERTIES ENVIRONMENT "MOSQUITTO=${MOSQUITTO_EXECUTABLE}" TIMEOUT 600)
else()
  message(STATUS "mosquitto not found: integration tests will not be registered with CTest")
endif()
