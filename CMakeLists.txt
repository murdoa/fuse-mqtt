cmake_minimum_required(VERSION 3.21)

project(fuse_mqtt
  VERSION 1.0.0
  DESCRIPTION "Bounded-memory MQTT 3.1.1 client on Boost.Asio"
  LANGUAGES CXX)

option(FUSE_MQTT_ENABLE_TESTING "Build the tests" OFF)
option(FUSE_MQTT_BUILD_APP "Build the example app" OFF)
option(FUSE_MQTT_BUILD_BENCHMARK "Build the Boost.MQTT5 comparison benchmark" OFF)
option(FUSE_MQTT_BUILD_FUZZERS "Build libFuzzer targets (requires Clang)" OFF)
option(FUSE_MQTT_INSTALL "Generate install rules" ${PROJECT_IS_TOP_LEVEL})

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

# ---- dependencies -------------------------------------------------------------
if(POLICY CMP0167)
  cmake_policy(SET CMP0167 NEW) # use BoostConfig.cmake
endif()
find_package(Boost 1.79 REQUIRED)
if(APPLE AND NOT OPENSSL_ROOT_DIR AND EXISTS "/opt/homebrew/opt/openssl/")
  set(OPENSSL_ROOT_DIR "/opt/homebrew/opt/openssl/")
endif()
find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# ---- the library (header-only) --------------------------------------------------
add_library(fuse_mqtt INTERFACE)
add_library(fuse_mqtt::fuse_mqtt ALIAS fuse_mqtt)
add_library(murdoa::fuse_mqtt ALIAS fuse_mqtt) # older name
target_compile_features(fuse_mqtt INTERFACE cxx_std_20)
target_include_directories(fuse_mqtt INTERFACE
  $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>
  $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(fuse_mqtt INTERFACE Boost::headers OpenSSL::SSL OpenSSL::Crypto Threads::Threads)

if(FUSE_MQTT_INSTALL)
  install(TARGETS fuse_mqtt EXPORT fuse_mqttTargets)
  install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
  set(FUSE_MQTT_CMAKE_DIR ${CMAKE_INSTALL_LIBDIR}/cmake/fuse_mqtt)
  install(EXPORT fuse_mqttTargets NAMESPACE fuse_mqtt:: DESTINATION ${FUSE_MQTT_CMAKE_DIR})
  configure_package_config_file(cmake/fuse_mqttConfig.cmake.in
    ${PROJECT_BINARY_DIR}/fuse_mqttConfig.cmake INSTALL_DESTINATION ${FUSE_MQTT_CMAKE_DIR})
  write_basic_package_version_file(${PROJECT_BINARY_DIR}/fuse_mqttConfigVersion.cmake
    COMPATIBILITY SameMajorVersion ARCH_INDEPENDENT)
  install(FILES ${PROJECT_BINARY_DIR}/fuse_mqttConfig.cmake ${PROJECT_BINARY_DIR}/fuse_mqttConfigVersion.cmake
    DESTINATION ${FUSE_MQTT_CMAKE_DIR})
endif()

# ---- development builds only -------------------------------------------------------
# Warnings-as-errors, sanitizers and the like apply to this project's own
# tests, app and benchmark, never to code that consumes the library.
if(NOT PROJECT_IS_TOP_LEVEL)
  return()
endif()

include(cmake/StandardProjectSettings.cmake)

add_library(fuse_mqtt_options INTERFACE)
add_library(fuse_mqtt_warnings INTERFACE)
include(cmake/Cache.cmake)
include(cmake/Linker.cmake)
configure_linker(fuse_mqtt_options)
include(cmake/CompilerWarnings.cmake)
set_project_warnings(fuse_mqtt_warnings)
include(cmake/Sanitizers.cmake)
enable_sanitizers(fuse_mqtt_options)
include(cmake/Doxygen.cmake)
enable_doxygen()
include(cmake/StaticAnalyzers.cmake)

include(FetchContent)
include(cmake/AddLib.cmake)

if(FUSE_MQTT_ENABLE_TESTING)
  enable_testing()
  add_subdirectory(tests)
endif()

if(FUSE_MQTT_BUILD_APP)
  add_subdirectory(src_app)
endif()

if(FUSE_MQTT_BUILD_BENCHMARK)
  add_subdirectory(src_benchmark)
endif()

if(FUSE_MQTT_BUILD_FUZZERS)
  add_subdirectory(fuzz)
endif()
