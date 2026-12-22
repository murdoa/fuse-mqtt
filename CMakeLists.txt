cmake_minimum_required(VERSION 3.15)

# Set the project name to your project name, my project isn't very descriptive
project(fuse_mqtt CXX)
include(cmake/StandardProjectSettings.cmake)
#include(cmake/PreventInSourceBuilds.cmake)

set(CMAKE_CXX_STANDARD 20)

# Link this 'library' to set the c++ standard / compile-time options requested
add_library(fuse_mqtt_options INTERFACE)

target_compile_options(fuse_mqtt_options INTERFACE -O3)
target_compile_options(fuse_mqtt_options INTERFACE -Wno-unused-variable)
target_compile_options(fuse_mqtt_options INTERFACE -Wno-unused-parameter)

if(CMAKE_CXX_COMPILER_ID MATCHES ".*Clang")
  option(ENABLE_BUILD_WITH_TIME_TRACE "Enable -ftime-trace to generate time tracing .json files on clang" OFF)
  if(ENABLE_BUILD_WITH_TIME_TRACE)
    target_compile_options(fuse_mqtt_options INTERFACE -ftime-trace)
  endif()
else()
  target_compile_options(fuse_mqtt_options INTERFACE -fconcepts)
endif()

# Link this 'library' to use the warnings specified in CompilerWarnings.cmake
add_library(fuse_mqtt_warnings INTERFACE)

# enable cache system
include(cmake/Cache.cmake)

# Add linker configuration
include(cmake/Linker.cmake)
configure_linker(fuse_mqtt_options)

# standard compiler warnings
include(cmake/CompilerWarnings.cmake)
set_project_warnings(fuse_mqtt_warnings)

# sanitizer options if supported by compiler
include(cmake/Sanitizers.cmake)
enable_sanitizers(fuse_mqtt_options)

# enable doxygen
include(cmake/Doxygen.cmake)
enable_doxygen()

# allow for static analysis options
include(cmake/StaticAnalyzers.cmake)

option(FUSE_MQTT_ENABLE_TESTING "Enable Test Builds" OFF)
option(FUSE_MQTT_BUILD_APP "Enable app build" OFF)
option(FUSE_MQTT_BUILD_BENCHMARK "Enable benchmark build" OFF)

# Include FetchContent for depedencies
include(FetchContent)
set(FETCHCONTENT_UPDATES_DISCONNECTED OFF)
set(FETCHCONTENT_QUIET OFF)
include(cmake/AddLib.cmake)
include(cmake/LinkSystemLib.cmake)

add_library(fuse_mqtt_libs INTERFACE)

# Build deps
ADD_LIB(LIB_ID          fmt::fmt
        PACKAGE         fmt
        SUBDIR_NAME     "fmt"
        GIT_REPOSITORY  https://github.com/fmtlib/fmt.git
        GIT_TAG         acad8cfab122b8d51a53ddc334870041c7fd8199)

set(SPDLOG_FMT_EXTERNAL ON)
ADD_LIB(LIB_ID           spdlog::spdlog
        PACKAGE         spdlog
        SUBDIR_NAME     "spdlog"
        GIT_REPOSITORY  https://github.com/gabime/spdlog.git
        GIT_TAG         b3560d15671d36bc7c176439f1367c0938bc810f)
                
# Find Boost
find_package(Boost 1.78 REQUIRED)
target_link_libraries(fuse_mqtt_libs INTERFACE Boost::headers)



if(APPLE AND NOT OPENSSL_ROOT_DIR AND EXISTS "/opt/homebrew/opt/openssl/")
  set(OPENSSL_ROOT_DIR "/opt/homebrew/opt/openssl/")
endif()
find_package(OpenSSL REQUIRED)
target_link_libraries(fuse_mqtt_libs INTERFACE OpenSSL::Crypto)
target_link_libraries(fuse_mqtt_libs INTERFACE OpenSSL::SSL)


# Get tcb/span if std::span not implemented 
include(CheckIncludeFiles)
CHECK_INCLUDE_FILES("span" SPAN_PRESENT)
if(NOT SPAN_PRESENT) 
  ADD_LIB(LIB_ID          span
          SUBDIR_NAME     "tcb_span"
          GIT_REPOSITORY  git@bitbucket.org:phasora/tcb_span.git
          GIT_TAG         0fcb1ee)

  target_link_libraries_system(fuse_mqtt_libs span)
endif()

target_link_libraries_system(fuse_mqtt_libs fmt::fmt)
target_link_libraries_system(fuse_mqtt_libs spdlog::spdlog)

add_subdirectory(src)

if(FUSE_MQTT_ENABLE_TESTING)
  enable_testing()
  message("Building Tests.")
  add_subdirectory(tests)
endif()

if(FUSE_MQTT_BUILD_APP)
  message("Building APP.")
  add_subdirectory(src_app)
endif()

if(FUSE_MQTT_BUILD_BENCHMARK)
  message("Building Benchmark.")
  add_subdirectory(src_benchmark)
endif()
