# fuse-mqtt's core on a Cortex-M4, built with arm-none-eabi-gcc:
#   cmake -S ports/cortex-m4 -B build-m4 -DCMAKE_TOOLCHAIN_FILE=ports/cortex-m4/toolchain.cmake \
#         -DBOOST_INCLUDE_DIR=/path/to/boost/include
#   cmake --build build-m4 && cat build-m4/sizes.md
# Builds the example firmware twice (MQTT 3.1.1 only, and with MQTT 5) and
# a baseline without MQTT, and writes their sizes to sizes.md.
cmake_minimum_required(VERSION 3.21)
project(fuse_mqtt_cortex_m4 LANGUAGES C CXX)

set(BOOST_INCLUDE_DIR "" CACHE PATH "Boost headers (only Boost.Fusion is used)")
set(FUSE_MQTT_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../..")
set(BLOCK_SIZE 4608 CACHE STRING "bytes for the session's memory block (main.cpp traps at start if memory_needed() is larger)")

set(common_options -Os -std=c++20 -fno-exceptions -fno-rtti -fno-threadsafe-statics -ffunction-sections -fdata-sections
    -Wall -Wextra -Werror)

function(firmware name)
  add_executable(${name} startup.cpp board_stub.cpp ${ARGN})
  target_compile_options(${name} PRIVATE ${common_options})
  target_include_directories(${name} SYSTEM PRIVATE "${BOOST_INCLUDE_DIR}")
  target_include_directories(${name} PRIVATE "${FUSE_MQTT_DIR}/include")
  target_compile_definitions(${name} PRIVATE FUSE_MQTT_PORT_BLOCK_SIZE=${BLOCK_SIZE})
  target_link_options(${name} PRIVATE -T${CMAKE_CURRENT_SOURCE_DIR}/stm32f4.ld -Wl,--gc-sections -Wl,-Map=${name}.map)
  set_target_properties(${name} PROPERTIES SUFFIX ".elf")
endfunction()

firmware(baseline baseline.cpp)
firmware(firmware_v311 main.cpp)
target_compile_definitions(firmware_v311 PRIVATE FUSE_MQTT_CORE_V5=0)
firmware(firmware_v5 main.cpp)
target_compile_definitions(firmware_v5 PRIVATE FUSE_MQTT_CORE_V5=1)

find_program(ARM_SIZE arm-none-eabi-size REQUIRED)
add_custom_command(OUTPUT sizes.md
  COMMAND ${CMAKE_COMMAND} -DSIZE=${ARM_SIZE} -DBLOCK=${BLOCK_SIZE} -DOUT=sizes.md
          -DELFS=$<TARGET_FILE:baseline>,$<TARGET_FILE:firmware_v311>,$<TARGET_FILE:firmware_v5>
          -P ${CMAKE_CURRENT_SOURCE_DIR}/sizes.cmake
  DEPENDS baseline firmware_v311 firmware_v5 sizes.cmake)
add_custom_target(sizes ALL DEPENDS sizes.md)
