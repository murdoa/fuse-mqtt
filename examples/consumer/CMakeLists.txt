# Minimal project consuming fuse-mqtt.
#
# Installed package:   cmake -B build                (finds fuse_mqttConfig.cmake)
# Source checkout:     cmake -B build -DFUSE_MQTT_SOURCE_DIR=/path/to/fuse-mqtt
cmake_minimum_required(VERSION 3.21)
project(fuse_mqtt_consumer LANGUAGES CXX)

if(FUSE_MQTT_SOURCE_DIR)
  add_subdirectory(${FUSE_MQTT_SOURCE_DIR} fuse-mqtt)
else()
  find_package(fuse_mqtt 1.0 REQUIRED)
endif()

add_executable(consumer main.cpp)
target_link_libraries(consumer PRIVATE fuse_mqtt::fuse_mqtt)
install(TARGETS consumer)
