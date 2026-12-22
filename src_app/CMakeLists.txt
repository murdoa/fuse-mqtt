add_executable(fuse_mqtt_app main.cpp)
target_link_libraries(fuse_mqtt_app PRIVATE fuse_mqtt::fuse_mqtt fuse_mqtt_warnings fuse_mqtt_options)
install(TARGETS fuse_mqtt_app RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})
