
include(CTest)

file(GLOB_RECURSE APP_SOURCES "*.c" "*.cpp" "*.c" "**.cpp")
add_executable(fuse_mqtt_app ${APP_SOURCES})

target_include_directories(fuse_mqtt_app PUBLIC "${PROJECT_SOURCE_DIR}/")
target_include_directories(fuse_mqtt_app PUBLIC "${PROJECT_SOURCE_DIR}/include/")
target_include_directories(fuse_mqtt_app PUBLIC "/opt/homebrew/opt/openssl/include/")

target_link_libraries(fuse_mqtt_app PUBLIC fuse_mqtt_warnings fuse_mqtt_options)
target_link_libraries(fuse_mqtt_app PRIVATE murdoa::fuse_mqtt)
