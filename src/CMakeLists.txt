
file(GLOB_RECURSE SOURCES "*.c" "*.cpp" "*.c" "**.cpp")
list(REMOVE_ITEM SOURCES "${PROJECT_SOURCE_DIR}/src/main.cpp")

add_library(fuse_mqtt STATIC ${SOURCES})
add_library(murdoa::fuse_mqtt ALIAS fuse_mqtt)

target_include_directories(fuse_mqtt PUBLIC "${PROJECT_SOURCE_DIR}/include")
target_link_libraries(fuse_mqtt PUBLIC  fuse_mqtt_options
                                        fuse_mqtt_warnings
                                        fuse_mqtt_libs)
include(GNUInstallDirs)
install(TARGETS fuse_mqtt ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR})
install(DIRECTORY "${PROJECT_SOURCE_DIR}/include/" DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
