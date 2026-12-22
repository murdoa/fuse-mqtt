
include(CTest)

file(GLOB_RECURSE TEST_SOURCES "*.c" "*.cpp" "*.c" "**.cpp")
add_executable(fuse_mqtt_tests ${TEST_SOURCES})

target_include_directories(fuse_mqtt_tests PUBLIC "${PROJECT_SOURCE_DIR}/src/")
target_include_directories(fuse_mqtt_tests PUBLIC "${PROJECT_SOURCE_DIR}/include/")
target_link_libraries(fuse_mqtt_tests PUBLIC fuse_mqtt_warnings fuse_mqtt_options)

ADD_LIB(LIB_ID          Catch2::Catch2
        PACKAGE         Catch2
        SUBDIR_NAME     "Catch2"
        GIT_REPOSITORY  https://github.com/catchorg/Catch2.git
        GIT_TAG         b9baae6d938133ff2fdc938053e88ccf51dd3afe)

get_target_property(Catch2IncludeDirs Catch2::Catch2 INTERFACE_INCLUDE_DIRECTORIES)
target_include_directories(fuse_mqtt_tests SYSTEM PRIVATE ${Catch2IncludeDirs})
target_link_libraries(fuse_mqtt_tests PRIVATE Catch2::Catch2WithMain)

target_link_libraries(fuse_mqtt_tests PRIVATE murdoa::fuse_mqtt)

add_test(NAME fuse_mqtt_tests COMMAND fuse_mqtt_tests)
