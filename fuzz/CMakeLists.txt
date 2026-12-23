# libFuzzer targets. Requires Clang:
#   CXX=clang++ cmake -B build-fuzz -DFUSE_MQTT_BUILD_FUZZERS=ON \
#     -DENABLE_SANITIZER_ADDRESS=ON -DENABLE_SANITIZER_UNDEFINED_BEHAVIOR=ON
#   build-fuzz/fuzz/fuzz_client -max_total_time=60 fuzz/corpus/client
if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
  message(FATAL_ERROR "FUSE_MQTT_BUILD_FUZZERS needs Clang (libFuzzer)")
endif()

foreach(target fuzz_codec fuzz_client fuzz_spool fuzz_session)
  add_executable(${target} ${target}.cpp)
  target_link_libraries(${target} PRIVATE fuse_mqtt::fuse_mqtt fuse_mqtt_options)
  target_compile_options(${target} PRIVATE -fsanitize=fuzzer)
  target_link_options(${target} PRIVATE -fsanitize=fuzzer)
endforeach()
