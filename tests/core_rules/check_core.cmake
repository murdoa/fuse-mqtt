# The core's rules, checked two ways:
#   1. Every #include in include/fuse-mqtt/core/ is on the allowed list:
#      the freestanding-friendly standard headers, Boost.Fusion and other
#      core headers. Nothing from Asio, OpenSSL, POSIX, threads or the heap.
#   2. The object built from core_rules.cpp (which uses every core part, with
#      -fno-exceptions -fno-rtti) refers to no heap, exception, RTTI, thread or
#      atomic function.
# Usage: cmake -DCORE_DIR=... -DNM=... -DOBJECTS=a.o;b.o -P check_core.cmake

set(allowed algorithm array cstddef cstdint cstring initializer_list limits new optional span string_view
    type_traits utility)

file(GLOB headers "${CORE_DIR}/*.hpp")
set(failed FALSE)
foreach(h ${headers})
  file(STRINGS "${h}" lines REGEX "^[ \t]*#[ \t]*include")
  foreach(line ${lines})
    if(line MATCHES "<([^>]+)>")
      set(inc "${CMAKE_MATCH_1}")
      if(inc MATCHES "^boost/fusion/")
        continue()
      endif()
      list(FIND allowed "${inc}" found)
      if(found EQUAL -1)
        message(SEND_ERROR "${h}: <${inc}> is not allowed in the core")
        set(failed TRUE)
      endif()
    elseif(line MATCHES "\"([^\"]+)\"")
      if(NOT EXISTS "${CORE_DIR}/${CMAKE_MATCH_1}")
        message(SEND_ERROR "${h}: \"${CMAKE_MATCH_1}\" is not a core header")
        set(failed TRUE)
      endif()
    endif()
  endforeach()
endforeach()

# Undefined symbols the core must not need.
set(forbidden
  "^_Znw" "^_Zna" "^_Zdl" "^_Zda"                     # operator new / delete
  "^malloc$" "^calloc$" "^realloc$" "^free$" "^aligned_alloc$" "^posix_memalign$"
  "^__cxa_throw$" "^__cxa_allocate_exception$" "^__cxa_begin_catch$" "^__gxx_personality"
  "^_ZSt[0-9]+__throw_"                               # std::__throw_* (e.g. optional::value)
  "^_ZTI" "^_ZTS" "^__dynamic_cast$"                  # RTTI
  "^pthread_" "^__atomic_" "^__sync_"                  # threads and atomics
  "^_ZNSt6thread" "^_ZNSt5mutex" "^_ZNSt18condition_variable")
string(REPLACE "," ";" OBJECTS "${OBJECTS}")
foreach(obj ${OBJECTS})
  execute_process(COMMAND "${NM}" -u "${obj}" OUTPUT_VARIABLE out RESULT_VARIABLE rc)
  if(NOT rc EQUAL 0)
    message(SEND_ERROR "nm failed on ${obj}")
    set(failed TRUE)
  endif()
  string(REPLACE "\n" ";" syms "${out}")
  foreach(sym ${syms})
    string(STRIP "${sym}" sym)
    string(REGEX REPLACE "^U[ \t]+" "" sym "${sym}")
    foreach(pattern ${forbidden})
      if(sym MATCHES "${pattern}")
        message(SEND_ERROR "${obj}: the core refers to ${sym}")
        set(failed TRUE)
      endif()
    endforeach()
  endforeach()
endforeach()

if(failed)
  message(FATAL_ERROR "core rules broken")
endif()
message(STATUS "core rules hold: ${CORE_DIR}")
