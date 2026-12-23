# Flash and RAM of each firmware, and of fuse-mqtt (firmware minus baseline).
string(REPLACE "," ";" ELFS "${ELFS}")
set(rows "")
foreach(elf ${ELFS})
  execute_process(COMMAND "${SIZE}" -A "${elf}" OUTPUT_VARIABLE out RESULT_VARIABLE rc)
  if(NOT rc EQUAL 0)
    message(FATAL_ERROR "size failed on ${elf}")
  endif()
  set(flash 0)
  set(ram 0)
  string(REPLACE "\n" ";" lines "${out}")
  foreach(l ${lines})
    if(l MATCHES "^\\.(isr_vector|text|ARM\\.exidx|init_array)[ \t]+([0-9]+)")
      math(EXPR flash "${flash} + ${CMAKE_MATCH_2}")
    elseif(l MATCHES "^\\.data[ \t]+([0-9]+)")
      math(EXPR flash "${flash} + ${CMAKE_MATCH_1}")
      math(EXPR ram "${ram} + ${CMAKE_MATCH_1}")
    elseif(l MATCHES "^\\.bss[ \t]+([0-9]+)")
      math(EXPR ram "${ram} + ${CMAKE_MATCH_1}")
    endif()
  endforeach()
  get_filename_component(name "${elf}" NAME_WE)
  set(flash_${name} ${flash})
  set(ram_${name} ${ram})
endforeach()

math(EXPR f311 "${flash_firmware_v311} - ${flash_baseline}")
math(EXPR r311 "${ram_firmware_v311} - ${ram_baseline}")
math(EXPR f5 "${flash_firmware_v5} - ${flash_baseline}")
math(EXPR r5 "${ram_firmware_v5} - ${ram_baseline}")
file(WRITE "${OUT}" "| build | flash (bytes) | RAM (bytes) | of which the session's block |
|-------|--------------:|------------:|-----------------------------:|
| baseline (startup, no MQTT) | ${flash_baseline} | ${ram_baseline} | - |
| MQTT 3.1.1 only (FUSE_MQTT_CORE_V5=0) | ${flash_firmware_v311} | ${ram_firmware_v311} | ${BLOCK} |
| MQTT 3.1.1 and 5 | ${flash_firmware_v5} | ${ram_firmware_v5} | ${BLOCK} |
| **fuse-mqtt, 3.1.1 only** | **${f311}** | **${r311}** | ${BLOCK} |
| **fuse-mqtt, with MQTT 5** | **${f5}** | **${r5}** | ${BLOCK} |
")
file(READ "${OUT}" table)
message(STATUS "\n${table}")
