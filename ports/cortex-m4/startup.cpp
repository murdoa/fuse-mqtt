// Minimal Cortex-M startup: the vector table and a reset handler that sets
// up .data and .bss, runs static constructors and calls main. Real firmware
// uses its vendor's startup file instead.

#include <cstdint>

extern "C" {
extern std::uint32_t _sidata, _sdata, _edata, _sbss, _ebss, _estack;
extern void (*__init_array_start[])();
extern void (*__init_array_end[])();
int main();

[[noreturn]] void Reset_Handler() {
    for (std::uint32_t *src = &_sidata, *dst = &_sdata; dst < &_edata;)
        *dst++ = *src++;
    for (std::uint32_t* dst = &_sbss; dst < &_ebss;)
        *dst++ = 0;
    for (auto f = __init_array_start; f < __init_array_end; ++f)
        (*f)();
    main();
    for (;;) { }
}

[[noreturn]] void Default_Handler() {
    for (;;) { }
}

// Needed by newlib-nano for the odd libc call; nothing here allocates.
void _exit(int) {
    for (;;) { }
}

[[gnu::section(".isr_vector"), gnu::used]] const void* const vectors[16] = {
    &_estack,
    reinterpret_cast<const void*>(&Reset_Handler),
    reinterpret_cast<const void*>(&Default_Handler), // NMI
    reinterpret_cast<const void*>(&Default_Handler), // HardFault
    reinterpret_cast<const void*>(&Default_Handler), // MemManage
    reinterpret_cast<const void*>(&Default_Handler), // BusFault
    reinterpret_cast<const void*>(&Default_Handler), // UsageFault
    nullptr, nullptr, nullptr, nullptr,
    reinterpret_cast<const void*>(&Default_Handler), // SVCall
    reinterpret_cast<const void*>(&Default_Handler), // DebugMon
    nullptr,
    reinterpret_cast<const void*>(&Default_Handler), // PendSV
    reinterpret_cast<const void*>(&Default_Handler), // SysTick
};
}
