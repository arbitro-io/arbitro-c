cmake_minimum_required(VERSION 3.20)

project(arbitro-c
    VERSION 0.3.0
    LANGUAGES C
    DESCRIPTION "Single-file C client for the Arbitro message broker"
)

set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ARBITRO_BUILD_TESTS "Build unit and integration tests" ON)
option(ARBITRO_BUILD_EXAMPLES "Build examples" ON)
option(ARBITRO_BUILD_BENCHMARKS "Build benchmarks" ON)
option(ARBITRO_SANITIZERS "Enable ASan + UBSan" OFF)
option(ARBITRO_TLS "Enable TLS support (requires OpenSSL)" OFF)

# --- Library ---

add_library(arbitro STATIC src/arbitro.c)
target_include_directories(arbitro PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)

if(WIN32)
    target_link_libraries(arbitro PRIVATE ws2_32)
else()
    target_compile_definitions(arbitro PRIVATE _POSIX_C_SOURCE=200112L)
endif()

if(ARBITRO_TLS)
    find_package(OpenSSL REQUIRED)
    target_link_libraries(arbitro PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    target_compile_definitions(arbitro PUBLIC ARBITRO_TLS=1)
endif()

target_compile_options(arbitro PRIVATE
    $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall -Wextra -Wpedantic -Werror -Wno-unused-parameter>
    $<$<C_COMPILER_ID:MSVC>:/W4 /WX>
)

if(ARBITRO_SANITIZERS)
    # Without the second one a test that meets undefined behaviour still passes.
    target_compile_options(arbitro PUBLIC -fsanitize=address,undefined
        -fno-sanitize-recover=all -fno-omit-frame-pointer)
    target_link_options(arbitro PUBLIC -fsanitize=address,undefined)
endif()

# --- Shared library (optional) ---

add_library(arbitro_shared SHARED src/arbitro.c)
target_include_directories(arbitro_shared PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)
set_target_properties(arbitro_shared PROPERTIES
    OUTPUT_NAME arbitro
    VERSION ${PROJECT_VERSION}
    SOVERSION 0
)
if(WIN32)
    target_link_libraries(arbitro_shared PRIVATE ws2_32)
endif()

# --- Tests ---

if(ARBITRO_BUILD_TESTS)
    enable_testing()
    find_package(Threads REQUIRED)

    # One program per file. unit_tests, connection, outgoing, phase10_reconnect
    # and tls bring their own broker; the others need one at ARBITRO_ADDR.
    file(GLOB ARBITRO_TEST_SOURCES CONFIGURE_DEPENDS
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.c
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/*.c)
    if(WIN32)
        list(FILTER ARBITRO_TEST_SOURCES INCLUDE REGEX "/unit_tests\\.c$")
    endif()

    foreach(test_src IN LISTS ARBITRO_TEST_SOURCES)
        get_filename_component(test_name ${test_src} NAME_WE)
        add_executable(${test_name} ${test_src})
        target_include_directories(${test_name} PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/tests)
        target_link_libraries(${test_name} PRIVATE arbitro Threads::Threads)
        # C only warns about a callback of the wrong shape, and then reads one
        # struct at the offsets of another.
        target_compile_options(${test_name} PRIVATE
            $<$<C_COMPILER_ID:GNU,Clang,AppleClang>:-Wall -Wextra -Werror -Wno-unused-parameter
                -Werror=incompatible-pointer-types -Werror=implicit-function-declaration>
            $<$<C_COMPILER_ID:MSVC>:/W4 /WX>)
        # glibc hides usleep() under strict C99.
        target_compile_definitions(${test_name} PRIVATE _DEFAULT_SOURCE)
        add_test(NAME ${test_name} COMMAND ${test_name})
        set_tests_properties(${test_name} PROPERTIES TIMEOUT 60 SKIP_RETURN_CODE 77)
    endforeach()

    if(NOT WIN32)
        target_link_options(alloc_hotpath PRIVATE
            -Wl,--wrap=malloc -Wl,--wrap=calloc -Wl,--wrap=realloc)
    endif()
    if(ARBITRO_TLS AND NOT WIN32)
        target_link_libraries(tls PRIVATE OpenSSL::SSL OpenSSL::Crypto)
    endif()
endif()

# --- Examples ---

if(ARBITRO_BUILD_EXAMPLES)
    add_executable(example_pubsub examples/pubsub.c)
    target_link_libraries(example_pubsub PRIVATE arbitro)

    add_executable(example_service examples/service.c)
    target_link_libraries(example_service PRIVATE arbitro)
endif()

# --- Benchmarks ---

if(ARBITRO_BUILD_BENCHMARKS)
    add_executable(bench_publish benchmarks/bench_publish.c)
    target_link_libraries(bench_publish PRIVATE arbitro)

    add_executable(bench_roundtrip benchmarks/bench_roundtrip.c)
    target_link_libraries(bench_roundtrip PRIVATE arbitro)

    add_executable(bench_limits benchmarks/bench_limits.c)
    target_link_libraries(bench_limits PRIVATE arbitro)

    # These two existed on disk but were never wired, so they had never been
    # compiled — the same way ~85 integration tests were orphaned.
    add_executable(bench_throughput benchmarks/bench_throughput.c)
    target_link_libraries(bench_throughput PRIVATE arbitro)

    add_executable(bench_chaos benchmarks/bench_chaos.c)
    target_link_libraries(bench_chaos PRIVATE arbitro)

    foreach(bn bench_publish bench_roundtrip bench_limits bench_throughput bench_chaos)
        target_compile_options(${bn} PRIVATE
            -Wall -Wextra -Werror -Wno-unused-parameter
            -Werror=incompatible-pointer-types
            -Werror=implicit-function-declaration)
        target_compile_definitions(${bn} PRIVATE _DEFAULT_SOURCE)
    endforeach()
endif()

# --- Install ---

include(GNUInstallDirs)

install(TARGETS arbitro arbitro_shared
    EXPORT arbitro-targets
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
)

install(DIRECTORY include/arbitro
    DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)

install(EXPORT arbitro-targets
    FILE arbitro-config.cmake
    NAMESPACE arbitro::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/arbitro
)

configure_file(arbitro.pc.in arbitro.pc @ONLY)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/arbitro.pc
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig
)
