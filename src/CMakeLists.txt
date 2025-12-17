cmake_minimum_required(VERSION 3.10)

set(DK_VERSION 0.3.0)
set(DK_ABI_UPDATE 0.3.0)

set(CMAKE_POSITION_INDEPENDENT_CODE ON)

if(${CMAKE_SYSTEM_NAME} MATCHES "Darwin")
    set(CMAKE_SHARED_MODULE_CREATE_C_FLAGS
        "${CMAKE_SHARED_MODULE_CREATE_C_FLAGS} -undefined dynamic_lookup")
    cmake_policy(SET CMP0042 NEW)
endif()

include(CheckCSourceRuns)

check_c_source_runs("
int main() {
    int n = 1;
    int m = 0;
    m = __atomic_fetch_add(&n, 1, __ATOMIC_SEQ_CST);
    return 0;
}"
CC_HAS_ATOMICS)

if(NOT CC_HAS_ATOMICS)
    message(FATAL_ERROR "Need compiler atomic bulit-ins")
endif()
option(Build32Bit "Build 32-bit Library" OFF)

# If you need debug, build with:
# cmake -DCMAKE_BUILD_TYPE=Debug ..
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wall -Wextra -pedantic -std=gnu11 -Wno-missing-field-initializers")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wstrict-overflow")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wno-unused-function")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -Wshadow -fno-strict-aliasing -Wunused-macros")

#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address -fno-omit-frame-pointer -fno-optimize-sibling-calls")

#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=memory")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=undefined")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=dataflow")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=cfi")
#set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=safe-stack")

add_library(${PROJECT_NAME} OBJECT
    loopyRing.c
    loopyRingSingle.c
    loopyRingLogger.c
)

set(deps "")

add_library(${PROJECT_NAME}-shared  MODULE $<TARGET_OBJECTS:${PROJECT_NAME}> ${deps})
add_library(${PROJECT_NAME}-static  STATIC $<TARGET_OBJECTS:${PROJECT_NAME}> ${deps})
add_library(${PROJECT_NAME}-library SHARED $<TARGET_OBJECTS:${PROJECT_NAME}> ${deps})

# Don't prefix "lib"
set(CMAKE_STATIC_LIBRARY_PREFIX "")
set(CMAKE_SHARED_MODULE_PREFIX "")
#set(CMAKE_SHARED_LIBRARY_PREFIX "")

set_target_properties(${PROJECT_NAME}-shared  PROPERTIES OUTPUT_NAME ${PROJECT_NAME})
set_target_properties(${PROJECT_NAME}-static  PROPERTIES OUTPUT_NAME ${PROJECT_NAME})
set_target_properties(${PROJECT_NAME}-library PROPERTIES OUTPUT_NAME ${PROJECT_NAME})

target_link_libraries(${PROJECT_NAME}-library datakit-library loopy-library)

# SOVERSION only needs to increment when introducing *breaking* changes.
# Otherwise, just increase VERSION with normal feature additions or maint.
set_target_properties(${PROJECT_NAME}-library PROPERTIES VERSION ${DK_VERSION} SOVERSION ${DK_ABI_UPDATE})

if(CMAKE_BUILD_TYPE MATCHES Debug)
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -O0 -Wno-format")
else()
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -O3")
endif()

# Use project-specific option (not BuildTestBinary which deps may override)
if(LOOPYRING_BUILD_TESTS)
    # Integration test binaries
    add_executable(${PROJECT_NAME}Test ${PROJECT_NAME}Test.c)
    target_link_libraries(${PROJECT_NAME}Test ${PROJECT_NAME}-static datakit-static loopy-static)

    add_executable(${PROJECT_NAME}SingleTest ${PROJECT_NAME}SingleTest.c)
    target_link_libraries(${PROJECT_NAME}SingleTest ${PROJECT_NAME}-static datakit-static loopy-static)

    # Unit tests
    add_executable(${PROJECT_NAME}UnitTests ${PROJECT_NAME}UnitTests.c)
    target_link_libraries(${PROJECT_NAME}UnitTests ${PROJECT_NAME}-static datakit-static loopy-static)

    if(APPLE)
        add_custom_command(TARGET ${PROJECT_NAME}SingleTest POST_BUILD COMMAND dsymutil ${PROJECT_NAME}SingleTest COMMENT "Generating OS X Debug Info")
        add_custom_command(TARGET ${PROJECT_NAME}UnitTests POST_BUILD COMMAND dsymutil ${PROJECT_NAME}UnitTests COMMENT "Generating OS X Debug Info")
    endif()

    # ============================================
    # CTest Integration (loopyRing tests only)
    # ============================================

    # loopyRing unit tests
    add_test(NAME loopyring_unit_tests
             COMMAND ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}UnitTests
             WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(loopyring_unit_tests PROPERTIES LABELS "unit")

    # loopyRingSingle integration test (with timeout)
    add_test(NAME loopyring_single_integration
             COMMAND ${CMAKE_COMMAND} -E env timeout 5 ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}SingleTest
             WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(loopyring_single_integration PROPERTIES
        TIMEOUT 10
        LABELS "integration")

    # Note: loopyRingTest is a TCP server demo, not an automated test.
    # It's built but not registered with ctest as it requires manual client connections.
endif()

# ============================================
# Benchmarks
# ============================================
if(LOOPYRING_BUILD_BENCHMARKS)
    add_executable(${PROJECT_NAME}Benchmark ${PROJECT_NAME}Benchmark.c)
    target_link_libraries(${PROJECT_NAME}Benchmark ${PROJECT_NAME}-static datakit-static loopy-static)
    if(NOT APPLE)
        target_link_libraries(${PROJECT_NAME}Benchmark m)
    endif()

    # loopyRing benchmark
    add_test(NAME loopyring_benchmark
             COMMAND ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Benchmark
             WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
    set_tests_properties(loopyring_benchmark PROPERTIES
        LABELS "benchmark"
        TIMEOUT 120)
endif()

# ============================================
# Fuzzing (requires clang with libFuzzer)
# ============================================
if(LOOPYRING_BUILD_FUZZ)
    if(CMAKE_C_COMPILER_ID MATCHES "Clang")
        add_executable(${PROJECT_NAME}Fuzz ${PROJECT_NAME}Fuzz.c)
        target_link_libraries(${PROJECT_NAME}Fuzz ${PROJECT_NAME}-static datakit-static loopy-static)
        target_compile_options(${PROJECT_NAME}Fuzz PRIVATE -fsanitize=fuzzer,address,undefined)
        target_link_options(${PROJECT_NAME}Fuzz PRIVATE -fsanitize=fuzzer,address,undefined)

        # Create corpus directory
        file(MAKE_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/fuzz_corpus)

        # Add a short fuzzing test (for CI)
        add_test(NAME loopyring_fuzz_quick
                 COMMAND ${CMAKE_CURRENT_BINARY_DIR}/${PROJECT_NAME}Fuzz
                         -max_total_time=10
                         -max_len=1024
                         ${CMAKE_CURRENT_BINARY_DIR}/fuzz_corpus
                 WORKING_DIRECTORY ${CMAKE_BINARY_DIR})
        set_tests_properties(loopyring_fuzz_quick PROPERTIES
            LABELS "fuzz"
            TIMEOUT 30)
    else()
        message(WARNING "Fuzzing requires Clang compiler with libFuzzer support")
    endif()
endif()


if(Build32Bit)
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -m32")
    set_target_properties(${PROJECT_NAME}-shared
        PROPERTIES COMPILE_FLAGS "-m32" LINK_FLAGS "-m32")
    set_target_properties(${PROJECT_NAME}-static
        PROPERTIES COMPILE_FLAGS "-m32" LINK_FLAGS "-m32")
    set_target_properties(${PROJECT_NAME}-library
        PROPERTIES COMPILE_FLAGS "-m32" LINK_FLAGS "-m32")
endif()
# vi:ai et sw=4 ts=4:
