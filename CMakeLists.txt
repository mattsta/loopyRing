cmake_minimum_required(VERSION 3.16)
project(loopyRing C)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_DISABLE_IN_SOURCE_BUILD ON)
set(CMAKE_DISABLE_SOURCE_CHANGES  ON)

if (TARGET ${PROJECT_NAME})
    return()
endif()

# Options
option(LOOPYRING_BUILD_TESTS "Build test binaries" ON)
option(LOOPYRING_BUILD_BENCHMARKS "Build benchmark binaries" ON)
option(LOOPYRING_BUILD_FUZZ "Build fuzzing binaries (requires clang)" OFF)
option(LOOPYRING_BUILD_EXAMPLES "Build example programs" ON)
option(LOOPYRING_SANITIZERS "Enable sanitizers for testing" OFF)

# Sanitizer support
if(LOOPYRING_SANITIZERS)
    set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} -fsanitize=address,undefined -fno-omit-frame-pointer")
    set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=address,undefined")
endif()

# ============================================================================
# Dependency Management
# ============================================================================
include(cmake/deps-manager/DepsManager.cmake)
deps_init(
    CMAKE_MIN_VERSION 3.16
    DEFAULT_GIT_SHALLOW
    DEFAULT_GIT_PROGRESS
)

# Disable tests for dependencies
set(BUILD_TESTING OFF)

# Load and resolve dependencies
include(deps/deps.cmake)
deps_resolve()

# Re-enable testing for loopyRing itself
set(BUILD_TESTING ON)
include(CTest)
enable_testing()
add_subdirectory(src)

# Examples
if(LOOPYRING_BUILD_EXAMPLES)
    add_subdirectory(examples)
endif()
# vi:ai et sw=4 ts=4:
