# deps.cmake - loopyRing Dependency Configuration
# ================================================
#
# This file declares all external dependencies for the loopyRing project.
# Dependencies will be automatically fetched if not found locally.
#
# Local development: Create deps/.local.cmake to override paths
# Example:
#   set(DEPS_LOOPY_PATH "$ENV{HOME}/repos/loopy")
#   set(DEPS_RING_PATH "$ENV{HOME}/repos/ring")

# loopy - Event loop and I/O framework
deps_add(loopy
    GIT https://github.com/mattsta/loopy.git
    TAG main
    TARGETS loopy-static loopy-library
    OPTIONS
        BuildTestBinary=OFF
        BUILD_TESTING=OFF
        LOOPY_BUILD_EXAMPLES=OFF
    EXCLUDE_FROM_ALL
)

# ring - Lock-free ring buffer (header-only)
deps_add(ring
    GIT https://github.com/mattsta/ring.git
    TAG main
    OPTIONS
        BuildTestBinary=OFF
        BUILD_TESTING=OFF
    EXCLUDE_FROM_ALL
)
