# loopyRing Examples
cmake_minimum_required(VERSION 3.10)

# Simple pipeline example (minimal, beginner-friendly)
add_executable(simple_pipeline simple_pipeline.c)
target_link_libraries(simple_pipeline loopyRing-static datakit-static loopy-static)

# Three-stage pipeline example (generator → processor → aggregator)
add_executable(three_stage_pipeline three_stage_pipeline.c)
target_link_libraries(three_stage_pipeline loopyRing-static datakit-static loopy-static)

# Echo server example (multi-level with work stealing)
# Named loopyring_echo_server to avoid collision with loopy's echo_server example
add_executable(loopyring_echo_server echo_server.c)
target_link_libraries(loopyring_echo_server loopyRing-static datakit-static loopy-static)

# Log aggregator example (multi-threaded with loopyRingSingle)
add_executable(log_aggregator log_aggregator.c)
target_link_libraries(log_aggregator loopyRing-static datakit-static loopy-static)
