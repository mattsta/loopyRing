# loopyRing

Build blazing-fast multi-stage concurrent processing pipelines in C. Process millions of distributed events per second with lock-free ring buffers and automatic work distribution.

## Why loopyRing?

**The Problem:** You need to process events through multiple stages and you want them to even overlap concurrently (parse → validate → execute → respond). Traditional approaches have trade-offs:

| Approach                   | Problem                                   |
| -------------------------- | ----------------------------------------- |
| Thread pool + mutex queue  | Lock contention kills throughput at scale |
| One thread per connection  | Doesn't scale past ~10K connections       |

**loopyRing's Solution:** Lock-free ring buffers with multi-level pipelines.

```
60+ million ops/sec    ~10 ns/op latency    Zero lock contention
```

### When to Use loopyRing

- Processing 100K+ events/second on multi-core systems
- Multi-stage pipelines (network servers, log aggregation, media processing)
- Latency-sensitive applications requiring predictable performance
- Systems where lock contention is a measured bottleneck

### When NOT to Use loopyRing

- Single-threaded applications
- Tasks taking >100ms each (pipeline overhead irrelevant)
- Simple request/response with <10K ops/sec
- When you need the simplicity of a basic thread pool

## Quick Start

Here's a complete, working example - a producer sending numbers to workers who print them:

```c
#include "loopyRing.h"
#include <stdio.h>

// Worker function: receives entries and processes them
void worker(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    int *number = entry->content.data;
    printf("[Worker %u] Got number: %d\n", stage->instanceId, *number);

    // Tell loopyRing we're done with this entry
    next->mode = LOOPY_RING_NEXT_NONE;
}

// Producer function: generates work and sends to workers
void producer(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    (void)entry;

    // Send 5 numbers to the workers
    for (int i = 1; i <= 5; i++) {
        static int numbers[5];
        numbers[i-1] = i * 10;

        loopyRingEntry e = {.content.data = &numbers[i-1]};
        loopyRingPublishEntryLevelWideNotifyAll(stage, &e, 1);  // Send to level 1
    }

    loopyRingStageHaltComply(stage);  // Producer is done
    next->mode = LOOPY_RING_NEXT_NONE;
}

int main(void) {
    loopyRing lr = {0};

    // Level 0: One producer
    loopyRingLevelDesc producer_desc = {
        .name = "Producer",
        .level = 0,              // First level in pipeline
        .fn = producer,          // Function to run
        .instances = 1,          // One producer thread
        .entries = 64,           // Ring buffer size
        .consumers = 1,          // How many levels read from this
        .barriers = 1,           // Processing phases (usually 1)
    };

    // Level 1: Two workers (will compete for work)
    loopyRingLevelDesc worker_desc = {
        .name = "Worker",
        .level = 1,              // Second level in pipeline
        .fn = worker,
        .instances = 2,          // Two worker threads
        .entries = 64,
        .consumers = 1,
        .barriers = 1,
        .acquireLock = true,     // Enable work stealing
    };

    // Initialize both levels
    loopyRingLevelInitFromDesc(&lr, &producer_desc);
    loopyRingLevelInitFromDesc(&lr, &worker_desc);

    // Connect the topology: each level reads from its own ring
    loopyRingLevelAttachInputSelf(&lr, 0, 0, 0, 0);
    loopyRingLevelAttachInputSelf(&lr, 1, 0, 0, 0);

    // Start the pipeline (blocks until all levels halt)
    loopyRingStart(&lr);

    // Cleanup
    loopyRingDeinit(&lr);
    loopyRingFree(&lr);
    return 0;
}
```

**Output:**

```
[Worker 0] Got number: 10
[Worker 1] Got number: 20
[Worker 0] Got number: 30
[Worker 1] Got number: 40
[Worker 0] Got number: 50
```

## Core Concepts

Think of loopyRing like a **factory assembly line**:

```
Level 0 (Receive)      Level 1 (Process)      Level 2 (Ship)
+-------------+        +---------------+      +------------+
| Mailroom    | -----> | Worker A      | ---> | Shipping   |
|             |        | Worker B      |      |            |
|             |        | Worker C      |      |            |
+-------------+        +---------------+      +------------+
     ^                        ^                     ^
   1 worker              3 workers              1 worker
```

### Levels

Pipeline stages. Each level has a specific job and its own worker pool.

### Stages

Individual workers within a level. Multiple stages = parallel processing.

### Ring Buffers

Lock-free circular queues connecting levels. Fast because no locks.

### Work Stealing

When enabled (`acquireLock = true`), workers compete for entries. First to grab it wins. Great for uneven workloads.

For comprehensive documentation, see [ARCHITECTURE.md](ARCHITECTURE.md).

## Building

```bash
mkdir build && cd build
cmake ..
make
```

### Requirements

- CMake 3.10+
- git in path (to auto-fetch deps if you aren't manually placing them)
- C11-compatible compiler (GCC 4.9+, Clang 3.3+)
- POSIX threads

### Build Options

| Option                       | Default | Description                           |
| ---------------------------- | ------- | ------------------------------------- |
| `LOOPYRING_BUILD_TESTS`      | ON      | Build test binaries                   |
| `LOOPYRING_BUILD_BENCHMARKS` | ON      | Build benchmark binary                |
| `LOOPYRING_BUILD_FUZZ`       | OFF     | Build fuzzing binary (requires Clang) |
| `LOOPYRING_BUILD_EXAMPLES`   | ON      | Build example programs                |
| `LOOPYRING_SANITIZERS`       | OFF     | Enable AddressSanitizer and UBSan     |

## Running Tests

```bash
cd build
ctest --verbose

# Run by category
ctest -L unit        # Unit tests only
ctest -L integration # Integration tests only
ctest -L benchmark   # Benchmarks only
```

## Examples

Start with `simple_pipeline`, then progress to more complex examples:

| Example           | Complexity   | What You'll Learn                                   |
| ----------------- | ------------ | --------------------------------------------------- |
| `simple_pipeline` | Beginner     | Basic levels, work stealing, shutdown               |
| `log_aggregator`  | Intermediate | Multi-threaded producers, loopyRingSingle API       |
| `echo_server`     | Advanced     | Network I/O, loopyLoop integration, client handling |

```bash
cd build
./examples/simple_pipeline    # Start here
./examples/log_aggregator     # Then this
./examples/echo_server        # Then try: nc localhost 8080
```

See [examples/README.md](examples/README.md) for detailed walkthroughs.

## Performance

| Metric     | Value                         |
| ---------- | ----------------------------- |
| Throughput | 60+ million ops/sec           |
| Latency    | ~10-15 ns/op                  |
| Entry size | 64 bytes (cache-line aligned) |

### Comparison

| Feature       | loopyRing      | Thread pool + mutex | Go channels |
| ------------- | -------------- | ------------------- | ----------- |
| Lock-free     | Yes            | No                  | No          |
| Latency       | ~10 ns/op      | ~1000 ns/op         | ~100 ns/op  |
| Backpressure  | Overflow queue | Blocking            | Blocking    |
| Work stealing | Built-in       | Manual              | N/A         |

## Platform Support

| Platform  | Status    | Notes                               |
| --------- | --------- | ----------------------------------- |
| Linux     | Full      | eventfd for efficient notifications |
| macOS     | Full      | pipe-based notifications            |
| FreeBSD   | Full      | kqueue support                      |
| Other BSD | Supported | Generic implementation              |

## Dependencies

All dependencies are included and built automatically:

- **ring** - Lock-free ring buffer implementation
- **loopy** - Event loop framework
- **datakit** - Core data structures
- **ck** - Concurrency primitives

## Contributing

1. All tests pass: `ctest --verbose`
2. Follow existing code style
3. Include tests for new features

## Learn More

- [ARCHITECTURE.md](ARCHITECTURE.md) - Deep dive into internals, API reference, advanced patterns
- [examples/](examples/) - Runnable example programs with explanations
