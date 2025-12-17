# loopyRing Examples

Runnable example programs demonstrating loopyRing usage patterns, ordered by complexity.

## Building Examples

From the project root:

```bash
mkdir build && cd build
cmake -DLOOPYRING_BUILD_EXAMPLES=ON ..
make
```

Examples will be built in `build/examples/`.

## Learning Path

Start with the simplest example and progress to more complex ones:

| #   | Example                | Complexity   | What You'll Learn                             |
| --- | ---------------------- | ------------ | --------------------------------------------- |
| 1   | `simple_pipeline`      | Beginner     | Basic 2-level pipeline, work stealing         |
| 2   | `three_stage_pipeline` | Beginner+    | 3-level data flow, shutdown propagation       |
| 3   | `log_aggregator`       | Intermediate | loopyRingSingle API, multi-threaded producers |
| 4   | `echo_server`          | Advanced     | Network I/O, loopyLoop integration            |

---

## Examples

### 1. simple_pipeline (Start Here)

**Minimal example demonstrating core concepts.**

```bash
./build/examples/simple_pipeline
```

A 2-level pipeline:

- **Level 0**: Single producer generating work items
- **Level 1**: Multiple consumers with work stealing

**Key concepts:**

- Level configuration with `loopyRingLevelDesc`
- Topology setup with `loopyRingLevelAttachInputSelf()`
- Publishing with `loopyRingPublishEntryLevelWideNotifyAll()`
- Work stealing with `acquireLock = true`

### 2. three_stage_pipeline

**3-level pipeline showing complete data flow.**

```bash
./build/examples/three_stage_pipeline
```

A 3-level pipeline:

- **Level 0 (Generator)**: Produces data items
- **Level 1 (Processors)**: Multiple workers transform data
- **Level 2 (Aggregator)**: Collects and reports results

**Key concepts:**

- Multi-level data flow
- Publishing between levels with `loopyRingPublishEntrySelfNotifyLevel()`
- Shutdown propagation from producer to consumer
- Work distribution across processors

### 3. log_aggregator

**Multi-threaded log aggregation using loopyRingSingle.**

```bash
./build/examples/log_aggregator
```

Demonstrates the simplified single-consumer API:

- Multiple producer threads generating logs
- Single consumer thread aggregating output
- Lock-free communication via ring buffer

**Key concepts:**

- `loopyRingSingleInit()` - Single-ring initialization
- `loopyRingSinglePublishNotify()` - Publishing from any thread
- `loopyRingSingleStart()` - Consumer processing loop
- Multi-threaded producer/consumer pattern

### 4. echo_server

**TCP echo server with multi-level pipeline.**

```bash
./build/examples/echo_server

# In another terminal:
nc localhost 8080
```

A network server:

- **Level 0 (Listener)**: Accepts connections, distributes to workers
- **Level 1 (Workers)**: Handle client I/O with work stealing

**Key concepts:**

- Integration with `loopyLoop` event loop
- `loopyRegisterRead()` for socket I/O
- CPU pinning with `pinToCPU = true`
- Graceful client connection handling

---

## API Quick Reference

### Multi-Level Pipeline (loopyRing)

```c
loopyRing lr = {0};

// Configure a level
loopyRingLevelDesc ld = {
    .name = "Workers",
    .level = 1,
    .fn = process_fn,
    .instances = 4,          // 4 worker threads
    .consumers = 1,
    .barriers = 1,
    .entries = 1024,
    .acquireLock = true,     // Enable work stealing
    .allowOverflow = true    // Prevent deadlock on self-publish
};

loopyRingLevelInitFromDesc(&lr, &ld);
loopyRingLevelAttachInputSelf(&lr, 1, 0, 0, 0);
loopyRingStart(&lr);  // Blocks until shutdown
```

### Single-Consumer Ring (loopyRingSingle)

```c
loopyRingSingle lrs = {{0}};

loopyRingSingleInit(&lrs, "MyRing", process_fn, 256);
loopyRingSingleStart(&lrs);  // Blocks until stopped

// From any thread:
loopyRingEntry entry = {.content.data = my_data};
loopyRingSinglePublishNotify(&lrs, &entry);
```

### Publishing Functions

| Function                                    | Use Case                               |
| ------------------------------------------- | -------------------------------------- |
| `loopyRingPublishEntrySelfNotifyLevel()`    | Work stealing - let any worker grab it |
| `loopyRingPublishEntrySingleNotifySingle()` | Route to specific worker               |
| `loopyRingPublishEntryLevelWideNotifyAll()` | Broadcast to all workers               |

See [ARCHITECTURE.md](../ARCHITECTURE.md#choosing-the-right-publish-function) for the complete decision tree.

---

## Further Reading

- [../ARCHITECTURE.md](../ARCHITECTURE.md) - Deep dive into internals, API reference, common mistakes
- [../README.md](../README.md) - Project overview and build instructions
