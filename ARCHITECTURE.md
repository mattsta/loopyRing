# loopyRing Architecture Guide

A high-performance, lock-free ring buffer event processing framework for building scalable multi-threaded and multi-process system services.

## Table of Contents

1. [Overview](#overview)
2. [Core Concepts](#core-concepts)
3. [Architecture](#architecture)
4. [Data Structures](#data-structures)
5. [Performance Optimizations](#performance-optimizations)
6. [Use Cases](#use-cases)
7. [Real-World Examples](#real-world-examples)
8. [API Reference](#api-reference)
9. [Best Practices](#best-practices)

---

## Overview

loopyRing is a high-throughput event processing pipeline framework that combines:

- **Lock-free ring buffers** for zero-contention data passing between threads
- **Multi-level pipeline architecture** for staged processing
- **Work stealing / load balancing** across worker instances
- **CPU pinning** for NUMA-aware performance
- **Overflow queues** for backpressure handling without blocking
- **C11 atomic operations** for portable, well-defined memory ordering

### Key Design Goals

1. **Maximize throughput** - Minimize contention between producers and consumers
2. **Minimize latency** - Direct memory access, no syscalls in hot path
3. **Scalable parallelism** - Add workers without code changes
4. **Graceful degradation** - Overflow queues prevent deadlocks under load
5. **Platform portability** - Works on Linux, macOS, BSD with platform-specific optimizations

---

## Core Concepts

We'll build your understanding piece by piece, starting with the simplest concept and adding complexity gradually.

### 1. Ring Buffers (The Foundation)

At its core, loopyRing is built on **ring buffers** - circular queues that allow producers and consumers to communicate without locks.

```
Think of it like a circular conveyor belt:

     Producer writes here
            ↓
    ┌───┬───┬───┬───┬───┬───┬───┬───┐
    │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │  ← 8 slots in a circle
    └───┴───┴───┴───┴───┴───┴───┴───┘
                        ↑
              Consumer reads here
```

**Why ring buffers?** Traditional queues use locks for thread safety, which causes contention under high load. Ring buffers use atomic operations instead - no locks, no waiting.

Key properties:

- **Fixed capacity** (power of 2 recommended for fast modulo)
- **Lock-free** via C11 atomic operations
- **Multiple producers** can write simultaneously
- **Multiple consumers** can each track their own read position

### 2. Levels (Processing Stages)

A **level** is a stage in your processing pipeline - like stations on an assembly line.

```
Level 0 (Receive)      Level 1 (Process)      Level 2 (Output)
┌─────────────┐        ┌─────────────┐        ┌─────────────┐
│  Mailroom   │ ────▶  │  Workers    │ ────▶  │  Shipping   │
│             │        │             │        │             │
└─────────────┘        └─────────────┘        └─────────────┘
```

Each level:

- Has one job (parse, validate, process, output, etc.)
- Has its own ring buffer for receiving work
- Runs the same processing function on every entry

**Levels are numbered from 0.** Level 0 is usually the entry point (accepting connections, receiving messages). Higher levels do subsequent processing.

### 3. Stages (Parallel Workers)

A **stage** is a single worker within a level. Multiple stages = parallel processing.

```
Level 1 with 3 stages (workers):

            ┌──────────────┐
            │  Worker 0    │  ← Stage 0
            │  (thread 1)  │
            ├──────────────┤
Entry ────▶ │  Worker 1    │  ← Stage 1    ────▶ Output
            │  (thread 2)  │
            ├──────────────┤
            │  Worker 2    │  ← Stage 2
            │  (thread 3)  │
            └──────────────┘
```

Each stage has:

- Its own **thread** (true parallelism)
- Its own **event loop** (`loopyLoop`) for I/O
- Its own **ring buffer** (`selfRing`) for receiving work
- A unique **instanceId** (0, 1, 2...)

**Adding more stages = adding more workers.** Just change `instances: 2` to `instances: 8` and you get 8 parallel workers, no code changes needed.

### 4. Work Stealing

When `acquireLock = true`, stages in a level **compete** for entries rather than each getting their own.

```
Without work stealing:              With work stealing:
Entry 1 → Worker 0                  Entry 1 → First worker to grab it
Entry 2 → Worker 1                  Entry 2 → First worker to grab it
Entry 3 → Worker 0                  ...
Entry 4 → Worker 1

Fixed assignment.                   Dynamic load balancing.
Fast worker waits.                  Fast workers take more work.
```

Use work stealing when:

- Tasks have **variable execution time**
- You want **automatic load balancing**
- Workers might process at different speeds

### 5. Barriers (Multi-Phase Processing)

**Barriers** let multiple processing phases share a single ring buffer. This is an advanced feature - skip this on first reading.

Think of barriers like assembly line checkpoints:

```
┌─────────────────────────────────────────────────────────┐
│                    Ring Buffer                          │
│  ┌─────┬─────┬─────┬─────┬─────┬─────┬─────┬─────┐      │
│  │  E0 │  E1 │  E2 │  E3 │  E4 │  E5 │  E6 │  E7 │      │
│  └─────┴─────┴─────┴─────┴─────┴─────┴─────┴─────┘      │
│         ▲                 ▲                             │
│         │                 │                             │
│    Barrier 0         Barrier 1                          │
│   (Phase 1 done)    (Phase 2 done)                      │
└─────────────────────────────────────────────────────────┘
```

**Without barriers**: Entry arrives → Process → Done. One phase.

**With barriers**: Entry arrives → Phase 1 processes → Barrier 0 committed → Phase 2 processes → Barrier 1 committed → Done.

Barriers are useful when:

- Multiple consumers need to process the **same entry** in sequence
- You want to reuse ring buffer memory across phases
- You're building request/response patterns (parse → execute → reply)

**Most applications don't need barriers.** Use `.barriers = 1` (the default) unless you have a specific multi-phase requirement.

### 6. Topology (Connecting Levels)

The **topology** defines how data flows between levels. There are two main patterns:

**Self attachment** (`loopyRingLevelAttachInputSelf`):

- Stages read from their own ring buffer
- External code publishes directly to the stage
- Use for: entry points, stages receiving external work

**Level-wide attachment** (`loopyRingLevelAttachInputLevelWide`):

- All stages in level N read from all stages in level M
- Work flows automatically between levels
- Use for: connecting internal pipeline stages

```
Self attachment:                    Level-wide attachment:

External ──▶ [Level 0]              [Level 0] ──┬──▶ [Level 1 Stage 0]
                                                ├──▶ [Level 1 Stage 1]
Stage reads its own ring.                       └──▶ [Level 1 Stage 2]

                                    All Level 1 stages can read from Level 0.
```

### Putting It Together

Here's how the concepts combine in a typical 2-level pipeline:

```
┌─────────────────────────────────────────────────────────────────────┐
│                         loopyRing Pipeline                          │
│                                                                     │
│  Level 0 (1 stage)                 Level 1 (3 stages)               │
│  ┌─────────────────┐               ┌─────────────────┐              │
│  │   Producer      │               │ Worker 0        │              │
│  │   ┌─────────┐   │   publish     │ ┌─────────┐    │               │
│  │   │ selfRing│───┼──────────────▶│ │ selfRing│    │               │
│  │   └─────────┘   │               │ └─────────┘    │               │
│  │                 │               ├─────────────────┤              │
│  │  (ring buffer)  │               │ Worker 1        │              │
│  │                 │               │ ┌─────────┐    │               │
│  └─────────────────┘               │ │ selfRing│    │  (work        │
│                                    │ └─────────┘    │   stealing)   │
│                                    ├─────────────────┤              │
│                                    │ Worker 2        │              │
│                                    │ ┌─────────┐    │               │
│                                    │ │ selfRing│    │               │
│                                    └─────────────────┘              │
└─────────────────────────────────────────────────────────────────────┘
```

1. **Producer** (Level 0, 1 stage) generates work
2. **Workers** (Level 1, 3 stages) process in parallel with work stealing
3. Each stage has its own **ring buffer** and **thread**
4. Work flows via **publish** functions

---

## Deep Dive: Barriers

Most applications use `.barriers = 1` and never think about barriers again. This section is for advanced use cases where you need multi-phase processing within a single ring.

### When to Use Barriers

**Use separate levels (not barriers) when:**

- Each phase needs different numbers of workers
- Phases are CPU-bound and benefit from parallelism
- Memory pressure isn't a concern

**Use barriers when:**

- Memory efficiency matters (reuse ring slots across phases)
- You need strict ordering guarantees
- Building request/response patterns where the same entry must be processed multiple times

### How Barriers Work

A barrier is a checkpoint in the ring buffer. Entries are committed to barriers, and consumers can only read entries that have reached their barrier.

```
Entry lifecycle with 2 barriers:

                    Barrier 0              Barrier 1
                        ↓                      ↓
    [Entry] ────▶ [Phase 1 done] ────▶ [Phase 2 done] ────▶ [Slot freed]
        │              │                     │
        │              │                     └── Consumer 1 reads from barrier 1
        │              └── Consumer 0 reads from barrier 0
        └── Producer writes and commits to barrier 0
```

### Barrier Configuration

```c
loopyRingLevelDesc ld = {
    .barriers = 2,           // Two phases in this ring
    .consumers = 2,          // One consumer per barrier
    // ...
};

// Attach topology with barrier routing:
loopyRingLevelAttachInputSelf(&lr, level,
    0,    // barrier: read from barrier 0
    1,    // barrierNext: after processing, commit to barrier 1
    1);   // levelNext: notify level 1 after commit
```

### Next Mode: LOOPY_RING_NEXT_BARRIER

When your processing function finishes a phase, use:

```c
void phase1_processor(loopyRingStage *stage, loopyRingEntry *entry,
                      loopyRingNext *next) {
    // Process entry for phase 1...

    // Commit to next barrier and notify next level
    next->mode = LOOPY_RING_NEXT_BARRIER;
}
```

This commits the entry to `barrierNext` and notifies `levelNext` (as configured in topology).

---

## Choosing the Right Publish Function

loopyRing provides several publish functions. Use this decision tree to pick the right one:

```
What do you want to publish to?
│
├─▶ My own stage's ring (self)
│   │
│   └─▶ Who should be notified?
│       │
│       ├─▶ Entire level ──▶ loopyRingPublishEntrySelfNotifyLevel()
│       │                     "Write to self, wake all workers in level"
│       │
│       └─▶ Specific stage ──▶ loopyRingPublishEntrySelfNotifySingle()
│                              "Write to self, wake one specific worker"
│
├─▶ A specific stage [level][instance]
│   │
│   └─▶ Who should be notified?
│       │
│       ├─▶ Same stage ──▶ loopyRingPublishEntrySingleNotifySingle()
│       │                  "Write to specific worker, wake that worker"
│       │
│       └─▶ Entire level ──▶ loopyRingPublishEntrySingleNotifyLevel()
│                            "Write to specific worker, wake all in level"
│
└─▶ ALL stages in a level (broadcast)
    │
    └─▶ loopyRingPublishEntryLevelWideNotifyAll()
        "Write to everyone in level, wake everyone"
```

### Quick Reference Table

| Function                | Writes To      | Notifies     | Use Case                             |
| ----------------------- | -------------- | ------------ | ------------------------------------ |
| `...SelfNotifyLevel`    | Self ring      | All in level | Work stealing - let anyone grab it   |
| `...SelfNotifySingle`   | Self ring      | One stage    | Direct routing to specific worker    |
| `...SingleNotifySingle` | Specific stage | Same stage   | Affinity - route by client ID, etc.  |
| `...SingleNotifyLevel`  | Specific stage | All in level | Write to one, wake all (rare)        |
| `...LevelWideNotifyAll` | All stages     | All stages   | Broadcast - every worker gets a copy |

### Common Patterns

**Work stealing (most common):**

```c
// Publish to self, let any worker grab it
loopyRingPublishEntrySelfNotifyLevel(stage, &entry, LOOPY_RING_LEVEL_1);
```

**Client affinity (route by client ID):**

```c
// Route to specific worker based on client ID
uint32_t worker = client_id % num_workers;
loopyRingPublishEntrySingleNotifySingle(stage, &entry, LOOPY_RING_LEVEL_1, worker);
```

**Broadcast (everyone processes same entry):**

```c
// Send to all workers (e.g., config update)
loopyRingPublishEntryLevelWideNotifyAll(stage, &entry, LOOPY_RING_LEVEL_1);
```

---

## Common Mistakes

### 1. Forgetting to Set next->mode

**Wrong:**

```c
void processor(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    process(entry);
    // Oops! next->mode not set - defaults to 0 (NONE), which is fine
    // But if you wanted to forward, you forgot!
}
```

**Right:**

```c
void processor(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    process(entry);
    next->mode = LOOPY_RING_NEXT_NONE;  // Explicit: we're done with this entry
}
```

### 2. Self-Publishing Deadlock

**Wrong:**

```c
loopyRingLevelDesc ld = {
    .allowOverflow = false,  // Default
    // ...
};

void processor(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    // If ring is full, this blocks forever!
    loopyRingPublishEntrySelfNotifyLevel(stage, &newEntry, stage->level);
}
```

**Right:**

```c
loopyRingLevelDesc ld = {
    .allowOverflow = true,   // Prevents deadlock
    .consumers = 1,          // Required for overflow queue
    // ...
};
```

### 3. Using Level 0 Like Other Levels

**Wrong:**

```c
// Level 0 fn waiting for notifications like other levels
void level0_fn(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    if (!entry) return;  // Nothing to do?
    process(entry);
}
```

**Right:**

```c
// Level 0 runs its own event loop - it's the entry point
void level0_fn(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    (void)entry; (void)next;  // These are NULL for level 0

    // Set up your own event sources
    int serverFd = create_server_socket();
    loopyRegisterRead(&stage->loop, serverFd, accept_callback, stage);

    // Run event loop (blocks until shutdown)
    loopyMain(&stage->loop);
}
```

### 4. Wrong Work Stealing Setup

**Wrong:**

```c
loopyRingLevelDesc ld = {
    .acquireLock = true,   // Work stealing enabled
    .instances = 1,        // But only one worker! No one to steal from
};
```

Work stealing only makes sense with multiple instances.

### 5. Forgetting Shutdown Propagation

**Wrong:**

```c
void processor(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    if (entry->shutdown) {
        loopyRingStageHaltComply(stage);  // Halt immediately
        return;
    }
    // ...
}
```

**Right:**

```c
void processor(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    if (entry->shutdown) {
        // Only halt if parent level is done (prevents dropping queued work)
        if (loopyRingStageCanHalt(stage)) {
            loopyRingStageHaltComply(stage);
        }
        return;
    }
    // ...
}
```

### 6. Shutdown with Work Stealing

**Wrong:**

```c
// Producer sends shutdown to its data ring
loopyRingEntry shutdown = {.shutdown = true};
loopyRingPublishEntrySelfNotifyLevel(stage, &shutdown, LOOPY_RING_LEVEL_1);
// Problem: With work stealing, ONE fast worker grabs this, others never see it!
```

**Right:**

```c
// Broadcast shutdown to EACH worker's selfRing (bypasses work stealing)
loopyRingEntry shutdown = {.shutdown = true};
loopyRingPublishEntryLevelWideNotifyAll(stage, &shutdown, LOOPY_RING_LEVEL_1);

// Workers need dual attachment to receive both data and shutdown:
loopyRingLevelAttachInputLevelWide(&lr, 1, 0, 0, 0, 0);  // Data (work stealing)
loopyRingLevelAttachInputSelf(&lr, 1, 0, 0, 0);          // Shutdown signals
```

Work items compete via work stealing; shutdown messages go directly to each worker's selfRing.

### 7. Duplicate Processing with Self-Publishing

**Wrong:**

```c
// Processor reads from both Level 0 AND self
loopyRingLevelAttachInputLevelWide(&lr, 1, 0, 0, 0, 0);
loopyRingLevelAttachInputSelf(&lr, 1, 0, 0, 0);

void processor(...) {
    process(item);
    // Publish to self, then forward to Level 2
    loopyRingEntry e = {.content.data = item};
    loopyRingPublishEntrySelfNotifyLevel(stage, &e, LOOPY_RING_LEVEL_2);
    // BUG: We read from self, so we'll re-process this item!
}
```

**Right:**

```c
void processor(...) {
    process(item);
    // Publish DIRECTLY to Level 2's ring (not to self)
    loopyRingEntry e = {.content.data = item};
    loopyRingPublishEntrySingleNotifySingle(stage, &e, LOOPY_RING_LEVEL_2, 0);
}
```

If you attach to self for shutdown signals, don't also publish data to self—you'll re-read it.

### 8. Miscounting Consumers

**Wrong:**

```c
loopyRingLevelDesc ld0 = {
    .consumers = 1,  // Only one consumer slot
    // ...
};

// But then 3 workers in Level 1 all read from Level 0!
loopyRingLevelAttachInputLevelWide(&lr, 1, 0, 0, 0, 0);  // All 3 workers attach
// Ring only has 1 consumer slot → undefined behavior
```

**Right:**

```c
loopyRingLevelDesc ld0 = {
    .consumers = NUM_WORKERS,  // Must accommodate ALL LevelWide readers
    // ...
};
```

The `consumers` count must equal the total number of stages that will read from this ring.

### 9. allowOverflow with Multiple Consumers

**Wrong:**

```c
loopyRingLevelDesc ld = {
    .allowOverflow = true,
    .consumers = 2,  // ASSERTION FAILURE!
};
```

**Right:**

```c
loopyRingLevelDesc ld = {
    .allowOverflow = true,
    .consumers = 1,  // Overflow queue requires single consumer
};
```

The overflow queue is single-consumer only. For multiple consumers, use work stealing instead.

### 10. Double Cleanup

**Wrong:**

```c
loopyRingStart(&lr);       // Blocks until all stages halt
loopyRingDeinit(&lr);      // SIGABRT: double free!
```

**Right:**

```c
loopyRingStart(&lr);       // Blocks until all stages halt
// loopyRingStart() calls loopyRingDeinit() internally - don't call again
```

---

## Architecture

### Threading Model

```
                                    ┌──────────────────────┐
                                    │     Main Thread      │
                                    │  (loopyRingStart)    │
                                    └──────────┬───────────┘
                                               │
                    ┌──────────────────────────┼──────────────────────────┐
                    │                          │                          │
           ┌────────▼────────┐        ┌────────▼────────┐        ┌────────▼────────┐
           │   Level 0       │        │   Level 1       │        │   Level 2       │
           │   Thread 0      │        │   Thread 0      │        │   Thread 0      │
           │                 │        │   Thread 1      │        │   Thread 1      │
           │ ┌─────────────┐ │        │ ┌─────────────┐ │        │ ┌─────────────┐ │
           │ │ Event Loop  │ │        │ │ Event Loop  │ │        │ │ Event Loop  │ │
           │ │ (loopyLoop) │ │        │ │ (loopyLoop) │ │        │ │ (loopyLoop) │ │
           │ └─────────────┘ │        │ └─────────────┘ │        │ └─────────────┘ │
           │ ┌─────────────┐ │        │ ┌─────────────┐ │        │ ┌─────────────┐ │
           │ │  Self Ring  │ │        │ │  Self Ring  │ │        │ │  Self Ring  │ │
           │ │  (buffer)   │ │        │ │  (buffer)   │ │        │ │  (buffer)   │ │
           │ └─────────────┘ │        │ └─────────────┘ │        │ └─────────────┘ │
           └─────────────────┘        └─────────────────┘        └─────────────────┘
```

### Notification Mechanism

Workers sleep on file descriptors (pipes or eventfd on Linux) and wake when:

1. **Per-stage notification**: Direct pipe write to specific stage
2. **Level-wide notification**: Single write wakes all stages in level

```c
// Notify single stage
pushNotification(stage);           // Writes 1 byte to stage->pipe.writeFd

// Notify entire level
pushNotificationLevel(&lr->level[targetLevel]);  // Wakes all workers
```

### Data Flow

```
Producer                    Ring Buffer                    Consumer
────────                    ───────────                    ────────
    │                                                         │
    │  1. Get next slot     ┌─────────────────────┐           │
    ├─────────────────────▶ │ ringPublisherMulti- │           │
    │                       │ EntryGetNext()      │           │
    │                       └─────────────────────┘           │
    │                                                         │
    │  2. Write entry       ┌─────────────────────┐           │
    ├─────────────────────▶ │ entry->content = x  │           │
    │                       └─────────────────────┘           │
    │                                                         │
    │  3. Commit to barrier ┌─────────────────────┐           │
    ├─────────────────────▶ │ ringPublisherMulti- │           │
    │                       │ EntryCommit()       │           │
    │                       └─────────────────────┘           │
    │                                                         │
    │  4. Notify consumer   ┌─────────────────────┐           │
    ├─────────────────────▶ │ write(pipe, 1)      │──────────▶│
    │                       └─────────────────────┘           │
    │                                                         │
    │                                          5. Wake & read │
    │                       ┌─────────────────────┐◀──────────┤
    │                       │ ringConsumerBarrier │           │
    │                       │ GetNext()           │           │
    │                       └─────────────────────┘           │
    │                                                         │
    │                                          6. Process     │
    │                       ┌─────────────────────┐◀──────────┤
    │                       │ processFn(entry)    │           │
    │                       └─────────────────────┘           │
    │                                                         │
    │                                          7. Release     │
    │                       ┌─────────────────────┐◀──────────┤
    │                       │ ringConsumerBarrier │           │
    │                       │ ReleaseEntry()      │           │
    │                       └─────────────────────┘           │
```

---

## Data Structures

### loopyRingEntry (64 bytes, cache-line aligned)

```c
typedef struct loopyRingEntry {
    union {
        void *data;      // Generic data pointer
        int32_t fd;      // File descriptor for I/O operations
    } content;

    uint64_t isComplete;           // Completion flag
    _Atomic uint64_t exclusiveLock; // CAS lock for work stealing
    uint64_t shutdown;             // Shutdown signal
    uint64_t serverId;             // Routing/affinity hint
    uint64_t flags;                // User-defined flags

    struct {
        struct loopyRingEntry *stqe_next;  // Overflow queue linkage
    } overflowQueueNext;
} loopyRingEntry;
```

### loopyRingStage

```c
typedef struct loopyRingStage {
    struct loopyRing *lr;          // Parent ring
    const char *name;              // Debug name
    pthread_t thread;              // Worker thread
    loopyRingLevel level;          // Level index
    uint32_t instanceId;           // Instance within level

    _Atomic uint64_t overflows;    // Overflow counter (stats)

    struct {
        ring *r;                   // Self ring buffer
        bool singleConsumerOnly;   // Enable overflow queue
    } selfRing;

    loopyRingStageInputRing_ *inputRing;  // Array of input rings
    size_t inputRingsCountCurrent;
    size_t inputRingsCountTotal;

    loopyLoop loop;                // Event loop

    struct {
        int writeFd;               // Notification write end
        int readFd;                // Notification read end
    } pipe;

    // ...
} loopyRingStage;
```

### loopyRingLevelDesc (Configuration)

```c
typedef struct loopyRingLevelDesc {
    const char *name;              // Level name
    size_t level;                  // Level index
    size_t instances;              // Worker count
    loopyRingProcessFn *fn;        // Processing function
    size_t consumers;              // Consumer slots per ring
    size_t barriers;               // Barrier count per ring
    size_t entries;                // Ring capacity

    struct {
        loopyRingCronFn *fn;       // Periodic callback
        double hz;                 // Frequency in Hz
    } cron;

    bool acquireLock;              // Enable work stealing
    bool pinToCPU;                 // Enable CPU affinity
    bool allowOverflow;            // Enable overflow queue
} loopyRingLevelDesc;
```

---

## Performance Optimizations

### 1. Lock-Free Ring Buffer

The ring buffer uses atomic operations for thread-safe access without locks:

```c
// Producer: Atomic cursor advancement
while (!ringPublisherMultiEntryGetNext(ring, &cursor)) {
    // Ring full - backpressure or overflow
}

// Consumer: Atomic position tracking
if (ringConsumerBarrierGetNext(ring, &limit, barrier)) {
    // Process entries from cursor to limit
}
```

### 2. Cache Line Optimization

- Entry size: 64 bytes (single cache line)
- Ring metadata aligned to cache lines
- Avoids false sharing between producers/consumers

```c
_Static_assert(sizeof(loopyRingEntry) <= 64,
               "loopyRingEntry is a weird size?");
```

### 3. Prefetching

Prefetch next entry while processing current:

```c
for (; n <= cursorUpperLimit; n++) {
    ringEntryContainer *entry = ringEntryWrite(r, n);

    // Prefetch next entry into L1 cache
    if (LIKELY(n + 1 <= cursorUpperLimit)) {
        ringEntryContainer *nextEntry = ringEntryWrite(r, n + 1);
        PREFETCH_READ(nextEntry);
    }

    processRingEntry(stage, entry, ...);
}
```

### 4. Branch Prediction Hints

```c
#define LIKELY(x)   __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)

if (LIKELY(n + 1 <= cursorUpperLimit)) {
    // Fast path - more entries to process
}
```

### 5. CPU Pinning (NUMA Awareness)

```c
// Pin workers to physical cores, avoiding SMT siblings initially
loopyRingLevelDesc ld = {
    .pinToCPU = true,
    // ...
};

// Algorithm: Walk cores by 2, use odd cores after exhausting evens
// Core 0 → Core 2 → Core 4 → ... → Core 1 → Core 3 → ...
```

### 6. Event Coalescing

Multiple notifications coalesce into single wakeup:

```c
// Producer writes multiple entries, single notify
for (int i = 0; i < batch_size; i++) {
    publishEntry(stage, &entries[i]);
}
pushNotification(stage);  // Single wakeup
```

### 7. Overflow Queue (Backpressure Handling)

When ring is full, entries go to overflow queue instead of blocking:

```c
if (LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER) {
    if (!ringPublisherMultiEntryGetNext(ring, &cursor)) {
        // Ring full - use overflow queue
        addOverflow(stage->selfRing.singleConsumerOnly, stage, entry);
        return true;  // Non-blocking!
    }
}
```

### 8. Level-Wide Notifications

Single syscall wakes entire level:

```c
// Instead of N pipe writes:
for (uint32_t i = 0; i < count; i++) {
    pushNotification(stage[i]);  // N syscalls
}

// Single pipe write wakes all:
pushNotificationLevel(&lr->level[targetLevel]);  // 1 syscall
```

### 9. Linux eventfd

On Linux, uses eventfd instead of pipes for lower overhead:

```c
#if USE_EVENTFD
    static const uint64_t ok = 1;
    write(stage->pipe.writeFd, &ok, sizeof(ok));  // 8-byte atomic
#else
    static const uint8_t ok = 1;
    write(stage->pipe.writeFd, &ok, sizeof(ok));  // Pipe byte
#endif
```

### 10. C11 Atomic Memory Ordering

Precise memory ordering for optimal performance:

```c
// Lock acquisition: acquire semantics
atomic_compare_exchange_strong_explicit(&lock, &expected, 1,
    memory_order_acquire,   // Success: synchronize-with
    memory_order_relaxed);  // Failure: no ordering

// Statistics counter: relaxed ordering (no synchronization needed)
atomic_fetch_add_explicit(&stage->overflows, 1, memory_order_relaxed);
```

---

## Use Cases

### 1. High-Performance Network Servers

**Pattern**: Accept → Parse → Process → Reply

```
Level 0: Listener (1 thread)
    - Accept connections via kernel SO_REUSEPORT
    - Pass fd to parser level

Level 1: Parser (N threads)
    - Parse protocol (HTTP, Redis, etc.)
    - Validate requests
    - Route to workers

Level 2: Worker (M threads)
    - Execute business logic
    - Database queries
    - Computation

Level 3: Replier (K threads)
    - Serialize response
    - Write to client fd
```

### 2. Log Aggregation Pipeline

**Pattern**: Collect → Buffer → Compress → Write

```
Level 0: Collectors (per-source threads)
    - Receive logs from various sources
    - Minimal processing

Level 1: Aggregator (1 thread)
    - Batch logs by time window
    - Apply filters

Level 2: Compressor (N threads)
    - Compress batches
    - Compute checksums

Level 3: Writer (1 thread)
    - Sequential disk writes
    - fsync batching
```

### 3. Real-Time Event Processing

**Pattern**: Ingest → Enrich → Analyze → Alert

```
Level 0: Ingest (Kafka consumers)
    - Consume from partitions
    - Deserialize events

Level 1: Enricher (N threads)
    - Add metadata
    - Lookup external data

Level 2: Analyzer (M threads)
    - Pattern matching
    - Anomaly detection

Level 3: Alerter (K threads)
    - Send notifications
    - Update dashboards
```

### 4. Image/Video Processing Pipeline

**Pattern**: Decode → Transform → Encode → Store

```
Level 0: Decoder (N threads)
    - Decode input formats
    - Extract frames

Level 1: Transformer (M threads)
    - Resize, crop, filter
    - Apply ML models

Level 2: Encoder (K threads)
    - Encode output formats
    - Generate thumbnails

Level 3: Storage (1 thread)
    - Write to object store
    - Update metadata DB
```

### 5. Database Query Executor

**Pattern**: Parse → Plan → Execute → Return

```
Level 0: Parser (1 thread)
    - SQL parsing
    - AST generation

Level 1: Planner (1 thread)
    - Query optimization
    - Index selection

Level 2: Executor (N threads)
    - Parallel scan
    - Join execution

Level 3: Aggregator (1 thread)
    - Merge results
    - Apply LIMIT/ORDER
```

---

## Real-World Examples

### Example 1: TCP Echo Server with Work Stealing

```c
#include "loopyRing.h"
#include <errno.h>
#include <netinet/tcp.h>

// Client context
typedef struct {
    loopyRingStage *stage;
    int fd;
    char buf[4096];
    size_t len;
} Client;

// Level 2: Echo worker - process and respond
void echoWorker(loopyRingStage *stage, loopyRingEntry *entry,
                loopyRingNext *next) {
    (void)stage;
    Client *c = entry->content.data;

    // Echo back
    write(c->fd, c->buf, c->len);

    // Re-register for more reads
    next->mode = LOOPY_RING_NEXT_NONE;
}

// Level 1: Reader - handle client data
void clientReader(loopyLoop *l, int fd, void *clientData, loopyAction mask) {
    (void)l; (void)mask;
    Client *c = clientData;

    ssize_t n = read(fd, c->buf, sizeof(c->buf));
    if (n > 0) {
        c->len = n;
        loopyRingEntry entry = {.content.data = c};
        loopyRingPublishEntrySelfNotifyLevel(c->stage, &entry, 2);
    } else if (n == 0) {
        close(fd);
        free(c);
    }
}

// Level 1: Acceptor - register new clients
void acceptorThread(loopyRingStage *stage, loopyRingEntry *entry,
                    loopyRingNext *next) {
    (void)next;
    int clientFd = entry->content.fd;

    // Disable Nagle's algorithm
    int flag = 1;
    setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

    // Create client context
    Client *c = calloc(1, sizeof(*c));
    c->stage = stage;
    c->fd = clientFd;

    // Register with event loop
    loopyRegisterRead(&stage->loop, clientFd, clientReader, c);
}

// Level 0: Listener - accept connections
void listenerCallback(loopyLoop *l, int serverFd, void *clientData,
                      loopyAction mask) {
    (void)l; (void)mask;
    loopyRingStage *stage = clientData;

    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);
    int clientFd = accept(serverFd, (struct sockaddr*)&addr, &len);

    if (clientFd >= 0) {
        // Make non-blocking
        fcntl(clientFd, F_SETFL, O_NONBLOCK);

        // Send to acceptor level (work stealing enabled)
        loopyRingEntry entry = {.content.fd = clientFd};
        loopyRingPublishEntrySelfNotifyLevel(stage, &entry, 1);
    }
}

void listenerThread(loopyRingStage *stage, loopyRingEntry *entry,
                    loopyRingNext *next) {
    (void)entry; (void)next;

    // Create listening socket
    int serverFd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);

    int opt = 1;
    setsockopt(serverFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    setsockopt(serverFd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons(8080),
        .sin_addr.s_addr = INADDR_ANY
    };

    bind(serverFd, (struct sockaddr*)&addr, sizeof(addr));
    listen(serverFd, 511);

    // Register with event loop
    loopyRegisterRead(&stage->loop, serverFd, listenerCallback, stage);

    // Run event loop (doesn't return until shutdown)
    loopyMain(&stage->loop);
}

int main(void) {
    loopyRing lr = {0};

    // Level 0: Single listener
    loopyRingLevelDesc ld0 = {
        .name = "Listener",
        .level = 0,
        .fn = listenerThread,
        .instances = 1,
        .consumers = 4,  // Acceptors will consume
        .barriers = 1,
        .entries = 256
    };

    // Level 1: Multiple acceptors with work stealing
    loopyRingLevelDesc ld1 = {
        .name = "Acceptor",
        .level = 1,
        .fn = acceptorThread,
        .instances = 4,
        .consumers = 1,
        .barriers = 1,
        .entries = 1024,
        .acquireLock = true,  // Enable work stealing
        .pinToCPU = true      // Pin to cores
    };

    // Level 2: Echo workers
    loopyRingLevelDesc ld2 = {
        .name = "Worker",
        .level = 2,
        .fn = echoWorker,
        .instances = 8,
        .consumers = 1,
        .barriers = 1,
        .entries = 2048,
        .acquireLock = true,
        .pinToCPU = true
    };

    // Initialize levels
    loopyRingLevelInitFromDesc(&lr, &ld0);
    loopyRingLevelInitFromDesc(&lr, &ld1);
    loopyRingLevelInitFromDesc(&lr, &ld2);

    // Create topology
    loopyRingLevelAttachInputLevelWide(&lr, 1, 0, 0, 0, 0);  // 1 reads from 0
    loopyRingLevelAttachInputSelf(&lr, 2, 0, 0, 0);          // 2 reads from self

    // Start (blocks until shutdown)
    loopyRingStart(&lr);

    return 0;
}
```

### Example 2: Multi-Process Log Aggregator

```c
#include "loopyRingSingle.h"
#include <sys/wait.h>
#include <time.h>

// Shared memory log buffer
typedef struct {
    char message[256];
    time_t timestamp;
    int priority;
    pid_t source_pid;
} LogEntry;

// Log processor (runs in child process)
void logProcessor(loopyRingSingle *lrs, loopyRingEntry *entry) {
    LogEntry *log = entry->content.data;

    // Format: [TIMESTAMP] [PID] [PRIORITY] MESSAGE
    char timebuf[32];
    strftime(timebuf, sizeof(timebuf), "%Y-%m-%d %H:%M:%S",
             localtime(&log->timestamp));

    fprintf(stderr, "[%s] [%d] [%d] %s\n",
            timebuf, log->source_pid, log->priority, log->message);

    // Free shared memory entry
    free(log);
}

// Producer process
void producerProcess(loopyRingSingle *lrs, int id) {
    for (int i = 0; i < 100; i++) {
        LogEntry *log = malloc(sizeof(*log));
        log->timestamp = time(NULL);
        log->priority = i % 5;
        log->source_pid = getpid();
        snprintf(log->message, sizeof(log->message),
                 "Producer %d: Message %d", id, i);

        loopyRingSinglePublishNotify(lrs,
            &(loopyRingEntry){.content.data = log});

        usleep(10000);  // 10ms between logs
    }
}

int main(void) {
    loopyRingSingle lrs = {{0}};

    // Initialize with 1024 entry capacity
    loopyRingSingleInit(&lrs, "LogAggregator", logProcessor, 1024);

    // Fork consumer process
    pid_t consumer = fork();
    if (consumer == 0) {
        loopyRingSingleStart(&lrs);
        _exit(0);
    }

    // Fork multiple producer processes
    pid_t producers[4];
    for (int i = 0; i < 4; i++) {
        producers[i] = fork();
        if (producers[i] == 0) {
            producerProcess(&lrs, i);
            _exit(0);
        }
    }

    // Wait for producers
    for (int i = 0; i < 4; i++) {
        waitpid(producers[i], NULL, 0);
    }

    // Give consumer time to drain
    sleep(1);

    // Cleanup
    loopyRingSingleDeinit(&lrs);

    return 0;
}
```

### Example 3: HTTP Request Pipeline with Cron Jobs

```c
#include "loopyRing.h"

// Request context
typedef struct {
    int fd;
    char method[8];
    char path[256];
    char *body;
    size_t body_len;
} HttpRequest;

// Stats (updated atomically)
static _Atomic uint64_t requests_processed = 0;
static _Atomic uint64_t bytes_received = 0;

// Cron: Print stats every second
bool statsCron(loopyRingStage *stage) {
    uint64_t reqs = atomic_exchange(&requests_processed, 0);
    uint64_t bytes = atomic_exchange(&bytes_received, 0);

    printf("[%s:%u] Requests: %lu/s, Bytes: %lu/s\n",
           stage->name, stage->instanceId, reqs, bytes);

    return true;  // Continue running
}

// Level 2: Request processor
void processRequest(loopyRingStage *stage, loopyRingEntry *entry,
                    loopyRingNext *next) {
    HttpRequest *req = entry->content.data;

    // Process based on path
    const char *response;
    if (strcmp(req->path, "/health") == 0) {
        response = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nOK";
    } else if (strcmp(req->path, "/api/data") == 0) {
        response = "HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\n{\"status\":1}";
    } else {
        response = "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\n\r\nNot Found";
    }

    write(req->fd, response, strlen(response));

    // Update stats
    atomic_fetch_add(&requests_processed, 1);
    atomic_fetch_add(&bytes_received, req->body_len);

    // Cleanup
    free(req->body);
    free(req);

    next->mode = LOOPY_RING_NEXT_NONE;
}

int main(void) {
    loopyRing lr = {0};

    // Level 0: HTTP listener (omitted for brevity)
    // Level 1: HTTP parser (omitted for brevity)

    // Level 2: Request processor with cron
    loopyRingLevelDesc ld2 = {
        .name = "Processor",
        .level = 2,
        .fn = processRequest,
        .instances = 4,
        .consumers = 1,
        .barriers = 1,
        .entries = 4096,
        .cron = {
            .fn = statsCron,
            .hz = 1.0  // Once per second
        },
        .pinToCPU = true
    };

    loopyRingLevelInitFromDesc(&lr, &ld2);

    // ... setup topology and start ...

    return 0;
}
```

### Example 4: Database Connection Pool

```c
#include "loopyRing.h"

// Connection pool entry
typedef struct {
    void *conn;           // Database connection handle
    time_t last_used;
    bool in_use;
} PooledConnection;

// Query request
typedef struct {
    const char *sql;
    void (*callback)(void *result, void *ctx);
    void *ctx;
    PooledConnection *conn;  // Assigned by pool manager
} QueryRequest;

// Global connection pool
#define POOL_SIZE 32
static PooledConnection pool[POOL_SIZE];
static _Atomic int pool_available = POOL_SIZE;

// Level 1: Pool manager - assigns connections
void poolManager(loopyRingStage *stage, loopyRingEntry *entry,
                 loopyRingNext *next) {
    QueryRequest *req = entry->content.data;

    // Find available connection
    for (int i = 0; i < POOL_SIZE; i++) {
        if (!pool[i].in_use) {
            pool[i].in_use = true;
            pool[i].last_used = time(NULL);
            req->conn = &pool[i];
            atomic_fetch_sub(&pool_available, 1);

            // Send to executor
            next->mode = LOOPY_RING_NEXT_SINGLE;
            next->level = 2;
            next->instance = i % 8;  // Round-robin to executors
            return;
        }
    }

    // No connections available - requeue
    next->mode = LOOPY_RING_NEXT_SELF;
}

// Level 2: Query executor
void queryExecutor(loopyRingStage *stage, loopyRingEntry *entry,
                   loopyRingNext *next) {
    QueryRequest *req = entry->content.data;
    PooledConnection *conn = req->conn;

    // Execute query (pseudo-code)
    // void *result = db_execute(conn->conn, req->sql);
    void *result = NULL;  // Placeholder

    // Return connection to pool
    conn->in_use = false;
    atomic_fetch_add(&pool_available, 1);

    // Call user callback
    if (req->callback) {
        req->callback(result, req->ctx);
    }

    free(req);
    next->mode = LOOPY_RING_NEXT_NONE;
}

// Cron: Connection health check
bool healthCheck(loopyRingStage *stage) {
    time_t now = time(NULL);

    for (int i = 0; i < POOL_SIZE; i++) {
        if (!pool[i].in_use && (now - pool[i].last_used) > 300) {
            // Reconnect stale connections
            // db_reconnect(&pool[i].conn);
            pool[i].last_used = now;
        }
    }

    printf("Pool: %d/%d available\n",
           atomic_load(&pool_available), POOL_SIZE);

    return true;
}
```

---

## API Reference

### Initialization

```c
// Initialize level from descriptor
bool loopyRingLevelInitFromDesc(loopyRing *lr, loopyRingLevelDesc *ld);

// Initialize level with full parameters
bool loopyRingLevelInit(loopyRing *lr, const char *name,
                        loopyRingLevel level, uint32_t count,
                        loopyRingProcessFn *fn,
                        size_t consumerCount, size_t barrierCount,
                        size_t entryCapacity, bool acquireLock,
                        loopyRingCronFn *fnCron, double hzCron,
                        loopyCallback *beforeFn, loopyCallback *afterFn,
                        loopyRingThreadInitFn *threadInitFn,
                        void *threadInitArg, bool pinLevelToCPU,
                        bool allowOverflow);
```

### Topology

```c
// Attach level-wide: all stages in 'level' read from all stages in 'inputLevel'
bool loopyRingLevelAttachInputLevelWide(loopyRing *lr,
                                        loopyRingLevel level,
                                        loopyRingLevel inputLevel,
                                        ringBarrierIdx barrier,
                                        ringBarrierIdx barrierNext,
                                        uint32_t levelNext);

// Attach self: stages read from their own ring (external writes)
bool loopyRingLevelAttachInputSelf(loopyRing *lr, loopyRingLevel level,
                                   ringBarrierIdx barrier,
                                   ringBarrierIdx barrierNext,
                                   uint32_t levelNext);

// Attach from topology descriptor
bool loopyRingLevelAttachFromTopo(loopyRing *lr, loopyRingTopoDesc *td);
```

### Publishing

```c
// Publish to specific stage, notify same stage
bool loopyRingPublishEntrySingleNotifySingle(loopyRingStage *stage,
                                             const loopyRingEntry *entry,
                                             loopyRingLevel targetLevel,
                                             uint32_t instance);

// Publish to self ring, notify entire level
bool loopyRingPublishEntrySelfNotifyLevel(loopyRingStage *stage,
                                          const loopyRingEntry *entry,
                                          loopyRingLevel notifyLevel);

// Publish to all stages in level, notify all
bool loopyRingPublishEntryLevelWideNotifyAll(loopyRingStage *stage,
                                             const loopyRingEntry *entry,
                                             loopyRingLevel targetLevel);
```

### Lifecycle

```c
// Start all threads (blocks until shutdown)
bool loopyRingStart(loopyRing *lr);

// Halt this stage
bool loopyRingStageHaltComply(loopyRingStage *stage);

// Halt if all entries processed
bool loopyRingStageHaltIfAllProcessed(loopyRingStage *stage);

// Check if stage can halt (parent level finished)
bool loopyRingStageCanHalt(loopyRingStage *stage);

// Cleanup
void loopyRingDeinit(loopyRing *lr);
void loopyRingFree(loopyRing *lr);
```

### Next Action Modes

```c
typedef enum loopyRingNextPublishMode {
    LOOPY_RING_NEXT_NONE,           // No action
    LOOPY_RING_NEXT_SINGLE,         // Publish to [level][instance]
    LOOPY_RING_NEXT_SINGLE_RELEASE, // Publish + release consumer slot
    LOOPY_RING_NEXT_RELEASE,        // Just release consumer slot
    LOOPY_RING_NEXT_LEVEL,          // Publish to self, notify level
    LOOPY_RING_NEXT_BARRIER,        // Commit to next barrier
    LOOPY_RING_NEXT_SELF,           // Publish to self ring
} loopyRingNextPublishMode;
```

---

## Best Practices

### 1. Size Your Rings Appropriately

```c
// Rule of thumb: entries = expected_throughput * latency_tolerance
// For 100k ops/sec with 10ms tolerance: 100000 * 0.01 = 1000 entries
.entries = 1024
```

### 2. Use Work Stealing for Uneven Workloads

```c
.acquireLock = true  // Multiple workers compete for entries
```

### 3. Enable Overflow for Self-Publishing Stages

```c
// Prevents deadlock when stage writes to itself
.allowOverflow = true
.consumers = 1  // Required for overflow queue
```

### 4. Pin to CPUs for Predictable Latency

```c
.pinToCPU = true  // Reduces context switches
```

### 5. Use Barriers for Multi-Phase Processing

```c
// Phase 1: Parse
next->mode = LOOPY_RING_NEXT_BARRIER;  // Commit to barrier 1

// Phase 2: Validate (different consumer reads barrier 1)
next->mode = LOOPY_RING_NEXT_BARRIER;  // Commit to barrier 2
```

### 6. Batch Notifications

```c
// Bad: N syscalls
for (int i = 0; i < N; i++) {
    publishEntry(stage, &entries[i]);
    pushNotification(stage);
}

// Good: 1 syscall
for (int i = 0; i < N; i++) {
    publishEntry(stage, &entries[i]);
}
pushNotificationLevel(&lr->level[targetLevel]);
```

### 7. Handle Graceful Shutdown

```c
void processEntry(loopyRingStage *stage, loopyRingEntry *entry,
                  loopyRingNext *next) {
    if (entry->shutdown) {
        // Drain remaining entries first
        if (loopyRingStageCanHalt(stage)) {
            loopyRingStageHaltComply(stage);
        }
        return;
    }
    // ... normal processing ...
}
```

### 8. Monitor Overflow Counts

```c
// Periodically check overflow statistics
void statsCron(loopyRingStage *stage) {
    uint64_t overflows = atomic_load(&stage->overflows);
    if (overflows > threshold) {
        // Log warning - ring may be undersized
    }
}
```

---

## Comparison with Other Approaches

| Feature         | loopyRing      | LMAX Disruptor | Go Channels  | std::queue + mutex |
| --------------- | -------------- | -------------- | ------------ | ------------------ |
| Lock-free       | Yes            | Yes            | No           | No                 |
| Multi-producer  | Yes            | Yes            | Yes          | Yes                |
| Multi-consumer  | Yes            | Yes            | Yes          | Yes                |
| Batching        | Yes            | Yes            | No           | No                 |
| Backpressure    | Overflow queue | Wait strategy  | Block/Select | Block              |
| CPU pinning     | Built-in       | Manual         | Runtime      | Manual             |
| Memory ordering | C11 atomics    | Java volatile  | Runtime      | mutex              |
| Overhead        | ~10 ns/op      | ~10 ns/op      | ~100 ns/op   | ~1000 ns/op        |

---
