#pragma once

#ifndef LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
#define LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER 1
#endif

#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h> /* size_t */
#include <stdint.h>

/* Types only, no implementation: */
#include "../deps/ring/src/ringTypes.h"

#ifndef LOOPY_RING_CUSTOM_ENTRY
typedef struct loopyRingEntry {
    union {
        void *data; /* workers */
        int32_t fd; /* socket fd to accept() */
    } content;
    uint64_t isComplete;
    _Atomic uint64_t exclusiveLock; /* C11 atomic for lock-free CAS */
    uint64_t shutdown;
    uint64_t serverId;
    uint64_t flags;
    struct {
        struct loopyRingEntry *stqe_next; /* for overflow queue usage */
    } overflowQueueNext;
} loopyRingEntry;
_Static_assert(sizeof(loopyRingEntry) <= 64, "loopyRingEntry is a weird size?");
#else
#define RING_CONTENT_TYPE LOOPY_RING_CUSTOM_ENTRY
typedef LOOPY_RING_CUSTOM_ENTRY loopyRingEntry;
#endif

#ifndef RING_CONTENT_TYPE
#define RING_CONTENT_TYPE loopyRingEntry
#endif

#ifndef RING_API
#define RING_API static
#endif

/* We store a 'pthread_t' reference inside each stage,
 * so we need pthread.h in the public header. */
#include <pthread.h>

/* Include loopyInternal.h to get the full loopyLoop struct definition
 * and internal timer APIs that loopyRing needs for embedding event loops. */
#include "../deps/loopy/src/loopyInternal.h"

typedef struct loopyRingOverflow {
    /* This is a 'ck_pflock_t', but we don't want to include
     * the lock header in our public header, so just allocate
     * the bytes and re-cast as necessary upon usage. */
    struct {
        uint32_t _[4];
    } localLock;

    /* This is a STAILQ head entry, but manually written so we don't need to
     * include queue.h in the public header. */
    struct {
        loopyRingEntry *stqh_first;
        loopyRingEntry **stqh_last;
    } head;
} loopyRingOverflow;
