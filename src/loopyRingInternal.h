#pragma once

#include <fcntl.h>
#include <sys/mman.h> /* mmap */
#include <unistd.h>   /* open / close */

/* Bring in static copy of ring as declared by defines existing here. */
#include "../deps/ring/src/ringComplete.h"

#if !DK_OS_APPLE && !DK_OS_LINUX
#define LOOPY_RING_REQUIRES_STRICT_CONDWAIT 1
#endif

#if __linux__
#include <linux/version.h>
#include <sched.h> /* allow pinning threads to CPUs */

#ifndef LR_ENABLE_PINNING
#define LR_ENABLE_PINNING 1
#endif

#if LINUX_VERSION_CODE >= KERNEL_VERSION(2, 6, 30)
#include <sys/eventfd.h>
#define USE_EVENTFD 1
#endif /* LINUX_VERSION_CODE */
#endif /* __linux__ */

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
/* This is queue.h from FreeBSD with commit date of June 7, 2018 */
#include "queue.h"

#include "../deps/ck/include/ck_pflock.h"

#if DK_C11
_Static_assert(sizeof(ck_pflock_t) == sizeof(uint32_t) * 4,
               "Lock isn't the size of our embedded lock struct?");
#endif

#define stageOverflowQueue(stage) (&(stage)->overflowQueue->head)
#define stageOverflowLock(stage)                                               \
    ((ck_pflock_t *)(&(stage)->overflowQueue->localLock))
#define stageOverflowWriteLock(stage)                                          \
    do {                                                                       \
        ck_pflock_write_lock(stageOverflowLock(stage));                        \
    } while (0)
#define stageOverflowWriteUnlock(stage)                                        \
    do {                                                                       \
        ck_pflock_write_unlock(stageOverflowLock(stage));                      \
    } while (0)
#define stageOverflowReadLock(stage)                                           \
    do {                                                                       \
        ck_pflock_read_lock(stageOverflowLock(stage));                         \
    } while (0)
#define stageOverflowReadUnlock(stage)                                         \
    do {                                                                       \
        ck_pflock_read_unlock(stageOverflowLock(stage));                       \
    } while (0)

#define allocateOverflow(stage)                                                \
    do {                                                                       \
        (stage)->overflowQueue = lrMAlloc(sizeof(*(stage)->overflowQueue));    \
                                                                               \
        /* zero out new shared mmap allocation */                              \
        *(stage)->overflowQueue = (loopyRingOverflow){{{0}}};                  \
                                                                               \
        /* initialize queue... */                                              \
        STAILQ_INIT(stageOverflowQueue(stage));                                \
    } while (0)

#define freeOverflow(stage)                                                    \
    do {                                                                       \
        if ((stage)->overflowQueue) {                                          \
            stageOverflowWriteLock(stage);                                     \
            loopyRingEntry *entry;                                             \
            loopyRingEntry *next;                                              \
                                                                               \
            /* free all overflow entries (if any) */                           \
            entry = STAILQ_FIRST(stageOverflowQueue(stage));                   \
            while (entry) {                                                    \
                next = STAILQ_NEXT(entry, overflowQueueNext);                  \
                lrFree(entry, sizeof(*entry));                                 \
                entry = next;                                                  \
            }                                                                  \
                                                                               \
            lrMFree((stage)->overflowQueue, sizeof(*(stage)->overflowQueue));  \
            /* don't bother unlocking since we're dropping everything now */   \
        }                                                                      \
    } while (0)

#define processOverflow(singleConsumerOnly, stage, process)                    \
    do {                                                                       \
        if (singleConsumerOnly) {                                              \
            /* Also, the overflow queue is valid only if one input exists. */  \
            /* So, this is a multi-producer, single-consumer optimization. */  \
                                                                               \
            /* Track tail of queue when we enter the loop.                     \
             *                                                                 \
             * This allows us to:                                              \
             *  - only iterate the entry-extent of the queue                   \
             *  - then jump back up to ring processing                         \
             *                                                                 \
             * Otherwise, if we iterated the queue until empty, we could       \
             * infinite loop because:                                          \
             *  - ring could be full, so all new entries get added to the      \
             * queue                                                           \
             *  - but, if we loop in the overflow queue forever without        \
             *      re-processing the ring, we could deadlock due to data      \
             *      dependencies in the ring being forgotten                   \
             *  - so, only process the overflow queue to its entry extent,     \
             * then jump back up to processing the ring again                  \
             *  - this guarantees all entries will be processed, eventually.   \
             */                                                                \
            const void *const originalQueueTailPtrPtr =                        \
                stageOverflowQueue(stage)->stqh_last;                          \
            const void *currentQueueNextPtrPtr;                                \
                                                                               \
            /* This weird looping construct is so we can lock all queue reads  \
             * at a granular per-queue-op level on each run through (which we  \
             * couldn't do if the STAILQ_FIRST call was inside the head of a   \
             * while loop itself for assignment). */                           \
            do {                                                               \
                /* Lock for read... */                                         \
                stageOverflowReadLock(stage);                                  \
                loopyRingEntry *overflowEntry =                                \
                    STAILQ_FIRST(stageOverflowQueue(stage));                   \
                /* we need to compare address of the current "next queue       \
                 * entry" pointer against the at-entry address of "tail queue  \
                 * entry" pointer, so store here for later comparison. */      \
                stageOverflowReadUnlock(stage);                                \
                                                                               \
                /* If we have overflow entries, process them now. */           \
                if (unlikely(overflowEntry)) {                                 \
                    currentQueueNextPtrPtr =                                   \
                        &overflowEntry->overflowQueueNext;                     \
                    /* Since we turned all of this into a macro, we lost our   \
                     * nice "#if LOOPY_RING_DEBUG_OVERFLOW" guards :( */       \
                    /*                                                         \
                    printf(                                                    \
                        "[%d, %d] Processing overflow entry [head %p] [tail"   \
                        " %p] [originalTail %p] [data %p]\n",                  \
                        stage->level, stage->instanceId,                       \
                        (void *)overflowEntry,                                 \
                        (void *)stageOverflowQueue(stage)->stqh_last,          \
                        originalQueueTailPtrPtr,                               \
                        (void *)overflowEntry->content.data);                  \
                    */                                                         \
                    process;                                                   \
                                                                               \
                    /* Lock for write... */                                    \
                    stageOverflowWriteLock(stage);                             \
                    /* processing complete, so remove from queue and free */   \
                    STAILQ_REMOVE_HEAD(stageOverflowQueue(stage),              \
                                       overflowQueueNext);                     \
                    stageOverflowWriteUnlock(stage);                           \
                                                                               \
                    /* Free allocated entry... */                              \
                    lrFree(overflowEntry, sizeof(*overflowEntry));             \
                                                                               \
                    /* Avoid infinite looping in overflow queue if we keep     \
                     * adding to it.                                           \
                     * Instead, go check the ring again then come back. */     \
                    if (currentQueueNextPtrPtr == originalQueueTailPtrPtr) {   \
                        /*                                                     \
                        printf("[%d, %d] Iterated to current tail, jumping "   \
                               "back again!\n",                                \
                               stage->level, stage->instanceId);               \
                               */                                              \
                        goto watchHowMyMemoriesCollect;                        \
                    }                                                          \
                } else {                                                       \
                    /* All done! */                                            \
                    /*                                                         \
                printf("[%d, %d] Breaking overflow!\n", stage->level,          \
                       stage->instanceId);                                     \
                       */                                                      \
                    break;                                                     \
                }                                                              \
            } while (true);                                                    \
        }                                                                      \
    } while (0)

#if 0
/* If using a ring across parent/child processes, we need to allocate the lock
 * and the queue metadata using mmap. Otherwise, just use local malloc for
 * everything which works fine for our default case of just being a massively
 * multithreaded program. */
/* NOTE: obviously all the allocation must be UP FRONT before the child forks()
 *       off into its own virtual memory/page table configuration. */
#define lrMAlloc(size)                                                         \
    mmap(NULL, size, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_SHARED, -1, 0)
#define lrMFree(what, size) munmap(what, size)
#define lrAlloc(size) zmalloc(size)
#define lrFree(what, size) zfree(what)
#else
#define lrAlloc(size) zmalloc(size)
#define lrFree(what, size) zfree(what)
#define lrMAlloc(size) lrAlloc(size)
#define lrMFree(what, size) lrFree(what, size)
#endif

#define addOverflow(singleConsumerOnly, stage, newEntry)                       \
    do {                                                                       \
        if (singleConsumerOnly) {                                              \
            /* Allocate new entry.                                             \
             *                                                                 \
             * mmap because rings can be shared across parent/child processes  \
             */                                                                \
            loopyRingEntry *overflowEntry = lrAlloc(sizeof(*overflowEntry));   \
                                                                               \
            /* Copy inbound entry to allocated entry for overflow queue */     \
            *overflowEntry = *newEntry;                                        \
                                                                               \
            /* Lock for write... */                                            \
            stageOverflowWriteLock(stage);                                     \
            STAILQ_INSERT_TAIL(stageOverflowQueue(stage), overflowEntry,       \
                               overflowQueueNext);                             \
            stageOverflowWriteUnlock(stage);                                   \
                                                                               \
            atomic_fetch_add_explicit(&stage->overflows, 1,                    \
                                      memory_order_relaxed);                   \
            return true;                                                       \
        }                                                                      \
    } while (0)

#define getOverflow(singleConsumerOnly)                                        \
    do {                                                                       \
        if (singleConsumerOnly) {                                              \
            /* Allocate new entry.                                             \
             *                                                                 \
             * mmap because rings can be shared across parent/child processes  \
             */                                                                \
            loopyRingEntry *overflowEntry = lrAlloc(sizeof(*overflowEntry));   \
            return overflowEntry;                                              \
        }                                                                      \
    } while (0)

#define submitOverflow(stage, newEntry)                                        \
    do {                                                                       \
        /* Lock for write... */                                                \
        stageOverflowWriteLock(stage);                                         \
        STAILQ_INSERT_TAIL(stageOverflowQueue(stage), newEntry,                \
                           overflowQueueNext);                                 \
        stageOverflowWriteUnlock(stage);                                       \
                                                                               \
        atomic_fetch_add_explicit(&stage->overflows, 1, memory_order_relaxed); \
    } while (0)
#endif

#define addMillisecondsToTimespecFromCurrentTime(tv, ts, byMilliseconds)       \
    do {                                                                       \
        gettimeofday(&tv, NULL);                                               \
        ts.tv_sec = tv.tv_sec;                                                 \
        ts.tv_nsec = (tv.tv_usec * 1000ULL) + (byMilliseconds) * 1000000;      \
                                                                               \
        /* Fix any overflow from adding our nsec to previous value */          \
        while (ts.tv_nsec >= 1000000000) {                                     \
            ts.tv_sec++;                                                       \
            ts.tv_nsec -= 1000000000;                                          \
        }                                                                      \
    } while (0)
