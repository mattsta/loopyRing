#include "loopyRingLogger.h"

/* disable overflow queue for Logger currently because we don't have a
 * multi-process solution yet. */
#undef LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
#define LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER 0

#include "../deps/loopy/src/loopyNice.h"
#include "loopyRingInternal.h"

#define LOOPY_VERBOSE 0

static void waitForNotifications(loopyRingLogger *lrs) {
    loopyRingLogger *restrict const s = lrs;
    bool keepLooping = true;

    struct timeval tv;
    struct timespec ts;
    while (!lrs->shutdown) {
        /* Run maint checking in 250 ms intervals */
        addMillisecondsToTimespecFromCurrentTime(tv, ts, 250);

        /* Linux and Darwin allow a shorthand where we don't need to acquire the
         * mutex before acting on the condition. BSDs and other operating
         * systems throw an error if we aren't locked by here. */
        /* TODO: replace pthread_cond_timedwait() with a more specialized
         * direct-futex implementation to avoid the unnecessary overhead of
         * pthreads spec-based accounting. */
#if LOOPY_RING_REQUIRES_STRICT_CONDWAIT
        pthread_mutex_lock(&lrs->lock.m);
        pthread_cond_timedwait(&lrs->lock.c, &lrs->lock.m, &ts);
        pthread_mutex_unlock(&lrs->lock.m);
#else
        /* We use this as a SINGLE THREADED notification system so we cheat the
         * spec by NOT locking the mutex because we are bad bad bad people. */
        pthread_cond_timedwait(&lrs->lock.c, &lrs->lock.m, &ts);
#endif

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
    watchHowMyMemoriesCollect:
#endif

        do {
#if LOOPY_VERBOSE
            printf("Checking ring...\n");
#endif

            /* check for new entries */
            ring *restrict const r = s->ringState.r;
            ringCursorIdx *restrict const cursor = &s->ringState.cursorInput;
            const ringConsumerIdx consumer = 0;
            const ringBarrierIdx barrierCurrent = 0;

            ringCursorIdx n = *cursor;
            ringCursorIdx cursorUpperLimit = n;

            /* If we find entries, loop once more in case more entries show up
             * while we are processing or looping. */
            keepLooping = false;

            /* loop over available entries */
            if (ringConsumerBarrierGetNext(r, &cursorUpperLimit,
                                           barrierCurrent)) {
                for (; n <= cursorUpperLimit; n++) {
                    keepLooping = true;

                    /* get writeable entry */
                    ringEntryContainer *restrict const entry =
                        ringEntryWrite(r, n);

#if LOOPY_VERBOSE
                    printf("Processing entry %" PRIu64 "...\n", n);
#endif

                    /* process entry */
                    s->fn.process(s, &entry->content);
                }

                /* update cached max position to highest processed entry. */
                *cursor = n;

                /* release entry */
                n--;
                ringConsumerBarrierReleaseEntry(r, consumer, n);
            }

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
            processOverflow(true, s, s->fn.process(s, overflowEntry));
#endif
        } while (keepLooping);

        /* Run any user cron function after processing all available entries.
         * This does subject us to some cron starvation if we have an endless
         * loop of incoming message to process above, but we aren't dampening
         * the number of items processed per iteration yet. */
        if (lrs->fn.cron) {
            lrs->fn.cron(lrs);
        }
    }
}

static void loopyRegisterConsumer_(loopyRingLogger *lrs) {
    if (!ringConsumerRegister(lrs->ringState.r, &lrs->ringState.cursorInput,
                              &lrs->ringState.consumerId)) {
        assert(NULL && "no consumer slots available?");
    }
}

static void pushNotification(loopyRingLogger *lrs) {
    pthread_cond_signal(&lrs->lock.c);
}

/* 'Reset' function is for making LRS stable again after a forked process
 * crashes, but we DO NOT want to allocate a new shared memory ring; for shared
 * communication memory in the ring, we MUST use the existing memory. */
void loopyRingLoggerReset(loopyRingLogger *lrs) {
    pushNotification(lrs);
}

bool loopyRingLoggerInit(loopyRingLogger *lrs, const char *name,
                         loopyRingLoggerProcessFn *const process,
                         const size_t entryCapacity) {
    lrs->fn.process = process;

    /* Guarantee our mutex and lock are NOT allocated */
    lrs->lock.m = (pthread_mutex_t)PTHREAD_MUTEX_INITIALIZER;
    lrs->lock.c = (pthread_cond_t)PTHREAD_COND_INITIALIZER;

    /* We don't really care about the name, and it confuses deallocation after
     * we fork */
    (void)name;
#if 0
    /* weak version of strdup */
    lrs->name = zcalloc(1, strlen(name) + 1);
    memcpy(lrs->name, name, strlen(name));
#endif

    /* create ring of one consumer and one barrier with size 'entryCapacity' */
    lrs->ringState.r = ringNew(1, 1, entryCapacity);
    assert(lrs->ringState.r);

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
    allocateOverflow(lrs);
#endif

    loopyRegisterConsumer_(lrs);

    return true;
}

/* A fail-capable version of getNextEntry for use in deadlock prevention */
loopyRingEntryLogger *loopyRingLoggerNextEntryTry(loopyRingLogger *lrs,
                                                  ringCursorIdx *cursor) {
    if (!ringPublisherMultiEntryGetNext(lrs->ringState.r, cursor)) {
        return NULL;
    }

    /* Get entry we can write to */
    return &ringEntryWrite(lrs->ringState.r, *cursor)->content;
}

loopyRingEntryLogger *loopyRingLoggerNextEntry(loopyRingLogger *lrs,
                                               ringCursorIdx *cursor) {
    loopyRingEntryLogger *le;
    while (!(le = loopyRingLoggerNextEntryTry(lrs, cursor))) {
#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
        addOverflow(true, lrs, newEntry);
#endif
        /* If we fail to write, block in a loop until we *can* write.
         *
         * Right now we don't have a non-blocking-on-unavailable-slot
         * publish because we don't want to expose failed-to-write error
         * conditions all the way up. */
        nanosleep(&(const struct timespec){0, 64}, NULL);
        atomic_fetch_add_explicit(&lrs->overflows, 1, memory_order_relaxed);
    }

    return le;
}

void loopyRingLoggerNotifyCursorReady(loopyRingLogger *lrs,
                                      const ringCursorIdx cursor) {
    /* Mark entry as ready for processing at 'barrier' */
    ringPublisherEntryCommit(lrs->ringState.r, cursor, 0);
    pushNotification(lrs);
}

bool loopyRingLoggerNotify(loopyRingLogger *lrs) {
    pushNotification(lrs);

    return true;
}

void loopyRingLoggerDeinit(loopyRingLogger *lrs) {
    ringFree(lrs->ringState.r);

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
    freeOverflow(lrs);
#endif

#if 0
    zfree(lrs->name);
#endif

    *lrs = (loopyRingLogger){{{0}}};
}

void loopyRingLoggerFree(loopyRingLogger *lrs) {
    if (lrs) {
        loopyRingLoggerDeinit(lrs);
        zfree(lrs);
    }
}

void loopyRingLoggerStart(loopyRingLogger *const lrs,
                          loopyRingLoggerCronFn *const cron) {
    lrs->fn.cron = cron;
    waitForNotifications(lrs);
}

void loopyRingLoggerStop(loopyRingLogger *lrs) {
    lrs->shutdown = true;
}
