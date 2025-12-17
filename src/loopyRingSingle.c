#include "loopyRingSingle.h"

/* disable overflow queue for Single currently because we don't have a
 * multi-process solution yet. */
#undef LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
#define LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER 0

#include "../deps/loopy/src/loopyNice.h"
#include "loopyRingInternal.h"

#define LOOPY_VERBOSE 0

static void processEventFromNotification(loopyLoop *const l, const int fd,
                                         void *const arg, loopyAction mask) {
    (void)l;
    (void)mask;

    loopyRingSingle *restrict const s = arg;
    bool keepLooping = true;

/* storage for notification fd */
#if USE_EVENTFD
    /* we woke up; eventfd uses an 8 byte buffer for reading. */
    uint64_t buf_ = 0;
    uint64_t *const buf = &buf_;
#else
    /* we woke up; consume notification byte(s) into zombie buffer */
    uint8_t buf[64] = {0};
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

        /* loop over available entries */
        if (ringConsumerBarrierGetNext(r, &cursorUpperLimit, barrierCurrent)) {
            for (; n <= cursorUpperLimit; n++) {
                /* get writeable entry */
                ringEntryContainer *restrict const entry = ringEntryWrite(r, n);

#if LOOPY_VERBOSE
                printf("Processing entry %" PRIu64 "...\n", n);
#endif

                /* process entry */
                s->fn(s, &entry->content);
            }

            /* update cached max position to highest processed entry. */
            *cursor = n;

            /* release entry */
            n--;
            ringConsumerBarrierReleaseEntry(r, consumer, n);
        }

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
        processOverflow(true, s, s->fn(s, overflowEntry));
#endif

        /* consume notifications from fd */
        const ssize_t readEvents = read(fd, buf, sizeof(buf));
        if (readEvents <= 0) {
            keepLooping = false;
        }
    } while (keepLooping);
}

static void loopyCreateSockets_(loopyRingSingle *lrs) {
    loopyNiceServerDesc sd = {.pipe.usePipe = true,
#if USE_EVENTFD
                              .pipe.useEventFd = true
#endif
    };

    loopyNiceServerCreateSockets(NULL, &sd);

    lrs->pipe.readFd = sd.pipe.readFd;
    lrs->pipe.writeFd = sd.pipe.writeFd;
}

static void loopyRegisterConsumer_(loopyRingSingle *lrs) {
    if (!ringConsumerRegister(lrs->ringState.r, &lrs->ringState.cursorInput,
                              &lrs->ringState.consumerId)) {
        assert(NULL && "no consumer slots available?");
    }
}

/* 'Reset' function is for making LRS stable again after a forked process
 * crashes, but we DO NOT want to allocate a new shared memory ring; for shared
 * communication memory in the ring, we MUST use the existing memory. We can
 * create new loop memory since the loop is only used in this local process and
 * doesn't need to be shared back upstream or laterally. */
void loopyRingSingleReset(loopyRingSingle *lrs) {
    lrs->loop = (loopyLoop){0};
    ringReset(lrs->ringState.r);
    loopyRegisterConsumer_(lrs);
    loopyCreateSockets_(lrs);
}

bool loopyRingSingleInit(loopyRingSingle *lrs, const char *name,
                         loopyRingSingleProcessFn *const fn,
                         const size_t entryCapacity) {
    lrs->fn = fn;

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

    loopyCreateSockets_(lrs);
    loopyRegisterConsumer_(lrs);

    return true;
}

static bool publishEntry(loopyRingSingle *lrs, const loopyRingEntry *newEntry) {
    ringCursorIdx cursor;

    /* Get position we can write to */
    while (!ringPublisherMultiEntryGetNext(lrs->ringState.r, &cursor)) {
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

    /* Get entry we can write to */
    ringEntryContainer *entry = ringEntryWrite(lrs->ringState.r, cursor);

    /* Copy 'newEntry' into 'entry' content */
    entry->content = *newEntry;

    /* Mark entry as ready for processing at 'barrier' */
    ringPublisherEntryCommit(lrs->ringState.r, cursor, 0);

    return true;
}

static void pushNotification(const loopyRingSingle *lrs) {
#if USE_EVENTFD
    /* eventfd requires all input be exactly 8 bytes. */
    static const uint64_t ok = 1;
#else
    static const uint8_t ok = 1;
#endif

    write(lrs->pipe.writeFd, &ok, sizeof(ok));
}

bool loopyRingSinglePublishNotify(loopyRingSingle *lrs,
                                  const loopyRingEntry *entry) {
    publishEntry(lrs, entry);
    pushNotification(lrs);

    return true;
}

bool loopyRingSinglePublish(loopyRingSingle *lrs, const loopyRingEntry *entry) {
    publishEntry(lrs, entry);

    return true;
}

bool loopyRingSingleNotify(const loopyRingSingle *lrs) {
    pushNotification(lrs);

    return true;
}

void loopyRingSingleDeinit(loopyRingSingle *lrs) {
    loopyDeinit(&lrs->loop);
    ringFree(lrs->ringState.r);
    close(lrs->pipe.readFd);

    if (lrs->pipe.readFd != lrs->pipe.writeFd) {
        close(lrs->pipe.writeFd);
    }

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
    freeOverflow(lrs);
#endif

#if 0
    zfree(lrs->name);
#endif

    *lrs = (loopyRingSingle){{0}};
}

void loopyRingSingleFree(loopyRingSingle *lrs) {
    if (lrs) {
        loopyRingSingleDeinit(lrs);
        zfree(lrs);
    }
}

bool loopyRingSingleStart(loopyRingSingle *const lrs) {
    return loopyRingSingleStartWithTimer(lrs, NULL, 0, NULL);
}

bool loopyRingSingleStartWithTimer(loopyRingSingle *const lrs,
                                   timerWheelCallback *cb, const uint64_t hz,
                                   void *clientData) {
    /* Only init if this isn't be called again after a thread/process crash */
    if (!loopyInited(&lrs->loop) && !loopyInit(&lrs->loop, 511)) {
        assert(NULL && "no loop?");
        /* cleanup */
        return false;
    }

    /* Begin reading here because if we're in a child process, we don't want to
     * init reading before the fork() */
    loopyRegisterRead(&lrs->loop, lrs->pipe.readFd,
                      processEventFromNotification, lrs);

    if (cb && hz) {
        /* Only register new timer if this isn't called again after crash */
        if (!lrs->loop.timer &&
            !loopyRegisterTimer(&lrs->loop, 100, 1e6 / hz, cb, clientData)) {
            return false;
        }

        /* yield all control to event loop */
        loopyMain(&lrs->loop);
    } else {
        /* else, don't bother checking timer events with no timers */
        loopyMainFdOnly(&lrs->loop);
    }

    /* if event loop exits, delete it. */
    loopyDelete(&lrs->loop);

    return true;
}

void loopyRingSingleStop(loopyRingSingle *const lrs) {
    loopyStop(&lrs->loop);
}
