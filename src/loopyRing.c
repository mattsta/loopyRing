#include "loopyRing.h"

#include "../deps/loopy/src/loopyNice.h"
#include "loopyRingInternal.h"

#define LOOPY_VERBOSE 0

/* Performance: Prefetch hints for better cache utilization */
#ifdef __GNUC__
#define PREFETCH_READ(addr) __builtin_prefetch((addr), 0, 3)
#define PREFETCH_WRITE(addr) __builtin_prefetch((addr), 1, 3)
#define LIKELY(x) __builtin_expect(!!(x), 1)
#define UNLIKELY(x) __builtin_expect(!!(x), 0)
#else
#define PREFETCH_READ(addr) ((void)0)
#define PREFETCH_WRITE(addr) ((void)0)
#define LIKELY(x) (x)
#define UNLIKELY(x) (x)
#endif

#define stageLevelInstance(lr, level, instanceNumber)                          \
    ((lr)->stage[level][instanceNumber])

#define stageSelfRing(lr, level, i)                                            \
    (stageLevelInstance(lr, level, i)->selfRing.r)

#define stageInputRing(stage, i) ((stage)->inputRing[i])
#define stageInputRingsCountCurrent(stage) ((stage)->inputRingsCountCurrent)
#define stageInputRingsCountTotal(stage) ((stage)->inputRingsCountTotal)
#define stageInputRingRing(stage, i) (stageInputRing(stage, i).r)
#define stageInputRingCursor(stage, i) (stageInputRing(stage, i).cursor)
#define stageInputRingConsumer(stage, i) (stageInputRing(stage, i).consumer)
#define stageInputRingBarrier(stage, i) (stageInputRing(stage, i).barrier)
#define stageInputRingBarrierNext(stage, i)                                    \
    (stageInputRing(stage, i).barrierNext)
#define stageInputRingLevelNext(stage, i) (stageInputRing(stage, i).levelNext)

#define loopyRingLevel(lr, l) ((lr)->level[l])
#define loopyRingLevelCount(lr, l) (loopyRingLevel(lr, l).count)
#define loopyRingLevelCountShutdown(lr, l) (loopyRingLevel(lr, l).countShutdown)
#define loopyRingLevelAcquireLock(lr, l)                                       \
    (loopyRingLevel(lr, l).acquireExclusiveEntryLock)
#define loopyRingLevelPinToCPU(lr, l) (loopyRingLevel(lr, l).pinToCPU)
#define loopyRingLevelFn(lr, l) (loopyRingLevel(lr, l).fn)
#define loopyRingLevelPipe(lr, l) (loopyRingLevel(lr, l).pipe)

#define entryLock(entry) ((entry)->content.exclusiveLock)

#define stageNeedsLock(stage)                                                  \
    (loopyRingLevelAcquireLock(stage->lr, stage->level))
#define stageFnRun(stage, entry, n)                                            \
    (loopyRingLevelFn(stage->lr, stage->level)(stage, entry, n))

#if 0
#define stageActiveSet(stage, act)                                             \
    __atomic_store_n(&(stage)->active, (act), __ATOMIC_RELAXED);
#define stageActiveEnable(stage) stageActiveSet(stage, true)
#define stageActiveDisable(stage) stageActiveSet(stage, false)
#define stageActive(stage) __atomic_load_n(&(stage)->active, __ATOMIC_RELAXED)
#endif

/* C11 atomic lock acquisition using compare-exchange.
 * Uses acquire memory ordering to ensure subsequent reads see prior writes. */
#define acquireEntryLock(entry)                                                \
    ({                                                                         \
        uint64_t expected = 0;                                                 \
        atomic_compare_exchange_strong_explicit(&entryLock(entry), &expected,  \
                                                1, memory_order_acquire,       \
                                                memory_order_relaxed);         \
    })

#if 0
#define unlock(val) (*(val) = 0)
#define releaseEntryLock(entry) unlock(&entryLock(entry))
#endif

static bool loopyRingCommitBarrierNextNotifyLevel(loopyRingStage *stage,
                                                  uint32_t inputRingIdx,
                                                  ringCursorIdx ringPosition);
DK_INLINE_ALWAYS void processRingEntry(loopyRingStage *restrict const stage,
                                       ringEntryContainer *restrict const entry,
                                       const ringConsumerIdx consumer,
                                       const ringCursorIdx n,
                                       ring *restrict const r, const size_t i);

static void processEventFromNotification(loopyLoop *const l, const int fd,
                                         void *const arg, loopyAction mask) {
    (void)l;
    (void)mask;

    loopyRingStage *restrict const stage = arg;
    bool keepLooping = true;

/* storage for notification fd */
#if USE_EVENTFD
    /* we woke up; eventfd uses an 8 byte buffer for reading. */
    uint64_t b = 0;
    uint64_t *const buf = &b;
#else
    /* we woke up; consume notification byte(s) into zombie buffer */
    /* because this buffer is "append a byte to wake up," if we have
     * many notifications waiting, we want to clear them all at once,
     * so provide a big space to dump the alert buffer into. */
    /* NOTE: this isn't initialized with {0} because it shows up in
     *       performance traces! */
    uint8_t buf[64];
#endif

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
watchHowMyMemoriesCollect:
#endif

    do {
#if LOOPY_VERBOSE
        printf("[%d; %zu] checking %zu rings\n", stage->level,
               stage->instanceId, stageInputRingsCountCurrent(stage));
#endif

        /* loop over all rings to check for new entries */
        for (uint_fast32_t i = 0; i < stageInputRingsCountCurrent(stage); i++) {
            ring *restrict const r = stageInputRingRing(stage, i);
            ringCursorIdx *restrict const cursor =
                &stageInputRingCursor(stage, i);
            const ringConsumerIdx consumer = stageInputRingConsumer(stage, i);
            const ringBarrierIdx barrierCurrent =
                stageInputRingBarrier(stage, i);

#if LOOPY_VERBOSE
            printf("[%d; %zu] Checking ring %d...\n", stage->level,
                   stage->instanceId, i);
#endif

            ringCursorIdx n = *cursor;
            ringCursorIdx cursorUpperLimit = n;

            /* loop over available entries */
            if (!ringConsumerBarrierGetNext(r, &cursorUpperLimit,
                                            barrierCurrent)) {
                /* no entry available, try next ring */
                continue;
            }

#if 0
                if (true || cursorUpperLimit - n + 1 > 1) {
                    printf("[%p] Processing range [%" PRIu64 ", %" PRIu64 "]\n",
                           (void *)r, n, cursorUpperLimit);
                    printf("[%p] Found entry count: %" PRIu64 "\n", (void *)r,
                           cursorUpperLimit - n + 1);
                }
#endif

            for (; n <= cursorUpperLimit; n++) {
                /* get writeable entry */
                ringEntryContainer *restrict const entry = ringEntryWrite(r, n);

                /* Performance: Prefetch next entry while processing current.
                 * This hides memory latency by loading the next cache line
                 * while we're processing the current entry. */
                if (LIKELY(n + 1 <= cursorUpperLimit)) {
                    ringEntryContainer *restrict const nextEntry =
                        ringEntryWrite(r, n + 1);
                    PREFETCH_READ(nextEntry);
                }

#if 0
                printf("[%d; %d; %4" PRIu64
                       "] Processing entry with data %p...\n",
                       stage->level, stage->instanceId, n,
                       entry->content.content.data);
#endif
                processRingEntry(stage, entry, consumer, n, r, i);
            }

            /* update cached max position to highest processed entry. */
            *cursor = n;

            /* release entry */
            n--;
            ringConsumerBarrierReleaseEntry(r, consumer, n);
        }

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
        /* We cast 'overflowEntry' to 'ringEntryContainer' because
         * 'ringEntryContainer' is just a trailing-padded
         * container for 'loopyRingEntry' */
        processOverflow(stage->selfRing.singleConsumerOnly, stage,
                        processRingEntry(stage,
                                         (ringEntryContainer *)overflowEntry, 0,
                                         0, stage->selfRing.r, 0));
#endif

        /* consume notifications from fd */
        const ssize_t readEvents = read(fd, buf, sizeof(buf));

        /* If we read _nothing_ then we know we're finished processing for now.
         *
         * Note: we *always* loop a minimum of two times because we
         *       consume the notification fd at the *end* of our first
         *       loop. That means we can't tell if new events arrived
         *       _while_ we were looping, which means we need to loop
         *       again to check all the rings.
         *
         * The double loop isn't a problem because:
         *   a.) maybe we received new notifications while looping
         *       and now we can handle them again immediately without
         *       needing to sleep/wake through the event loop
         *     - OR -
         *   b.) we did process all pending entries, and one more loop
         *       over all rings will be quick since there's no real work staged.
         *
         * The extra loop doesn't impact performance in the empty case, but
         * can boost performance in the "would run again immediately anyway"
         * sitation since we don't need to wait for the kernel to wakeup our
         * notification fd again.
         *
         * We only stop looping when notification fd returns no more data.
         *
         * TODO: Modify loopy to accept a return value from processing
         * functions, then we can prevent starvation by only consuming about
         * 1,000(ish) new entries at a time before yielding back to loopy to run
         * timers, then call us again to resume processing. */
        if (readEvents <= 0) {
            keepLooping = false;
        }
    } while (keepLooping);
}

DK_INLINE_ALWAYS void processRingEntry(loopyRingStage *restrict const stage,
                                       ringEntryContainer *restrict const entry,
                                       const ringConsumerIdx consumer,
                                       const ringCursorIdx n,
                                       ring *restrict const r, const size_t i) {
    /* holder for next action */
    loopyRingNext next = {0};

    /* try to lock entry */
    if (stageNeedsLock(stage)) {
        if (acquireEntryLock(entry)) {
#if LOOPY_VERBOSE
            printf("[%d; %d] ACQUIRED lock!\n", stage->level,
                   stage->instanceId);
#endif
        } else {
/* we failed the lock so some other instance in
 * this stage must be processing it already.
 * skip current entry and try again. */
#if LOOPY_VERBOSE
            printf("[%d; %zu] failed to acquire lock!\n", stage->level,
                   stage->instanceId);
#endif
            return;
        }
    }

    /* process entry */
    stageFnRun(stage, &entry->content, &next);

#ifndef NDEBUG
    const bool isOverflow = consumer == 0 && i == 0 && n == 0;
#endif

    if (next.mode) {
        switch (next.mode) {
        case LOOPY_RING_NEXT_SINGLE:
            loopyRingPublishEntrySingleNotifySingle(stage, &entry->content,
                                                    next.level, next.instance);
            break;
        case LOOPY_RING_NEXT_SINGLE_RELEASE:
            loopyRingPublishEntrySingleNotifySingle(stage, &entry->content,
                                                    next.level, next.instance);
            assert(!isOverflow);
            ringConsumerBarrierReleaseEntry(r, consumer, n - 1);
            break;
        case LOOPY_RING_NEXT_LEVEL:
            loopyRingPublishEntrySelfNotifyLevel(stage, &entry->content,
                                                 next.instance);
            break;
        case LOOPY_RING_NEXT_RELEASE:
            assert(!isOverflow);
            ringConsumerBarrierReleaseEntry(r, consumer, n - 1);
            break;
        case LOOPY_RING_NEXT_BARRIER:
            assert(!isOverflow);
            loopyRingCommitBarrierNextNotifyLevel(stage, i, n);
            break;
        case LOOPY_RING_NEXT_SELF:
            loopyRingPublishEntrySingleNotifySingle(
                stage, &entry->content, stage->level, stage->instanceId);
            break;
        case LOOPY_RING_NEXT_NONE:
            break;
        default:
            assert(NULL && "Invalid next mode?");
            __builtin_unreachable();
        }
    }

    /* Note: we intentionally do NOT releaseEntryLock(entry) because
     *       the callback function determines whether to unlock
     *       an entry or not.
     *
     * A common use case is to acquire a lock and never release
     * it because the initial lock was taken by the new data owner,
     * and we don't want duplicate entry processing by
     * additional stage instances.
     *
     * The lock will be reset when a new entry is written to
     * the same ring slot. */
}

bool loopyRingLevelInitFromDesc(loopyRing *lr, loopyRingLevelDesc *ld) {
    return loopyRingLevelInit(
        lr, ld->name, ld->level, ld->instances, ld->fn, ld->consumers,
        ld->barriers, ld->entries, ld->acquireLock, ld->cron.fn, ld->cron.hz,
        ld->sleep.before.fn, ld->sleep.after.fn, ld->thread.init.fn,
        ld->thread.init.arg, ld->pinToCPU, ld->allowOverflow);
}

bool loopyRingLevelInit(loopyRing *lr, const char *name,
                        const loopyRingLevel level, const uint32_t count,
                        loopyRingProcessFn *const fn,
                        const size_t consumerCount, const size_t barrierCount,
                        const size_t entryCapacity, const bool acquireLock,
                        loopyRingCronFn *const fnCron, double hzCron,
                        loopyCallback *const beforeFn,
                        loopyCallback *const afterFn,
                        loopyRingThreadInitFn *const threadInitFn,
                        void *const threadInitArg, const bool pinLevelToCPU,
                        const bool allowOverflowBecauseWeAreSingleConsumer) {
    /* Init() always adds a new ring in inserted order which must
     * also be the level order in the level array. */
    assert(!lr->count || (int32_t)level >= lr->count);

    const size_t inCount = lr->count;
    lr->count = level + 1;

    assert(lr->count <= INT32_MAX);

    lr->stage = zrealloc(lr->stage, lr->count * sizeof(*lr->stage));
    lr->level = zrealloc(lr->level, lr->count * sizeof(*lr->level));

    /* Quick init all new levels to 0 count so they don't get caught up
     * in uninitialized reads under later count-dependent operations
     * (e.g. if this is just an empty skip level) */
    for (int32_t i = inCount; i < lr->count; i++) {
        loopyRingLevelCount(lr, i) = 0;
        loopyRingLevelCountShutdown(lr, i) = 0;
    }

    if (!count) {
        /* This is just a placeholder level... */
        return true;
    }

    loopyRingLevelFn(lr, level) = fn;
    loopyRingLevelCount(lr, level) = count;
    loopyRingLevelAcquireLock(lr, level) = acquireLock;
    loopyRingLevelPinToCPU(lr, level) = pinLevelToCPU;

    /* Create level-wide wakeup pipe/eventfd */
    loopyNiceServerDesc sdLevel = {.pipe.usePipe = true,
#if USE_EVENTFD
                                   .pipe.useEventFd = true
#endif
    };

    /* If we ONLY want the pipe/eventfd created, we don't need a loop */
    loopyNiceServerCreateSockets(NULL, &sdLevel);

    loopyRingLevelPipe(lr, level).readFd = sdLevel.pipe.readFd;
    loopyRingLevelPipe(lr, level).writeFd = sdLevel.pipe.writeFd;

    /* Now create stage instances of card 'count' themselves */
    /* populate 'count' instances at this stage level */
    lr->stage[level] = zcalloc(count, sizeof(*lr->stage[level]));

    /* create+attach+initialize 'count' instances of 'stage' in this level */
    for (uint32_t i = 0; i < count; i++) {
        loopyRingStage *restrict stage = zcalloc(1, sizeof(*stage));

        *stage = (loopyRingStage){.name = name,
                                  .lr = lr,
                                  .level = level,
                                  .instanceId = i,
                                  .init.fn = threadInitFn,
                                  .init.arg = threadInitArg};

        stageLevelInstance(lr, level, i) = stage;

        if (!loopyInit(&stage->loop, 511)) {
            /* TODO: cleanup LR state created above for this failed stage */
            return false;
        }

        if (fnCron && hzCron > 0) {
            /* Auto-converts 'hzCron' from a HZ value to the microsecond repeat
             * value parameter for loopyRegisterTimer() */
            if (!loopyRegisterTimer(&stage->loop, 100, (uint64_t)1e6 / hzCron,
                                    fnCron, stage)) {
                /* NOTE: NO ERROR REPORTING HERE! If the register fails, we just
                 * fail to enable this cron... silently... which is bad. */
            }
        }

        loopySetBeforeSleepCallback(&stage->loop, beforeFn, stage);
        loopySetAfterSleepCallback(&stage->loop, afterFn, stage);

        /* Only create ring if consumers were requested. */
        if (consumerCount > 0) {
            stage->selfRing.r =
                ringNew(consumerCount, barrierCount, entryCapacity);

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
            if (allowOverflowBecauseWeAreSingleConsumer) {
                assert(consumerCount == 1);
                stage->selfRing.singleConsumerOnly = true;
                allocateOverflow(stage);
                assert(stageOverflowQueue(stage)->stqh_last);
            }
#else
            (void)allowOverflowBecauseWeAreSingleConsumer;
#endif

#if 0
        printf("[%p] Created for ring: %s\n", (void *)stage->selfRing.r, name);
#endif
        }

        loopyNiceServerDesc sd = {.clientData = stage,
                                  .cb = processEventFromNotification,
                                  .pipe.usePipe = true,
#if USE_EVENTFD
                                  .pipe.useEventFd = true
#endif
        };

        /* We need to encapsulate our current event loop inside
         * a temporary loopyNice so it'll create the pipes for us
         * and register the read end for reading. */
        loopyNice ln = {.loop = &stage->loop};
        loopyNiceServerCreateSocketsAndListen(&ln, &sd);

        stage->pipe.readFd = sd.pipe.readFd;
        stage->pipe.writeFd = sd.pipe.writeFd;

        /* Also listen for single-shot level-wide notifications! */
        sd.pipe.readFd = loopyRingLevelPipe(lr, level).readFd;
        loopyNiceServerListenToSockets(&ln, &sd);
    }

    return true;
}

static void growInputRings(loopyRingStage *stage, const size_t growBy) {
    stageInputRingsCountTotal(stage) += growBy;

    stage->inputRing =
        zrealloc(stage->inputRing,
                 stageInputRingsCountTotal(stage) * sizeof(*stage->inputRing));

    /* zero out all new ring positions for data sanity */
    for (size_t i = stageInputRingsCountCurrent(stage);
         i < stageInputRingsCountTotal(stage); i++) {
        stageInputRing(stage, i) = (loopyRingStageInputRing_){0};
    }
}

bool loopyRingLevelAttachFromTopo(loopyRing *lr, loopyRingTopoDesc *td) {
    if (td->inputIsSelf) {
        return loopyRingLevelAttachInputSelf(lr, td->level, td->barrier,
                                             td->barrierNext, td->levelNext);
    }

    return loopyRingLevelAttachInputLevelWide(lr, td->level, td->inputLevel,
                                              td->barrier, td->barrierNext,
                                              td->levelNext);
}

/* Attach entire level 'levelReadForInput' as input rings for entire 'level' */
bool loopyRingLevelAttachInputLevelWide(loopyRing *lr,
                                        const loopyRingLevel level,
                                        const loopyRingLevel levelReadForInput,
                                        const ringBarrierIdx barrier,
                                        const ringBarrierIdx barrierNext,
                                        const uint32_t levelNext) {
    /* populate 'inputRing' with 'selfRing' for each stage instance
     * at level 'levelReadForInput' */
    const uint32_t inputLevelCount = loopyRingLevelCount(lr, levelReadForInput);

    /* For each stage instance at 'level',
     * attach every ring from 'levelReadForInput' */
    for (uint32_t i = 0; i < loopyRingLevelCount(lr, level); i++) {
        loopyRingStage *restrict stage = stageLevelInstance(lr, level, i);

        growInputRings(stage, inputLevelCount);
        const uint32_t initialInputCount = stageInputRingsCountCurrent(stage);

        /* add rings for every instance in 'levelReadForInput' to 'stage'. */
        for (uint32_t j = 0; j < loopyRingLevelCount(lr, levelReadForInput);
             j++) {
            const uint32_t inputIdx = initialInputCount + j;
            stageInputRingRing(stage, inputIdx) =
                stageSelfRing(lr, levelReadForInput, j);
            stageInputRingBarrier(stage, inputIdx) = barrier;
            stageInputRingBarrierNext(stage, inputIdx) = barrierNext;
            stageInputRingLevelNext(stage, inputIdx) = levelNext;

            stageInputRingsCountCurrent(stage)++;

            if (!ringConsumerRegister(
                    stageInputRingRing(stage, inputIdx),
                    &stageInputRingCursor(stage, inputIdx),
                    &stageInputRingConsumer(stage, inputIdx))) {
                assert(NULL && "no consumer slots available?");
            }
        }
    }

    return true;
}

bool loopyRingLevelAttachInputSelf(loopyRing *lr, const loopyRingLevel level,
                                   const ringBarrierIdx barrier,
                                   const ringBarrierIdx barrierNext,
                                   const uint32_t levelNext) {
    /* Attach our 'selfRing' to the input for its own stage. */
    /* Use when another stage writes *directly* into the target ring.
     * This also means we don't "own" our self ring since we will
     * never actually write to it. We only read from our "self" ring. */
    for (uint32_t i = 0; i < loopyRingLevelCount(lr, level); i++) {
        loopyRingStage *restrict stage = stageLevelInstance(lr, level, i);

        const uint32_t initialInputCount = stageInputRingsCountCurrent(stage);
        const uint32_t inputIdx = initialInputCount + 0;

        growInputRings(stage, 1);

        stageInputRingRing(stage, inputIdx) = stageSelfRing(lr, level, i);
        stageInputRingBarrier(stage, inputIdx) = barrier;
        stageInputRingBarrierNext(stage, inputIdx) = barrierNext;
        stageInputRingLevelNext(stage, inputIdx) = levelNext;
        stageInputRingsCountCurrent(stage)++;

        if (!ringConsumerRegister(stageInputRingRing(stage, inputIdx),
                                  &stageInputRingCursor(stage, inputIdx),
                                  &stageInputRingConsumer(stage, inputIdx))) {
            assert(NULL && "no consumer slots available?");
        }
    }

    return true;
}

/* The first half of 'publishEntry' */
loopyRingEntry *loopyRingStageNextEntry(loopyRingStage *stage,
                                        ringCursorIdx *cursor,
                                        bool *isOverflow) {
    /* Get position we can write to */
    while (!ringPublisherMultiEntryGetNext(stage->selfRing.r, cursor)) {
        /* No entries are available!
         *
         * If we ONLY have one consumer, we can create a new entry in an
         * overflow queue.
         *
         * If we have multiple consumers, they each need to track their
         * consumption position, so we can't use just a single overflow queue,
         * so sleep until an entry becomes available.
         * Note: Not using the overflow queue can result in deadlocks if
         * a consumer is re-inserting into its own ring without any available
         * entries (so it can't clear an entry to insert an entry, and it'll
         * just spin sleep forever waiting for a slot to become free, which can
         * never happen since the worker is blocked on insert) */
        /* Also overflow appending is an unexpected temporary condition so
         * we are fine with some in-line allocations here. */
#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
        *isOverflow = true;
        getOverflow(stage->selfRing.singleConsumerOnly);
        /* note: addOverflow() macro returns from this function */
#endif
        /* If we fail to write, block in a loop until we *can* write.
         *
         * Right now we don't have a non-blocking-on-unavailable-slot
         * publish because we don't want to expose failed-to-write error
         * conditions all the way up. */
        nanosleep(&(const struct timespec){0, 64}, NULL);
        atomic_fetch_add_explicit(&stage->overflows, 1, memory_order_relaxed);
    }

    /* Get entry we can write to */
    ringEntryContainer *entry = ringEntryWrite(stage->selfRing.r, *cursor);

    return &entry->content;
}

/* The second half of 'publishEntry' */
void loopyRingStageNotifyCursorReady(loopyRingStage *stage,
                                     loopyRingEntry *newEntry,
                                     ringCursorIdx cursor, bool isOverflow) {
    if (isOverflow) {
        submitOverflow(stage, newEntry);
    } else {
        /* Mark entry as ready for processing at 'barrier' */
        ringPublisherMultiEntryCommit(stage->selfRing.r, cursor, 0);
    }
}

static bool publishEntry(loopyRingStage *restrict stage,
                         const loopyRingEntry *restrict newEntry) {
    ringCursorIdx cursor;

    /* Get position we can write to */
    while (!ringPublisherMultiEntryGetNext(stage->selfRing.r, &cursor)) {
        /* No entries are available!
         *
         * If we ONLY have one consumer, we can create a new entry in an
         * overflow queue.
         *
         * If we have multiple consumers, they each need to track their
         * consumption position, so we can't use just a single overflow queue,
         * so sleep until an entry becomes available.
         * Note: Not using the overflow queue can result in deadlocks if
         * a consumer is re-inserting into its own ring without any available
         * entries (so it can't clear an entry to insert an entry, and it'll
         * just spin sleep forever waiting for a slot to become free, which can
         * never happen since the worker is blocked on insert) */
        /* Also overflow appending is an unexpected temporary condition so
         * we are fine with some in-line allocations here. */
#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
        addOverflow(stage->selfRing.singleConsumerOnly, stage, newEntry);
        /* note: addOverflow() macro returns from this function */
#endif
        /* If we fail to write, block in a loop until we *can* write.
         *
         * Right now we don't have a non-blocking-on-unavailable-slot
         * publish because we don't want to expose failed-to-write error
         * conditions all the way up. */
        nanosleep(&(const struct timespec){0, 64}, NULL);
        atomic_fetch_add_explicit(&stage->overflows, 1, memory_order_relaxed);
    }

    /* Get entry we can write to */
    ringEntryContainer *entry = ringEntryWrite(stage->selfRing.r, cursor);

    /* Copy 'newEntry' into 'entry' content */
    entry->content = *newEntry;

    /* Mark entry as ready for processing at 'barrier' */
    ringPublisherMultiEntryCommit(stage->selfRing.r, cursor, 0);

    return true;
}

bool loopyRingPublishEntrySingle(loopyRing *lr, const loopyRingEntry *entry,
                                 const loopyRingLevel targetLevel,
                                 const uint32_t instance) {
    return publishEntry(stageLevelInstance(lr, targetLevel, instance), entry);
}

DK_INLINE_ALWAYS void pushNotification(loopyRingStage *stage) {
#if USE_EVENTFD
    /* eventfd requires all input be exactly 8 bytes. */
    static const uint64_t ok = 1;
#else
    static const uint8_t ok = 1;
#endif

    write(stage->pipe.writeFd, &ok, sizeof(ok));
}

DK_INLINE_ALWAYS void pushNotificationLevel(loopyRingLevelDetails *level) {
#if USE_EVENTFD
    /* eventfd requires all input be exactly 8 bytes. */
    static const uint64_t ok = 1;
#else
    static const uint8_t ok = 1;
#endif

    write(level->pipe.writeFd, &ok, sizeof(ok));
}

/* publish to every instance at [targetLevel] and notify every instance too */
bool loopyRingPublishEntryLevelWideNotifyAll(loopyRingStage *stage,
                                             const loopyRingEntry *entry,
                                             const loopyRingLevel targetLevel) {
    const loopyRing *restrict lr = stage->lr;
    bool status = true;
    for (uint32_t i = 0; i < loopyRingLevelCount(lr, targetLevel); i++) {
        status |= publishEntry(stageLevelInstance(lr, targetLevel, i), entry);
        pushNotification(stageLevelInstance(lr, targetLevel, i));
    }

    return status;
}

/* publish [targetLevel][instance] then notify all instances at [notifyLevel] */
bool loopyRingPublishEntrySingleNotifyLevel(loopyRingStage *stage,
                                            const loopyRingEntry *entry,
                                            const loopyRingLevel targetLevel,
                                            const uint32_t instance,
                                            const loopyRingLevel notifyLevel) {
    const loopyRing *restrict lr = stage->lr;

    publishEntry(stageLevelInstance(lr, targetLevel, instance), entry);

    pushNotificationLevel(&loopyRingLevel(lr, notifyLevel));

    return true;
}

bool loopyRingPublishEntrySelfNotifyLevel(loopyRingStage *stage,
                                          const loopyRingEntry *entry,
                                          const loopyRingLevel notifyLevel) {
    loopyRing *restrict lr = stage->lr;

    publishEntry(stage, entry);

    pushNotificationLevel(&loopyRingLevel(lr, notifyLevel));

    return true;
}

bool loopyRingPublishEntrySelfNotifySingle(loopyRingStage *stage,
                                           const loopyRingEntry *entry,
                                           const loopyRingLevel notifyLevel,
                                           const uint32_t instance) {
    loopyRing *restrict lr = stage->lr;

    publishEntry(stage, entry);
    pushNotification(stageLevelInstance(lr, notifyLevel, instance));

    return true;
}

static bool
loopyRingCommitBarrierNextNotifyLevel(loopyRingStage *stage,
                                      const uint32_t inputRingIdx,
                                      const ringCursorIdx ringPosition) {
    const ringBarrierIdx barrierNext =
        stageInputRingBarrierNext(stage, inputRingIdx);
    const ringBarrierIdx levelNext =
        stageInputRingLevelNext(stage, inputRingIdx);

    loopyRing *restrict lr = stage->lr;
    ring *restrict r = stageInputRingRing(stage, inputRingIdx);
    ringPublisherMultiEntryCommit(r, ringPosition, barrierNext);

    pushNotificationLevel(&loopyRingLevel(lr, levelNext));

    return true;
}

/* Publish to [targetLevel][instance] then notify same stage of publish */
bool loopyRingPublishEntrySingleNotifySingle(loopyRingStage *stage,
                                             const loopyRingEntry *entry,
                                             const loopyRingLevel targetLevel,
                                             const uint32_t instance) {
    loopyRing *restrict lr = stage->lr;
    loopyRingStage *restrict targetStage =
        stageLevelInstance(lr, targetLevel, instance);

    publishEntry(targetStage, entry);
    pushNotification(targetStage);

    return true;
}

void loopyRingDeinit(loopyRing *lr) {
    /* Yes, this int32_t is correct because 'lr->count' is signed because
     * we count down from high to '< 0' for reverse-level-initialization */
    for (int32_t level = 0; level < lr->count; level++) {
        for (uint32_t i = 0; i < loopyRingLevelCount(lr, level); i++) {
            loopyRingStage *instance = stageLevelInstance(lr, level, i);

            ringFree(instance->selfRing.r);
            loopyDelete(&instance->loop);
            close(instance->pipe.readFd);

            if (instance->pipe.readFd != instance->pipe.writeFd) {
                close(instance->pipe.writeFd);
            }

            zfree(instance->inputRing);

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
            freeOverflow(instance);
#endif
            *instance = (loopyRingStage){0};
            zfree(instance);
        }

        zfree(lr->stage[level]);
    }

    zfree(lr->stage);
    zfree(lr->level);
}

void loopyRingFree(loopyRing *lr) {
    if (lr) {
        loopyRingDeinit(lr);
        zfree(lr);
    }
}

static void *stageInstanceThread(void *arg) {
    loopyRingStage *restrict const stage = arg;

    if (stage->init.fn) {
        stage->init.fn(stage, stage->init.arg);
    }

    if (stage->level == LOOPY_RING_LEVEL_START) {
        /* run stage 0 fn directly because it's
         * what *starts* the tree processing.
         *
         * stage 0 never has any input rings to read
         * from, so we can't wait on an input pipe
         * to wake it up.
         *
         * the stage 0 fn should run its own internal
         * event loop processing events from the outside world.
         *
         * stages > 0 only process events internal to the
         * loopyRing itself (as initially generated by stage 0). */
        stageFnRun(stage, NULL, NULL);
    } else {
        /* process events started at '0' */
        /* yield all control to event loop */
        loopyMain(&stage->loop);
    }

    return NULL;
}

static bool threadSpawn(pthread_t *const thread, void *(*fn)(void *),
                        void *const arg) {
    pthread_attr_t attr;

    if (pthread_attr_init(&attr)) {
        return false;
    }

    if (pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_JOINABLE)) {
        pthread_attr_destroy(&attr);
        return false;
    }

    if (pthread_create(thread, &attr, fn, arg)) {
        pthread_attr_destroy(&attr);
        return false;
    }

    /* View these names with:
     *      ps H -o 'pid tid cmd comm' a
     */
    loopyRingStage *stage = arg;
    char pthreadName[16] = {0};
    snprintf(pthreadName, sizeof(pthreadName), "%s %d", stage->name,
             stage->instanceId);
#if DK_OS_LINUX
    pthread_setname_np(stage->thread, pthreadName);
#elif DK_OS_APPLE
    pthread_setname_np(pthreadName);
#endif

    return true;
}

/* Slow path, startup initialization */
bool loopyRingStart(loopyRing *const lr) {
    /* do we really care about this alignment? it would end up being kinda bad
     * when running under huge pages of MB or GB in size.
     * We care about cache-line level alignment, not page-level alignment. */
#if 0
    /* We want 'lr->level' to be aligned to a page boundary for better
     * access performance, but we realloc() it a few times during level
     * creation and realloc() may assign it away from the initial alignment.
     *
     * So, *if* 'lr->level' isn't properly aligned, realign it here.
     *
     * We have proper alignment if the final 12 bits (assuming 4k PAGE_SIZE)
     * of 'lr->level' pointer are zero; else, it's not aligned to a local
     * PAGE_SIZE boundary and we can re-align then copy data into place. */
    if (((uintptr_t)lr->level & (PAGE_SIZE_RUNTIME - 1)) != 0) {
        void *previous = lr->level;
        const size_t levelSize = lr->count * sizeof(*lr->level);
        zmemalign((void **)&lr->level, PAGE_SIZE_RUNTIME, levelSize);
        memcpy(lr->level, previous, levelSize);
        zfree(previous);
    }
#endif

#if LR_ENABLE_PINNING
    if (lr->cpuCount) {
        /* On Linux, pin each worker to a CPU. */
        /* By default, we walk the CPUs by a 2 count because we expect
         * each two pairs to be two SMT on one CPU.
         * If we run out of CPUs, we loop again and use the odd ones the
         * next time around, then alternate base +2 offsets until all stages
         * have been pinned to CPUs. */
        const size_t setSize = CPU_ALLOC_SIZE(lr->cpuCount);
        cpu_set_t *cpusForThread = CPU_ALLOC(lr->cpuCount);

        /* Track current CPU and offset for SMT-aware pinning */
        int32_t currentCPU = 0;
        int32_t baseOffset = 0;

        for (int32_t level = 0; level < lr->count; level++) {
            /* If CPU pinning *not* requested, jump to next level. */
            if (!lr->level[level].pinToCPU) {
                continue;
            }

            for (uint32_t i = 0; i < loopyRingLevelCount(lr, level); i++) {
                loopyRingStage *const stage = stageLevelInstance(lr, level, i);

                CPU_ZERO_S(setSize, cpusForThread);
                CPU_SET_S(currentCPU, setSize, cpusForThread);

                /* Jump to next CPU (skip SMT sibling) */
                currentCPU += 2;

                /* If we grew outside our CPU count, restart at new offset.
                 * This ensures we use SMT siblings only after exhausting
                 * all physical cores. */
                if (currentCPU >= lr->cpuCount) {
                    baseOffset++;
                    currentCPU = baseOffset % lr->cpuCount;
                }

                pthread_setaffinity_np(stage->thread, setSize, cpusForThread);
            }
        }

        CPU_FREE(cpusForThread);
    }
#endif

    assert(lr->count > 0);
    assert(lr->count < INT32_MAX);

    /* launch levels in *reverse* order. When level 0 starts,
     * we want it to be immediately available to process requests,
     * so all child levels need to already be running. */
    for (int32_t level = lr->count - 1; level >= 0; level--) {
        /* spawn all instances at this level */
        for (uint32_t i = 0; i < loopyRingLevelCount(lr, level); i++) {
            loopyRingStage *const stage = stageLevelInstance(lr, level, i);

            threadSpawn(&stage->thread, stageInstanceThread, stage);
        }
    }

    /* wait for all instances to shutdown from top down */
    for (int32_t level = 0; level < lr->count; level++) {
        for (uint32_t i = 0; i < loopyRingLevelCount(lr, level); i++) {
            loopyRingStage *const stage = stageLevelInstance(lr, level, i);
            pthread_join(stage->thread, NULL);
        }
    }

    /* Cleanup! */
    loopyRingDeinit(lr);
    return true;
}

/* Stop the event loop for this stage so no further data will be processed. */
/* (does not check state or status of any pending ring buffer entries) */
bool loopyRingStageHaltComply(loopyRingStage *stage) {
    loopyStop(&stage->loop);
    loopyRingLevelCountShutdown(stage->lr, stage->level)++;
    return true;
}

/* If this instance has no remaining data in its ring buffer, halt. */
/* Note: there is no locking here, so we are assuming no data is delivered after
 * our initial check.  The intended use case is for "drawing down" or draining
 * existing usage, not for ensuring no data is being added. */
bool loopyRingStageHaltIfAllProcessed(loopyRingStage *stage) {
    if (loopyRingStageFullyProcessed(stage)) {
        return loopyRingStageHaltComply(stage);
    }

    return false;
}

/* What is the level for this instance? */
loopyRingLevel loopyRingStageLevel(const loopyRingStage *stage) {
    return stage->level;
}

/* Is this one instance fully processed? */
bool loopyRingStageFullyProcessed(const loopyRingStage *stage) {
    /* No ring means no entries to process! */
    if (!stage->selfRing.r) {
        return true;
    }

    assert(ringEntirelyConsumed(stage->selfRing.r) ==
           ringFullyProcessed(stage->selfRing.r));
    return ringEntirelyConsumed(stage->selfRing.r);
}

/* Returns true if all stages of this level have no unprocessed entries. */
/* Returns false if unprocessed entries exist in this level */
bool loopyRingLevelFullyProcessed(const loopyRingStage *stage) {
    const size_t level = stage->level;
    const size_t instances = loopyRingLevelCount(stage->lr, level);

    /* For each stage/instance in this level, check if complete.
     * If all instances are complete, return success. */
    for (size_t i = 0; i < instances; i++) {
        const loopyRingStage *checkStage =
            stageLevelInstance(stage->lr, level, i);

        /* No ring means no entries to process! */
        if (!checkStage->selfRing.r) {
            continue;
        }

        if (!ringEntirelyConsumed(checkStage->selfRing.r)) {
            return false;
        }
    }

    return true;
}

/* Can this entire level go away now? */
bool loopyRingLevelCanHalt(loopyRingStage *stage, const loopyRingLevel level) {
    const size_t totalInstances = loopyRingLevelCount(stage->lr, level);
    const size_t completeInstances =
        loopyRingLevelCountShutdown(stage->lr, level);

    /* If more instances finished than exist, what happened? */
    assert(completeInstances <= totalInstances);

#if 0
    printf("[%p] Total vs complete: %zu v. %zu\n", (void *)stage,
           totalInstances, completeInstances);
#endif

    return totalInstances == completeInstances;
}

bool loopyRingStageCanHalt(loopyRingStage *stage) {
    const loopyRingLevel levelOfStage = loopyRingStageLevel(stage);

    /* level 0 can always halt because it has no incoming levels */
    if (levelOfStage == 0) {
        return true;
    }

    /* We can only halt this 'stage' if the entire parent level is already
     * halted. */
    return loopyRingLevelCanHalt(stage, levelOfStage - 1);
}
