#pragma once

#ifndef _DARWIN_C_SOURCE
#define _DARWIN_C_SOURCE 1
#endif

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <stddef.h> /* size_t */
#include <stdint.h>

#include "loopyRingCommon.h"

typedef enum loopyRingLevel {
    LOOPY_RING_LEVEL_START = 0,
    LOOPY_RING_LEVEL_1,
    LOOPY_RING_LEVEL_2,
    LOOPY_RING_LEVEL_3,
    LOOPY_RING_LEVEL_4,
    LOOPY_RING_LEVEL_5,
    LOOPY_RING_LEVEL_6,
    LOOPY_RING_LEVEL_7,
    LOOPY_RING_LEVEL_8,
    LOOPY_RING_LEVEL_9,
    LOOPY_RING_LEVEL_MAX
} loopyRingLevel;

typedef enum loopyRingNextPublishMode {
    LOOPY_RING_NEXT_NONE = 0,
    LOOPY_RING_NEXT_SINGLE,
    LOOPY_RING_NEXT_SINGLE_RELEASE,
    LOOPY_RING_NEXT_RELEASE,
    LOOPY_RING_NEXT_LEVEL,
    LOOPY_RING_NEXT_BARRIER,
    LOOPY_RING_NEXT_SELF,
} loopyRingNextPublishMode;

typedef struct loopyRingNext {
    loopyRingNextPublishMode mode;
    loopyRingLevel level;
    uint32_t instance;
} loopyRingNext;

/* Forward declarations for timerWheel types */
typedef struct timerWheel timerWheel;
typedef uint64_t timerWheelId;

struct loopyRingStage;
typedef void(loopyRingProcessFn)(struct loopyRingStage *stage,
                                 loopyRingEntry *entry, loopyRingNext *next);
typedef bool(loopyRingCronFn)(timerWheel *tw, timerWheelId id,
                              void *clientData);
typedef bool(loopyRingThreadInitFn)(struct loopyRingStage *stage,
                                    void *clientData);

/* (8 * 3) + (8 * 3) = 48 byte struct */
typedef struct loopyRingStageInputRing_ {
    ring *r;
    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    size_t levelNext;
    size_t barrier;
    size_t barrierNext;
} loopyRingStageInputRing_;

struct loopyRing;

/* this is a giant struct with lots of things directly included */
typedef struct loopyRingStage {
    struct loopyRing *lr;
    const char *name;
    pthread_t thread;
    loopyRingLevel level;
    uint32_t instanceId;

    /* times publishers failed to insert into ring because it was full */
    _Atomic uint64_t overflows;

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
    loopyRingOverflow *overflowQueue;
#endif

    struct {
        ring *r;
#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
        bool singleConsumerOnly;
#endif
    } selfRing;

    /* Array of rings to check for new entries. */
    loopyRingStageInputRing_ *inputRing;

    size_t inputRingsCountCurrent; /* number of populated inputRing */
    size_t inputRingsCountTotal;   /* allocated extent of inputRing */

    loopyLoop loop;

    struct {
        int writeFd;
        int readFd;
    } pipe;

    bool active; /* true: stage instance isn't sleeping. */

    struct {
        loopyRingThreadInitFn *fn;
        void *arg;
    } init;
} loopyRingStage;

typedef struct loopyRingLevelDetails {
    loopyRingProcessFn *fn;
    uint64_t count;

    /* Number of instances successfully shutdown.
     * This level can be halted when countShutdown == count */
    _Atomic uint64_t countShutdown;

    /* Allow level-wide announcements too! */
    struct {
        int writeFd;
        int readFd;
    } pipe;

    /* when true: all workers wake up and attempt to acquire entry, but only
     * one worker can win claim over the entry. */
    uint64_t acquireExclusiveEntryLock;

    /* when true: pin workers across cores */
    bool pinToCPU;
} loopyRingLevelDetails;

typedef struct loopyRing {
    /* array of levels of array of stages */
    /* used as:
     *   lr->stage[level][instance] = stagePtr */
    loopyRingStage ***stage;

    /* array of level-wide implementation requirements */
    loopyRingLevelDetails *level;

    void *data; /* user pass-through data */

    /* number of levels; 2 billion should be enough.
     * 'int32_t' because we count down from high->0 on create */
    int32_t count;
    int32_t cpuCount; /* used for thread affinity binding/pinning */
} loopyRing;

typedef struct loopyRingLevelDesc {
    const char *name;
    size_t level;
    size_t instances;
    loopyRingProcessFn *fn;
    size_t consumers;
    size_t barriers;
    size_t entries;
    struct {
        loopyRingCronFn *fn;
        double hz;
    } cron;

    struct {
        struct {
            loopyRingThreadInitFn *fn;
            void *arg;
        } init;
    } thread;

    struct {
        struct {
            loopyCallback *fn;
        } before;

        struct {
            loopyCallback *fn;
        } after;
    } sleep;

    bool acquireLock;
    bool pinToCPU;

    /* when true: allow overflow to secondary queue if ring is full instead
     * of using nanosleep() to wait for an open slot. Can prevent deadlocks
     * when writing into self ring when ring is already full. */
    bool allowOverflow;
} loopyRingLevelDesc;

typedef struct loopyRingTopoDesc {
    size_t level;
    size_t inputLevel;
    ringBarrierIdx barrier;
    ringBarrierIdx barrierNext;
    uint32_t levelNext;
    bool inputIsSelf;
} loopyRingTopoDesc;

/* Returns the entry inside the ring, allowing a user to modify the entry
 * directly without a whole copy as the normal publish protocol goes.
 *
 * This separation requires another explicit NotifyCursorReady with the overflow
 * status and the entry again (so if it _is_ overflow, the overflow can copy the
 * entry itself on submit). */
loopyRingEntry *loopyRingStageNextEntry(loopyRingStage *stage,
                                        ringCursorIdx *cursor,
                                        bool *isOverflow);
void loopyRingStageNotifyCursorReady(loopyRingStage *stage,
                                     loopyRingEntry *newEntry,
                                     ringCursorIdx cursor, bool isOverflow);

bool loopyRingLevelInitFromDesc(loopyRing *lr, loopyRingLevelDesc *ld);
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
                        const bool allowOverflowBecauseWeAreSingleConsumer);

bool loopyRingLevelAttachFromTopo(loopyRing *lr, loopyRingTopoDesc *td);
bool loopyRingLevelAttachInputLevelWide(
    loopyRing *lr, const loopyRingLevel level, loopyRingLevel levelReadForInput,
    ringBarrierIdx barrier, ringBarrierIdx barrierNext, uint32_t levelNext);

bool loopyRingLevelAttachInputSelf(loopyRing *lr, loopyRingLevel level,
                                   ringBarrierIdx barrier,
                                   ringBarrierIdx barrierNext,
                                   uint32_t levelNext);

bool loopyRingPublishEntryLevelWideNotifyAll(loopyRingStage *stage,
                                             const loopyRingEntry *entry,
                                             loopyRingLevel targetLevel);

bool loopyRingPublishEntrySingle(loopyRing *lr, const loopyRingEntry *entry,
                                 loopyRingLevel targetLevel, uint32_t instance);

bool loopyRingPublishEntrySelfNotifyLevel(loopyRingStage *stage,
                                          const loopyRingEntry *entry,
                                          loopyRingLevel notifyLevel);

bool loopyRingPublishEntrySelfNotifySingle(loopyRingStage *stage,
                                           const loopyRingEntry *entry,
                                           const loopyRingLevel notifyLevel,
                                           const uint32_t instance);

bool loopyRingPublishEntrySingleNotifyLevel(loopyRingStage *stage,
                                            const loopyRingEntry *entry,
                                            loopyRingLevel targetLevel,
                                            uint32_t instance,
                                            loopyRingLevel notifyLevel);

bool loopyRingPublishEntrySingleNotifySingle(loopyRingStage *stage,
                                             const loopyRingEntry *entry,
                                             loopyRingLevel targetLevel,
                                             uint32_t instance);

bool loopyRingStart(loopyRing *lr);

void loopyRingDeinit(loopyRing *lr);
void loopyRingFree(loopyRing *lr);

/* Stage helpers */
bool loopyRingStageHaltComply(loopyRingStage *stage);
bool loopyRingStageCanHalt(loopyRingStage *stage);
bool loopyRingStageHaltIfAllProcessed(loopyRingStage *stage);
loopyRingLevel loopyRingStageLevel(const loopyRingStage *stage);
bool loopyRingStageFullyProcessed(const loopyRingStage *stage);
bool loopyRingLevelFullyProcessed(const loopyRingStage *stage);
