#pragma once

#include "loopyRingCommon.h"

/* Forward declarations for timerWheel types */
typedef struct timerWheel timerWheel;
typedef uint64_t timerWheelId;
typedef bool timerWheelCallback(timerWheel *tw, timerWheelId id,
                                void *clientData);

struct loopyRingSingle;

typedef void(loopyRingSingleProcessFn)(struct loopyRingSingle *lrs,
                                       loopyRingEntry *entry);

typedef struct loopyRingSingleStageInputRingSingle_ {
    ring *r;
    ringCursorIdx cursor;
    ringConsumerIdx consumer;
} loopyRingSingleStageInputRingSingle_;

typedef struct loopyRingSingle {
    loopyLoop loop;
    uint8_t *name;
    void *userData;
    _Atomic uint64_t overflows;

    struct {
        ring *r;
        ringCursorIdx cursorInput;
        ringConsumerIdx consumerId;
    } ringState;

    loopyRingSingleProcessFn *fn;

    struct {
        int writeFd;
        int readFd;
    } pipe;

    /* If using overflow queue, but overflow queue mechanism doesn't work with
     * our default method of multi-process-capable additions since allocations
     * on a parent process can't be read into the child process. */
    loopyRingOverflow *overflowQueue;

#if 0
    /* Just entries so our commong loopyRing/Single debug prints don't fail. */
    int level;
    int instanceId;
#endif
} loopyRingSingle;

bool loopyRingSingleInit(loopyRingSingle *lrs, const char *name,
                         loopyRingSingleProcessFn *fn, size_t entryCapacity);
void loopyRingSingleReset(loopyRingSingle *lrs);
bool loopyRingSingleStart(loopyRingSingle *lrs);
bool loopyRingSingleStartWithTimer(loopyRingSingle *lrs, timerWheelCallback *cb,
                                   uint64_t intervalHZ, void *clientData);
void loopyRingSingleStop(loopyRingSingle *lrs);

bool loopyRingSinglePublishNotify(loopyRingSingle *lrs,
                                  const loopyRingEntry *entry);
bool loopyRingSinglePublish(loopyRingSingle *lrs, const loopyRingEntry *entry);
bool loopyRingSingleNotify(const loopyRingSingle *lrs);

void loopyRingSingleDeinit(loopyRingSingle *lrs);
void loopyRingSingleFree(loopyRingSingle *lrs);
