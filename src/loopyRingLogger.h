#pragma once

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifndef LOOPY_RING_LOGGER_APPROX_MAX_LOG_LENGTH
#define LOOPY_RING_LOGGER_APPROX_MAX_LOG_LENGTH 512
#endif

typedef struct loopyRingEntryLogger {
    uint8_t content[LOOPY_RING_LOGGER_APPROX_MAX_LOG_LENGTH - sizeof(uint16_t)];
    uint16_t length : 10;        /* max line is sizeof(content) */
    uint16_t logLevel : 5;       /* log levels range between 0 and 7 */
    uint16_t printTimestamp : 1; /* bool; true if prepend ts to log line */
    /* note: there are unused bits in the 2 bytes above we can still steal */
#if 0
    struct {
        struct loopyRingEntry *stqe_next; /* for overflow queue usage */
    } overflowQueueNext;
#endif
} loopyRingEntryLogger;

/* Ick, lots of cache lines, but at least it's all together */
_Static_assert(sizeof(loopyRingEntryLogger) ==
                   LOOPY_RING_LOGGER_APPROX_MAX_LOG_LENGTH,
               "Logger Ring Entry Weirdly Sized?");

#define LOOPY_RING_CUSTOM_ENTRY loopyRingEntryLogger

#include "loopyRingCommon.h"

struct loopyRingLogger;

typedef void(loopyRingLoggerProcessFn)(struct loopyRingLogger *lrs,
                                       loopyRingEntryLogger *entry);

typedef void(loopyRingLoggerCronFn)(struct loopyRingLogger *lrs);

typedef struct loopyRingLoggerStageInputRingLogger_ {
    ring *r;
    ringCursorIdx cursor;
    ringConsumerIdx consumer;
} loopyRingLoggerStageInputRingLogger_;

typedef struct loopyRingLogger {
    struct {
        pthread_cond_t c;
        pthread_mutex_t m;
    } lock;

    uint8_t *name;
    void *userData;
    _Atomic uint64_t overflows;

    struct {
        ring *r;
        ringCursorIdx cursorInput;
        ringConsumerIdx consumerId;
    } ringState;

    struct {
        loopyRingLoggerProcessFn *process;
        loopyRingLoggerCronFn *cron;
    } fn;

    bool shutdown;

    /* If using overflow queue, but overflow queue mechanism doesn't work with
     * our default method of multi-process-capable additions since allocations
     * on a parent process can't be read into the child process. */
    loopyRingOverflow *overflowQueue;
} loopyRingLogger;

loopyRingEntryLogger *loopyRingLoggerNextEntryTry(loopyRingLogger *lrs,
                                                  ringCursorIdx *cursor);
loopyRingEntryLogger *loopyRingLoggerNextEntry(loopyRingLogger *lrs,
                                               ringCursorIdx *cursor);
void loopyRingLoggerNotifyCursorReady(loopyRingLogger *lrs,
                                      ringCursorIdx cursor);
bool loopyRingLoggerNotify(loopyRingLogger *lrs);

bool loopyRingLoggerInit(loopyRingLogger *lrs, const char *name,
                         loopyRingLoggerProcessFn *process,
                         size_t entryCapacity);
void loopyRingLoggerReset(loopyRingLogger *lrs);
void loopyRingLoggerStart(loopyRingLogger *lrs, loopyRingLoggerCronFn *cron);
void loopyRingLoggerStop(loopyRingLogger *lrs);

void loopyRingLoggerDeinit(loopyRingLogger *lrs);
void loopyRingLoggerFree(loopyRingLogger *lrs);
