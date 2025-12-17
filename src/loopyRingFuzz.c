/*
 * loopyRingFuzz.c - Fuzz testing for loopyRing
 *
 * Requires clang with libFuzzer support.
 * Build with: -fsanitize=fuzzer,address,undefined
 *
 * Usage:
 *   ./loopyRingFuzz corpus_dir/
 *   ./loopyRingFuzz -max_total_time=60 corpus_dir/
 */

#include "loopyRingSingle.h"

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* ============================================
 * Fuzz target: Ring buffer operations
 * ============================================ */

#include "../deps/ring/src/ringComplete.h"

/*
 * Fuzz input format (variable length):
 *   byte 0:     operation count (1-255)
 *   byte 1:     ring size exponent (4-16, so 16 to 65536 entries)
 *   byte 2:     consumer count (1-8)
 *   byte 3:     barrier count (1-4)
 *   bytes 4+:   operations (1 byte each):
 *                 0x00-0x3F: publish entry
 *                 0x40-0x7F: consume entry
 *                 0x80-0xBF: check status
 *                 0xC0-0xFF: barrier operations
 */

static int fuzz_ring_operations(const uint8_t *data, size_t size) {
    if (size < 5) {
        return 0; /* Need at least header + 1 operation */
    }

    /* Parse header */
    uint8_t op_count = data[0];
    if (op_count == 0) {
        op_count = 1;
    }

    uint8_t size_exp = (data[1] % 13) + 4; /* 4-16 -> 16 to 65536 */
    size_t ring_size = 1ULL << size_exp;

    uint8_t consumer_count = (data[2] % 8) + 1; /* 1-8 */
    uint8_t barrier_count = (data[3] % 4) + 1;  /* 1-4 */

    /* Create ring */
    ring *r = ringNew(consumer_count, barrier_count, ring_size);
    if (!r) {
        return 0;
    }

    /* Register consumers */
    ringCursorIdx *cursors = calloc(consumer_count, sizeof(*cursors));
    ringConsumerIdx *consumers = calloc(consumer_count, sizeof(*consumers));

    for (uint8_t i = 0; i < consumer_count; i++) {
        if (!ringConsumerRegister(r, &cursors[i], &consumers[i])) {
            /* Failed to register - ring may be full of consumers */
            break;
        }
    }

    /* Execute operations */
    size_t data_idx = 4;
    size_t published = 0;
    size_t consumed = 0;

    for (uint8_t op = 0; op < op_count && data_idx < size; op++, data_idx++) {
        uint8_t cmd = data[data_idx];

        if (cmd < 0x40) {
            /* Publish entry */
            ringCursorIdx cursor;
            if (ringPublisherMultiEntryGetNext(r, &cursor)) {
                ringEntryContainer *entry = ringEntryWrite(r, cursor);
                entry->content.content.data = (void *)(uintptr_t)published;
                ringPublisherMultiEntryCommit(r, cursor, cmd % barrier_count);
                published++;
            }
        } else if (cmd < 0x80) {
            /* Consume entry */
            uint8_t consumer_idx = cmd % consumer_count;
            uint8_t barrier_idx = (cmd >> 4) % barrier_count;

            ringCursorIdx limit = cursors[consumer_idx];
            if (ringConsumerBarrierGetNext(r, &limit, barrier_idx)) {
                /* Process entries */
                for (ringCursorIdx c = cursors[consumer_idx]; c <= limit; c++) {
                    ringEntryContainer *entry = ringEntryWrite(r, c);
                    (void)entry; /* Just access it */
                    consumed++;
                }
                cursors[consumer_idx] = limit + 1;
                ringConsumerBarrierReleaseEntry(r, consumers[consumer_idx],
                                                limit);
            }
        } else if (cmd < 0xC0) {
            /* Status checks */
            (void)ringEntirelyConsumed(r);
            (void)ringFullyProcessed(r);
            (void)ringAvailable(r);
            (void)ringUnconsumed(r);
        } else {
            /* Barrier operations - commit to different barriers */
            ringCursorIdx cursor;
            if (ringPublisherMultiEntryGetNext(r, &cursor)) {
                ringEntryContainer *entry = ringEntryWrite(r, cursor);
                entry->content.content.data = (void *)(uintptr_t)0xDEADBEEF;
                ringPublisherMultiEntryCommit(r, cursor,
                                              (cmd - 0xC0) % barrier_count);
                published++;
            }
        }
    }

    /* Cleanup */
    free(cursors);
    free(consumers);
    ringFree(r);

    return 0;
}

/* ============================================
 * Fuzz target: loopyRingSingle operations
 * ============================================ */

static _Atomic size_t fuzz_process_count = 0;

static void fuzz_process_fn(loopyRingSingle *lrs, loopyRingEntry *entry) {
    (void)lrs;
    (void)entry;
    atomic_fetch_add(&fuzz_process_count, 1);
}

static int fuzz_loopyring_single(const uint8_t *data, size_t size) {
    if (size < 3) {
        return 0;
    }

    /* Parse configuration */
    size_t ring_size = ((size_t)(data[0] % 8) + 1) * 64; /* 64-512 */
    uint8_t op_count = data[1];
    if (op_count == 0) {
        op_count = 1;
    }

    /* Initialize */
    loopyRingSingle lrs = {{0}};
    if (!loopyRingSingleInit(&lrs, "Fuzz", fuzz_process_fn, ring_size)) {
        return 0;
    }

    fuzz_process_count = 0;

    /* Execute operations (no forking in fuzz - just test publish) */
    size_t data_idx = 2;
    for (uint8_t op = 0; op < op_count && data_idx < size; op++, data_idx++) {
        uint8_t cmd = data[data_idx];

        if (cmd < 0x80) {
            /* Publish without notify */
            loopyRingEntry entry = {.content.data = (void *)(uintptr_t)cmd,
                                    .flags = cmd};
            loopyRingSinglePublish(&lrs, &entry);
        } else if (cmd < 0xC0) {
            /* Publish with notify */
            loopyRingEntry entry = {.content.data = (void *)(uintptr_t)cmd,
                                    .flags = cmd};
            loopyRingSinglePublishNotify(&lrs, &entry);
        } else {
            /* Just notify */
            loopyRingSingleNotify(&lrs);
        }
    }

    /* Cleanup */
    loopyRingSingleDeinit(&lrs);

    return 0;
}

/* ============================================
 * Fuzz target: Entry structure manipulation
 * ============================================ */

static int fuzz_entry_structure(const uint8_t *data, size_t size) {
    if (size < sizeof(loopyRingEntry)) {
        return 0;
    }

    /* Interpret input as entry data */
    loopyRingEntry entry;
    memcpy(&entry, data, sizeof(entry));

    /* Test various operations on the entry */
    (void)entry.content.data;
    (void)entry.content.fd;
    (void)entry.isComplete;
    (void)entry.shutdown;
    (void)entry.serverId;
    (void)entry.flags;

    /* Test atomic lock operations */
    uint64_t expected = 0;
    atomic_compare_exchange_strong(&entry.exclusiveLock, &expected, 1);

    /* Store and load */
    atomic_store(&entry.exclusiveLock, 0);
    (void)atomic_load(&entry.exclusiveLock);

    return 0;
}

/* ============================================
 * LibFuzzer entry point
 * ============================================ */

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
    if (size == 0) {
        return 0;
    }

    /* Route to different fuzz targets based on first byte */
    uint8_t target = data[0] % 3;

    switch (target) {
    case 0:
        return fuzz_ring_operations(data + 1, size - 1);
    case 1:
        return fuzz_loopyring_single(data + 1, size - 1);
    case 2:
        return fuzz_entry_structure(data + 1, size - 1);
    default:
        return 0;
    }
}

/* ============================================
 * Standalone test mode (when not fuzzing)
 * ============================================ */

#ifndef __AFL_FUZZ_TESTCASE_LEN

#include <stdio.h>

/* If not being built with libFuzzer, provide a simple main */
#ifdef STANDALONE_TEST
int main(int argc, char *argv[]) {
    printf("loopyRing Fuzz Harness\n");
    printf("======================\n\n");

    /* Run some basic test cases */
    uint8_t test1[] = {
        0,    10,   6,
        2,    2, /* header: ring ops, 1024 entries, 2 consumers, 2 barriers */
        0x00, 0x01, 0x02, /* publish 3 */
        0x40, 0x41,       /* consume 2 */
        0x80, 0x81};      /* status checks */

    printf("Test 1: Ring operations\n");
    LLVMFuzzerTestOneInput(test1, sizeof(test1));
    printf("  PASSED\n");

    uint8_t test2[] = {
        1,    4,    10,   /* header: loopyRingSingle, 320 entries, 10 ops */
        0x00, 0x10, 0x20, /* publish without notify */
        0x80, 0x90,       /* publish with notify */
        0xC0};            /* just notify */

    printf("Test 2: loopyRingSingle\n");
    LLVMFuzzerTestOneInput(test2, sizeof(test2));
    printf("  PASSED\n");

    uint8_t test3[1 + sizeof(loopyRingEntry)] = {2}; /* entry structure */
    memset(test3 + 1, 0xAA, sizeof(loopyRingEntry));

    printf("Test 3: Entry structure\n");
    LLVMFuzzerTestOneInput(test3, sizeof(test3));
    printf("  PASSED\n");

    printf("\nAll basic fuzz tests passed.\n");
    printf(
        "For real fuzzing, build with: -fsanitize=fuzzer,address,undefined\n");

    return 0;
}
#endif /* STANDALONE_TEST */

#endif /* __AFL_FUZZ_TESTCASE_LEN */
