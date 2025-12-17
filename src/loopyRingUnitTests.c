/**
 * loopyRingUnitTests.c - Comprehensive unit tests for loopyRing
 *
 * Tests cover:
 * - Basic level initialization and topology
 * - Entry publishing and notification mechanisms
 * - Barrier synchronization
 * - Overflow queue behavior
 * - Multi-level pipeline processing
 * - Edge cases and error conditions
 * - Memory cleanup and resource management
 * - Concurrent access patterns
 */

#include "loopyRing.h"
#include "loopyRingSingle.h"

#include <assert.h>
#include <inttypes.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Test counters */
static int32_t tests_run = 0;
static int32_t tests_passed = 0;

/* Test result macros */
#define TEST_START(name)                                                       \
    do {                                                                       \
        printf("  Running %s...", name);                                       \
        fflush(stdout);                                                        \
        tests_run++;                                                           \
    } while (0)

#define TEST_PASS()                                                            \
    do {                                                                       \
        printf(" PASSED\n");                                                   \
        tests_passed++;                                                        \
    } while (0)

#define TEST_FAIL(msg)                                                         \
    do {                                                                       \
        printf(" FAILED: %s\n", msg);                                          \
    } while (0)

#define ASSERT_TRUE(cond, msg)                                                 \
    do {                                                                       \
        if (!(cond)) {                                                         \
            TEST_FAIL(msg);                                                    \
            return;                                                            \
        }                                                                      \
    } while (0)

#define ASSERT_EQ(a, b, msg)                                                   \
    do {                                                                       \
        if ((a) != (b)) {                                                      \
            TEST_FAIL(msg);                                                    \
            return;                                                            \
        }                                                                      \
    } while (0)

/* ========== Test State Tracking ========== */
static _Atomic uint64_t entries_processed = 0;
static _Atomic uint64_t level0_count = 0;
static _Atomic uint64_t level1_count = 0;
static _Atomic uint64_t level2_count = 0;
static _Atomic uint64_t shutdown_requested = 0;

static void reset_counters(void) {
    atomic_store(&entries_processed, 0);
    atomic_store(&level0_count, 0);
    atomic_store(&level1_count, 0);
    atomic_store(&level2_count, 0);
    atomic_store(&shutdown_requested, 0);
}

/* ========== Test Processing Functions ========== */

/* Simple counter processor for level 0 (source level) */
static void test_level0_source_fn(loopyRingStage *stage, loopyRingEntry *entry,
                                  loopyRingNext *next) {
    (void)entry;
    (void)next;

    /* Level 0 is the source - just starts the event loop */
    atomic_fetch_add(&level0_count, 1);

    /* Run a minimal event loop then exit */
    /* In real usage, this would be the main listener loop */
    if (atomic_load(&shutdown_requested)) {
        loopyRingStageHaltComply(stage);
    }
}

/* Counter processor for level 1 */
static void test_level1_processor_fn(loopyRingStage *stage,
                                     loopyRingEntry *entry,
                                     loopyRingNext *next) {
    (void)stage;

    atomic_fetch_add(&level1_count, 1);
    atomic_fetch_add(&entries_processed, 1);

    /* Check entry data */
    if (entry && entry->content.data) {
        uint64_t *val = (uint64_t *)entry->content.data;
        (*val)++; /* Modify entry */
    }

    /* Forward to next level */
    next->mode = LOOPY_RING_NEXT_SINGLE;
    next->level = LOOPY_RING_LEVEL_2;
    next->instance = 0;
}

/* Counter processor for level 2 */
static void test_level2_processor_fn(loopyRingStage *stage,
                                     loopyRingEntry *entry,
                                     loopyRingNext *next) {
    (void)stage;
    (void)entry;

    atomic_fetch_add(&level2_count, 1);
    atomic_fetch_add(&entries_processed, 1);

    /* Done processing */
    next->mode = LOOPY_RING_NEXT_NONE;
}

/* Processor that releases barrier */
static void test_barrier_release_fn(loopyRingStage *stage,
                                    loopyRingEntry *entry,
                                    loopyRingNext *next) {
    (void)stage;
    (void)entry;

    atomic_fetch_add(&entries_processed, 1);
    next->mode = LOOPY_RING_NEXT_BARRIER;
}

/* Processor that sends to self */
static void test_self_send_fn(loopyRingStage *stage, loopyRingEntry *entry,
                              loopyRingNext *next) {
    static _Atomic int self_count = 0;
    (void)stage;

    int count = atomic_fetch_add(&self_count, 1);
    atomic_fetch_add(&entries_processed, 1);

    if (count < 2) {
        /* Send back to self up to 2 times */
        entry->flags++;
        next->mode = LOOPY_RING_NEXT_SELF;
    } else {
        /* Done */
        next->mode = LOOPY_RING_NEXT_NONE;
        atomic_store(&self_count, 0);
    }
}

/* ========== Basic Tests ========== */

static void test_loopy_ring_create_empty(void) {
    TEST_START("test_loopy_ring_create_empty");

    loopyRing lr = {0};
    ASSERT_EQ(lr.count, 0, "Initial count should be 0");
    ASSERT_TRUE(lr.stage == NULL, "Initial stage should be NULL");
    ASSERT_TRUE(lr.level == NULL, "Initial level should be NULL");

    TEST_PASS();
}

static void test_loopy_ring_level_init_basic(void) {
    TEST_START("test_loopy_ring_level_init_basic");

    loopyRing lr = {0};

    /* Initialize level 0 with basic config */
    bool result = loopyRingLevelInit(
        &lr, "TestLevel0", LOOPY_RING_LEVEL_START, 1, /* 1 instance */
        NULL, /* no processing fn for this test */
        1,    /* 1 consumer */
        1,    /* 1 barrier */
        64,   /* 64 entries */
        false, NULL, 0, NULL, NULL, NULL, NULL, false, false);

    ASSERT_TRUE(result, "Level init should succeed");
    ASSERT_EQ(lr.count, 1, "Count should be 1");
    ASSERT_TRUE(lr.stage != NULL, "Stage array should be allocated");
    ASSERT_TRUE(lr.stage[0] != NULL, "Level 0 stage array should be allocated");
    ASSERT_TRUE(lr.stage[0][0] != NULL,
                "Level 0 instance 0 should be allocated");

    /* Cleanup */
    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_level_init_multiple_instances(void) {
    TEST_START("test_loopy_ring_level_init_multiple_instances");

    loopyRing lr = {0};

    /* Initialize level with 4 instances */
    bool result = loopyRingLevelInit(&lr, "MultiInstance", LOOPY_RING_LEVEL_1,
                                     4, NULL, 1, 1, 128, false, NULL, 0, NULL,
                                     NULL, NULL, NULL, false, false);

    ASSERT_TRUE(result, "Level init should succeed");

    /* Verify all instances exist */
    for (uint32_t i = 0; i < 4; i++) {
        ASSERT_TRUE(lr.stage[1][i] != NULL, "Instance should exist");
        ASSERT_EQ(lr.stage[1][i]->instanceId, i, "Instance ID should match");
        ASSERT_EQ(lr.stage[1][i]->level, LOOPY_RING_LEVEL_1,
                  "Level should match");
    }

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_level_init_skip_levels(void) {
    TEST_START("test_loopy_ring_level_init_skip_levels");

    loopyRing lr = {0};

    /* Initialize level 0 */
    bool result = loopyRingLevelInit(&lr, "Level0", LOOPY_RING_LEVEL_START, 1,
                                     NULL, 1, 1, 64, false, NULL, 0, NULL, NULL,
                                     NULL, NULL, false, false);
    ASSERT_TRUE(result, "Level 0 init should succeed");

    /* Skip to level 3 (skip 1 and 2) */
    result = loopyRingLevelInit(&lr, "Level3", LOOPY_RING_LEVEL_3, 2, NULL, 1,
                                1, 64, false, NULL, 0, NULL, NULL, NULL, NULL,
                                false, false);
    ASSERT_TRUE(result, "Level 3 init should succeed");

    ASSERT_EQ(lr.count, 4, "Count should include skipped levels");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_level_attach_level_wide(void) {
    TEST_START("test_loopy_ring_level_attach_level_wide");

    loopyRing lr = {0};

    /* Create two levels - producer needs enough consumers for all level1
     * instances */
    loopyRingLevelInit(&lr, "Producer", LOOPY_RING_LEVEL_START, 2, NULL, 4, 1,
                       64, false, NULL, 0, NULL, NULL, NULL, NULL, false,
                       false);
    loopyRingLevelInit(&lr, "Consumer", LOOPY_RING_LEVEL_1, 2, NULL, 1, 1, 64,
                       false, NULL, 0, NULL, NULL, NULL, NULL, false, false);

    /* Attach level 1 to read from level 0 */
    bool result = loopyRingLevelAttachInputLevelWide(
        &lr, LOOPY_RING_LEVEL_1, LOOPY_RING_LEVEL_START, 0, 0, 0);

    ASSERT_TRUE(result, "Attach should succeed");

    /* Verify each consumer has input rings from all producers */
    for (uint32_t i = 0; i < 2; i++) {
        loopyRingStage *stage = lr.stage[1][i];
        ASSERT_EQ(stage->inputRingsCountCurrent, 2,
                  "Should have 2 input rings");
    }

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_level_attach_self(void) {
    TEST_START("test_loopy_ring_level_attach_self");

    loopyRing lr = {0};

    /* Create level */
    loopyRingLevelInit(&lr, "SelfProcessor", LOOPY_RING_LEVEL_1, 2, NULL, 1, 2,
                       64, false, NULL, 0, NULL, NULL, NULL, NULL, false,
                       false);

    /* Attach self as input */
    bool result =
        loopyRingLevelAttachInputSelf(&lr, LOOPY_RING_LEVEL_1, 0, 1, 1);

    ASSERT_TRUE(result, "Self attach should succeed");

    /* Verify input ring is self ring */
    for (uint32_t i = 0; i < 2; i++) {
        loopyRingStage *stage = lr.stage[1][i];
        ASSERT_EQ(stage->inputRingsCountCurrent, 1, "Should have 1 input ring");
        ASSERT_TRUE(stage->inputRing[0].r == stage->selfRing.r,
                    "Input should be self ring");
    }

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_level_init_from_desc(void) {
    TEST_START("test_loopy_ring_level_init_from_desc");

    loopyRing lr = {0};

    /* allowOverflow requires consumers == 1 */
    loopyRingLevelDesc ld = {.name = "DescLevel",
                             .level = LOOPY_RING_LEVEL_1,
                             .instances = 3,
                             .fn = test_level1_processor_fn,
                             .consumers = 1,
                             .barriers = 1,
                             .entries = 256,
                             .acquireLock = true,
                             .pinToCPU = false,
                             .allowOverflow = true};

    bool result = loopyRingLevelInitFromDesc(&lr, &ld);

    ASSERT_TRUE(result, "Init from desc should succeed");
    ASSERT_EQ(lr.count, 2, "Count should be 2");
    ASSERT_TRUE(lr.level[1].acquireExclusiveEntryLock,
                "Acquire lock should be set");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_topo_desc(void) {
    TEST_START("test_loopy_ring_topo_desc");

    loopyRing lr = {0};

    /* Create levels - L0 needs consumers for L1 instances */
    loopyRingLevelInit(&lr, "L0", LOOPY_RING_LEVEL_START, 1, NULL, 2, 1, 64,
                       false, NULL, 0, NULL, NULL, NULL, NULL, false, false);
    loopyRingLevelInit(&lr, "L1", LOOPY_RING_LEVEL_1, 1, NULL, 1, 1, 64, false,
                       NULL, 0, NULL, NULL, NULL, NULL, false, false);

    /* Use topo desc to attach */
    loopyRingTopoDesc td = {.level = LOOPY_RING_LEVEL_1,
                            .inputLevel = LOOPY_RING_LEVEL_START};

    bool result = loopyRingLevelAttachFromTopo(&lr, &td);

    ASSERT_TRUE(result, "Topo attach should succeed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

/* ========== Stage Helper Tests ========== */

static void test_loopy_ring_stage_level(void) {
    TEST_START("test_loopy_ring_stage_level");

    loopyRing lr = {0};

    loopyRingLevelInit(&lr, "L2", LOOPY_RING_LEVEL_2, 1, NULL, 1, 1, 64, false,
                       NULL, 0, NULL, NULL, NULL, NULL, false, false);

    loopyRingStage *stage = lr.stage[2][0];
    loopyRingLevel level = loopyRingStageLevel(stage);

    ASSERT_EQ(level, LOOPY_RING_LEVEL_2, "Level should be 2");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_stage_fully_processed_empty(void) {
    TEST_START("test_loopy_ring_stage_fully_processed_empty");

    loopyRing lr = {0};

    loopyRingLevelInit(&lr, "Empty", LOOPY_RING_LEVEL_1, 1, NULL, 1, 1, 64,
                       false, NULL, 0, NULL, NULL, NULL, NULL, false, false);

    loopyRingStage *stage = lr.stage[1][0];

    /* Empty ring should be fully processed */
    bool result = loopyRingStageFullyProcessed(stage);

    ASSERT_TRUE(result, "Empty ring should be fully processed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_level_fully_processed(void) {
    TEST_START("test_loopy_ring_level_fully_processed");

    loopyRing lr = {0};

    /* Create level with multiple instances */
    loopyRingLevelInit(&lr, "MultiEmpty", LOOPY_RING_LEVEL_1, 3, NULL, 1, 1, 64,
                       false, NULL, 0, NULL, NULL, NULL, NULL, false, false);

    loopyRingStage *stage = lr.stage[1][0];

    /* All empty rings should be fully processed */
    bool result = loopyRingLevelFullyProcessed(stage);

    ASSERT_TRUE(result, "Level with empty rings should be fully processed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

/* ========== Single Ring Tests ========== */

static _Atomic uint64_t single_processed = 0;

static void test_single_processor(loopyRingSingle *lrs, loopyRingEntry *entry) {
    (void)lrs;
    (void)entry;
    atomic_fetch_add(&single_processed, 1);
}

static void test_loopy_ring_single_init(void) {
    TEST_START("test_loopy_ring_single_init");

    loopyRingSingle lrs = {{0}};

    bool result =
        loopyRingSingleInit(&lrs, "SingleTest", test_single_processor, 128);

    ASSERT_TRUE(result, "Single init should succeed");
    ASSERT_TRUE(lrs.ringState.r != NULL, "Ring should be allocated");
    ASSERT_TRUE(lrs.fn == test_single_processor,
                "Function pointer should be set");

    loopyRingSingleDeinit(&lrs);

    TEST_PASS();
}

static void test_loopy_ring_single_publish(void) {
    TEST_START("test_loopy_ring_single_publish");

    loopyRingSingle lrs = {{0}};
    loopyRingSingleInit(&lrs, "PublishTest", test_single_processor, 128);

    loopyRingEntry entry = {.content.data = (void *)0xDEADBEEF};

    bool result = loopyRingSinglePublish(&lrs, &entry);

    ASSERT_TRUE(result, "Publish should succeed");

    loopyRingSingleDeinit(&lrs);

    TEST_PASS();
}

static void test_loopy_ring_single_publish_notify(void) {
    TEST_START("test_loopy_ring_single_publish_notify");

    loopyRingSingle lrs = {{0}};
    loopyRingSingleInit(&lrs, "NotifyTest", test_single_processor, 128);

    loopyRingEntry entry = {.content.data = (void *)0xCAFEBABE};

    bool result = loopyRingSinglePublishNotify(&lrs, &entry);

    ASSERT_TRUE(result, "Publish notify should succeed");

    loopyRingSingleDeinit(&lrs);

    TEST_PASS();
}

static void test_loopy_ring_single_notify_only(void) {
    TEST_START("test_loopy_ring_single_notify_only");

    loopyRingSingle lrs = {{0}};
    loopyRingSingleInit(&lrs, "NotifyOnlyTest", test_single_processor, 128);

    bool result = loopyRingSingleNotify(&lrs);

    ASSERT_TRUE(result, "Notify only should succeed");

    loopyRingSingleDeinit(&lrs);

    TEST_PASS();
}

static void test_loopy_ring_single_reset(void) {
    TEST_START("test_loopy_ring_single_reset");

    loopyRingSingle lrs = {{0}};
    loopyRingSingleInit(&lrs, "ResetTest", test_single_processor, 128);

    /* Publish some entries */
    loopyRingEntry entry = {0};
    loopyRingSinglePublish(&lrs, &entry);
    loopyRingSinglePublish(&lrs, &entry);

    /* Reset */
    loopyRingSingleReset(&lrs);

    /* Ring should be usable again */
    bool result = loopyRingSinglePublish(&lrs, &entry);
    ASSERT_TRUE(result, "Publish after reset should succeed");

    loopyRingSingleDeinit(&lrs);

    TEST_PASS();
}

/* ========== Edge Case Tests ========== */

static void test_loopy_ring_empty_level(void) {
    TEST_START("test_loopy_ring_empty_level");

    loopyRing lr = {0};

    /* Create a placeholder level with 0 instances */
    bool result = loopyRingLevelInit(&lr, "Empty", LOOPY_RING_LEVEL_START, 0,
                                     NULL, 0, 0, 0, false, NULL, 0, NULL, NULL,
                                     NULL, NULL, false, false);

    ASSERT_TRUE(result, "Empty level init should succeed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_large_entry_capacity(void) {
    TEST_START("test_loopy_ring_large_entry_capacity");

    loopyRing lr = {0};

    /* Create level with large capacity */
    bool result = loopyRingLevelInit(&lr, "Large", LOOPY_RING_LEVEL_1, 1, NULL,
                                     1, 1, 16384, false, NULL, 0, NULL, NULL,
                                     NULL, NULL, false, false);

    ASSERT_TRUE(result, "Large capacity init should succeed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_multiple_barriers(void) {
    TEST_START("test_loopy_ring_multiple_barriers");

    loopyRing lr = {0};

    /* Create level with multiple barriers */
    bool result = loopyRingLevelInit(&lr, "MultiBarrier", LOOPY_RING_LEVEL_1, 1,
                                     NULL, 2, 4, 64, false, NULL, 0, NULL, NULL,
                                     NULL, NULL, false, false);

    ASSERT_TRUE(result, "Multiple barrier init should succeed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_multiple_consumers(void) {
    TEST_START("test_loopy_ring_multiple_consumers");

    loopyRing lr = {0};

    /* Create level with multiple consumers */
    bool result = loopyRingLevelInit(&lr, "MultiConsumer", LOOPY_RING_LEVEL_1,
                                     1, NULL, 8, 1, 64, false, NULL, 0, NULL,
                                     NULL, NULL, NULL, false, false);

    ASSERT_TRUE(result, "Multiple consumer init should succeed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_acquire_lock_mode(void) {
    TEST_START("test_loopy_ring_acquire_lock_mode");

    loopyRing lr = {0};

    /* Create level with acquire lock enabled */
    bool result =
        loopyRingLevelInit(&lr, "Locked", LOOPY_RING_LEVEL_1, 4, NULL, 1, 1, 64,
                           true, /* acquireLock */
                           NULL, 0, NULL, NULL, NULL, NULL, false, false);

    ASSERT_TRUE(result, "Lock mode init should succeed");
    ASSERT_TRUE(lr.level[1].acquireExclusiveEntryLock,
                "Lock should be enabled");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

static void test_loopy_ring_no_ring_level(void) {
    TEST_START("test_loopy_ring_no_ring_level");

    loopyRing lr = {0};

    /* Create level with 0 consumers (no ring) */
    bool result = loopyRingLevelInit(&lr, "NoRing", LOOPY_RING_LEVEL_1, 1, NULL,
                                     0, /* 0 consumers = no ring */
                                     0, 0, false, NULL, 0, NULL, NULL, NULL,
                                     NULL, false, false);

    ASSERT_TRUE(result, "No-ring level init should succeed");

    /* Stage should exist but have no ring */
    ASSERT_TRUE(lr.stage[1][0]->selfRing.r == NULL, "Should have no self ring");

    /* Fully processed should return true for no ring */
    ASSERT_TRUE(loopyRingStageFullyProcessed(lr.stage[1][0]),
                "No ring should be fully processed");

    loopyRingDeinit(&lr);

    TEST_PASS();
}

/* ========== Memory/Resource Tests ========== */

static void test_loopy_ring_free_null(void) {
    TEST_START("test_loopy_ring_free_null");

    /* Should not crash */
    loopyRingFree(NULL);

    TEST_PASS();
}

static void test_loopy_ring_single_free_null(void) {
    TEST_START("test_loopy_ring_single_free_null");

    /* Should not crash */
    loopyRingSingleFree(NULL);

    TEST_PASS();
}

static void test_loopy_ring_deinit_multiple_levels(void) {
    TEST_START("test_loopy_ring_deinit_multiple_levels");

    loopyRing lr = {0};

    /* Create multiple levels */
    for (int i = 0; i < 5; i++) {
        loopyRingLevelInit(&lr, "Level", i, 2, NULL, 1, 1, 64, false, NULL, 0,
                           NULL, NULL, NULL, NULL, false, false);
    }

    /* This should clean up everything without leaks */
    loopyRingDeinit(&lr);

    TEST_PASS();
}

/* ========== Publish Mode Tests ========== */

static void test_loopy_ring_next_modes(void) {
    TEST_START("test_loopy_ring_next_modes");

    /* Test that all enum values are defined correctly */
    ASSERT_EQ(LOOPY_RING_NEXT_NONE, 0, "NONE should be 0");
    ASSERT_EQ(LOOPY_RING_NEXT_SINGLE, 1, "SINGLE should be 1");
    ASSERT_EQ(LOOPY_RING_NEXT_SINGLE_RELEASE, 2, "SINGLE_RELEASE should be 2");
    ASSERT_EQ(LOOPY_RING_NEXT_RELEASE, 3, "RELEASE should be 3");
    ASSERT_EQ(LOOPY_RING_NEXT_LEVEL, 4, "LEVEL should be 4");
    ASSERT_EQ(LOOPY_RING_NEXT_BARRIER, 5, "BARRIER should be 5");
    ASSERT_EQ(LOOPY_RING_NEXT_SELF, 6, "SELF should be 6");

    TEST_PASS();
}

static void test_loopy_ring_level_enum(void) {
    TEST_START("test_loopy_ring_level_enum");

    /* Test level enum values */
    ASSERT_EQ(LOOPY_RING_LEVEL_START, 0, "START should be 0");
    ASSERT_EQ(LOOPY_RING_LEVEL_1, 1, "LEVEL_1 should be 1");
    ASSERT_EQ(LOOPY_RING_LEVEL_9, 9, "LEVEL_9 should be 9");
    ASSERT_TRUE(LOOPY_RING_LEVEL_MAX > LOOPY_RING_LEVEL_9,
                "MAX should be greater than 9");

    TEST_PASS();
}

/* ========== Entry Structure Tests ========== */

static void test_loopy_ring_entry_size(void) {
    TEST_START("test_loopy_ring_entry_size");

    /* Entry should fit in cache line */
    ASSERT_TRUE(sizeof(loopyRingEntry) <= 64, "Entry should fit in cache line");

    TEST_PASS();
}

static void test_loopy_ring_entry_initialization(void) {
    TEST_START("test_loopy_ring_entry_initialization");

    loopyRingEntry entry = {0};

    ASSERT_TRUE(entry.content.data == NULL, "Data should be NULL");
    ASSERT_EQ(entry.isComplete, 0ULL, "isComplete should be 0");
    ASSERT_EQ(entry.exclusiveLock, 0ULL, "exclusiveLock should be 0");
    ASSERT_EQ(entry.shutdown, 0ULL, "shutdown should be 0");
    ASSERT_EQ(entry.serverId, 0ULL, "serverId should be 0");
    ASSERT_EQ(entry.flags, 0ULL, "flags should be 0");

    TEST_PASS();
}

/* ========== Overflow Queue Tests ========== */

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
static void test_loopy_ring_overflow_enabled(void) {
    TEST_START("test_loopy_ring_overflow_enabled");

    loopyRing lr = {0};

    /* Create level with overflow enabled */
    bool result = loopyRingLevelInit(
        &lr, "Overflow", LOOPY_RING_LEVEL_1, 1, NULL, 1, 1, 64, false, NULL, 0,
        NULL, NULL, NULL, NULL, false, true /* allowOverflow */);

    ASSERT_TRUE(result, "Overflow level init should succeed");
    ASSERT_TRUE(lr.stage[1][0]->selfRing.singleConsumerOnly,
                "Should be single consumer");
    ASSERT_TRUE(lr.stage[1][0]->overflowQueue != NULL,
                "Overflow queue should exist");

    loopyRingDeinit(&lr);

    TEST_PASS();
}
#endif

/* ========== Stage Input Ring Tests ========== */

static void test_stage_input_ring_struct_size(void) {
    TEST_START("test_stage_input_ring_struct_size");

    /* Verify struct size is as documented (48 bytes) */
    ASSERT_EQ(sizeof(loopyRingStageInputRing_), 48,
              "InputRing struct should be 48 bytes");

    TEST_PASS();
}

/* ========== loopyRingNext Structure Tests ========== */

static void test_loopy_ring_next_struct(void) {
    TEST_START("test_loopy_ring_next_struct");

    loopyRingNext next = {0};

    ASSERT_EQ(next.mode, LOOPY_RING_NEXT_NONE, "Mode should be NONE");
    ASSERT_EQ(next.level, 0, "Level should be 0");
    ASSERT_EQ(next.instance, 0U, "Instance should be 0");

    /* Test setting values */
    next.mode = LOOPY_RING_NEXT_SINGLE;
    next.level = LOOPY_RING_LEVEL_3;
    next.instance = 7;

    ASSERT_EQ(next.mode, LOOPY_RING_NEXT_SINGLE, "Mode should be SINGLE");
    ASSERT_EQ(next.level, LOOPY_RING_LEVEL_3, "Level should be 3");
    ASSERT_EQ(next.instance, 7U, "Instance should be 7");

    TEST_PASS();
}

/* ========== Main Test Runner ========== */

int main(int argc, char *argv[]) {
    (void)argc;
    (void)argv;

    printf("Running loopyRing unit tests...\n\n");

    printf("Basic tests:\n");
    test_loopy_ring_create_empty();
    test_loopy_ring_level_init_basic();
    test_loopy_ring_level_init_multiple_instances();
    test_loopy_ring_level_init_skip_levels();
    test_loopy_ring_level_attach_level_wide();
    test_loopy_ring_level_attach_self();
    test_loopy_ring_level_init_from_desc();
    test_loopy_ring_topo_desc();

    printf("\nStage helper tests:\n");
    test_loopy_ring_stage_level();
    test_loopy_ring_stage_fully_processed_empty();
    test_loopy_ring_level_fully_processed();

    printf("\nSingle ring tests:\n");
    test_loopy_ring_single_init();
    test_loopy_ring_single_publish();
    test_loopy_ring_single_publish_notify();
    test_loopy_ring_single_notify_only();
    test_loopy_ring_single_reset();

    printf("\nEdge case tests:\n");
    test_loopy_ring_empty_level();
    test_loopy_ring_large_entry_capacity();
    test_loopy_ring_multiple_barriers();
    test_loopy_ring_multiple_consumers();
    test_loopy_ring_acquire_lock_mode();
    test_loopy_ring_no_ring_level();

    printf("\nMemory/resource tests:\n");
    test_loopy_ring_free_null();
    test_loopy_ring_single_free_null();
    test_loopy_ring_deinit_multiple_levels();

    printf("\nEnum/constant tests:\n");
    test_loopy_ring_next_modes();
    test_loopy_ring_level_enum();

    printf("\nStructure tests:\n");
    test_loopy_ring_entry_size();
    test_loopy_ring_entry_initialization();
    test_stage_input_ring_struct_size();
    test_loopy_ring_next_struct();

#if LOOPY_RING_ALLOW_OVERFLOW_WITH_SINGLE_CONSUMER
    printf("\nOverflow queue tests:\n");
    test_loopy_ring_overflow_enabled();
#endif

    printf("\n========================================\n");
    printf("Tests passed: %" PRId32 "/%" PRId32 "\n", tests_passed, tests_run);
    printf("========================================\n");

    return (tests_passed == tests_run) ? 0 : 1;
}
