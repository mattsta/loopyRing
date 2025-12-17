/**
 * three_stage_pipeline.c - 3-Level Pipeline Example
 *
 * Demonstrates a complete 3-level data processing pipeline:
 *   Level 0 (Generator):  Produces data items
 *   Level 1 (Processor):  Transforms data (multiple workers)
 *   Level 2 (Aggregator): Collects results
 *
 * Data flow:
 *   [Generator] → [Processor 0] → [Aggregator]
 *               → [Processor 1] →
 *               → [Processor 2] →
 *
 * This example shows:
 * - Multi-level data flow through the pipeline
 * - Work stealing across processor workers
 * - Final aggregation of results
 * - Graceful shutdown propagation
 *
 * Build: cmake --build build --target three_stage_pipeline
 * Run:   ./build/examples/three_stage_pipeline
 */

#include "../src/loopyRing.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define NUM_ITEMS 20
#define NUM_PROCESSORS 3

/* Data item passed through the pipeline */
typedef struct {
    int id;
    int original_value;
    int processed_value;
    uint32_t processor_id; /* Which processor handled this */
} DataItem;

/* Shared counters for tracking */
static _Atomic int items_generated = 0;
static _Atomic int items_processed = 0;
static _Atomic int items_aggregated = 0;
static _Atomic int shutdowns_received = 0;

/**
 * Level 2: Aggregator - collects processed results
 *
 * This is the final stage. It receives transformed data from processors
 * and aggregates/reports results.
 */
void aggregator(loopyRingStage *stage, loopyRingEntry *entry,
                loopyRingNext *next) {
    /* Check for shutdown signal */
    if (entry->shutdown) {
        int count = atomic_fetch_add(&shutdowns_received, 1) + 1;
        printf("[Aggregator] Received shutdown signal (%d/%d)\n", count,
               NUM_PROCESSORS);

        /* Halt when all processors have sent shutdown signals */
        if (count >= NUM_PROCESSORS) {
            printf("[Aggregator] All shutdown signals received, halting...\n");
            loopyRingStageHaltComply(stage);
        }

        next->mode = LOOPY_RING_NEXT_NONE;
        return;
    }

    DataItem *item = entry->content.data;

    /* Report the result */
    printf("[Aggregator] Received item %d: %d → %d (processed by worker %u)\n",
           item->id, item->original_value, item->processed_value,
           item->processor_id);

    /* Track completion */
    atomic_fetch_add(&items_aggregated, 1);

    /* Free the item */
    zfree(item);

    next->mode = LOOPY_RING_NEXT_NONE;
}

/**
 * Level 1: Processor - transforms data
 *
 * Multiple processors compete for work (work stealing).
 * Each processor squares the value and forwards to aggregator.
 */
void processor(loopyRingStage *stage, loopyRingEntry *entry,
               loopyRingNext *next) {
    /* Check for shutdown signal */
    if (entry->shutdown) {
        printf("[Processor %u] Received shutdown signal\n", stage->instanceId);

        /* Forward shutdown to Level 2 (aggregator) via direct routing */
        loopyRingEntry shutdown = {.shutdown = true};
        loopyRingPublishEntrySingleNotifySingle(stage, &shutdown,
                                                LOOPY_RING_LEVEL_2, 0);

        /* Check if we can halt (parent level is done) */
        if (loopyRingStageCanHalt(stage)) {
            printf("[Processor %u] Halting...\n", stage->instanceId);
            loopyRingStageHaltComply(stage);
        }

        next->mode = LOOPY_RING_NEXT_NONE;
        return;
    }

    DataItem *item = entry->content.data;

    /* Transform the data: square the value */
    item->processed_value = item->original_value * item->original_value;
    item->processor_id = stage->instanceId;

    printf("[Processor %u] Processing item %d: %d² = %d\n", stage->instanceId,
           item->id, item->original_value, item->processed_value);

    /* Simulate some work */
    usleep(5000 + (rand() % 10000)); /* 5-15ms */

    atomic_fetch_add(&items_processed, 1);

    /* Forward to aggregator (Level 2)
     * Publish directly to Level 2's ring (not our selfRing) to avoid
     * re-reading our own output. Level 2 reads from its own selfRing. */
    loopyRingEntry e = {.content.data = item};
    loopyRingPublishEntrySingleNotifySingle(stage, &e, LOOPY_RING_LEVEL_2, 0);

    next->mode = LOOPY_RING_NEXT_NONE;
}

/**
 * Level 0: Generator - produces data items
 *
 * Level 0 is special: it runs its own event loop and is the entry point.
 * The 'entry' and 'next' parameters are NULL for level 0.
 */
void generator(loopyRingStage *stage, loopyRingEntry *entry,
               loopyRingNext *next) {
    (void)entry; /* NULL for level 0 */
    (void)next;  /* NULL for level 0 */

    printf("[Generator] Starting to produce %d items...\n\n", NUM_ITEMS);

    for (int i = 0; i < NUM_ITEMS; i++) {
        /* Create data item */
        DataItem *item = zmalloc(sizeof(DataItem));
        item->id = i;
        item->original_value = i + 1; /* Values 1, 2, 3, ... */
        item->processed_value = 0;
        item->processor_id = 0;

        /* Publish to our selfRing and notify Level 1.
         * Level 1 workers will read from our ring (via LevelWide attachment)
         * and compete for entries via work stealing. */
        loopyRingEntry e = {.content.data = item};
        loopyRingPublishEntrySelfNotifyLevel(stage, &e, LOOPY_RING_LEVEL_1);

        printf("[Generator] Sent item %d (value=%d)\n", i,
               item->original_value);

        atomic_fetch_add(&items_generated, 1);

        /* Small delay between items */
        usleep(10000); /* 10ms */
    }

    printf("\n[Generator] All items sent, sending shutdown signal...\n\n");

    /* Broadcast shutdown to ALL processors' selfRings (bypasses work stealing)
     */
    loopyRingEntry shutdown = {.shutdown = true};
    loopyRingPublishEntryLevelWideNotifyAll(stage, &shutdown,
                                            LOOPY_RING_LEVEL_1);

    /* Generator is done - halt this stage */
    loopyRingStageHaltComply(stage);
}

int main(void) {
    printf("=== loopyRing 3-Stage Pipeline Example ===\n\n");
    printf("Pipeline: Generator → Processors (x%d) → Aggregator\n\n",
           NUM_PROCESSORS);

    loopyRing lr = {0};

    /* Level 0: Single generator
     * consumers = NUM_PROCESSORS because Level 1 workers all read from this
     * ring */
    loopyRingLevelDesc ld0 = {
        .name = "Generator",
        .level = 0,
        .fn = generator,
        .instances = 1,
        .consumers = NUM_PROCESSORS, /* Level 1 workers read from here */
        .barriers = 1,
        .entries = 64};

    /* Level 1: Multiple processors with work stealing
     * consumers = 1: Each processor reads only its own ring (for shutdown
     * signals) */
    loopyRingLevelDesc ld1 = {
        .name = "Processor",
        .level = 1,
        .fn = processor,
        .instances = NUM_PROCESSORS,
        .consumers = 1, /* Self reads only (for shutdown) */
        .barriers = 1,
        .entries = 64,
        .acquireLock = true /* Enable work stealing on data from Level 0 */
    };

    /* Level 2: Single aggregator
     * consumers = 1: Reads only from self (processors route directly here) */
    loopyRingLevelDesc ld2 = {.name = "Aggregator",
                              .level = 2,
                              .fn = aggregator,
                              .instances = 1,
                              .consumers = 1, /* Self reads only */
                              .barriers = 1,
                              .entries = 64};

    /* Initialize all levels */
    loopyRingLevelInitFromDesc(&lr, &ld0);
    loopyRingLevelInitFromDesc(&lr, &ld1);
    loopyRingLevelInitFromDesc(&lr, &ld2);

    /* Set up topology:
     * - Level 0 (Generator) doesn't need input attachment - it's the entry
     * point and runs its own event loop (not triggered by notifications)
     * - Level 1 (Processors) read from:
     *   1. Level 0's ring via LevelWide (data items with work stealing)
     *   2. Their own selfRing (shutdown signals via broadcast)
     * - Level 2 (Aggregator) reads from self only (processors route directly
     * here)
     *
     * IMPORTANT: consumers count must accommodate all readers!
     * Level 0's consumers = NUM_PROCESSORS because all Level 1 workers read
     * from it. Level 1's consumers = 1 (self reads for shutdown). Level 2's
     * consumers = 1 (self reads for data routed directly from Level 1).
     */
    loopyRingLevelAttachInputLevelWide(&lr, 1, 0, 0, 0,
                                       0); /* Level 1 reads data from Level 0 */
    loopyRingLevelAttachInputSelf(&lr, 1, 0, 0,
                                  0); /* Level 1 reads shutdown from self */
    loopyRingLevelAttachInputSelf(&lr, 2, 0, 0,
                                  0); /* Level 2 reads from self */

    printf("Starting pipeline...\n");
    printf("─────────────────────────────────────────────────────────────────\n"
           "\n");

    /* Start the pipeline (blocks until all stages halt) */
    loopyRingStart(&lr);

    /* Print summary */
    printf("\n─────────────────────────────────────────────────────────────────"
           "\n");
    printf("=== Pipeline completed ===\n");
    printf("Items generated:  %d\n", atomic_load(&items_generated));
    printf("Items processed:  %d\n", atomic_load(&items_processed));
    printf("Items aggregated: %d\n", atomic_load(&items_aggregated));

    /* Note: loopyRingStart() handles cleanup internally */

    return 0;
}
