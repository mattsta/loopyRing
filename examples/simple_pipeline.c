/**
 * simple_pipeline.c - Minimal loopyRing example
 *
 * Demonstrates a simple 2-level pipeline with work stealing:
 *   Level 0 (Producer): Generates work items
 *   Level 1 (Consumer): Multiple workers compete for items
 *
 * Key pattern: Producer publishes to its own ring, consumers read from it
 * via LevelWide attachment. Work stealing distributes items automatically.
 *
 * Build: cmake --build build --target simple_pipeline
 * Run:   ./build/examples/simple_pipeline
 */

#include "../src/loopyRing.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define NUM_ITEMS 10
#define NUM_CONSUMERS 2

/* Work item structure */
typedef struct {
    int id;
    char message[64];
} WorkItem;

/* Shared counter */
static _Atomic int items_processed = 0;

/**
 * Level 1: Consumer - processes work items
 */
void consumer(loopyRingStage *stage, loopyRingEntry *entry,
              loopyRingNext *next) {
    /* Check for shutdown signal */
    if (entry->shutdown) {
        printf("[Consumer %u] Received shutdown, halting...\n",
               stage->instanceId);

        /* Each consumer halts when it receives its own shutdown signal.
         * The producer broadcasts to ALL consumers' selfRings, so each
         * consumer gets its own shutdown message. */
        loopyRingStageHaltComply(stage);

        next->mode = LOOPY_RING_NEXT_NONE;
        return;
    }

    WorkItem *item = entry->content.data;

    printf("[Consumer %u] Processing item %d: %s\n", stage->instanceId,
           item->id, item->message);

    /* Simulate some work */
    usleep(10000); /* 10ms */

    /* Free the work item */
    zfree(item);

    /* Track completion */
    atomic_fetch_add(&items_processed, 1);

    next->mode = LOOPY_RING_NEXT_NONE;
}

/**
 * Level 0: Producer - generates work items
 *
 * Level 0 is special: it runs directly (not triggered by events).
 * The entry and next parameters are NULL for level 0.
 */
void producer(loopyRingStage *stage, loopyRingEntry *entry,
              loopyRingNext *next) {
    (void)entry; /* NULL for level 0 */
    (void)next;  /* NULL for level 0 */

    printf("[Producer] Starting to generate %d work items...\n\n", NUM_ITEMS);

    for (int i = 0; i < NUM_ITEMS; i++) {
        /* Create work item */
        WorkItem *item = zmalloc(sizeof(WorkItem));
        item->id = i;
        snprintf(item->message, sizeof(item->message), "Hello from item %d", i);

        /* Publish to our selfRing and notify Level 1.
         * Level 1 consumers read from here via LevelWide attachment
         * and compete for entries via work stealing. */
        loopyRingEntry e = {.content.data = item};
        loopyRingPublishEntrySelfNotifyLevel(stage, &e, LOOPY_RING_LEVEL_1);

        printf("[Producer] Sent item %d\n", i);
    }

    printf("\n[Producer] All items sent, sending shutdown...\n");

    /* Broadcast shutdown to all consumers' selfRings */
    loopyRingEntry shutdown = {.shutdown = true};
    loopyRingPublishEntryLevelWideNotifyAll(stage, &shutdown,
                                            LOOPY_RING_LEVEL_1);

    /* Producer is done - halt this stage */
    loopyRingStageHaltComply(stage);
}

int main(void) {
    printf("=== loopyRing Simple Pipeline Example ===\n\n");

    loopyRing lr = {0};

    /* Level 0: Single producer
     * consumers = NUM_CONSUMERS because all consumers read from this ring */
    loopyRingLevelDesc ld0 = {
        .name = "Producer",
        .level = 0,
        .fn = producer,
        .instances = 1,
        .consumers = NUM_CONSUMERS, /* Level 1 consumers read from here */
        .barriers = 1,
        .entries = 64};

    /* Level 1: Multiple consumers with work stealing
     * consumers = 1 because each consumer only reads its own ring (for
     * shutdown) */
    loopyRingLevelDesc ld1 = {
        .name = "Consumer",
        .level = 1,
        .fn = consumer,
        .instances = NUM_CONSUMERS,
        .consumers = 1, /* Self reads only (for shutdown signals) */
        .barriers = 1,
        .entries = 64,
        .acquireLock = true /* Enable work stealing */
    };

    /* Initialize levels */
    loopyRingLevelInitFromDesc(&lr, &ld0);
    loopyRingLevelInitFromDesc(&lr, &ld1);

    /* Set up topology:
     * - Level 0 doesn't need input attachment (it's the entry point)
     * - Level 1 reads from Level 0 (work stealing) + self (shutdown signals) */
    loopyRingLevelAttachInputLevelWide(&lr, 1, 0, 0, 0, 0); /* Work items */
    loopyRingLevelAttachInputSelf(&lr, 1, 0, 0, 0); /* Shutdown signals */

    printf("Starting pipeline with 1 producer and %d consumers...\n\n",
           NUM_CONSUMERS);

    /* Start the pipeline (blocks until all stages halt) */
    loopyRingStart(&lr);

    printf("\n=== Pipeline completed ===\n");
    printf("Total items processed: %d\n", atomic_load(&items_processed));

    /* Note: loopyRingStart() handles cleanup internally */

    return 0;
}
