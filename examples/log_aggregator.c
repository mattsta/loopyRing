/**
 * log_aggregator.c - Log Aggregator using loopyRingSingle
 *
 * Demonstrates the loopyRingSingle API for single-consumer scenarios:
 *   - Multiple producer threads generating logs
 *   - Single consumer processing all logs
 *   - Lock-free communication via ring buffer
 *
 * This example shows:
 * - loopyRingSingle for simple single-consumer scenarios
 * - Multi-threaded producer/consumer pattern
 * - Lock-free log aggregation
 *
 * Build: cmake --build build --target log_aggregator
 * Run:   ./build/examples/log_aggregator
 */

#include "../src/loopyRingSingle.h"
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define NUM_PRODUCERS 4
#define LOGS_PER_PRODUCER 10

/* Log entry structure */
typedef struct {
    int producer_id;
    int sequence;
    time_t timestamp;
    char message[128];
} LogEntry;

/* Shared state */
static loopyRingSingle *g_lrs = NULL;
static _Atomic int logs_received = 0;
static int expected_logs = NUM_PRODUCERS * LOGS_PER_PRODUCER;

/**
 * Log processor - called for each log entry received
 */
void process_log(loopyRingSingle *lrs, loopyRingEntry *entry) {
    LogEntry *log = entry->content.data;

    /* Format timestamp */
    char timebuf[32];
    struct tm *tm = localtime(&log->timestamp);
    strftime(timebuf, sizeof(timebuf), "%Y-%m-%d %H:%M:%S", tm);

    /* Print formatted log */
    printf("[%s] [Producer %d] [#%02d] %s\n", timebuf, log->producer_id,
           log->sequence, log->message);

    /* Free the log entry */
    zfree(log);

    /* Track completion */
    int received = atomic_fetch_add(&logs_received, 1) + 1;
    if (received >= expected_logs) {
        printf("\n[Aggregator] All %d logs received, stopping...\n", received);
        loopyRingSingleStop(lrs);
    }
}

/**
 * Producer thread function - generates log entries
 */
void *producer_thread(void *arg) {
    int producer_id = (int)(intptr_t)arg;

    /* Seed random per-thread */
    unsigned int seed = (unsigned int)time(NULL) ^ (unsigned int)pthread_self();

    printf("[Producer %d] Starting...\n", producer_id);

    for (int i = 0; i < LOGS_PER_PRODUCER; i++) {
        /* Create log entry */
        LogEntry *log = zmalloc(sizeof(LogEntry));
        if (!log) {
            fprintf(stderr, "[Producer %d] Failed to allocate log entry\n",
                    producer_id);
            continue;
        }

        log->producer_id = producer_id;
        log->sequence = i;
        log->timestamp = time(NULL);

        /* Generate varied log messages */
        const char *messages[] = {
            "Service started",     "Processing request",
            "Cache hit",           "Database query completed",
            "Response sent",       "Connection accepted",
            "Health check passed", "Metrics collected",
            "Config reloaded",     "Task completed"};
        snprintf(log->message, sizeof(log->message), "%s", messages[i % 10]);

        /* Publish to the ring */
        loopyRingEntry entry = {.content.data = log};
        loopyRingSinglePublishNotify(g_lrs, &entry);

        /* Random delay between logs (10-50ms) */
        usleep((rand_r(&seed) % 40000) + 10000);
    }

    printf("[Producer %d] Finished sending %d logs\n", producer_id,
           LOGS_PER_PRODUCER);
    return NULL;
}

int main(void) {
    printf("=== loopyRing Log Aggregator Example ===\n\n");
    printf("Configuration:\n");
    printf("  Producers: %d\n", NUM_PRODUCERS);
    printf("  Logs per producer: %d\n", LOGS_PER_PRODUCER);
    printf("  Total expected: %d\n\n", expected_logs);

    loopyRingSingle lrs = {{0}};
    g_lrs = &lrs;

    /* Initialize the single ring with 256 entry capacity */
    if (!loopyRingSingleInit(&lrs, "LogAggregator", process_log, 256)) {
        fprintf(stderr, "Failed to initialize ring\n");
        return 1;
    }

    /* Start producer threads */
    pthread_t producers[NUM_PRODUCERS];
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        if (pthread_create(&producers[i], NULL, producer_thread,
                           (void *)(intptr_t)i) != 0) {
            fprintf(stderr, "Failed to create producer thread %d\n", i);
            return 1;
        }
    }

    printf("[Consumer] Starting log aggregation...\n\n");

    /* Start processing (blocks until all logs received and stopped) */
    loopyRingSingleStart(&lrs);

    /* Wait for all producer threads to finish */
    for (int i = 0; i < NUM_PRODUCERS; i++) {
        pthread_join(producers[i], NULL);
    }

    /* Cleanup */
    loopyRingSingleDeinit(&lrs);

    printf("\n=== Log aggregation completed ===\n");
    printf("Total logs processed: %d\n", atomic_load(&logs_received));

    return 0;
}
