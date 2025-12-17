/*
 * loopyRingBenchmark.c - Performance benchmarks for loopyRing
 *
 * Measures:
 * - Single-producer single-consumer throughput
 * - Multi-producer single-consumer throughput
 * - Publish latency distribution
 * - Notification overhead
 * - Work stealing efficiency
 */

#include "loopyRing.h"
#include "loopyRingSingle.h"

#include <inttypes.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

/* ============================================
 * Timing utilities
 * ============================================ */

static inline uint64_t now_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

static inline double ns_to_ms(uint64_t ns) {
    return (double)ns / 1000000.0;
}

static inline double ns_to_us(uint64_t ns) {
    return (double)ns / 1000.0;
}

/* ============================================
 * Benchmark 1: Raw ring throughput (no loopyRing overhead)
 * ============================================ */

#include "../deps/ring/src/ringComplete.h"

static void benchmark_raw_ring_throughput(void) {
    printf("\n=== Benchmark: Raw Ring Throughput ===\n");

    const size_t iterations = 10000000;
    const size_t ring_size = 65536;

    ring *r = ringNew(1, 1, ring_size);
    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    ringConsumerRegister(r, &cursor, &consumer);

    uint64_t start = now_ns();

    for (size_t i = 0; i < iterations; i++) {
        ringCursorIdx write_cursor;
        while (!ringPublisherMultiEntryGetNext(r, &write_cursor)) {
            /* Ring full - shouldn't happen with proper sizing */
        }

        ringEntryContainer *entry = ringEntryWrite(r, write_cursor);
        entry->content.content.data = (void *)(uintptr_t)i;
        ringPublisherMultiEntryCommit(r, write_cursor, 0);

        /* Consume */
        ringCursorIdx limit = cursor;
        if (ringConsumerBarrierGetNext(r, &limit, 0)) {
            cursor = limit + 1;
            ringConsumerBarrierReleaseEntry(r, consumer, limit);
        }
    }

    uint64_t elapsed = now_ns() - start;
    double ops_per_sec = (double)iterations / ((double)elapsed / 1e9);
    double ns_per_op = (double)elapsed / (double)iterations;

    printf("  Iterations:     %zu\n", iterations);
    printf("  Total time:     %.2f ms\n", ns_to_ms(elapsed));
    printf("  Throughput:     %.2f M ops/sec\n", ops_per_sec / 1e6);
    printf("  Latency:        %.2f ns/op\n", ns_per_op);

    ringFree(r);
}

/* ============================================
 * Benchmark 2: loopyRingSingle throughput
 * ============================================ */

static _Atomic size_t single_consumer_count = 0;
static _Atomic bool single_consumer_done = false;

static void single_consumer_fn(loopyRingSingle *lrs, loopyRingEntry *entry) {
    (void)lrs;
    (void)entry;
    atomic_fetch_add(&single_consumer_count, 1);
}

static void *single_producer_thread(void *arg) {
    loopyRingSingle *lrs = arg;
    const size_t count = 100000;

    for (size_t i = 0; i < count; i++) {
        loopyRingEntry entry = {.content.data = (void *)(uintptr_t)i};
        loopyRingSinglePublish(lrs, &entry);
    }

    /* Final notify to flush */
    loopyRingSingleNotify(lrs);

    return NULL;
}

static void benchmark_loopyring_single(void) {
    printf("\n=== Benchmark: loopyRingSingle Throughput ===\n");

    const size_t iterations = 100000;

    loopyRingSingle lrs = {{0}};
    loopyRingSingleInit(&lrs, "Benchmark", single_consumer_fn, 8192);

    single_consumer_count = 0;
    single_consumer_done = false;

    /* Fork consumer */
    pid_t pid = fork();
    if (pid == 0) {
        /* Child: run consumer until we've processed enough */
        alarm(10); /* Timeout safety */

        /* Reset for child process */
        loopyRingSingleReset(&lrs);

        while (atomic_load(&single_consumer_count) < iterations) {
            loopyRingSingleStart(&lrs);
        }
        _exit(0);
    }

    /* Parent: produce */
    uint64_t start = now_ns();

    pthread_t producer;
    pthread_create(&producer, NULL, single_producer_thread, &lrs);
    pthread_join(producer, NULL);

    /* Wait for consumer */
    int status;
    waitpid(pid, &status, 0);

    uint64_t elapsed = now_ns() - start;

    if (WIFEXITED(status) && WEXITSTATUS(status) == 0) {
        double ops_per_sec = (double)iterations / ((double)elapsed / 1e9);
        printf("  Iterations:     %zu\n", iterations);
        printf("  Total time:     %.2f ms\n", ns_to_ms(elapsed));
        printf("  Throughput:     %.2f K ops/sec\n", ops_per_sec / 1e3);
    } else {
        printf("  FAILED (consumer timeout or error)\n");
    }

    loopyRingSingleDeinit(&lrs);
}

/* ============================================
 * Benchmark 3: Publish latency histogram
 * ============================================ */

static void benchmark_publish_latency(void) {
    printf("\n=== Benchmark: Publish Latency Distribution ===\n");

    const size_t samples = 100000;
    const size_t ring_size = 65536;

    ring *r = ringNew(1, 1, ring_size);
    ringCursorIdx cursor;
    ringConsumerIdx consumer;
    ringConsumerRegister(r, &cursor, &consumer);

    uint64_t *latencies = malloc(samples * sizeof(*latencies));
    uint64_t total_latency = 0;
    uint64_t min_latency = UINT64_MAX;
    uint64_t max_latency = 0;

    for (size_t i = 0; i < samples; i++) {
        uint64_t start = now_ns();

        ringCursorIdx write_cursor;
        ringPublisherMultiEntryGetNext(r, &write_cursor);
        ringEntryContainer *entry = ringEntryWrite(r, write_cursor);
        entry->content.content.data = (void *)(uintptr_t)i;
        ringPublisherMultiEntryCommit(r, write_cursor, 0);

        uint64_t elapsed = now_ns() - start;
        latencies[i] = elapsed;
        total_latency += elapsed;

        if (elapsed < min_latency) {
            min_latency = elapsed;
        }
        if (elapsed > max_latency) {
            max_latency = elapsed;
        }

        /* Consume to prevent ring from filling */
        ringCursorIdx limit = cursor;
        if (ringConsumerBarrierGetNext(r, &limit, 0)) {
            cursor = limit + 1;
            ringConsumerBarrierReleaseEntry(r, consumer, limit);
        }
    }

    /* Calculate percentiles (simple sort) */
    for (size_t i = 0; i < samples - 1; i++) {
        for (size_t j = i + 1; j < samples; j++) {
            if (latencies[j] < latencies[i]) {
                uint64_t tmp = latencies[i];
                latencies[i] = latencies[j];
                latencies[j] = tmp;
            }
        }
    }

    printf("  Samples:        %zu\n", samples);
    printf("  Min:            %.2f ns\n", (double)min_latency);
    printf("  Max:            %.2f ns\n", (double)max_latency);
    printf("  Mean:           %.2f ns\n", (double)total_latency / samples);
    printf("  p50:            %.2f ns\n", (double)latencies[samples / 2]);
    printf("  p90:            %.2f ns\n",
           (double)latencies[samples * 90 / 100]);
    printf("  p99:            %.2f ns\n",
           (double)latencies[samples * 99 / 100]);
    printf("  p99.9:          %.2f ns\n",
           (double)latencies[samples * 999 / 1000]);

    free(latencies);
    ringFree(r);
}

/* ============================================
 * Benchmark 4: Multi-producer contention
 * ============================================ */

typedef struct {
    ring *r;
    size_t count;
    uint64_t elapsed;
} producer_args_t;

static void *multi_producer_worker(void *arg) {
    producer_args_t *args = arg;
    ring *r = args->r;
    size_t count = args->count;

    uint64_t start = now_ns();

    for (size_t i = 0; i < count; i++) {
        ringCursorIdx write_cursor;
        while (!ringPublisherMultiEntryGetNext(r, &write_cursor)) {
            /* Spin on contention */
        }
        ringEntryContainer *entry = ringEntryWrite(r, write_cursor);
        entry->content.content.data = (void *)(uintptr_t)i;
        ringPublisherMultiEntryCommit(r, write_cursor, 0);
    }

    args->elapsed = now_ns() - start;
    return NULL;
}

static void benchmark_multi_producer(void) {
    printf("\n=== Benchmark: Multi-Producer Contention ===\n");

    const size_t ring_size = 65536;
    const size_t per_producer = 100000;
    const int producer_counts[] = {1, 2, 4, 8};

    for (size_t p = 0; p < sizeof(producer_counts) / sizeof(*producer_counts);
         p++) {
        int num_producers = producer_counts[p];

        ring *r = ringNew(1, 1, ring_size);
        ringCursorIdx cursor;
        ringConsumerIdx consumer;
        ringConsumerRegister(r, &cursor, &consumer);

        pthread_t *threads = malloc(num_producers * sizeof(*threads));
        producer_args_t *args = malloc(num_producers * sizeof(*args));

        /* Start consumer thread */
        _Atomic size_t consumed = 0;
        _Atomic bool stop = false;

        /* Start producers */
        uint64_t start = now_ns();

        for (int i = 0; i < num_producers; i++) {
            args[i].r = r;
            args[i].count = per_producer;
            args[i].elapsed = 0;
            pthread_create(&threads[i], NULL, multi_producer_worker, &args[i]);
        }

        /* Consume in main thread */
        size_t total = (size_t)num_producers * per_producer;
        while (consumed < total) {
            ringCursorIdx limit = cursor;
            if (ringConsumerBarrierGetNext(r, &limit, 0)) {
                consumed += (limit - cursor + 1);
                cursor = limit + 1;
                ringConsumerBarrierReleaseEntry(r, consumer, limit);
            }
        }

        /* Join producers */
        for (int i = 0; i < num_producers; i++) {
            pthread_join(threads[i], NULL);
        }

        uint64_t elapsed = now_ns() - start;
        double ops_per_sec = (double)total / ((double)elapsed / 1e9);

        printf("  %d producers:    %.2f M ops/sec (%.2f ms)\n", num_producers,
               ops_per_sec / 1e6, ns_to_ms(elapsed));

        free(threads);
        free(args);
        ringFree(r);
    }
}

/* ============================================
 * Benchmark 5: Notification overhead
 * ============================================ */

static void benchmark_notification_overhead(void) {
    printf("\n=== Benchmark: Notification Overhead ===\n");

    const size_t iterations = 100000;
    int pipefd[2];

    if (pipe(pipefd) != 0) {
        printf("  FAILED (pipe creation)\n");
        return;
    }

    /* Measure write latency */
    uint64_t start = now_ns();

    for (size_t i = 0; i < iterations; i++) {
        uint8_t byte = 1;
        write(pipefd[1], &byte, 1);

        uint8_t buf;
        read(pipefd[0], &buf, 1);
    }

    uint64_t elapsed = now_ns() - start;
    double ns_per_notify = (double)elapsed / (double)iterations;

    printf("  Iterations:     %zu\n", iterations);
    printf("  Total time:     %.2f ms\n", ns_to_ms(elapsed));
    printf("  Per notify:     %.2f ns (write + read)\n", ns_per_notify);

    close(pipefd[0]);
    close(pipefd[1]);
}

/* ============================================
 * Benchmark 6: Entry size / cache effects
 * ============================================ */

static void benchmark_cache_effects(void) {
    printf("\n=== Benchmark: Cache Line Effects ===\n");

    printf("  sizeof(loopyRingEntry):       %zu bytes\n",
           sizeof(loopyRingEntry));
    printf("  sizeof(ringEntryContainer):   %zu bytes\n",
           sizeof(ringEntryContainer));

    /* Check alignment */
    loopyRingEntry entry;
    printf("  Entry alignment:              %zu\n",
           (uintptr_t)&entry % 64 == 0 ? 64 : (uintptr_t)&entry % 8);

    /* Measure sequential vs strided access */
    const size_t count = 1000000;
    const size_t array_size = 1024;

    loopyRingEntry *entries = aligned_alloc(64, array_size * sizeof(*entries));
    memset(entries, 0, array_size * sizeof(*entries));

    /* Sequential access */
    uint64_t start = now_ns();
    for (size_t i = 0; i < count; i++) {
        entries[i % array_size].content.data = (void *)(uintptr_t)i;
    }
    uint64_t seq_time = now_ns() - start;

    /* Strided access (cache-unfriendly) */
    start = now_ns();
    for (size_t i = 0; i < count; i++) {
        size_t idx = (i * 17) % array_size; /* Prime stride */
        entries[idx].content.data = (void *)(uintptr_t)i;
    }
    uint64_t stride_time = now_ns() - start;

    printf("  Sequential:     %.2f ns/access\n", (double)seq_time / count);
    printf("  Strided:        %.2f ns/access\n", (double)stride_time / count);
    printf("  Ratio:          %.2fx slower\n", (double)stride_time / seq_time);

    free(entries);
}

/* ============================================
 * Main
 * ============================================ */

int main(int argc, char *argv[]) {
    (void)argc;
    (void)argv;

    printf("loopyRing Performance Benchmarks\n");
    printf("================================\n");

    benchmark_raw_ring_throughput();
    benchmark_publish_latency();
    benchmark_multi_producer();
    benchmark_notification_overhead();
    benchmark_cache_effects();

    /* Skip loopyRingSingle benchmark by default (requires fork) */
    if (argc > 1 && strcmp(argv[1], "--full") == 0) {
        benchmark_loopyring_single();
    }

    printf("\n=== Benchmarks Complete ===\n");
    return 0;
}
