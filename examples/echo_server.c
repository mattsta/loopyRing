/**
 * echo_server.c - TCP Echo Server using loopyRing
 *
 * Demonstrates a multi-level network server:
 *   Level 0 (Listener): Accepts connections
 *   Level 1 (Worker):   Handles client I/O with work stealing
 *
 * This example shows:
 * - Integration with loopyLoop event loop
 * - Multi-level pipeline for network servers
 * - Work stealing across worker threads
 * - CPU pinning for performance
 *
 * Build: cmake --build build --target echo_server
 * Run:   ./build/examples/echo_server
 * Test:  nc localhost 8080
 */

#include "../src/loopyRing.h"
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#define PORT 8080
#define MAX_CLIENTS 1024
#define BUFFER_SIZE 4096

/* Global ring reference for signal handler */
static loopyRing *g_lr = NULL;
static volatile sig_atomic_t g_shutdown = 0;

/* Client context */
typedef struct {
    loopyRingStage *stage;
    int fd;
    char buf[BUFFER_SIZE];
    size_t len;
} Client;

/* Signal handler for graceful shutdown */
void signal_handler(int sig) {
    (void)sig;
    g_shutdown = 1;
    printf("\nShutdown signal received...\n");
}

/**
 * Client read callback - called when data arrives on client socket
 */
void client_read_cb(loopyLoop *l, int fd, void *userData, loopyAction mask) {
    (void)l;
    (void)mask;
    Client *c = userData;

    ssize_t n = read(fd, c->buf, sizeof(c->buf));
    if (n > 0) {
        c->len = n;

        /* Echo back immediately */
        write(fd, c->buf, c->len);

        printf("[Worker %u] Echoed %zd bytes from fd %d\n",
               c->stage->instanceId, n, fd);
    } else if (n == 0) {
        /* Client disconnected */
        printf("[Worker %u] Client fd %d disconnected\n", c->stage->instanceId,
               fd);
        loopyUnregisterReadWrite(&c->stage->loop, fd);
        close(fd);
        zfree(c);
    } else if (errno != EAGAIN && errno != EWOULDBLOCK) {
        /* Error */
        printf("[Worker %u] Read error on fd %d: %s\n", c->stage->instanceId,
               fd, strerror(errno));
        loopyUnregisterReadWrite(&c->stage->loop, fd);
        close(fd);
        zfree(c);
    }
}

/**
 * Level 1: Worker - handles client connections
 */
void worker(loopyRingStage *stage, loopyRingEntry *entry, loopyRingNext *next) {
    int clientFd = entry->content.fd;

    /* Set socket options */
    int flag = 1;
    setsockopt(clientFd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

    /* Make non-blocking */
    fcntl(clientFd, F_SETFL, O_NONBLOCK);

    /* Create client context */
    Client *c = zcalloc(1, sizeof(Client));
    if (!c) {
        close(clientFd);
        next->mode = LOOPY_RING_NEXT_NONE;
        return;
    }

    c->stage = stage;
    c->fd = clientFd;

    /* Register with event loop */
    loopyRegisterRead(&stage->loop, clientFd, client_read_cb, c);

    printf("[Worker %u] Accepted client on fd %d\n", stage->instanceId,
           clientFd);

    next->mode = LOOPY_RING_NEXT_NONE;
}

/**
 * Accept callback - called when new connection arrives
 */
void accept_cb(loopyLoop *l, int serverFd, void *userData, loopyAction mask) {
    (void)l;
    (void)mask;
    loopyRingStage *stage = userData;

    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);

    int clientFd = accept(serverFd, (struct sockaddr *)&addr, &len);
    if (clientFd < 0) {
        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            perror("accept");
        }
        return;
    }

    printf("[Listener] Accepted connection from %s:%d (fd %d)\n",
           inet_ntoa(addr.sin_addr), ntohs(addr.sin_port), clientFd);

    /* Send to worker level with work stealing */
    loopyRingEntry entry = {.content.fd = clientFd};
    loopyRingPublishEntrySelfNotifyLevel(stage, &entry, LOOPY_RING_LEVEL_1);
}

/**
 * Level 0: Listener - accepts connections and distributes to workers
 */
void listener(loopyRingStage *stage, loopyRingEntry *entry,
              loopyRingNext *next) {
    (void)entry;
    (void)next;

    /* Create listening socket */
    int serverFd = socket(AF_INET, SOCK_STREAM, 0);
    if (serverFd < 0) {
        perror("socket");
        loopyRingStageHaltComply(stage);
        return;
    }

    /* Make non-blocking */
    fcntl(serverFd, F_SETFL, O_NONBLOCK);

    /* Set socket options */
    int opt = 1;
    setsockopt(serverFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
    setsockopt(serverFd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

    /* Bind to address */
    struct sockaddr_in addr = {.sin_family = AF_INET,
                               .sin_port = htons(PORT),
                               .sin_addr.s_addr = INADDR_ANY};

    if (bind(serverFd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(serverFd);
        loopyRingStageHaltComply(stage);
        return;
    }

    /* Start listening */
    if (listen(serverFd, 511) < 0) {
        perror("listen");
        close(serverFd);
        loopyRingStageHaltComply(stage);
        return;
    }

    printf("[Listener] Server listening on port %d\n", PORT);
    printf("[Listener] Connect with: nc localhost %d\n", PORT);
    printf("[Listener] Press Ctrl+C to stop\n\n");

    /* Register accept callback with event loop */
    loopyRegisterRead(&stage->loop, serverFd, accept_cb, stage);

    /* Run event loop (blocks until stopped) */
    loopyMain(&stage->loop);

    /* Cleanup */
    close(serverFd);
    printf("[Listener] Shutting down...\n");
    loopyRingStageHaltComply(stage);
}

int main(void) {
    printf("=== loopyRing Echo Server Example ===\n\n");

    /* Set up signal handler */
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    loopyRing lr = {0};
    g_lr = &lr;

    /* Level 0: Single listener thread */
    loopyRingLevelDesc ld0 = {.name = "Listener",
                              .level = 0,
                              .fn = listener,
                              .instances = 1,
                              .consumers =
                                  4, /* Workers will consume from this */
                              .barriers = 1,
                              .entries = 256};

    /* Level 1: Multiple worker threads with work stealing */
    loopyRingLevelDesc ld1 = {
        .name = "Worker",
        .level = 1,
        .fn = worker,
        .instances = 4, /* 4 worker threads */
        .consumers = 1,
        .barriers = 1,
        .entries = 1024,
        .acquireLock = true,  /* Enable work stealing */
        .pinToCPU = true,     /* Pin workers to CPU cores */
        .allowOverflow = true /* Handle backpressure gracefully */
    };

    /* Initialize levels */
    loopyRingLevelInitFromDesc(&lr, &ld0);
    loopyRingLevelInitFromDesc(&lr, &ld1);

    /* Set up topology:
     * - Level 0 reads from self
     * - Level 1 reads from self (listener publishes here) */
    loopyRingLevelAttachInputSelf(&lr, 0, 0, 0, 0);
    loopyRingLevelAttachInputSelf(&lr, 1, 0, 0, 0);

    printf("Starting server with 1 listener and 4 workers...\n\n");

    /* Start the pipeline (blocks until shutdown) */
    loopyRingStart(&lr);

    printf("\n=== Server stopped ===\n");

    /* Cleanup */
    loopyRingDeinit(&lr);
    loopyRingFree(&lr);

    return 0;
}
