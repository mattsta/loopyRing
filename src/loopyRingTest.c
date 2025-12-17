#include "loopyRing.h"

#include "../deps/loopy/deps/datakit/src/mds.h"
#include "../deps/loopy/src/loopyNice.h"

#include <errno.h> /* EAGAIN */

typedef struct demoClient {
    uint8_t bufSmall[1024];
    mds *bufBig;
    size_t bufWritten;
    loopyRingStage *stage;
    int fd;
} demoClient;

/* LEVEL 4 */
void replierThread(loopyRingStage *stage, loopyRingEntry *entry,
                   loopyRingNext *next) {
    (void)stage;

    printf("Freeing entry...\n");
    mdsfree(entry->content.data);

    /* this should cause an immediate infinite loop because
     * 2 is reading from 4 and this is complete, so 2 should
     * send this back to 4 again... */
    next->mode = LOOPY_RING_NEXT_BARRIER;
    entry->isComplete = 7;
}

/* LEVEL 3 */
void workerThread(loopyRingStage *stage, loopyRingEntry *entry,
                  loopyRingNext *next) {
    (void)stage;

    printf("[[%d; %u]] %.*s\n", stage->level, stage->instanceId,
           (int)mdslen(entry->content.data), (char *)entry->content.data);

    entry->isComplete = true;
    next->mode = LOOPY_RING_NEXT_BARRIER;
}

/* LEVEL 2 */
void directorThread(loopyRingStage *stage, loopyRingEntry *entry,
                    loopyRingNext *next) {
    (void)stage;
    (void)entry;

    printf("DIRECTOR!\n");
    if (entry->isComplete) {
        if (entry->isComplete == 7) {
            printf("GOT DOUBLE COMPLETE!\n");
            next->mode = LOOPY_RING_NEXT_NONE;
            return;
        }

        const int pickOne = rand() % 2;

        printf("Sending entry to replier %d...\n", pickOne);
        next->mode = LOOPY_RING_NEXT_SINGLE;
        next->level = 4;
        next->instance = pickOne;
    } else {
        const int pickOne = rand() % 4;

        printf("Sending entry to worker %d...\n", pickOne);
        next->mode = LOOPY_RING_NEXT_SINGLE;
        next->level = 3;
        next->instance = pickOne;
    }
}

/* LEVEL 1 INNER EVENT LOOP */
void parseFromAcceptedFd(loopyLoop *l, int clientSock, void *clientData,
                         loopyAction mask) {
    (void)mask;
    demoClient *c = clientData;
    loopyRingStage *stage = c->stage;

    uint8_t buf[65536] = {0};
    ssize_t readLen = read(clientSock, buf, sizeof(buf));

    printf("Read %zd bytes\n", readLen);
    if (readLen > 0) {
        /* We have data, add it to proper buffer. */
#if 0
        /* If data fits in small buffer, use small buffer. */
        const size_t writtenSoFar = c->bufWritten + readLen;
        if (writtenSoFar <= sizeof(c->bufSmall)) {
            memcpy(c->bufSmall + c->bufWritten, buf, readLen);
            c->bufWritten += readLen;
        } else {
            /* else, use big buffer. */
        }
#endif
        if (!c->bufBig) {
            c->bufBig = mdsnewlen(c->bufSmall, c->bufWritten);
        }

        c->bufBig = mdscatlen(c->bufBig, buf, readLen);
#if 0
        }
#endif

        /* New data is in buffer!  Can we parse it into
         * a full request yet? */

        loopyRingEntry newDirectorEntry = {.content.data = c->bufBig};
        c->bufBig = NULL;

        printf("Notifying director...\n");
        loopyRingPublishEntrySelfNotifyLevel(stage, &newDirectorEntry, 2);
    } else if (readLen == -1) {
        if (errno == EAGAIN) {
            /* done reading */
            return;
        } else {
            /* other error */
            printf("OTHER ERROR! %s\n", strerror(errno));
            return;
        }
    } else { /* readLen == 0 */
        /* connection closed */
        loopyUnregisterReadWrite(l, clientSock);
        close(clientSock);
        printf("CLOSED!\n");
        /* cleanup client / free resources */
        return;
    }
}

/* LEVEL 1 */
void registerFdWithParser(loopyRingStage *stage, loopyRingEntry *entry,
                          loopyRingNext *next) {
    (void)next;

    int clientSock = entry->content.fd;

    loopyNet clientNet = {.sock = clientSock};
    loopyNetTcpNoDelayEnable(&clientNet);

    demoClient *c = zcalloc(1, sizeof(*c));
    c->stage = stage;
    c->fd = clientSock;

    printf("Registering reader on fd %d...\n", clientSock);
    /* Attach reader to client socket */
    /* TODO: Verify correctness.
     *       Each loopy adapter either needs LOCKS around watched fd
     *       modification OR we need to send this as a message back to
     *       level 0 so level 0 can run the function for us. */
    if (!loopyRegisterRead(&stage->loop, clientSock, parseFromAcceptedFd, c)) {
        printf("ERROR: %s\n", strerror(errno));
        close(clientSock);
    }
}

/* LEVEL 0 INNER EVENT LOOP */
void listenerPassFdToRing(loopyLoop *l, int serverSock, void *clientData,
                          loopyAction mask) {
    loopyNet net = {.sock = serverSock};
    int clientSock;

    (void)l;
    (void)mask;

    loopyRingStage *stage = clientData;

    if (!loopyNetTcpAcceptNonBlock(&net, NULL, 0, NULL, &clientSock)) {
        printf("ACCEPT ERROR: %s\n", strerror(errno));
        return;
    }

    printf("Accepted connection!\n");

    loopyRingEntry newFdEntry = {.content.fd = clientSock};
    loopyRingPublishEntrySelfNotifyLevel(stage, &newFdEntry, 1);
}

/* LEVEL 0 */
void listenerThread(loopyRingStage *stage, loopyRingEntry *entry,
                    loopyRingNext *next) {
    (void)entry;
    (void)next;

    loopyNice *ln = loopyNiceNew(6500);

    const int port = 7777;
    loopyNiceServerDesc sd = {.clientData = stage,
                              .cb = listenerPassFdToRing,
                              .addr = {.bindAddr = NULL, .port = port},
                              .backlog = 511};

    if (!loopyNiceServerCreateSocketsAndListen(ln, &sd)) {
        printf("Failure: %s\n", ln->net.errorString);
        return;
    }

    /* yield all control to event loop; doesn't return. */
    /* NOTE: now *this* is the only thread we can run event loop
     *       functions on because the event loop doesn't have
     *       internal locks protecting the consistency of its
     *       data structures from concurrent modification. */
    loopyNiceStartFdOnly(ln);

    loopyNiceFree(ln);
}

/* LEVEL 0 UNDER KERNEL LOAD BALANCER INNER EVENT LOOP */
void listenerKernelLoadBalancerAcceptClient(loopyLoop *l, int serverSock,
                                            void *clientData,
                                            loopyAction mask) {
    loopyNet net = {.sock = serverSock};
    int clientSock;

    (void)l;
    (void)mask;

    loopyRingStage *stage = clientData;

    if (!loopyNetTcpAcceptNonBlock(&net, NULL, 0, NULL, &clientSock)) {
        printf("ACCEPT ERROR: %s\n", strerror(errno));
        return;
    }

    loopyNet clientNet = {.sock = clientSock};
    loopyNetTcpNoDelayEnable(&clientNet);

    demoClient *c = zcalloc(1, sizeof(*c));
    c->stage = stage;
    c->fd = clientSock;

    printf("Registering reader on fd %d...\n", clientSock);
    /* Attach reader to client socket */
    if (!loopyRegisterRead(&stage->loop, clientSock, parseFromAcceptedFd, c)) {
        printf("ERROR: %s\n", strerror(errno));
        close(clientSock);
    }

    printf("Accepted connection!\n");
}

/* LEVEL 0 UNDER KERNEL LOAD BALANCER */
void listenerThreadKernelLoadBalancer(loopyRingStage *stage,
                                      loopyRingEntry *entry,
                                      loopyRingNext *next) {
    (void)entry;
    (void)next;

    loopyNice *ln = loopyNiceNew(6500);
    loopyNiceKernelLoadBalanceEnable(ln);

    const int port = 7777;
    loopyNiceServerDesc sd = {.clientData = stage,
                              .cb = listenerKernelLoadBalancerAcceptClient,
                              .addr = {.bindAddr = NULL, .port = port},
                              .backlog = 511};

    if (!loopyNiceServerCreateSocketsAndListen(ln, &sd)) {
        printf("Failure: %s\n", ln->net.errorString);
        return;
    }

    /* Yield all control to event loop; doesn't return. */
    /* Note: we'll have TWO event loops (one for each thread)
     *       so we'll need a way of sending future register/unregister
     *       commands back to the PROPER event loop! */
    loopyNiceStartFdOnly(ln);

    loopyNiceFree(ln);
}

#if LOOPY_NET_HAS_KERNEL_LOAD_BALANCER
#define HAS_LB 1
#endif

int main(int argc, char *argv[]) {
    (void)argc;
    (void)argv;

#if HAS_LB
    /* not 'const' because user may want to disable kernel LB */
    bool useKernelLB = true;
#else
    /* else, not available, so don't allow setting. */
    const bool useKernelLB = false;
#endif

    loopyRing lr = {0};

    /* Create levels */
    loopyRingLevelDesc ld[5] = {{0}};

    if (useKernelLB) {
        /* Kernel LB means listen+accept+parse runs on same thread. */
        ld[0] = (loopyRingLevelDesc){
            .name = "Load Balanced Listener + Acceptor + Parser",
            .fn = listenerThreadKernelLoadBalancer,
            .instances = 2,
            .consumers = 2,
            .barriers = 1,
            .entries = 1024};

        /* Kernel LB doesn't have level 1 */
        ld[1] = (loopyRingLevelDesc){0};
    } else {
        /* Built-in LB level 0 uses 1 thread for listen */
        ld[0] = (loopyRingLevelDesc){.name = "Listener",
                                     .fn = listenerThread,
                                     .instances = 1,
                                     .consumers = 2,
                                     .barriers = 1,
                                     .entries = 1024};

        /* Built-in LB level 1 uses 2 threads for accept+parse */
        ld[1] = (loopyRingLevelDesc){.name = "Acceptor + Parser",
                                     .fn = registerFdWithParser,
                                     .instances = 2,
                                     .consumers = 1,
                                     .barriers = 1,
                                     .entries = 1024,
                                     .acquireLock = true};
    }

    /* Director is always one thread */
    ld[2] = (loopyRingLevelDesc){.name = "Director",
                                 .fn = directorThread,
                                 .instances = 1,
                                 .consumers = 2,
                                 .barriers = 1,
                                 .entries = 1024};

    /* From 1 to N workers */
    ld[3] = (loopyRingLevelDesc){.name = "Worker",
                                 .fn = workerThread,
                                 .instances = 4,
                                 .consumers = 2,
                                 .barriers = 2,
                                 .entries = 1024};

    /* From 1 to N repliers */
    ld[4] = (loopyRingLevelDesc){.name = "Replier",
                                 .fn = replierThread,
                                 .instances = 2,
                                 .consumers = 2,
                                 .barriers = 2,
                                 .entries = 2048};

    /* Create all level vectors */
    for (size_t i = 0; i < sizeof(ld) / sizeof(*ld); i++) {
        ld[i].level = i;
        if (!loopyRingLevelInitFromDesc(&lr, &ld[i])) {
            assert(NULL && "Failed to init a level?");
        }
    }

    /* Create topology of levels */
    size_t t = 0;
    loopyRingTopoDesc td[32] = {{0}};

    /* 1 reads from 0 */
    td[t++] = (loopyRingTopoDesc){.level = 1, .inputLevel = 0};

    /* 2 reads from 1 */
    td[t++] = (loopyRingTopoDesc){.level = 2, .inputLevel = 1};

    /* 3 reads from 3 (inserted by 2) */
    td[t++] = (loopyRingTopoDesc){.inputIsSelf = true,
                                  .level = 3,
                                  .barrier = 0,
                                  .barrierNext = 1,
                                  .levelNext = 2};

    /* after 3 writes, 2 reads from 3 again */
    td[t++] = (loopyRingTopoDesc){.level = 2, .inputLevel = 3, .barrier = 1};

    //    /* 4 reads from 2 and picks off reply-only entries */
    //    loopyRingLevelAttachInputLevelWide(&lr, 4, 2, 0, 0);

    /* 4 reads from self, notifies 2 */
    td[t++] = (loopyRingTopoDesc){.inputIsSelf = true,
                                  .level = 4,
                                  .barrier = 0,
                                  .barrierNext = 1,
                                  .levelNext = 2};

    /* after 4 writes, 2 reads from 4 again. */
    td[t++] = (loopyRingTopoDesc){.level = 2, .inputLevel = 4, .barrier = 1};

    /* Create topology */
    for (size_t i = 0; i < t; i++) {
        if (!loopyRingLevelAttachFromTopo(&lr, &td[i])) {
            assert(NULL && "Failed to init a topology?");
        }
    }

    /* Let's begin... */
    loopyRingStart(&lr);

    return 3;
}
