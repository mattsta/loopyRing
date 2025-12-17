#include "loopyRingSingle.h"

#include "../deps/loopy/deps/datakit/src/membound.h"
#include "../deps/loopy/src/loopyNice.h"

#include <errno.h> /* EAGAIN */
#include <stdio.h>

#define HOW_MANY 3

static membound *m = NULL;
static _Atomic int processed_count = 0;

void directorThread(loopyRingSingle *lrs, loopyRingEntry *entry) {
    printf("Entry as: %p\n", (void *)entry);

    assert(entry);
    assert(entry->content.data);

    /* let ringsingle log log and free log */
    printf("[%p, %p] Logging %s\n", (void *)entry, (void *)entry->content.data,
           (char *)entry->content.data);

    /* Count processed entries and stop when done */
    int count = atomic_fetch_add(&processed_count, 1) + 1;
    if (count >= HOW_MANY) {
        printf("Processed all %d entries, stopping...\n", count);
        loopyRingSingleStop(lrs);
    }
}

#include <sys/types.h>
#include <sys/wait.h>
int main(int argc, char *argv[]) {
    (void)argc;
    (void)argv;

    loopyRingSingle lrs = {{0}};

    loopyRingSingleInit(&lrs, "Wabba", directorThread, 2);
    m = memboundCreate(65536);

    if (fork() == 0) {
        /* Let's begin... */
        printf("Starting forked ring receiver...\n");
        loopyRingSingleStart(&lrs);
        printf("Done!\n");
        _exit(0);
    }

    printf("Allocating entry strings...\n");
    /* allocate log entries */
    void *keeper[HOW_MANY] = {0};
    for (int i = 0; i < HOW_MANY; i++) {
        keeper[i] = memboundAlloc(m, 256);
        snprintf(keeper[i], 256, "hello %d\n", i);
        printf("Allocated %p with %s", keeper[i], (char *)keeper[i]);
    }

    printf("Sending entries...\n");
    /* send log pointer to ringsingle */
    for (int i = 0; i < HOW_MANY; i++) {
        loopyRingSinglePublishNotify(
            &lrs, &(loopyRingEntry){.content.data = keeper[i]});
    }

    printf("Done publishing.\n");
    wait(NULL);
    memboundShutdown(m);
    printf("Exiting sender processes...\n");
    return 0;
}
