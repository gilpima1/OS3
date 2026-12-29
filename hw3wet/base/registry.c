#include <stdlib.h>
#include <string.h>
#include "segel.h"
#include "request.h"

// Opaque struct definition
struct Registry {
    // TODO: Implement internal registry storage (a fixed array of MAX_WORKERS entries)
};

// Creates a new registry instance (stub)
registry create_registry(double debug_sleep_time) {
    // TODO: Allocate and initialize internal registry structure
    return (registry)malloc(sizeof(struct Registry));
}

// Destroys and frees the registry (stub)
void destroy_registry(registry r) {
    // TODO: Free all internal resources used by the registry
    free(r);
}

// Adds a new worker (stub)
threads_stats registry_add_worker(registry r, int initializing) {
    // TODO: Add a new worker and return a pointer to its statistics
    // This function should handle concurrent access
    return NULL;
}

// Returns the number of registered workers (stub)
int registry_count(registry r) {
    // TODO: Return the number of registered workers
    // This function should handle concurrent access
    return 0;
}

// Counts one request for the worker that owns t_stats (no-op stub)
void registry_count_request(registry r, threads_stats t_stats, req_kind kind)
{
    t_stats->total_req++;

    if (kind == REQ_STATIC) {
        t_stats->stat_req++;
    }
    else if (kind == REQ_DYNAMIC) {
        t_stats->dynm_req++;
    }
}

// Returns dummy registry content as string (stub)
int registry_read_all(registry r, char** dst) {
    // TODO: Return the statistics of all workers as a dynamically allocated string
    // This function should handle concurrent access

    const char* dummy = "Registry is not implemented.\n";
    int len = strlen(dummy);
    *dst = (char*)malloc(len + 1); // Allocate for caller
    if (*dst != NULL) {
        strcpy(*dst, dummy);
    }
    return len;
}
