#ifndef SERVER_REGISTRY_H
#define SERVER_REGISTRY_H

// TODO:
// Implement a thread-safe worker registry (Part 3).
// - The registry should support concurrent access from multiple threads.
// - You must implement a multiple-readers/single-writer synchronization model.
// - Writers must have priority over readers.
//   This means that if a writer is waiting, new readers should be blocked until the writer is done.
// - Use appropriate synchronization primitives (e.g., pthread mutexes and condition variables).
// - The registry should allow adding workers and returning the statistics of all workers.

#define MAX_WORKERS 64

struct Threads_stats; // defined in request.h

// The kinds of requests, for counting (Part 2)
typedef enum { REQ_STATIC, REQ_DYNAMIC, REQ_ERROR } req_kind;

typedef struct Registry* registry;

// Creates a new registry instance
registry create_registry(double debug_sleep_time);

// Destroys and frees the registry
void destroy_registry(registry r);

// Adds a new worker and returns a pointer to its statistics
// initializing: non-zero for the initial workers created at startup
struct Threads_stats* registry_add_worker(registry r, int initializing);

// Returns the number of registered workers
int registry_count(registry r);

// Counts one request of the given kind for the worker that owns t_stats
void registry_count_request(registry r, struct Threads_stats* t_stats, req_kind kind);

// Returns the statistics of all workers as a string (null-terminated)
// NOTE: caller is responsible for freeing dst
int registry_read_all(registry r, char** dst);

#endif // SERVER_REGISTRY_H
