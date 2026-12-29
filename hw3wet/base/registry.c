#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <sys/time.h>

#include "registry.h"
#include "request.h"

struct Registry {
    struct Threads_stats entries[MAX_WORKERS];
    int count;
    double debug_sleep_time;

    pthread_mutex_t lock;
    pthread_cond_t readers_allowed;
    pthread_cond_t writers_allowed;

    int active_readers;
    int waiting_writers;
    int writer_active;
};

static void check_pthread(int rc, const char *msg) {
    if (rc != 0) {
        errno = rc;
        perror(msg);
        exit(1);
    }
}

static void do_debug_sleep(double seconds) {
    if (seconds <= 0.0) {
        return;
    }

    struct timespec req;
    req.tv_sec = (time_t)seconds;
    req.tv_nsec = (long)((seconds - (double)req.tv_sec) * 1e9);
    if (req.tv_nsec < 0) {
        req.tv_nsec = 0;
    } else if (req.tv_nsec >= 1000000000L) {
        req.tv_sec += 1;
        req.tv_nsec -= 1000000000L;
    }

    struct timespec rem;
    while (nanosleep(&req, &rem) == -1) {
        if (errno == EINTR) {
            req = rem;
        } else {
            perror("nanosleep");
            exit(1);
        }
    }
}

static void reader_lock(registry r) {
    check_pthread(pthread_mutex_lock(&r->lock), "pthread_mutex_lock");
    while (r->writer_active || r->waiting_writers > 0) {
        check_pthread(pthread_cond_wait(&r->readers_allowed, &r->lock),
                      "pthread_cond_wait");
    }
    r->active_readers++;
    check_pthread(pthread_mutex_unlock(&r->lock), "pthread_mutex_unlock");
}

static void reader_unlock(registry r) {
    check_pthread(pthread_mutex_lock(&r->lock), "pthread_mutex_lock");
    r->active_readers--;
    if (r->active_readers == 0 && r->waiting_writers > 0) {
        check_pthread(pthread_cond_signal(&r->writers_allowed),
                      "pthread_cond_signal");
    }
    check_pthread(pthread_mutex_unlock(&r->lock), "pthread_mutex_unlock");
}

static void writer_lock(registry r) {
    check_pthread(pthread_mutex_lock(&r->lock), "pthread_mutex_lock");
    r->waiting_writers++;
    while (r->writer_active || r->active_readers > 0) {
        check_pthread(pthread_cond_wait(&r->writers_allowed, &r->lock),
                      "pthread_cond_wait");
    }
    r->waiting_writers--;
    r->writer_active = 1;
    check_pthread(pthread_mutex_unlock(&r->lock), "pthread_mutex_unlock");
}

static void writer_unlock(registry r) {
    check_pthread(pthread_mutex_lock(&r->lock), "pthread_mutex_lock");
    r->writer_active = 0;
    if (r->waiting_writers > 0) {
        check_pthread(pthread_cond_signal(&r->writers_allowed),
                      "pthread_cond_signal");
    } else {
        check_pthread(pthread_cond_broadcast(&r->readers_allowed),
                      "pthread_cond_broadcast");
    }
    check_pthread(pthread_mutex_unlock(&r->lock), "pthread_mutex_unlock");
}

registry create_registry(double debug_sleep_time) {
    registry r = (registry)calloc(1, sizeof(struct Registry));
    if (r == NULL) {
        perror("calloc");
        exit(1);
    }

    r->count = 0;
    r->debug_sleep_time = debug_sleep_time;
    r->active_readers = 0;
    r->waiting_writers = 0;
    r->writer_active = 0;

    check_pthread(pthread_mutex_init(&r->lock, NULL), "pthread_mutex_init");
    check_pthread(pthread_cond_init(&r->readers_allowed, NULL),
                  "pthread_cond_init");
    check_pthread(pthread_cond_init(&r->writers_allowed, NULL),
                  "pthread_cond_init");

    return r;
}

void destroy_registry(registry r) {
    if (r == NULL) {
        return;
    }

    check_pthread(pthread_cond_destroy(&r->readers_allowed),
                  "pthread_cond_destroy");
    check_pthread(pthread_cond_destroy(&r->writers_allowed),
                  "pthread_cond_destroy");
    check_pthread(pthread_mutex_destroy(&r->lock), "pthread_mutex_destroy");
    free(r);
}

threads_stats registry_add_worker(registry r, int initializing) {
    if (r == NULL) {
        return NULL;
    }

    threads_stats res = NULL;

    writer_lock(r);

    if (!initializing) {
        do_debug_sleep(r->debug_sleep_time);
    }

    if (r->count < MAX_WORKERS) {
        int idx = r->count;
        r->entries[idx].id = idx + 1;
        r->entries[idx].stat_req = 0;
        r->entries[idx].dynm_req = 0;
        r->entries[idx].total_req = 0;
        r->count++;
        res = &r->entries[idx];
    }

    writer_unlock(r);

    return res;
}

int registry_count(registry r) {
    if (r == NULL) {
        return 0;
    }

    reader_lock(r);
    int current_count = r->count;
    reader_unlock(r);

    return current_count;
}

void registry_count_request(registry r, threads_stats t_stats, req_kind kind) {
    if (r == NULL || t_stats == NULL) {
        return;
    }

    writer_lock(r);

    do_debug_sleep(r->debug_sleep_time);

    t_stats->total_req++;
    if (kind == REQ_STATIC) {
        t_stats->stat_req++;
    } else if (kind == REQ_DYNAMIC) {
        t_stats->dynm_req++;
    }
    /* REQ_ERROR increments only total_req */

    writer_unlock(r);
}

int registry_read_all(registry r, char **dst) {
    if (r == NULL || dst == NULL) {
        return -1;
    }

    static const char *fmt =
        "Stat-Thread-Id:: %d\n"
        "Stat-Thread-Count:: %d\n"
        "Stat-Thread-Static:: %d\n"
        "Stat-Thread-Dynamic:: %d\n"
        "#\n";

    reader_lock(r);

    do_debug_sleep(r->debug_sleep_time);

    int total_len = 0;
    for (int i = 0; i < r->count; i++) {
        int needed = snprintf(NULL, 0, fmt,
                              r->entries[i].id,
                              r->entries[i].total_req,
                              r->entries[i].stat_req,
                              r->entries[i].dynm_req);
        if (needed < 0) {
            reader_unlock(r);
            return -1;
        }
        total_len += needed;
    }

    char *buf = (char *)malloc((size_t)total_len + 1);
    if (buf == NULL) {
        reader_unlock(r);
        perror("malloc");
        exit(1);
    }

    int offset = 0;
    for (int i = 0; i < r->count; i++) {
        int written = snprintf(buf + offset, (size_t)(total_len - offset + 1), fmt,
                               r->entries[i].id,
                               r->entries[i].total_req,
                               r->entries[i].stat_req,
                               r->entries[i].dynm_req);
        if (written < 0) {
            free(buf);
            reader_unlock(r);
            return -1;
        }
        offset += written;
    }
    buf[offset] = '\0';

    reader_unlock(r);

    *dst = buf;
    return offset;
}