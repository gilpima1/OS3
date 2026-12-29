#include "segel.h"
#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/time.h>

#include "registry.h"
#include "request.h"


typedef struct {
    int connfd;
    time_stats times;
} Request;

typedef struct {
    int add_fd;
    int status_fd;
} ControlArgs;

static Request *queue = NULL;
static int queue_size = 0;
static int head = 0;
static int tail = 0;
static int pending = 0;
static int active = 0;

static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t not_empty = PTHREAD_COND_INITIALIZER;
static pthread_cond_t not_full = PTHREAD_COND_INITIALIZER;

static registry reg = NULL;

static void check_pthread(int rc) {
    if (rc != 0) {
        fprintf(stderr, "pthread error: %s\n", strerror(rc));
        exit(1);
    }
}

static int parse_int(const char *str, const char *name) {
    if (str == NULL || *str == '\0') {
        fprintf(stderr, "Invalid %s: empty value\n", name);
        exit(1);
    }

    char *endptr = NULL;
    errno = 0;
    long val = strtol(str, &endptr, 10);
    if (errno != 0 || endptr == str || *endptr != '\0' || val < INT_MIN || val > INT_MAX) {
        fprintf(stderr, "Invalid %s: '%s'\n", name, str);
        exit(1);
    }
    return (int)val;
}

static void getargs(int *port, int *add_port, int *status_port,
                    int *threads, int *q_size, double *debug_sleep_time,
                    int argc, char *argv[]) {
    if (argc != 7) {
        fprintf(stderr,
                "Usage: %s <tcp_port> <add_port> <status_port> <threads> <queue_size> <debug_sleep_time>\n",
                argv[0]);
        exit(1);
    }

    *port = parse_int(argv[1], "tcp_port");
    *add_port = parse_int(argv[2], "add_port");
    *status_port = parse_int(argv[3], "status_port");
    *threads = parse_int(argv[4], "threads");
    *q_size = parse_int(argv[5], "queue_size");

    if (*port < 1024 || *port > 65535 ||
        *add_port < 1024 || *add_port > 65535 ||
        *status_port < 1024 || *status_port > 65535) {
        fprintf(stderr, "Invalid port: all ports must be in range 1024-65535\n");
        exit(1);
    }

    if (*port == *add_port || *port == *status_port || *add_port == *status_port) {
        fprintf(stderr, "Invalid ports: tcp_port, add_port, and status_port must be distinct\n");
        exit(1);
    }

    if (*threads < 1 || *threads > MAX_WORKERS) {
        fprintf(stderr, "Invalid threads: must be in range 1-%d\n", MAX_WORKERS);
        exit(1);
    }

    if (*q_size < 1) {
        fprintf(stderr, "Invalid queue_size: must be a positive integer\n");
        exit(1);
    }

    if (argv[6][0] == '\0') {
        fprintf(stderr, "Invalid debug_sleep_time: empty value\n");
        exit(1);
    }
    char *endptr = NULL;
    errno = 0;
    double sleep_val = strtod(argv[6], &endptr);
    if (errno != 0 || endptr == argv[6] || *endptr != '\0' || !isfinite(sleep_val) || sleep_val >= 0.5) {
        fprintf(stderr, "Invalid debug_sleep_time: '%s' (must be a number < 0.5)\n", argv[6]);
        exit(1);
    }
    *debug_sleep_time = sleep_val;
}

static void *worker(void *arg) {
    threads_stats t = (threads_stats)arg;

    while (1) {
        check_pthread(pthread_mutex_lock(&mutex));
        while (pending == 0) {
            check_pthread(pthread_cond_wait(&not_empty, &mutex));
        }

        Request req = queue[head];
        head = (head + 1) % queue_size;
        pending--;
        active++;
        if (gettimeofday(&req.times.task_dispatch, NULL) == -1) unix_error("gettimeofday (dispatch)");
        check_pthread(pthread_mutex_unlock(&mutex));

        requestHandle(req.connfd, req.times, t, reg);
        Close(req.connfd);

        check_pthread(pthread_mutex_lock(&mutex));
        active--;
        check_pthread(pthread_cond_signal(&not_full));
        check_pthread(pthread_mutex_unlock(&mutex));
    }

    return NULL;
}

static void *control_thread(void *arg) {
    ControlArgs *cargs = (ControlArgs *)arg;
    int add_fd = cargs->add_fd;
    int status_fd = cargs->status_fd;
    int nfds = (add_fd > status_fd ? add_fd : status_fd) + 1;
    if (nfds > FD_SETSIZE) app_error("UDP descriptors exceed FD_SETSIZE");

    char buf[256];
    char reply[64];

    while (1) {
        fd_set readfds;
        FD_ZERO(&readfds);
        FD_SET(add_fd, &readfds);
        FD_SET(status_fd, &readfds);

        int rc = select(nfds, &readfds, NULL, NULL, NULL);
        if (rc < 0) {
            if (errno == EINTR) {
                continue;
            }
            perror("select");
            exit(1);
        }

        if (FD_ISSET(add_fd, &readfds)) {
            struct sockaddr_in client_addr;
            int r = UDP_Read(add_fd, &client_addr, buf, (int)sizeof(buf));
            if (r < 0) {
                if (errno != EINTR) {
                    unix_error("UDP_Read (add_port)");
                }
            } else {
                threads_stats t = registry_add_worker(reg, 0);
                int len;
                if (t != NULL) {
                    pthread_t tid;
                    check_pthread(pthread_create(&tid, NULL, worker, t));
                    check_pthread(pthread_detach(tid));
                    int count = registry_count(reg);
                    len = snprintf(reply, sizeof(reply), "Workers:: %d", count);
                } else {
                    len = snprintf(reply, sizeof(reply), "Workers-Full:: %d", MAX_WORKERS);
                }

                if (len < 0 || len >= (int)sizeof(reply)) app_error("UDP reply formatting failed");
                if (UDP_Write(add_fd, &client_addr, reply, len) != len) {
                    unix_error("UDP_Write (add_port)");
                }
            }
        }

        if (FD_ISSET(status_fd, &readfds)) {
            struct sockaddr_in client_addr;
            int r = UDP_Read(status_fd, &client_addr, buf, (int)sizeof(buf));
            if (r < 0) {
                if (errno != EINTR) {
                    unix_error("UDP_Read (status_port)");
                }
            } else {
                int count = registry_count(reg);
                int len = snprintf(reply, sizeof(reply), "Workers:: %d", count);
                if (len < 0 || len >= (int)sizeof(reply)) app_error("UDP reply formatting failed");
                if (UDP_Write(status_fd, &client_addr, reply, len) != len) {
                    unix_error("UDP_Write (status_port)");
                }
            }
        }
    }

    return NULL;
}

int main(int argc, char *argv[]) {
    int port, add_port, status_port, threads;
    double debug_sleep_time;

    getargs(&port, &add_port, &status_port, &threads, &queue_size,
            &debug_sleep_time, argc, argv);

    int add_fd = UDP_Open(add_port);
    if (add_fd < 0) {
        fprintf(stderr, "Failed to open UDP add_port %d: %s\n", add_port, strerror(errno));
        exit(1);
    }

    int status_fd = UDP_Open(status_port);
    if (status_fd < 0) {
        fprintf(stderr, "Failed to open UDP status_port %d: %s\n", status_port, strerror(errno));
        exit(1);
    }

    int listenfd = Open_listenfd(port);

    reg = create_registry(debug_sleep_time);
    queue = calloc((size_t)queue_size, sizeof(Request));
    if (queue == NULL) {
        perror("calloc");
        exit(1);
    }

    for (int i = 0; i < threads; i++) {
        threads_stats t = registry_add_worker(reg, 1);
        if (t == NULL) {
            fprintf(stderr, "Failed to register initial worker %d\n", i + 1);
            exit(1);
        }
        pthread_t tid;
        check_pthread(pthread_create(&tid, NULL, worker, t));
        check_pthread(pthread_detach(tid));
    }

    ControlArgs control_args = {
        .add_fd = add_fd,
        .status_fd = status_fd
    };
    pthread_t ctrl_tid;
    check_pthread(pthread_create(&ctrl_tid, NULL, control_thread, &control_args));
    check_pthread(pthread_detach(ctrl_tid));

    struct sockaddr_in clientaddr;
    while (1) {
        check_pthread(pthread_mutex_lock(&mutex));
        while (pending + active >= queue_size) {
            check_pthread(pthread_cond_wait(&not_full, &mutex));
        }
        check_pthread(pthread_mutex_unlock(&mutex));

        socklen_t clientlen = sizeof(clientaddr);
        int connfd = Accept(listenfd, (SA *)&clientaddr, &clientlen);

        struct timeval arrival;
        if (gettimeofday(&arrival, NULL) == -1) unix_error("gettimeofday (arrival)");

        check_pthread(pthread_mutex_lock(&mutex));
        queue[tail].connfd = connfd;
        queue[tail].times.task_arrival = arrival;
        tail = (tail + 1) % queue_size;
        pending++;
        check_pthread(pthread_cond_signal(&not_empty));
        check_pthread(pthread_mutex_unlock(&mutex));
    }

    return 0;
}
