#include "segel.h"
#include "request.h"
#include "registry.h"
#include <limits.h>
#include <errno.h>
#include <math.h>

//
// server.c: A very, very simple web server
//
// To run:
//  ./server <portnum (1024 or above)>
//
// Repeatedly handles HTTP requests sent to this port number.
// Most of the work is done within routines written in request.c
//

typedef struct {
    int connfd;
    time_stats times;
} Request;

Request *queue;

int queue_size;
int head = 0;
int tail = 0;
int pending = 0;
int active = 0;

pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t not_empty = PTHREAD_COND_INITIALIZER;
pthread_cond_t not_full = PTHREAD_COND_INITIALIZER;

registry reg;

void check_pthread(int rc)
{
    if (rc != 0) {
        fprintf(stderr, "pthread error: %s\n", strerror(rc));
        exit(1);
    }
}

// Parses command-line arguments

int parse_int(char *str, int min, int max)
{
    char *end;
    errno = 0;
    long value = strtol(str, &end, 10);

    if (errno != 0 || end == str || *end != '\0' ||
        value < min || value > max) {
        fprintf(stderr, "Invalid argument: %s\n", str);
        exit(1);
        }

    return (int)value;
}

void getargs(int *port, int *threads, double *debug_sleep_time,
             int argc, char *argv[])
{
    if (argc != 7) {
        fprintf(stderr, "Usage: %s <tcp_port> <add_port> "
                "<status_port> <threads> <queue_size> "
                "<debug_sleep_time>\n", argv[0]);
        exit(1);
    }

    *port = parse_int(argv[1], 1024, 65535);
    int add_port = parse_int(argv[2], 1024, 65535);
    int status_port = parse_int(argv[3], 1024, 65535);

    if (*port == add_port || *port == status_port ||
        add_port == status_port) {
        fprintf(stderr, "Ports must be different\n");
        exit(1);
        }

    *threads = parse_int(argv[4], 1, MAX_WORKERS);
    queue_size = parse_int(argv[5], 1, INT_MAX);

    char *end;
    errno = 0;
    *debug_sleep_time = strtod(argv[6], &end);

    if (errno != 0 || end == argv[6] || *end != '\0' ||
        !isfinite(*debug_sleep_time) || *debug_sleep_time >= 0.5) {
        fprintf(stderr, "Invalid debug sleep time\n");
        exit(1);
        }
}

void *worker(void *arg)
{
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

        if (gettimeofday(&req.times.task_dispatch, NULL) == -1) {
    perror("gettimeofday");
    exit(1);
}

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

// TODO: HW3 — Task 5: Add the control thread (see the UDP_* wrappers in segel.c).

int main(int argc, char *argv[])
{
    int listenfd, connfd, port, threads;
    double debug_sleep_time;
    socklen_t clientlen;
    struct sockaddr_in clientaddr;

    getargs(&port, &threads, &debug_sleep_time, argc, argv);

    reg = create_registry(debug_sleep_time);

if (reg == NULL) {
    perror("create_registry");
    exit(1);
}

    queue = calloc(queue_size, sizeof(Request));

    if (queue == NULL) {
        perror("calloc");
        exit(1);
    }

    pthread_t workers[MAX_WORKERS];
    struct Threads_stats stats[MAX_WORKERS] = {0};

    for (int i = 0; i < threads; i++) {
        stats[i].id = i + 1;

        int rc = pthread_create(&workers[i], NULL,
                                worker, &stats[i]);

        if (rc != 0) {
            fprintf(stderr, "pthread_create: %s\n", strerror(rc));
            exit(1);
        }
    }

    listenfd = Open_listenfd(port);

    while (1) {
        check_pthread(pthread_mutex_lock(&mutex));

        while (pending + active >= queue_size) {
            check_pthread(pthread_cond_wait(&not_full, &mutex));
        }

        check_pthread(pthread_mutex_unlock(&mutex));

        clientlen = sizeof(clientaddr);
        connfd = Accept(listenfd, (SA *)&clientaddr, &clientlen);

        Request req = {0};
        if (gettimeofday(&req.times.task_arrival, NULL) == -1) {
    perror("gettimeofday");
    exit(1);
}
        req.connfd = connfd;

        check_pthread(pthread_mutex_lock(&mutex));

        queue[tail] = req;
        tail = (tail + 1) % queue_size;
        pending++;

        check_pthread(pthread_cond_signal(&not_empty));
        check_pthread(pthread_mutex_unlock(&mutex));
    }

    return 0;
}