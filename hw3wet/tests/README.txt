HW3 - Public self-check tests
=============================

This is a SUBSET of the automated test suite, so you can sanity-check your
server before submitting.

WARNING: Passing all of these does NOT guarantee full marks. The graded suite
contains many more - and stricter - tests (counter correctness under load,
blocking when the queue is full, readers-writer behaviour with
debug_sleep_time, adding workers concurrently, no busy waiting, ...).
Use this only as a smoke test.


What's included
---------------

Argument tests: the server rejects invalid command-line arguments and exits
with a non-zero status.

    argcount            argport             argaddport
    argstatusport       argportsdistinct    argthreads
    argthreadsmax       argbuffers          argnotint
    argdebug

Server tests:

    locks           The server survives many concurrent GET requests without
                    crashing.

    post_records    POST returns one well-formed record per worker, in id
                    order, with correct totals.

    add_worker      The status port reports the number of workers; the add
                    port adds a worker and replies with the new number.


Command line
------------

    ./server [tcp_port] [add_port] [status_port] [threads] [queue_size] [debug_sleep_time]


POST body format
----------------

One record per registered worker, in increasing id order:

    Stat-Thread-Id:: <n>
    Stat-Thread-Count:: <n>
    Stat-Thread-Static:: <n>
    Stat-Thread-Dynamic:: <n>
    #

(The lines are indented here only for readability; the real output has no
leading spaces.)


UDP replies
-----------

add port:     any datagram adds one worker.
              Reply: "Workers:: <n>" (the new number of workers), or
              "Workers-Full:: 64" if MAX_WORKERS workers already exist.

status port:  any datagram.
              Reply: "Workers:: <n>".

The replies do not include the quotes, and have no trailing newline. You can
try them by hand with the provided udp_client, for example:

    ./udp_client localhost 5004 ADD


How to run
----------

Copy server.py, toolspath.py, and the testing/ folder into your project
directory (next to your Makefile and source files), then run one of:

    python3 server.py              builds with make, then runs all public tests
    python3 server.py --no-build   skips the build step (uses your existing binary)
    python3 server.py -p PATH      tests a project located elsewhere

Requires Python 3 and a Linux environment (same as the course servers).
