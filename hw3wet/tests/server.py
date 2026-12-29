#!/usr/bin/env python3
# ---------------------------------------------------------------------------
# HW3 - Web Servers and Synchronization : PUBLIC self-check tests
#
# This is a SUBSET of the test suite, provided so you can sanity-check your
# server before submitting. Passing all of these does NOT guarantee full
# marks: the graded suite contains many more (and stricter) tests.
#
# Usage (run from your project directory, after `make`):
#     python3 server.py                 # build + run all public tests here
#     python3 server.py -p /path/proj   # test a project in another folder
#     python3 server.py --no-build      # skip the `make` step
# ---------------------------------------------------------------------------
import time, os, http.client, random, threading, re, socket, sys

import toolspath
from testing import Test, BuildTest
from testing.test import Failure

# Test Registry
test_list = []

MAX_WORKERS = 64
RECORD_FIELDS = [
    "Stat-Thread-Id", "Stat-Thread-Count", "Stat-Thread-Static",
    "Stat-Thread-Dynamic",
]
RECORD_FORMAT = (
    "Stat-Thread-Id:: <int>\n"
    "Stat-Thread-Count:: <int>\n"
    "Stat-Thread-Static:: <int>\n"
    "Stat-Thread-Dynamic:: <int>\n"
    "#\n"
)


def parse_stat_headers(headers):
    parsed = {}
    for key, val in headers:
        val = val.lstrip(':').strip()
        try:
            val = float(val) if '.' in val else int(val)
        except ValueError:
            pass
        parsed[key] = val
    return parsed


def parse_post_records(body):
    """Parse a POST response body into a list of per-worker dicts.

    Expected body: one record per registered worker, each made of the four
    'Stat-Thread-X:: <int>' lines (in this order, each ending with '\\n'),
    followed by a line containing only '#'.
    Returns (records, error) - error is None if the body is well formed.
    """
    if isinstance(body, (bytes, bytearray)):
        body = body.decode(errors="replace")
    if body and not body.endswith("#\n"):
        return None, "body must end with a '#' line ('#\\n')"
    records = []
    for chunk in body.split("#\n")[:-1]:
        lines = chunk.split("\n")
        if lines and lines[-1] == "":
            lines = lines[:-1]
        if len(lines) != len(RECORD_FIELDS):
            return None, f"record {len(records) + 1} has {len(lines)} lines, expected {len(RECORD_FIELDS)}"
        rec = {}
        for field, line in zip(RECORD_FIELDS, lines):
            m = re.fullmatch(re.escape(field) + r":: (\d+)", line)
            if not m:
                return None, f"bad line {line!r} (expected '{field}:: <int>')"
            rec[field] = int(m.group(1))
        records.append(rec)
    return records, None


def test(cls):
    test_list.append(cls)
    return cls


def random_ports():
    """Three distinct ports for tcp / add / status."""
    base = random.randint(5000, 15000)
    return base, base + 1, base + 2


# --- Base Classes ---

class ArgTest(Test):
    timeout = 2

    def run_argtest(self, port=0, add_port=0, status_port=0, threads=1, buffers=1, debug=0):
        p, a, s = random_ports()
        port = port or p
        add_port = add_port or a
        status_port = status_port or s
        # CLI: ./server [tcp_port] [add_port] [status_port] [threads] [queue_size] [debug]
        self.run_argtest_raw([port, add_port, status_port, threads, buffers, debug])

    def run_argtest_raw(self, server_args):
        """Launch the server with an explicit argument list (without the
        program name) and require that it exits (rejects the arguments)."""
        args = ["server"] + [str(a) for a in server_args]
        self.log(f"Starting server with args: {server_args}")
        serverProc = self.startexe(args)
        time.sleep(0.5)

        if (serverProc.poll() == None):
            serverProc.kill()
            self.fail(f"Server stayed alive with invalid arguments: {server_args}")
        elif serverProc.returncode == 0:
            self.fail(f"Server exited with status 0 for invalid arguments: {server_args} "
                      f"(must exit with a non-zero status)")
        else:
            self.log(f"Server exited as expected (Code: {serverProc.returncode})")


class ServerTest(Test):
    timeout = 30

    def quiet_get(self, conn, item):
        try:
            conn.request('GET', item)
            return True
        except Exception:
            self.fail('Unable to send GET request; server may have crashed.')
            return False

    def quiet_post(self, conn, item):
        try:
            conn.request('POST', item)
            return True
        except Exception as e:
            self.fail('unable to send POST request; server may have crashed.')
            return False

    def client_run(self, conn):
        try:
            response = conn.getresponse()
            msg = response.read()
            conn.close()
            if (len(msg) == 0):
                self.fail("missing body in response")
        except Exception as inst:
            self.fail("Client failed with error: " + str(inst))

    def run_server(self, threads, q_size, debug=0):
        for i in range(5):
            port, add_port, status_port = random_ports()
            self.log(f"Starting server: tcp {port}, add {add_port}, status {status_port}")
            args = ["server", str(port), str(add_port), str(status_port),
                    str(threads), str(q_size), str(debug)]

            serverProc = self.startexe(args)
            time.sleep(0.3)

            if serverProc.poll() is None:
                self.port = port
                self.add_port = add_port
                self.status_port = status_port
                self.serverProc = serverProc
                return serverProc
        raise Failure("Could not start server after 5 attempts")

    def post_records(self):
        """Send a POST and return (records, raw_body)."""
        conn = http.client.HTTPConnection("localhost", self.port, timeout=10)
        self.quiet_post(conn, "/home.html")
        response = conn.getresponse()
        body = response.read().decode(errors="replace")
        conn.close()
        records, err = parse_post_records(body)
        if err:
            raise Failure(f"Malformed POST body: {err}\n"
                          f"--- Expected (one record per worker) ---\n{RECORD_FORMAT}"
                          f"--- Actual body ---\n{body!r}")
        return records, body

    def udp_request(self, port, message=b"X", timeout=3):
        """Send one datagram and return the decoded reply (or raise Failure)."""
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(timeout)
        try:
            sock.sendto(message, ("localhost", port))
            data, _ = sock.recvfrom(4096)
            return data.decode(errors="replace")
        except socket.timeout:
            raise Failure(f"No UDP reply from port {port} within {timeout}s")
        finally:
            sock.close()


# --- Argument Validation Tests ---

@test
class ArgCount(ArgTest):
    name = "argcount"
    description = "too few command-line arguments"

    def run(self):
        port = random.randint(5000, 10000)
        self.run_argtest_raw([port, port + 1])
        self.done()


@test
class ArgPort(ArgTest):
    name = "argport"
    description = "invalid tcp port number"

    def run(self):
        self.run_argtest(port=22)
        self.done()


@test
class ArgAddPort(ArgTest):
    name = "argaddport"
    description = "invalid add port number"

    def run(self):
        self.run_argtest(add_port=1000)
        self.done()


@test
class ArgStatusPort(ArgTest):
    name = "argstatusport"
    description = "invalid status port number"

    def run(self):
        self.run_argtest(status_port=70000)
        self.done()


@test
class ArgPortsDistinct(ArgTest):
    name = "argportsdistinct"
    description = "the three ports must all be different"

    def run(self):
        p, a, s = random_ports()
        self.run_argtest(port=p, add_port=a, status_port=a)
        self.done()


@test
class ArgThreads(ArgTest):
    name = "argthreads"
    description = "invalid number of threads"

    def run(self):
        self.run_argtest(threads=0)
        self.done()


@test
class ArgThreadsMax(ArgTest):
    name = "argthreadsmax"
    description = "more initial threads than MAX_WORKERS"

    def run(self):
        self.run_argtest(threads=MAX_WORKERS + 1)
        self.done()


@test
class ArgBuffers(ArgTest):
    name = "argbuffers"
    description = "invalid queue size"

    def run(self):
        self.run_argtest(buffers=-1)
        self.done()


@test
class ArgNotInt(ArgTest):
    name = "argnotint"
    description = "non-integer number of threads"

    def run(self):
        self.run_argtest(threads="2x")
        self.done()


@test
class ArgDebug(ArgTest):
    name = "argdebug"
    description = "debug_sleep_time must be smaller than 0.5"

    def run(self):
        self.run_argtest(debug=0.5)
        self.done()


# --- Concurrency: one locking test ---

@test
class Locks(ServerTest):
    name = "locks"
    threads = 8
    buffers = 16
    num_clients = 20
    loops = 5
    description = "sends many concurrent requests to test locking."
    requests = ["/home.html", "/output.cgi?0.3", "/favicon.ico"]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.description += (f' server params: threads {self.threads}, Q_size {self.buffers}. '
                             f'{self.num_clients} clients each requesting {self.requests}, {self.loops} times')

    def many_reqs(self):
        for i in range(self.loops):
            for request in self.requests:
                if self.is_failed():
                    return
                conn = http.client.HTTPConnection("localhost", self.port, timeout=20)
                if self.quiet_get(conn, request):
                    self.client_run(conn)

    def run(self):
        serverProc = self.run_server(threads=self.threads, q_size=self.buffers)
        clients = [threading.Thread(target=self.many_reqs) for _ in range(self.num_clients)]
        for client in clients:
            client.start()
        for client in clients:
            client.join()

        if (serverProc.poll() != None):
            self.fail("server exited or crashed")
        else:
            serverProc.kill()
        self.done()


# --- POST: statistics of all workers ---

@test
class PostRecords(ServerTest):
    name = "post_records"
    description = "POST returns one well-formed statistics record per worker, with correct totals."
    threads, buffers = 2, 5

    def run(self):
        serverProc = self.run_server(self.threads, self.buffers)
        try:
            for i in range(3):
                conn = http.client.HTTPConnection("localhost", self.port, timeout=10)
                self.quiet_get(conn, "/home.html")
                conn.getresponse().read()
                conn.close()

            records, body = self.post_records()
            self.actual_output = f"POST body: {body!r}"
            ids = [r["Stat-Thread-Id"] for r in records]
            if ids != list(range(1, self.threads + 1)):
                self.fail(f"Expected records for worker ids {list(range(1, self.threads + 1))} "
                          f"in increasing order, got {ids}")
            else:
                total = sum(r["Stat-Thread-Count"] for r in records)
                static = sum(r["Stat-Thread-Static"] for r in records)
                # 3 static GETs; POST requests are not counted
                if (total, static) != (3, 3):
                    self.fail(f"Expected totals Count=3, Static=3 across all workers, "
                              f"got Count={total}, Static={static}")
        finally:
            serverProc.kill()
        self.done()


# --- Control thread: add port and status port ---

@test
class AddWorker(ServerTest):
    name = "add_worker"
    description = "status port reports the worker count; add port adds a worker and replies with the new count."
    threads, buffers = 2, 4

    def run(self):
        serverProc = self.run_server(self.threads, self.buffers)
        try:
            reply = self.udp_request(self.status_port, b"STATUS")
            if reply != f"Workers:: {self.threads}":
                self.fail(f"status port: expected 'Workers:: {self.threads}', got {reply!r}")
                self.done()
                return

            reply = self.udp_request(self.add_port, b"ADD")
            if reply != f"Workers:: {self.threads + 1}":
                self.fail(f"add port: expected 'Workers:: {self.threads + 1}', got {reply!r}")
                self.done()
                return

            reply = self.udp_request(self.status_port, b"STATUS")
            if reply != f"Workers:: {self.threads + 1}":
                self.fail(f"status port after ADD: expected 'Workers:: {self.threads + 1}', got {reply!r}")
                self.done()
                return

            records, _ = self.post_records()
            if len(records) != self.threads + 1:
                self.fail(f"POST after ADD: expected {self.threads + 1} records, got {len(records)}")

            if serverProc.poll() is not None:
                self.fail("Server crashed during the add_worker test.")
        finally:
            serverProc.kill()
        self.done()


# ---------------------------------------------------------------------------
# Standalone runner (no grader). Builds with `make`, then runs each public
# test in an isolated subprocess with a timeout, and prints a summary.
# ---------------------------------------------------------------------------
def _main():
    import argparse, multiprocessing, queue as _queue
    from testing.test import run_test, TestResult

    try:
        multiprocessing.set_start_method("fork", force=True)
    except (ValueError, RuntimeError):
        pass

    ap = argparse.ArgumentParser(description="HW3 public self-check tests")
    ap.add_argument("-p", "--project-path", default=".", help="Project directory to test")
    ap.add_argument("-b", "--no-build", action="store_false", dest="build", default=True,
                    help="Skip the 'make' build step")
    ap.add_argument("-f", "--factor", type=float, default=1.5, help="Timeout multiplier")
    opts = ap.parse_args()

    project = os.path.abspath(opts.project_path)
    suite = ([BuildTest] if opts.build else []) + test_list

    passed = 0
    counted = 0
    for cls in suite:
        t = cls(project_path=project, log=sys.stdout, max_score=1)
        print("\n" + "=" * 60)
        print(f" {t.name}: {t.description}")
        print("=" * 60)

        result_q = multiprocessing.Queue()
        p = multiprocessing.Process(target=run_test, args=(t, result_q))
        p.start()
        timeout = (t.timeout or 30) * opts.factor
        try:
            result = result_q.get(block=True, timeout=timeout)
        except _queue.Empty:
            result = TestResult(t)
            result.state = Test.FAILED
            result.comment = f"TIMEOUT after {timeout:.0f}s"
        finally:
            if p.is_alive():
                p.terminate()
            result_q.close()

        ok = (result.state == Test.PASSED)
        status = "PASS" if ok else "FAIL"
        print(f"  >>> {status}" + (f"  ({result.comment})" if result.comment else ""))

        if t.name == "build":
            if not ok:
                print("\nBuild failed - fix compilation before running the tests.")
                return 1
            continue

        counted += 1
        if ok:
            passed += 1

    print("\n" + "=" * 60)
    print(f" RESULT: {passed}/{counted} public tests passed")
    print("=" * 60)
    print("Note: this is only a subset. The graded suite is larger and stricter.")
    return 0 if passed == counted else 1


if __name__ == "__main__":
    sys.exit(_main())
