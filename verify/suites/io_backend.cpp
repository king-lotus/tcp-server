// Direct tests for the compile-time io_backend policy.
//
// The default epoll backend must expose neutral readiness bits and tags, keep
// add/mod/del/wait/wake independent of epoll_event at the call site, and
// forget its descriptors on close. The server suites exercise the same type
// indirectly; this one pins the backend contract itself.
#include "tcp-server-mt.h"

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <vector>

using namespace industrial;

static int fails = 0;
#define CHECK(c) do { if (!(c)) { \
    std::printf("  FAIL line %d: %s\n", __LINE__, #c); ++fails; } } while (0)

static void read_and_write_events() {
    std::puts("A. add/mod/del map neutral read and write readiness");
    epoll_io_backend backend;
    CHECK(backend.open(REACTOR_WAKE_TAG));

    int pair[2] = {-1, -1};
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC,
                       0, pair) == 0);
    CHECK(backend.add(pair[0], io_read, 42) == 0);
    CHECK(::write(pair[1], "x", 1) == 1);

    io_event events[4]{};
    int n = backend.wait(events, 4, 100);
    CHECK(n == 1);
    if (n == 1) {
        CHECK(events[0].tag == 42);
        CHECK((events[0].events & io_read) != 0);
    }

    CHECK(backend.mod(pair[0], io_write, 43) == 0);
    n = backend.wait(events, 4, 100);
    CHECK(n == 1);
    if (n == 1) {
        CHECK(events[0].tag == 43);
        CHECK((events[0].events & io_write) != 0);
        CHECK((events[0].events & io_read) == 0);
    }
    CHECK(backend.del(pair[0]) == 0);
    ::close(pair[0]);
    ::close(pair[1]);
    backend.close();
}

static void hangup_and_wake() {
    std::puts("B. hangup and wakeup events keep their tags and flags");
    epoll_io_backend backend;
    CHECK(backend.open(REACTOR_WAKE_TAG));

    int pair[2] = {-1, -1};
    CHECK(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC,
                       0, pair) == 0);
    CHECK(backend.add(pair[0], io_read, 77) == 0);
    ::close(pair[1]);

    io_event events[4]{};
    int n = backend.wait(events, 4, 100);
    CHECK(n >= 1);
    bool saw_hangup = false;
    for (int i = 0; i < n; ++i)
        if (events[i].tag == 77 && (events[i].events & io_hangup))
            saw_hangup = true;
    CHECK(saw_hangup);
    ::close(pair[0]);

    backend.wake();
    n = backend.wait(events, 4, 100);
    CHECK(n == 1);
    if (n == 1) {
        CHECK(events[0].tag == REACTOR_WAKE_TAG);
        CHECK((events[0].events & io_read) != 0);
    }
    backend.drain_wake();
    CHECK(backend.wait(events, 4, 10) == 0);
    backend.close();
    CHECK(backend.wait(events, 4, 10) < 0 && errno == EBADF);
}

int main() {
    read_and_write_events();
    hangup_and_wake();
    if (fails == 0)
        std::puts("io_backend: ok");
    else
        std::printf("io_backend: %d failure(s)\n", fails);
    return fails == 0 ? 0 : 1;
}
