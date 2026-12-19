#include "bench_zmq_parts.hpp"

#include <cstdio>

#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr)) {                                                                             \
            std::fprintf (stderr, "line %d: %s\n", __LINE__, #expr);                               \
            return 1;                                                                              \
        }                                                                                          \
    } while (0)

int main ()
{
    void *ctx = zmq_ctx_new ();
    CHECK (ctx);
    void *router = zmq_socket (ctx, ZMQ_ROUTER);
    void *slow = zmq_socket (ctx, ZMQ_DEALER);
    void *fast = zmq_socket (ctx, ZMQ_DEALER);
    CHECK (router && slow && fast);
    const int one = 1;
    CHECK (zmq_setsockopt (router, ZMQ_ROUTER_MANDATORY, &one, sizeof (one)) == 0);
    CHECK (zmq_setsockopt (router, ZMQ_SNDHWM, &one, sizeof (one)) == 0);
    CHECK (zmq_setsockopt (slow, ZMQ_RCVHWM, &one, sizeof (one)) == 0);
    CHECK (zmq_setsockopt (slow, ZMQ_ROUTING_ID, "s", 1) == 0);
    CHECK (zmq_setsockopt (fast, ZMQ_ROUTING_ID, "f", 1) == 0);
    CHECK (zmq_bind (router, "inproc://route") == 0);
    CHECK (zmq_connect (slow, "inproc://route") == 0);
    CHECK (zmq_connect (fast, "inproc://route") == 0);

    bench_zmq::parts_t record;
    for (char n = 0; n < 3; ++n) {
        CHECK (zmq_send (slow, &n, sizeof (n), ZMQ_SNDMORE) == 1);
        CHECK (zmq_send (slow, nullptr, 0, 0) == 0);
        CHECK (record.receive<true> (router) == 0);
        if (n < 2)
            CHECK (record.forward (router) == 0);
    }
    CHECK (record.forward (router) < 0 && zmq_errno () == EAGAIN);
    zmq_pollitem_t writable = {router, 0, ZMQ_POLLOUT, 0};
    CHECK (zmq_poll (&writable, 1, 0) == 1 && (writable.revents & ZMQ_POLLOUT));
    // A second route is writable. It must neither receive the record nor
    // overwrite the retained record for the slow route.
    CHECK (record.forward (router) < 0 && zmq_errno () == EAGAIN);
    char value = 0;
    for (int n = 0; n < 2; ++n) {
        CHECK (zmq_recv (slow, &value, 1, ZMQ_DONTWAIT) == 1 && value == n);
        CHECK (zmq_recv (slow, nullptr, 0, ZMQ_DONTWAIT) == 0);
    }
    CHECK (zmq_poll (&writable, 1, 0) == 1);
    CHECK (record.forward (router) == 0);
    CHECK (zmq_recv (slow, &value, 1, ZMQ_DONTWAIT) == 1 && value == 2);
    CHECK (zmq_recv (slow, nullptr, 0, ZMQ_DONTWAIT) == 0);
    CHECK (zmq_recv (slow, &value, 1, ZMQ_DONTWAIT) < 0 && zmq_errno () == EAGAIN);
    CHECK (zmq_recv (fast, &value, 1, ZMQ_DONTWAIT) < 0 && zmq_errno () == EAGAIN);
    std::puts ("ROUTER slow route: EAGAIN observed, drain delivered 3/3 in order, fast route 0");
    zmq_close (fast);
    zmq_close (slow);
    zmq_close (router);
    return zmq_ctx_term (ctx);
}
