#include "bench_zmq_relay.hpp"

#include <cstdio>
#include <thread>

#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr)) {                                                                             \
            std::fprintf (stderr, "line %d: %s\n", __LINE__, #expr);                               \
            std::_Exit (1);                                                                        \
        }                                                                                          \
    } while (0)

namespace
{

constexpr int records = 20;

void send_record (void *socket, char value)
{
    CHECK (zmq_send (socket, &value, sizeof (value), ZMQ_SNDMORE) == 1);
    CHECK (zmq_send (socket, nullptr, 0, 0) == 0);
}

void receive_record (void *socket, char expected)
{
    char value = 0;
    CHECK (zmq_recv (socket, &value, sizeof (value), 0) == 1 && value == expected);
    CHECK (zmq_recv (socket, nullptr, 0, 0) == 0);
}

} // namespace

int main ()
{
    using namespace bench_zmq;
    ctx_guard_t ctx;
    CHECK (ctx.valid ());
    void *router = zmq_socket (ctx.get (), ZMQ_ROUTER);
    void *slow = zmq_socket (ctx.get (), ZMQ_DEALER);
    void *fast = zmq_socket (ctx.get (), ZMQ_DEALER);
    CHECK (router && slow && fast);
    CHECK (set_option (router, ZMQ_ROUTER_MANDATORY, 1) && set_option (router, ZMQ_SNDHWM, 1));
    CHECK (set_option (slow, ZMQ_RCVHWM, 1) && set_option (slow, ZMQ_RCVTIMEO, 2000));
    CHECK (set_option (fast, ZMQ_RCVTIMEO, 2000));
    CHECK (zmq_setsockopt (slow, ZMQ_ROUTING_ID, "s", 1) == 0);
    CHECK (zmq_setsockopt (fast, ZMQ_ROUTING_ID, "f", 1) == 0);
    CHECK (zmq_bind (router, "inproc://route") == 0);
    CHECK (zmq_connect (slow, "inproc://route") == 0);
    CHECK (zmq_connect (fast, "inproc://route") == 0);

    relay_t relay (router);
    bool relayed = false;
    std::thread server ([&] { relayed = relay.run (5000); });

    // The slow route has room for two records. Its other records must not stop
    // the fast route, which waits for each reply before it sends again.
    for (char n = 0; n < records; ++n)
        send_record (slow, n);
    for (char n = 0; n < records; ++n) {
        send_record (fast, n);
        receive_record (fast, n);
    }
    for (char n = 0; n < records; ++n)
        receive_record (slow, n);

    // Block the route again. Every record must still arrive after STOP. ROUTER
    // reads its routes in turn, so this many fast replies show that the relay
    // has read every slow record.
    for (char n = 0; n < records; ++n)
        send_record (slow, n);
    for (char n = 0; n < records; ++n) {
        send_record (fast, n);
        receive_record (fast, n);
    }
    perf_stop_requested ().store (true, std::memory_order_release);
    for (char n = 0; n < records; ++n)
        receive_record (slow, n);
    server.join ();
    CHECK (relayed && relay.held () >= records && relay.retries () >= relay.held ());

    char extra = 0;
    CHECK (zmq_recv (slow, &extra, 1, ZMQ_DONTWAIT) < 0 && zmq_errno () == EAGAIN);
    CHECK (zmq_recv (fast, &extra, 1, ZMQ_DONTWAIT) < 0 && zmq_errno () == EAGAIN);
    std::printf ("ROUTER slow route: %d/%d in order while the fast route got %d/%d, "
                 "%d/%d in order after STOP, held %llu\n",
                 records, records, records, records, records, records,
                 static_cast<unsigned long long> (relay.held ()));
    zmq_close (fast);
    zmq_close (slow);
    zmq_close (router);
    return 0;
}
