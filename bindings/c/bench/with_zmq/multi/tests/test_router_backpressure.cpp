#include "zlink.h"
#include <cstdio>

#define CHECK(expr) \
    do { \
        if (!(expr)) { \
            std::fprintf (stderr, "line %d: %s\n", __LINE__, #expr); \
            return 1; \
        } \
    } while (0)

int main ()
{
    void *ctx = zmq_ctx_new ();
    void *router = zlink_socket (ctx, ZLINK_SOCKET_ROUTER);
    void *slow = zmq_socket (ctx, ZMQ_DEALER);
    void *fast = zmq_socket (ctx, ZMQ_DEALER);
    CHECK (ctx && router && slow && fast);
    const int one = 1;
    CHECK (zmq_setsockopt (router, ZMQ_SNDHWM, &one, sizeof (one)) == 0);
    CHECK (zmq_setsockopt (slow, ZMQ_RCVHWM, &one, sizeof (one)) == 0);
    CHECK (zmq_setsockopt (slow, ZMQ_ROUTING_ID, "s", 1) == 0);
    CHECK (zmq_setsockopt (fast, ZMQ_ROUTING_ID, "f", 1) == 0);
    CHECK (zmq_bind (router, "inproc://route") == 0);
    CHECK (zmq_connect (slow, "inproc://route") == 0);
    CHECK (zmq_connect (fast, "inproc://route") == 0);

    zlink_routing_id_t route = {};
    route.size = 1;
    route.data[0] = 's';
    zlink_msg_t msg;
    zlink_completion_id_t id = 0;
    auto submit = [&] {
        return zlink_send_rid (router, &route, &msg, 1, ZLINK_DONTWAIT, nullptr, &id);
    };
    for (int n = 0; n < 3; ++n) {
        CHECK (zmq_msg_init_size (&msg, 1) == 0);
        *static_cast<char *> (zmq_msg_data (&msg)) = static_cast<char> (n);
        if (n < 2) {
            CHECK (submit () == ZLINK_SUBMIT_OK);
            zmq_msg_close (&msg);
        }
    }
    CHECK (submit () == ZLINK_SUBMIT_BACKPRESSURED && id != 0);
    zlink_completion_t event = {};
    CHECK (zlink_completion_recv (router, &event, ZLINK_DONTWAIT) == ZLINK_RECV_OK);
    CHECK (event.completion_id == id && event.peer_rid.data[0] == 's');
    // The other peer is writable, but the original route is still full.
    CHECK (submit () == ZLINK_SUBMIT_BACKPRESSURED && id != 0);
    char value = 0;
    for (int n = 0; n < 2; ++n) {
        CHECK (zmq_recv (slow, &value, 1, ZMQ_DONTWAIT) == 1 && value == n);
    }
    CHECK (zlink_completion_recv (router, &event, ZLINK_DONTWAIT) == ZLINK_RECV_OK);
    CHECK (event.completion_id == id && event.kind == ZLINK_COMPLETION_WRITABLE);
    CHECK (submit () == ZLINK_SUBMIT_OK);
    zmq_msg_close (&msg);
    CHECK (zmq_recv (slow, &value, 1, ZMQ_DONTWAIT) == 1 && value == 2);
    for (void *peer : {slow, fast}) {
        CHECK (zmq_recv (peer, &value, 1, ZMQ_DONTWAIT) == -1 && errno == EAGAIN);
        zmq_close (peer);
    }
    zlink_close (router);
    return zmq_ctx_term (ctx);
}
