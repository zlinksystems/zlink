#include "perf_multi_relay_server.hpp"

#include <cstdio>

#define CHECK(expr)                                                                                \
    do {                                                                                           \
        if (!(expr)) {                                                                             \
            std::fprintf (stderr, "line %d: %s errno=%d\n", __LINE__, #expr, zlink_errno ());      \
            return 1;                                                                              \
        }                                                                                          \
    } while (0)

int main ()
{
    namespace relay = perf_multi_relay_server;
    ctx_guard_t ctx;
    CHECK (ctx.valid ());
    CHECK (zlink_ctx_set (ctx.get (), ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0) == ZLINK_CONFIG_OK);
    socket_guard_t router (ctx.get (), ZLINK_SOCKET_ROUTER);
    socket_guard_t slow (ctx.get (), ZLINK_SOCKET_DEALER);
    CHECK (router.valid () && slow.valid ());
    CHECK (set_sockopt_u64 (router.get (), ZLINK_OPT_SNDHWM, 256, "ZLINK_OPT_SNDHWM"));
    CHECK (set_sockopt_u64 (slow.get (), ZLINK_OPT_RCVHWM, 256, "ZLINK_OPT_RCVHWM"));
    CHECK (set_sockopt_int (slow.get (), ZLINK_OPT_RCVTIMEO, 2000, "ZLINK_OPT_RCVTIMEO"));
    CHECK (zlink_set_routing_id (slow.get (), "s", 1) == ZLINK_CONFIG_OK);
    CHECK (zlink_bind (router.get (), "inproc://route") == ZLINK_BIND_OK);
    CHECK (zlink_connect (slow.get (), "inproc://route") == ZLINK_CONNECT_OK);

    // Prime the route before the server starts sending records.
    zlink_msg_t hello;
    CHECK (zlink_msg_init_size (&hello, 1) == ZLINK_CONFIG_OK);
    CHECK (perf_zlink_send_parts (slow.get (), &hello, 1, ZLINK_SEND_FLAGS_NONE)
           == ZLINK_SUBMIT_OK);
    zlink_msg_t received;
    size_t received_count = 0;
    zlink_reply_token_t reply_token = 0;
    const zlink_routing_id_t *source = nullptr;
    CHECK (zlink_router_recv (router.get (), &source, &reply_token, &received, 1, &received_count,
                              ZLINK_RECV_FLAGS_NONE)
           == ZLINK_RECV_OK);
    CHECK (source && source->size == 1 && received_count == 1);
    const zlink_routing_id_t route = *source;
    zlink_multipart_close (&received, received_count);

    relay::pending_replies_t pending;
    std::unique_ptr<relay::pending_reply_t> reservation_full;
    unsigned int admitted = 0;
    for (; admitted < 64; ++admitted) {
        auto *parts = static_cast<zlink_msg_t *> (std::malloc (2 * sizeof (zlink_msg_t)));
        CHECK (parts);
        CHECK (zlink_msg_init_size (&parts[0], 64) == ZLINK_CONFIG_OK);
        CHECK (zlink_msg_init (&parts[1]) == ZLINK_CONFIG_OK);
        *static_cast<unsigned char *> (zlink_msg_data (&parts[0])) = admitted;
        relay::pending_reply_t record;
        CHECK (relay::capture_pending_reply (&route, parts, 2, &record));
        CHECK (relay::retain_or_send_reply (router.get (), &pending, &reservation_full,
                                            std::move (record)));
        if (!pending.empty ())
            break;
    }
    CHECK (admitted > 0 && admitted < 64 && pending.size () == 1 && !reservation_full);

    const auto receive = [&] (unsigned int expected) {
        zlink_msg_t parts[2];
        size_t count = 0;
        if (zlink_recv (slow.get (), nullptr, parts, 2, &count, ZLINK_RECV_FLAGS_NONE)
            != ZLINK_RECV_OK)
            return false;
        const bool correct =
          count == 2 && zlink_msg_size (&parts[0]) == 64 && zlink_msg_size (&parts[1]) == 0
          && *static_cast<unsigned char *> (zlink_msg_data (&parts[0])) == expected;
        zlink_multipart_close (parts, count);
        return correct;
    };
    for (unsigned int i = 0; i < admitted; ++i)
        CHECK (receive (i));

    // Run the same completion drain the zlink benchmark server uses at stop.
    std::vector<relay::pending_reply_t> ready;
    void *poller = zlink_poller_new ();
    CHECK (poller);
    CHECK (zlink_poller_add (poller, router.get (), nullptr, ZLINK_POLLCOMPLETION)
           == ZLINK_CONFIG_OK);
    zlink_poller_event_t event;
    CHECK (zlink_poller_wait (poller, &event, 1, 2000, nullptr) == 1
           && (event.events & ZLINK_POLLCOMPLETION));
    CHECK (zlink_poller_destroy (&poller) == ZLINK_CLOSE_OK);
    CHECK (relay::drain_reply_writable (router.get (), &pending, &ready));
    CHECK (ready.size () == 1);
    CHECK (relay::flush_pending_replies (router.get (), &pending, &reservation_full, &ready));
    CHECK (pending.empty () && !reservation_full);
    CHECK (receive (admitted));
    zlink_msg_t extra[2];
    size_t count = 0;
    CHECK (zlink_recv (slow.get (), nullptr, extra, 2, &count, ZLINK_RECV_FLAGS_DONTWAIT)
           == ZLINK_RECV_NO_DATA);
    std::printf (
      "zlink ROUTER: backpressure observed after %u admissions, drain delivered %u/%u in order\n",
      admitted, admitted + 1, admitted + 1);
    return 0;
}
