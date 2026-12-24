// tcphold server <port> <maxrt ms> <seconds> | tcphold client <port> <maxrt ms> <seconds> <unread|slow|keep>
// The server sends 64 KiB records with DONTWAIT until refused and goes on trying; the client says hello and then
// never receives, receives one record every 2 s, or receives all. Both print when the connection goes up or down.
#include <zlink.h>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
typedef std::chrono::steady_clock clk;
int main (int argc, char **argv)
{
    const bool server = !strcmp (argv[1], "server"); const char *host = getenv ("HOLD_HOST"); const std::string ep = std::string ("tcp://") + (host ? host : "127.0.0.1") + ":" + argv[2]; const int maxrt = atoi (argv[3]), seconds = atoi (argv[4]); const std::string mode = argc > 5 ? argv[5] : "";
    setvbuf (stdout, NULL, _IONBF, 0); const clk::time_point t0 = clk::now (); const auto at = [&] { return std::chrono::duration<double> (clk::now () - t0).count (); };
    const std::string who = std::string (argv[1]) + " " + argv[2] + " maxrt " + argv[3];
    void *ctx = zlink_ctx_new (), *s = zlink_socket (ctx, server ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_DEALER);
    int one = 1, five = 5, two = 2, zero = 0; zlink_set_option (s, ZLINK_OPT_LINGER, &zero, sizeof zero); zlink_set_option (s, ZLINK_OPT_RCVTIMEO, &zero, sizeof zero);
    zlink_set_option (s, ZLINK_OPT_TCP_KEEPALIVE, &one, sizeof one); zlink_set_option (s, ZLINK_OPT_TCP_KEEPALIVE_IDLE, &five, sizeof five); zlink_set_option (s, ZLINK_OPT_TCP_KEEPALIVE_INTVL, &five, sizeof five); zlink_set_option (s, ZLINK_OPT_TCP_KEEPALIVE_CNT, &two, sizeof two);
    if (zlink_set_option (s, ZLINK_OPT_TCP_MAXRT, &maxrt, sizeof maxrt) != ZLINK_CONFIG_OK) printf ("%s: maxrt refused\n", who.c_str ());
    zlink_set_routing_id (s, server ? "S" : "C", 1);
    zlink_socket_monitor_open_options_t mo; memset (&mo, 0, sizeof mo); mo.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED; void *mon = zlink_socket_monitor_open (s, &mo);
    if (server ? zlink_bind (s, ep.c_str ()) != ZLINK_BIND_OK : zlink_connect (s, ep.c_str ()) != ZLINK_CONNECT_OK) { printf ("%s: no endpoint\n", who.c_str ()); return 2; }
    const double kick = getenv ("KICK") ? atof (getenv ("KICK")) : 0; bool kicked = false; zlink_reply_token_t held = 0; int reply_last = -1;
    long sent = 0, got = 0; int last = -1; bool hello = false; double sent_at = 0, took_at = 0; zlink_routing_id_t peer; memset (&peer, 0, sizeof peer);
    while (at () < seconds) {
        zlink_socket_monitor_event_t e; while (zlink_socket_monitor_recv (mon, &e, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK) { printf ("%s %s %.1f s: %s value %llu\n", who.c_str (), mode.c_str (), at (), e.event == ZLINK_EVENT_DISCONNECTED ? "DISCONNECTED" : "ready", (unsigned long long) e.value); if (e.event == ZLINK_EVENT_DISCONNECTED) { last = -1; if (!server) hello = false; } }
        zlink_msg_t m; size_t n = 1;
        if (server) {
            const zlink_routing_id_t *source = NULL; zlink_reply_token_t token = 0; zlink_msg_init (&m); if (zlink_router_recv (s, &source, &token, &m, 1, &n, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK) { peer = *source; hello = true; if (kick > 0) printf ("%s %.1f s: hello, token %s\n", who.c_str (), at (), token ? "yes" : "no"); if (!held && !kicked) held = token; } zlink_msg_close (&m);
            for (int i = 0; hello && i < 256; ++i) { zlink_completion_id_t id = 0; zlink_msg_init_size (&m, 65536); memset (zlink_msg_data (&m), 'x', 65536); const int r = zlink_send_rid (s, &peer, &m, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, &id); const int err = zlink_errno (); zlink_msg_close (&m);
                if (r == ZLINK_SUBMIT_OK) { ++sent; sent_at = at (); } if (r != last) { printf ("%s %.1f s: send result %d errno %d after %ld records\n", who.c_str (), at (), r, r ? err : 0, sent); last = r; } if (r != ZLINK_SUBMIT_OK) break; }
            if (kick > 0 && !kicked && at () > kick) { kicked = true; const double from = at (); const int k = zlink_disconnect_rid (s, &peer); printf ("%s %.3f s: KICK result %d errno %d, took %.3f s\n", who.c_str (), from, k, k ? zlink_errno () : 0, at () - from); }
            if (held && kicked) { zlink_msg_init_size (&m, 8); memset (zlink_msg_data (&m), 'r', 8); const int r = zlink_reply (s, &peer, held, &m, 1); const int err = zlink_errno (); if (r != reply_last) { printf ("%s %.3f s: REPLY on the held token: result %d errno %d\n", who.c_str (), at (), r, r ? err : 0); reply_last = r; } }
            zlink_completion_t c; memset (&c, 0, sizeof c); c.struct_size = sizeof c; while (zlink_completion_recv (s, &c, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK) zlink_completion_close (&c);
        } else {
            if (!hello) { zlink_completion_id_t id = 0; zlink_msg_init_size (&m, 5); memcpy (zlink_msg_data (&m), "hello", 5); hello = (kick > 0 ? zlink_request (s, NULL, &m, 1, ZLINK_SEND_FLAGS_DONTWAIT, 20000, NULL, &id) : zlink_send (s, &m, 1, ZLINK_SEND_FLAGS_DONTWAIT, NULL, &id)) == ZLINK_SUBMIT_OK; zlink_msg_close (&m); }
            if (kick > 0) { zlink_completion_t c; memset (&c, 0, sizeof c); c.struct_size = sizeof c; while (zlink_completion_recv (s, &c, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK) { printf ("%s %s %.3f s: request ended, kind %d request result %d\n", who.c_str (), mode.c_str (), at (), (int) c.kind, (int) c.request_result); zlink_completion_close (&c); } }
            if (mode == "keep" || (mode == "slow" && at () - took_at > 2)) { took_at = at (); for (int i = 0; i < (mode == "keep" ? 64 : 1); ++i) { n = 1; zlink_msg_init (&m); const bool ok = zlink_recv (s, NULL, &m, 1, &n, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK; zlink_msg_close (&m); if (!ok) break; ++got; } }
        }
        std::this_thread::sleep_for (std::chrono::milliseconds (20));
    }
    printf ("%s %s END: sent %ld, last sent at %.1f s, received %ld\n", who.c_str (), mode.c_str (), sent, sent_at, got);
    zlink_monitor_close (&mon); zlink_close (s); zlink_ctx_term (ctx); return 0;
}
