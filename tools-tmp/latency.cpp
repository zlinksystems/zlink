#include <zlink.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <functional>
#include <mutex>
#include <string>
#include <thread>
#include <vector>
#ifdef _WIN32
#include <process.h>
#define getpid _getpid
#else
#include <unistd.h>
#endif
typedef std::chrono::steady_clock clk;
static double ms (clk::time_point a, clk::time_point b) { return std::chrono::duration<double, std::milli> (b - a).count (); }
struct job_t { zlink_routing_id_t source; zlink_reply_token_t token; bool big; };
struct slow_t { double at, took; bool big; int result, error; };
int main (int argc, char **argv)
{
    const int seconds = atoi (argv[1]); const size_t big_bytes = size_t (atoi (argv[2])) * 1024;
    const int bigs = atoi (argv[3]), smalls = atoi (argv[4]);
    const size_t parts_n = argc > 5 ? size_t (atoi (argv[5])) : 1; const int make_us = argc > 6 ? atoi (argv[6]) : 0, take_us = argc > 7 ? atoi (argv[7]) : 0, probe_ms = argc > 8 ? atoi (argv[8]) : 0;
    const auto spin = [] (int us) { const clk::time_point e = clk::now () + std::chrono::microseconds (us); while (clk::now () < e) {} };
    void *ctx = zlink_ctx_new ();
    void *server = zlink_socket (ctx, ZLINK_SOCKET_ROUTER), *client = zlink_socket (ctx, ZLINK_SOCKET_DEALER);
    int rcv = 200, zero = 0;
    for (void *s : {server, client}) { zlink_set_option (s, ZLINK_OPT_RCVTIMEO, &rcv, sizeof rcv); zlink_set_option (s, ZLINK_OPT_LINGER, &zero, sizeof zero); }
    zlink_set_routing_id (server, "S", 1); zlink_set_routing_id (client, "C", 1);
    zlink_socket_monitor_open_options_t mo; memset (&mo, 0, sizeof mo); mo.events = ZLINK_EVENT_CONNECTION_READY | ZLINK_EVENT_DISCONNECTED;
    void *mon[2] = {zlink_socket_monitor_open (server, &mo), zlink_socket_monitor_open (client, &mo)}; if (!mon[0] || !mon[1]) puts ("no monitor");
    if (zlink_bind (server, "tcp://127.0.0.1:*") != ZLINK_BIND_OK) { puts ("bind failed"); return 2; }
    char endpoint[256]; size_t length = sizeof endpoint;
    zlink_get_option (server, ZLINK_OPT_LAST_ENDPOINT, endpoint, &length);
    if (zlink_connect (client, endpoint) != ZLINK_CONNECT_OK) { puts ("connect failed"); return 2; }
    std::this_thread::sleep_for (std::chrono::milliseconds (300));

    std::mutex m; std::condition_variable cv; std::atomic<bool> stop{false};
    std::mutex sm; std::vector<slow_t> slow; std::atomic<long> done[2] = {}, failed[2] = {}, bucket[2][6] = {}; double longest[2] = {};
    const clk::time_point t0 = clk::now ();
    std::deque<std::function<void ()> > work; const auto post = [&] (std::function<void ()> f) { { std::lock_guard<std::mutex> l (m); work.push_back (std::move (f)); } cv.notify_one (); };
    struct live_t { std::atomic<double> since{0}; }; std::vector<live_t> live (64); std::atomic<int> ids{0};
    const auto answer = [&] (job_t j) {
        static thread_local const int me = ids++ % 64;
        zlink_msg_t frames[2]; zlink_msg_init_size (&frames[0], 220); memset (zlink_msg_data (&frames[0]), 'h', 220); zlink_msg_t &part = frames[parts_n - 1]; const size_t size = j.big ? big_bytes : 1024; if (parts_n == 1) zlink_msg_close (&frames[0]); zlink_msg_init_size (&part, size); memset (zlink_msg_data (&part), 'x', size); if (j.big) spin (make_us);
        const clk::time_point a = clk::now (); live[me].since = ms (t0, a); const int r = zlink_reply (server, &j.source, j.token, frames, parts_n); const int e = zlink_errno (); live[me].since = 0;
        const double took = ms (a, clk::now ()); const int k = j.big; ++done[k]; const double edges[] = {5, 20, 100, 500, 900}; int b = 0; while (b < 5 && took >= edges[b]) ++b; ++bucket[k][b];
        if (r != ZLINK_SUBMIT_OK) ++failed[k];
        { std::lock_guard<std::mutex> l (sm); if (took > longest[k]) longest[k] = took; if ((took >= 100 || r) && slow.size () < 4000) slow.push_back ({ms (t0, a), took, j.big, r, e}); }
        for (size_t i = 0; i < parts_n; ++i) zlink_msg_close (&frames[i]);
        if (r != ZLINK_SUBMIT_OK) { zlink_msg_init_size (&part, 64); memset (zlink_msg_data (&part), 'e', 64); const int r2 = zlink_reply (server, &j.source, j.token, &part, 1); printf ("  error reply after a refusal: %d errno %d\n", r2, zlink_errno ()); zlink_msg_close (&part); }
    };
    const auto ask = [&] (bool big) {
        zlink_msg_t frames[2]; for (zlink_msg_t &f : frames) { zlink_msg_init_size (&f, 220); memset (zlink_msg_data (&f), big ? 'B' : 's', 220); } zlink_completion_id_t id = 0;
        const int r = zlink_request (client, NULL, frames, parts_n, ZLINK_SEND_FLAGS_NONE, 60000, reinterpret_cast<void *> (big ? 2 : 1), &id);
        if (r != ZLINK_SUBMIT_OK) printf ("request refused %d errno %d\n", r, zlink_errno ()); for (zlink_msg_t &f : frames) zlink_msg_close (&f);
    };
    std::vector<std::thread> workers;
    for (int i = 0; i < 24; ++i) workers.emplace_back ([&] { for (;;) { std::function<void ()> f; { std::unique_lock<std::mutex> l (m); cv.wait (l, [&] { return stop || !work.empty (); }); if (stop) return; f = std::move (work.front ()); work.pop_front (); } f (); } });
    std::atomic<long> probes{0}, probe_failed{0}; std::atomic<double> probe_longest{0}; std::atomic<int> receiver_waits{0};
    double last = 0, gap = 0; long answers = 0; std::atomic<double> last_answer{0};
    std::thread receiver ([&] {
        void *poller = zlink_poller_new (); zlink_poller_add (poller, server, server, ZLINK_POLLIN | ZLINK_POLLCOMPLETION); zlink_poller_add (poller, client, client, ZLINK_POLLIN | ZLINK_POLLCOMPLETION);
        while (!stop) {
            zlink_poller_event_t events[4]; zlink_config_result_t error; const int n = zlink_poller_wait (poller, events, 4, 200, &error);
            for (int i = 0; i < n; ++i) for (int k = 0; k < 64; ++k) {
                if (events[i].socket == server) {
                    const zlink_routing_id_t *source = NULL; zlink_reply_token_t token = 0; size_t count = 2; zlink_msg_t got[2]; zlink_msg_init (&got[0]); zlink_msg_init (&got[1]); zlink_msg_t &part = got[0];
                    const bool ok = zlink_router_recv (server, &source, &token, got, 2, &count, ZLINK_RECV_FLAGS_DONTWAIT) == ZLINK_RECV_OK;
                    if (ok && token && *static_cast<char *> (zlink_msg_data (&part)) == 'P') { // answered here, on the thread that also takes the client's answers
                        zlink_msg_t ack; zlink_msg_init_size (&ack, 13); memset (zlink_msg_data (&ack), 'a', 13); const clk::time_point a = clk::now (); receiver_waits = 1; const int r = zlink_reply (server, source, token, &ack, 1); receiver_waits = 0; zlink_msg_close (&ack);
                        const double took = ms (a, clk::now ()); ++probes; if (r != ZLINK_SUBMIT_OK) ++probe_failed; if (took > probe_longest) probe_longest = took; zlink_msg_close (&got[0]); zlink_msg_close (&got[1]); if (took >= 1) break; continue; }
                    if (ok && token) { job_t j; j.source = *source; j.token = token; j.big = *static_cast<char *> (zlink_msg_data (&part)) == 'B'; post ([&answer, j] { answer (j); }); }
                    zlink_msg_close (&got[0]); zlink_msg_close (&got[1]); if (!ok) break;
                } else {
                    zlink_completion_t c; memset (&c, 0, sizeof c); c.struct_size = sizeof c;
                    if (zlink_completion_recv (client, &c, ZLINK_RECV_FLAGS_DONTWAIT) != ZLINK_RECV_OK) break;
                    const bool big = c.user_context == reinterpret_cast<void *> (2), request = c.kind == ZLINK_COMPLETION_REQUEST && c.user_context != reinterpret_cast<void *> (3); if (big && request) spin (take_us); zlink_completion_close (&c);
                    if (!request) continue;
                    const double now = ms (t0, clk::now ()); if (now - last > gap) gap = now - last; last = now; last_answer = now; ++answers; post ([&ask, big] { ask (big); });
                }
            }
        }
    });
    for (int i = 0; i < bigs; ++i) post ([&] { ask (true); });
    for (int i = 0; i < smalls; ++i) post ([&] { ask (false); });
    std::thread prober ([&] { while (probe_ms && !stop) { std::this_thread::sleep_for (std::chrono::milliseconds (probe_ms)); zlink_msg_t f; zlink_msg_init_size (&f, 13); memset (zlink_msg_data (&f), 'P', 13); zlink_completion_id_t id = 0; zlink_request (client, NULL, &f, 1, ZLINK_SEND_FLAGS_DONTWAIT, 15000, reinterpret_cast<void *> (3), &id); zlink_msg_close (&f); } });
    while (ms (t0, clk::now ()) < seconds * 1000.0) {
        std::this_thread::sleep_for (std::chrono::milliseconds (10)); const double now = ms (t0, clk::now ()); int blocked = 0; double oldest = 0;
        for (live_t &l : live) { const double since = l.since; if (since > 0 && now - since > 150) { ++blocked; if (now - since > oldest) oldest = now - since; } }
        static double printed = -1000; static int lines = 0;
        if ((blocked && now - printed > 90 && lines < 120) || printed < 0) {
            printed = now; ++lines; printf ("at %.0f: %s%d waiting, oldest %.0f ms, last answer %.0f ms ago", now, receiver_waits ? "receiver waits, " : "", blocked, oldest, now - last_answer.load ());
            for (int i = 0; i < 2; ++i) { zlink_monitor_status_t t; memset (&t, 0, sizeof t); t.abi_version = ZLINK_MONITOR_STATUS_ABI_VERSION; t.struct_size = sizeof t; const int r = zlink_monitor_status (mon[i], &t);
                printf (" | %s r%d snd %llu msgs %llu B of %llu, rcv %llu msgs %llu B of %llu, paused %llu", i ? "client" : "server", r, (unsigned long long) t.snd_pending_msgs, (unsigned long long) t.snd_bytes_in_flight, (unsigned long long) t.auto_hwm_applied_sndhwm_bytes, (unsigned long long) t.rcv_pending_msgs, (unsigned long long) t.rcv_bytes_in_flight, (unsigned long long) t.auto_hwm_applied_rcvhwm_bytes, (unsigned long long) t.flow_paused_connections); }
            puts (""); fflush (stdout);
        }
        if (now - last_answer.load () > 12000) { puts ("HANG: nothing for 12 s"); break; }
    }
    stop = true; cv.notify_all (); std::string head; int major, minor, patch; zlink_version (&major, &minor, &patch);
    printf ("%d.%d.%d %zu part make %d take %d %zuKiB x%d + 1KiB x%d, %d s: answers %ld, longest gap between answers %.0f ms\n", major, minor, patch, parts_n, make_us, take_us, big_bytes / 1024, bigs, smalls, seconds, answers, gap);
    if (probe_ms) printf ("  probe every %d ms: %ld answered by the receiver, refused %ld, longest %.0f ms\n", probe_ms, probes.load (), probe_failed.load (), probe_longest.load ());
    for (int k = 1; k >= 0; --k) printf ("  %s: %ld, refused %ld, longest %.0f ms | <5 %ld, <20 %ld, <100 %ld, <500 %ld, <900 %ld, >=900 %ld\n", k ? "big  " : "small", done[k].load (), failed[k].load (), longest[k],
        bucket[k][0].load (), bucket[k][1].load (), bucket[k][2].load (), bucket[k][3].load (), bucket[k][4].load (), bucket[k][5].load ());
    { std::lock_guard<std::mutex> l (sm); int n = 0; for (const slow_t &s : slow) if (n++ < 40) printf ("  slow at %.0f took %.1f %s result %d errno %d\n", s.at, s.took, s.big ? "big" : "small", s.result, s.error); }
    fflush (stdout); _Exit (0);
}
