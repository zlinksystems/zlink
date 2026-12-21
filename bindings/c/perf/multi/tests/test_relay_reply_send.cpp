/* SPDX-License-Identifier: MPL-2.0 */

// Relay reply send checks.
//  (a) try_send_reply_now allocates no more heap memory than the raw
//      zlink_send_rid call it wraps (the per-attempt send array is the only
//      extra allocation this test can see).
//  (b) A reply that hit EAGAIN and was resubmitted from the retained record
//      arrives with the same bytes as the original request.

#include "perf_multi_relay_server.hpp"

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <new>
#include <vector>

// Allocation probe. Replaces the global operator new in this test executable
// only. Only allocations made on the calling thread while `counting` is set
// are counted, so zlink I/O threads and the test's own setup are not seen.
namespace alloc_probe
{
thread_local bool counting = false;
thread_local size_t count = 0;
}

void *operator new (std::size_t size)
{
    if (alloc_probe::counting)
        ++alloc_probe::count;
    if (void *p = std::malloc (size ? size : 1))
        return p;
    throw std::bad_alloc ();
}

void *operator new[] (std::size_t size)
{
    return operator new (size);
}

void operator delete (void *p) noexcept
{
    std::free (p);
}

void operator delete[] (void *p) noexcept
{
    std::free (p);
}

void operator delete (void *p, std::size_t) noexcept
{
    std::free (p);
}

void operator delete[] (void *p, std::size_t) noexcept
{
    std::free (p);
}

namespace
{

const size_t payload_size = 64u * 1024u;
const size_t round_count = 200u;
const size_t retry_request_count = 8u;
const int event_wait_ms = 1000;

#define REQUIRE_TRUE(expression)                                                                   \
    do {                                                                                           \
        if (!(expression)) {                                                                       \
            std::cerr << __FILE__ << ':' << __LINE__ << ": " #expression                           \
                      << " failed (errno=" << zlink_errno () << ")" << std::endl;                  \
            return false;                                                                          \
        }                                                                                          \
    } while (false)

bool set_hwm (void *socket, zlink_option_t option, uint64_t value)
{
    return zlink_set_option (socket, option, &value, sizeof (value)) == ZLINK_CONFIG_OK;
}

class poller_guard_t
{
  public:
    poller_guard_t () : poller (zlink_poller_new ()) {}
    ~poller_guard_t ()
    {
        if (poller)
            zlink_poller_destroy (&poller);
    }

    void *get () const { return poller; }

  private:
    poller_guard_t (const poller_guard_t &);
    poller_guard_t &operator= (const poller_guard_t &);
    void *poller;
};

// Payload: first 8 bytes carry the sequence number, the rest is a pattern
// derived from it, so a receiver can check every byte.
void fill_payload (unsigned char *bytes, size_t size, uint64_t seq)
{
    std::memcpy (bytes, &seq, sizeof (seq));
    for (size_t i = sizeof (seq); i < size; ++i)
        bytes[i] = static_cast<unsigned char> ((seq * 131u + i) & 0xffu);
}

bool payload_matches (const zlink_msg_t *part, uint64_t seq)
{
    if (zlink_msg_size (const_cast<zlink_msg_t *> (part)) != payload_size)
        return false;
    std::vector<unsigned char> expected (payload_size);
    fill_payload (&expected[0], payload_size, seq);
    return std::memcmp (zlink_msg_data (const_cast<zlink_msg_t *> (part)), &expected[0],
                        payload_size)
           == 0;
}

bool wait_for_event (void *poller, short expected)
{
    zlink_poller_event_t event;
    std::memset (&event, 0, sizeof (event));
    REQUIRE_TRUE (zlink_poller_wait (poller, &event, 1, event_wait_ms, NULL) == 1);
    REQUIRE_TRUE ((event.events & expected) != 0);
    return true;
}

bool send_payload (void *client, uint64_t seq)
{
    zlink_msg_t part;
    REQUIRE_TRUE (zlink_msg_init_size (&part, payload_size) == ZLINK_CONFIG_OK);
    fill_payload (static_cast<unsigned char *> (zlink_msg_data (&part)), payload_size, seq);
    const zlink_submit_result_t result =
      zlink_send (client, &part, 1, ZLINK_SEND_FLAGS_NONE, NULL, NULL);
    const int submit_errno = zlink_errno ();
    const bool consumed = zlink_msg_size (&part) == 0;
    const bool closed = zlink_msg_close (&part) == ZLINK_CONFIG_OK;
    if (result != ZLINK_SUBMIT_OK)
        errno = submit_errno;
    REQUIRE_TRUE (result == ZLINK_SUBMIT_OK);
    REQUIRE_TRUE (consumed && closed);
    return true;
}

// Receives one request at the server and moves its parts into `out`.
bool recv_request (void *server, void *poller, perf_multi_relay_server::pending_reply_t *out)
{
    using namespace perf_multi_relay_server;
    REQUIRE_TRUE (wait_for_event (poller, ZLINK_POLLIN));
    zlink_routing_id_t source_rid;
    bool has_source_rid = false;
    zlink_reply_token_t reply_token = 0;
    zlink_msg_t *parts = NULL;
    size_t part_count = 0;
    REQUIRE_TRUE (::perf_zlink_router_recv_parts (
                    server, &source_rid, &has_source_rid, &reply_token, &parts, &part_count,
                    static_cast<zlink_recv_flags_t> (ZLINK_RECV_FLAGS_DONTWAIT))
                  == ZLINK_RECV_OK);
    REQUIRE_TRUE (has_source_rid && reply_token == 0 && part_count == 1 && parts != NULL);
    REQUIRE_TRUE (capture_pending_reply (&source_rid, parts, part_count, out));
    return true;
}

// Reads every echo that is ready now. Each sequence must arrive once with its
// full payload intact.
bool drain_payload_echoes (void *client, std::vector<bool> *seen, size_t *echo_count)
{
    REQUIRE_TRUE (seen != NULL && echo_count != NULL);
    for (;;) {
        zlink_msg_t part;
        const zlink_routing_id_t *source_rid = NULL;
        size_t part_count = 0;
        const zlink_recv_result_t result =
          zlink_recv (client, &source_rid, &part, 1, &part_count, ZLINK_RECV_FLAGS_DONTWAIT);
        const int recv_errno = zlink_errno ();
        if (result == ZLINK_RECV_NO_DATA) {
            REQUIRE_TRUE (recv_errno == EAGAIN || recv_errno == EWOULDBLOCK);
            return true;
        }
        REQUIRE_TRUE (result == ZLINK_RECV_OK);
        REQUIRE_TRUE (part_count == 1);
        uint64_t sequence = UINT64_MAX;
        std::memcpy (&sequence, zlink_msg_data (&part), sizeof (sequence));
        REQUIRE_TRUE (sequence < retry_request_count);
        REQUIRE_TRUE (payload_matches (&part, sequence));
        REQUIRE_TRUE (!(*seen)[static_cast<size_t> (sequence)]);
        (*seen)[static_cast<size_t> (sequence)] = true;
        ++*echo_count;
        zlink_multipart_close (&part, part_count);
    }
}

bool run_send_allocation_test ()
{
    using namespace perf_multi_relay_server;

    ctx_guard_t context;
    REQUIRE_TRUE (context.valid ());
    REQUIRE_TRUE (zlink_ctx_set (context.get (), ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0)
                  == ZLINK_CONFIG_OK);

    socket_guard_t server (context.get (), ZLINK_SOCKET_ROUTER);
    socket_guard_t client (context.get (), ZLINK_SOCKET_DEALER);
    REQUIRE_TRUE (server.valid () && client.valid ());
    const int zero_linger = 0;
    REQUIRE_TRUE (
      zlink_set_option (server.get (), ZLINK_OPT_LINGER, &zero_linger, sizeof (zero_linger))
      == ZLINK_CONFIG_OK);
    REQUIRE_TRUE (
      zlink_set_option (client.get (), ZLINK_OPT_LINGER, &zero_linger, sizeof (zero_linger))
      == ZLINK_CONFIG_OK);
    REQUIRE_TRUE (zlink_set_routing_id (client.get (), "alloc-client", 12) == ZLINK_CONFIG_OK);
    const char *endpoint = "inproc://perf-relay-reply-send-allocations";
    REQUIRE_TRUE (zlink_bind (server.get (), endpoint) == ZLINK_BIND_OK);
    REQUIRE_TRUE (zlink_connect (client.get (), endpoint) == ZLINK_CONNECT_OK);

    poller_guard_t server_poller;
    poller_guard_t client_poller;
    REQUIRE_TRUE (server_poller.get () != NULL && client_poller.get () != NULL);
    REQUIRE_TRUE (
      zlink_poller_add (server_poller.get (), server.get (), server.get (), ZLINK_POLLIN)
      == ZLINK_CONFIG_OK);
    REQUIRE_TRUE (
      zlink_poller_add (client_poller.get (), client.get (), client.get (), ZLINK_POLLIN)
      == ZLINK_CONFIG_OK);

    size_t header_allocs = 0;
    size_t raw_allocs = 0;
    for (uint64_t round = 0; round < round_count; ++round) {
        REQUIRE_TRUE (send_payload (client.get (), round));
        pending_reply_t reply;
        REQUIRE_TRUE (recv_request (server.get (), server_poller.get (), &reply));

        // Baseline: the same record submitted directly. Its attempt array is
        // built outside the probe window, so only zlink's own allocations
        // are counted here.
        std::vector<zlink_msg_t> raw (reply.parts.size ());
        for (size_t i = 0; i < raw.size (); ++i) {
            REQUIRE_TRUE (zlink_msg_init (&raw[i]) == ZLINK_CONFIG_OK);
            REQUIRE_TRUE (zlink_msg_copy (&raw[i], &reply.parts[i]) == ZLINK_CONFIG_OK);
        }
        zlink_completion_id_t raw_token = 0;
        alloc_probe::count = 0;
        alloc_probe::counting = true;
        const zlink_submit_result_t raw_rc = zlink_send_rid (
          server.get (), &reply.rid, raw.data (), raw.size (),
          static_cast<zlink_send_flags_t> (ZLINK_SEND_FLAGS_DONTWAIT), server.get (), &raw_token);
        alloc_probe::counting = false;
        raw_allocs += alloc_probe::count;
        REQUIRE_TRUE (raw_rc == ZLINK_SUBMIT_OK && raw_token == 0);
        zlink_multipart_close (raw.data (), raw.size ());

        alloc_probe::count = 0;
        alloc_probe::counting = true;
        const reply_send_status_t status = try_send_reply_now (server.get (), &reply);
        alloc_probe::counting = false;
        header_allocs += alloc_probe::count;
        REQUIRE_TRUE (status == reply_send_ok);

        // Both submissions reach the client; read them outside the window.
        for (int copy = 0; copy < 2; ++copy) {
            REQUIRE_TRUE (wait_for_event (client_poller.get (), ZLINK_POLLIN));
            zlink_msg_t echo;
            const zlink_routing_id_t *source_rid = NULL;
            size_t part_count = 0;
            REQUIRE_TRUE (zlink_recv (client.get (), &source_rid, &echo, 1, &part_count,
                                      ZLINK_RECV_FLAGS_DONTWAIT)
                          == ZLINK_RECV_OK);
            REQUIRE_TRUE (payload_matches (&echo, round));
            zlink_multipart_close (&echo, part_count);
        }
    }

    std::cerr << "[relay-reply-send] (a) heap allocations over " << round_count
              << " sends: try_send_reply_now=" << header_allocs
              << " raw zlink_send_rid=" << raw_allocs << std::endl;
    // Before the fix the header adds one std::vector allocation per send,
    // i.e. about round_count extra. Allow a small margin for zlink's own
    // pipe chunk allocations, which can differ between the two phases.
    REQUIRE_TRUE (header_allocs <= raw_allocs + round_count / 2);
    return true;
}

bool run_retry_content_test ()
{
    using namespace perf_multi_relay_server;

    perf_stop_requested ().store (false, std::memory_order_release);
    ctx_guard_t context;
    REQUIRE_TRUE (context.valid ());
    REQUIRE_TRUE (zlink_ctx_set (context.get (), ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0)
                  == ZLINK_CONFIG_OK);

    socket_guard_t server (context.get (), ZLINK_SOCKET_ROUTER);
    socket_guard_t client (context.get (), ZLINK_SOCKET_DEALER);
    REQUIRE_TRUE (server.valid () && client.valid ());
    const int zero_linger = 0;
    // One response slot forces EAGAIN, so replies go through the retained-record path.
    const uint64_t response_hwm = 1;
    const uint64_t request_hwm = 4u * 1024u * 1024u;
    REQUIRE_TRUE (
      zlink_set_option (server.get (), ZLINK_OPT_LINGER, &zero_linger, sizeof (zero_linger))
      == ZLINK_CONFIG_OK);
    REQUIRE_TRUE (
      zlink_set_option (client.get (), ZLINK_OPT_LINGER, &zero_linger, sizeof (zero_linger))
      == ZLINK_CONFIG_OK);
    REQUIRE_TRUE (set_hwm (server.get (), ZLINK_OPT_SNDHWM, response_hwm));
    REQUIRE_TRUE (set_hwm (client.get (), ZLINK_OPT_RCVHWM, response_hwm));
    REQUIRE_TRUE (set_hwm (client.get (), ZLINK_OPT_SNDHWM, request_hwm));
    REQUIRE_TRUE (set_hwm (server.get (), ZLINK_OPT_RCVHWM, request_hwm));
    REQUIRE_TRUE (zlink_set_routing_id (client.get (), "retry-client", 12) == ZLINK_CONFIG_OK);
    const char *endpoint = "inproc://perf-relay-reply-send-retry";
    REQUIRE_TRUE (zlink_bind (server.get (), endpoint) == ZLINK_BIND_OK);
    REQUIRE_TRUE (zlink_connect (client.get (), endpoint) == ZLINK_CONNECT_OK);

    for (uint64_t i = 0; i < retry_request_count; ++i)
        REQUIRE_TRUE (send_payload (client.get (), i));

    pending_replies_t pending;
    std::unique_ptr<pending_reply_t> reservation_full;
    std::vector<pending_reply_t> ready;
    poller_guard_t server_poller;
    poller_guard_t client_poller;
    REQUIRE_TRUE (server_poller.get () != NULL && client_poller.get () != NULL);
    REQUIRE_TRUE (zlink_poller_add (server_poller.get (), server.get (), &pending,
                                    ZLINK_POLLIN | ZLINK_POLLCOMPLETION)
                  == ZLINK_CONFIG_OK);
    REQUIRE_TRUE (
      zlink_poller_add (client_poller.get (), client.get (), client.get (), ZLINK_POLLIN)
      == ZLINK_CONFIG_OK);

    bool recv_drained = false;
    REQUIRE_TRUE (drain_recv_and_relay (server.get (), &pending, &reservation_full, &recv_drained));
    bool retained_with_token = false;
    for (pending_replies_t::const_iterator it = pending.begin (); it != pending.end (); ++it)
        retained_with_token |= it->second.wait_token != 0;
    // The EAGAIN path must actually run, or the retry content is not tested.
    REQUIRE_TRUE (retained_with_token);

    std::vector<bool> seen (retry_request_count, false);
    size_t echo_count = 0;
    for (size_t turn = 0; turn < retry_request_count * 4 && echo_count < retry_request_count;
         ++turn) {
        REQUIRE_TRUE (drain_payload_echoes (client.get (), &seen, &echo_count));
        if (echo_count == retry_request_count)
            break;
        if (pending.empty () && !reservation_full)
            break;
        REQUIRE_TRUE (wait_for_event (server_poller.get (), ZLINK_POLLCOMPLETION));
        REQUIRE_TRUE (drain_reply_writable (server.get (), &pending, &ready));
        if (!ready.empty () || reservation_full)
            REQUIRE_TRUE (
              flush_pending_replies (server.get (), &pending, &reservation_full, &ready));
    }

    REQUIRE_TRUE (drain_payload_echoes (client.get (), &seen, &echo_count));
    REQUIRE_TRUE (echo_count == retry_request_count);
    REQUIRE_TRUE (pending.empty () && !reservation_full);
    std::cerr << "[relay-reply-send] (b) " << echo_count
              << " retried echoes arrived with identical payloads" << std::endl;
    return true;
}

} // namespace

int main ()
{
    const bool allocation_ok = run_send_allocation_test ();
    const bool retry_ok = run_retry_content_test ();
    if (!allocation_ok || !retry_ok) {
        std::cerr << "perf_relay_reply_send_test FAILED (allocation=" << allocation_ok
                  << " retry_content=" << retry_ok << ")" << std::endl;
        return 1;
    }
    std::cout << "perf_relay_reply_send_test ok" << std::endl;
    return 0;
}
