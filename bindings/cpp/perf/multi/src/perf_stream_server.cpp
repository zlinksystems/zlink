// STREAM multi server benchmark: bounded async echo dispatcher.
// Topology: client STREAM(connect, N) -> server STREAM(bind, 1)
// Measurement role: echo incoming framed payloads back to the originating peer.

#include "../common/perf_common.hpp"
#include "../common/perf_entry.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <thread>

namespace
{

static const char *k_pattern = "STREAM";
static const char k_stop_token[] = "__zlink_perf_stop__";
static std::atomic<bool> g_stop_requested (false);

struct queued_packet_t
{
    zlink::routing_id_t routing_id;
    zlink::message_t packet;

    queued_packet_t (const zlink::routing_id_t &routing_id_, zlink::message_t &&packet_) :
        routing_id (routing_id_), packet (std::move (packet_))
    {
    }

    queued_packet_t (queued_packet_t &&) = default;
    queued_packet_t &operator= (queued_packet_t &&) = default;
};

struct stream_dispatcher_t
{
    explicit stream_dispatcher_t (zlink::stream_socket_t &server_) : server (server_) {}

    // The pull loop owns the FIFO and drives all admission continuations
    // through its public POLLCOMPLETION poller.
    zlink::stream_socket_t &server;
    std::deque<queued_packet_t> pending_packets;
    size_t sends_in_flight = 0;
    bool failed = false;

    size_t pending_admissions () const
    {
        return pending_packets.size () + sends_in_flight;
    }
};

std::chrono::milliseconds stream_drain_timeout ()
{
    constexpr long default_ms =
#include "../stream_drain_timeout_ms.txt"
      ;
    for (const char *name : {"PERF_MULTI_SERVER_SHUTDOWN_TIMEOUT_MS",
                             "PERF_SERVER_SHUTDOWN_TIMEOUT_MS"}) {
        const char *value = std::getenv (name);
        if (value && *value) {
            char *end = nullptr;
            const long timeout = std::strtol (value, &end, 10);
            if (end != value && *end == '\0' && timeout >= 0)
                return std::chrono::milliseconds (std::min (default_ms, timeout));
            break;
        }
    }
    return std::chrono::milliseconds (default_ms);
}

inline void request_stop ()
{
    g_stop_requested.store (true, std::memory_order_release);
}

inline void on_signal (int)
{
    request_stop ();
}

inline void install_signal_handlers ()
{
    std::signal (SIGINT, on_signal);
#if defined(SIGTERM)
    std::signal (SIGTERM, on_signal);
#endif
}

inline bool is_stop_payload (const zlink::message_t &body_)
{
    const void *data = body_.data ();
    const size_t size = body_.size ();
    return data && size == std::strlen (k_stop_token)
           && std::memcmp (data, k_stop_token, size) == 0;
}

inline void store_u32_be (unsigned char *dst_, uint32_t value_)
{
    dst_[0] = static_cast<unsigned char> ((value_ >> 24) & 0xFF);
    dst_[1] = static_cast<unsigned char> ((value_ >> 16) & 0xFF);
    dst_[2] = static_cast<unsigned char> ((value_ >> 8) & 0xFF);
    dst_[3] = static_cast<unsigned char> (value_ & 0xFF);
}

inline zlink::message_t build_packet_frame (const zlink::message_t &header_,
                                            const zlink::message_t &body_)
{
    const size_t header_size = header_.size ();
    const size_t body_size = body_.size ();
    const size_t packet_size = 6 + header_size + body_size;
    zlink::message_t packet (packet_size);
    if (!packet.valid ())
        return packet;

    unsigned char *frame = reinterpret_cast<unsigned char *> (packet.data ());
    frame[0] = static_cast<unsigned char> ((header_size >> 8) & 0xFF);
    frame[1] = static_cast<unsigned char> (header_size & 0xFF);
    store_u32_be (frame + 2, static_cast<uint32_t> (body_size));
    if (header_size > 0)
        std::memcpy (frame + 6, header_.data (), header_size);
    if (body_size > 0)
        std::memcpy (frame + 6 + header_size, body_.data (), body_size);
    return packet;
}

inline bool stale_stream_route (const zlink::submit_error_t &error_)
{
    return error_.result () == zlink::submit_result_t::not_connected
           || error_.result () == zlink::submit_result_t::not_found;
}

inline bool perf_debug_enabled ()
{
    // Read once per process: PERF_DEBUG is a launch-time knob and this guard
    // is evaluated on the per-message path, so a per-call getenv would put
    // harness instrumentation inside the measured path. Same shape as the C
    // reference bench_debug_enabled().
    static const bool enabled = std::getenv ("PERF_DEBUG") != NULL;
    return enabled;
}

inline void debug_send_failure (int err_)
{
    if (perf_debug_enabled ())
        std::cerr << k_pattern << " async echo failed errno=" << err_ << std::endl;
}

perf::detached_async_task_t send_packet_async (
  std::shared_ptr<stream_dispatcher_t> ctx_,
  zlink::routing_id_t source_rid_, zlink::message_t packet_)
{
    try {
        zlink::send_submission_t submission =
          ctx_->server.send (source_rid_).message (packet_).async ();
        if (submission.result == ZLINK_SUBMIT_BACKPRESSURED)
            co_await std::move (submission.admitted);
        else if (submission.result != ZLINK_SUBMIT_OK)
            throw std::logic_error ("unexpected send submit result");
    }
    catch (const zlink::submit_error_t &error) {
        if (!stale_stream_route (error)) {
            debug_send_failure (error.internal_errno ());
            ctx_->failed = true;
        }
    }
    catch (const zlink::binding_error_t &error) {
        debug_send_failure (error.internal_errno ());
        ctx_->failed = true;
    }
    catch (...) {
        debug_send_failure (EIO);
        ctx_->failed = true;
    }
    --ctx_->sends_in_flight;
}

void enqueue_packet (stream_dispatcher_t &ctx_, zlink::stream_packet_t &packet_)
{
    if (is_stop_payload (packet_.body ())) {
        request_stop ();
        return;
    }
    if (!packet_.routing_id ().has_value () || packet_.routing_id ()->size () == 0) {
        debug_send_failure (EPROTO);
        ctx_.failed = true;
        return;
    }

    zlink::message_t frame = build_packet_frame (packet_.header (), packet_.body ());
    if (!frame.valid ()) {
        ctx_.failed = true;
        return;
    }
    ctx_.pending_packets.emplace_back (*packet_.routing_id (), std::move (frame));
}

void wait_for_stop_stdin ()
{
    std::string line;
    while (std::getline (std::cin, line)) {
        if (line == "STOP" || line == "QUIT") {
            request_stop ();
            return;
        }
    }

    request_stop ();
}

bool run_server_pull_loop (const std::shared_ptr<stream_dispatcher_t> &ctx_,
                           size_t capacity_, std::chrono::milliseconds drain_timeout_)
{
    using clock = std::chrono::steady_clock;
    using zlink::poll_event_flag_t;
    const auto active_events = poll_event_flag_t::pollin | poll_event_flag_t::pollcompletion;
    constexpr auto idle_wait = std::chrono::milliseconds (200);

    zlink::poller_t poller;
    auto events = active_events;
    poller.add (ctx_->server, events, 0);
    std::optional<clock::time_point> drain_deadline;
    bool drain_timed_out = false;

    while (!ctx_->failed) {
        if (!drain_deadline && g_stop_requested.load (std::memory_order_acquire))
            drain_deadline = clock::now () + drain_timeout_;

        if (drain_deadline) {
            if (ctx_->pending_admissions () == 0)
                break;
            if (clock::now () >= *drain_deadline) {
                // Account for admissions already ready at the deadline.
                zlink::poll_event_t event;
                try {
                    poller.wait (&event, 1, std::chrono::milliseconds::zero ());
                }
                catch (const zlink::binding_error_t &error) {
                    if (error.internal_errno () != EINTR) {
                        debug_send_failure (error.internal_errno ());
                        return false;
                    }
                }
                drain_timed_out = ctx_->pending_admissions () != 0;
                break;
            }
        }

        if (!ctx_->pending_packets.empty ()) {
            auto packet = std::move (ctx_->pending_packets.front ());
            ctx_->pending_packets.pop_front ();
            ++ctx_->sends_in_flight;
            send_packet_async (ctx_, std::move (packet.routing_id), std::move (packet.packet));
            continue;
        }

        const auto next_events = drain_deadline || ctx_->pending_admissions () == capacity_
                                   ? poll_event_flag_t::pollcompletion : active_events;
        if (events != next_events) {
            poller.modify (ctx_->server, next_events);
            events = next_events;
        }
        const auto wait = drain_deadline
                            ? std::min (idle_wait,
                                        perf::multi::remaining_bounded_timeout (*drain_deadline))
                            : idle_wait;
        zlink::poll_event_t event;
        try {
            if (poller.wait (&event, 1, wait) == 0)
                continue;
        }
        catch (const zlink::binding_error_t &error) {
            if (error.internal_errno () == EINTR)
                continue;
            debug_send_failure (error.internal_errno ());
            return false;
        }

        if (drain_deadline
            || (static_cast<short> (event.revents)
                & static_cast<short> (poll_event_flag_t::pollin)) == 0)
            continue;

        // Queued and submitted-but-unadmitted echoes share the same capacity.
        while (ctx_->pending_admissions () < capacity_ && !ctx_->failed
               && !g_stop_requested.load (std::memory_order_acquire)) {
            zlink::stream_packet_t packet;
            try {
                if (!ctx_->server.recv_packet (packet, zlink::recv_flags_t::dontwait))
                    break;
                enqueue_packet (*ctx_, packet);
            }
            catch (const zlink::recv_error_t &error) {
                const int err = error.internal_errno ();
                if (error.result () == zlink::recv_result_t::no_data || err == EAGAIN
                    || err == EWOULDBLOCK || err == EINTR)
                    break;
                debug_send_failure (err);
                ctx_->failed = true;
            }
        }
    }

    if (drain_timed_out)
        std::cerr << "multi_server_error:stream_echo:stream_stop_undelivered" << std::endl;
    return !ctx_->failed && !drain_timed_out;
}

} // namespace

bool perf_stream_server (const std::string &lib_name, const std::string &transport, size_t msg_size)
{
    perf::multi::set_perf_pattern_env (k_pattern);

    if (!perf::multi::is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << k_pattern << "," << transport
                  << std::endl;
        return true;
    }

    try {
        const perf::multi::multi_bench_settings_t settings =
          perf::multi::resolve_multi_bench_settings ();
        const size_t effective_msg_size =
          msg_size > 0 ? msg_size : perf::multi::resolve_case_msg_sizes (64).front ();

        perf::multi::ctx_guard_t ctx;
        zlink::stream_socket_t server (ctx.ctx ());
        if (!server.valid ())
            return false;

        zlink::stream_socket_options_t options = server.options ();
        if (perf::multi::manual_socket_overrides_enabled ()) {
            options.send_hwm (
              zlink::byte_count_t::bytes (
                static_cast<uint64_t> (settings.sndhwm > 0 ? settings.sndhwm : 1)));
            options.recv_hwm (
              zlink::byte_count_t::bytes (
                static_cast<uint64_t> (settings.rcvhwm > 0 ? settings.rcvhwm : 1)));
        }
        const int io_timeout_ms = perf::multi::parse_positive_env (
          "PERF_STREAM_TIMEOUT_MS", std::max (settings.sndtimeo_ms, settings.rcvtimeo_ms));
        options.send_timeout (std::chrono::milliseconds (io_timeout_ms));
        options.recv_timeout (std::chrono::milliseconds (io_timeout_ms));
        options.linger (std::chrono::milliseconds (0));
        options.tcp_no_delay (true);
        options.recv_mode (zlink::stream_recv_mode_t::packet);
        if (!perf::multi::recalculate_auto_hwm (ctx))
            return false;

        if (!perf::multi::setup_tls_server (server, transport))
            return false;

        perf::multi::connect_monitor_t connect_monitor;
        if (!perf::multi::open_connect_monitor (server, settings.monitor_hwm,
                                                connect_monitor))
            return false;

        const std::string bind_endpoint =
          perf::multi::make_endpoint (transport, "cpp_multi_stream", settings.server_bind_port);
        server.bind (bind_endpoint);

        const std::string endpoint =
          transport == "inproc"
            ? bind_endpoint
            : perf::multi::normalize_endpoint_host (server.options ().last_endpoint ());
        if (endpoint.empty ())
            return false;

        g_stop_requested.store (false, std::memory_order_release);
        install_signal_handlers ();

        perf::multi::print_ready (endpoint);
        // CLIENT_READY means the shared raw peer connected every requested
        // session and applied this size. Drain the bounded server monitor
        // while waiting for START, then verify all routes and recalculate
        // on the server owner path before active traffic.
        zlink::poller_t ready_poller;
        ready_poller.add (*connect_monitor.monitor,
                          zlink::poll_event_flag_t::pollin, 0);
        std::atomic<bool> start_received (false);
        bool start_ok = false;
        std::thread start_reader ([&] {
            start_ok = perf::multi::wait_for_start_from_stdin (effective_msg_size);
            start_received.store (true, std::memory_order_release);
        });
        int observed_ready = 0;
        bool monitor_ok = true;
        while (!start_received.load (std::memory_order_acquire)) {
            observed_ready = perf::multi::poll_connect_ready_count (
              connect_monitor, observed_ready);
            if (observed_ready >= static_cast<int> (settings.clients))
                break;
            zlink::poll_event_t event;
            try {
                ready_poller.wait (&event, 1, std::chrono::milliseconds (50));
            }
            catch (const zlink::binding_error_t &) {
                monitor_ok = false;
                break;
            }
        }
        start_reader.join ();
        ready_poller.close ();
        if (!start_ok || !monitor_ok)
            return false;
        if (!perf::multi::wait_connect_ready_count (
              connect_monitor, settings.clients, settings.connect_ready_timeout_ms,
              observed_ready)) {
            perf::multi::close_connect_monitor (connect_monitor);
            return false;
        }
        perf::multi::close_connect_monitor (connect_monitor);
        if (!perf::multi::recalculate_auto_hwm (ctx))
            return false;
        perf::multi::emit_auto_hwm_detail (server, "server", "server-connected",
                                           transport, effective_msg_size, "stream");
        std::cout << "SERVER_START_READY," << effective_msg_size << std::endl;

        std::thread stdin_watcher (&wait_for_stop_stdin);
        stdin_watcher.detach ();

        return run_server_pull_loop (std::make_shared<stream_dispatcher_t> (server),
                                     settings.clients, stream_drain_timeout ());
    }
    catch (const zlink::binding_error_t &) {
        return false;
    }
    catch (const std::bad_alloc &) {
        return false;
    }
}

int main (int argc, char **argv)
{
    if (argc < 3) {
        std::cerr << "usage: <lib_name> <transport> [size]" << std::endl;
        return 1;
    }

    const std::string lib_name = argv[1];
    const std::string transport = argv[2];
    const size_t size = argc >= 4 ? static_cast<size_t> (std::strtoull (argv[3], NULL, 10)) : 0;

    return perf_stream_server (lib_name, transport, size) ? 0 : 1;
}
