#include "bench_zmq_setup.hpp"
#include "bench_zmq_parts.hpp"

#include <chrono>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>

using namespace bench_zmq;

namespace
{

bool relay (void *server)
{
    using clock = std::chrono::steady_clock;
    bench_zmq::parts_t record;
    auto drain_deadline = clock::time_point::max ();
    bool pending = false;
    uint64_t blocked = 0;
    const int drain_timeout = resolve_multi_int_env ("PERF_MULTI_SEND_DRAIN_TIMEOUT_MS", 5000, 1);

    for (;;) {
        if (perf_stop_requested ().load (std::memory_order_acquire)) {
            if (!pending) {
                std::cout << "LIBZMQ_RELAY_BLOCKED," << blocked << std::endl;
                return true;
            }
            if (drain_deadline == clock::time_point::max ())
                drain_deadline = clock::now () + std::chrono::milliseconds (drain_timeout);
            if (clock::now () >= drain_deadline) {
                errno = ETIMEDOUT;
                return false;
            }
        }
        if (!pending) {
            if (record.receive<true> (server) < 0) {
                if (zmq_errno () != EAGAIN && zmq_errno () != EINTR)
                    return false;
                if (!bench_zmq::wait_for_event (server, ZMQ_POLLIN, perf_aux_poll_wait_ms ()))
                    return false;
                continue;
            }
            pending = true;
        }

        if (record.forward (server) == 0 || zmq_errno () == EHOSTUNREACH) {
            pending = false;
            continue;
        }
        if (zmq_errno () != EAGAIN && zmq_errno () != EINTR)
            return false;
        ++blocked;
        // POLLOUT is socket-wide. Another peer can make it ready while
        // the retained route is full. Retry the same record before reading.
        if (!bench_zmq::wait_for_event (server, ZMQ_POLLOUT, perf_aux_poll_wait_ms ()))
            return false;
    }
}

} // namespace

int main (int argc, char **argv)
{
    if (argc < 4 || std::strtoull (argv[3], nullptr, 10) == 0)
        return 1;
    constexpr bool routed_client = BENCH_ROUTED_CLIENT;
    const char *pattern = routed_client ? "ROUTER_ROUTER_SENDSEND" : "DEALER_ROUTER_SENDSEND";
    const char *token = routed_client ? "router_router" : "dealer_router";
    if (!multi_perf_validate_recv_mode_for_pattern (pattern))
        return 1;
    set_perf_multi_pattern_env (pattern);

    const std::string lib_name = argv[1];
    const std::string transport = argv[2];
    if (!is_supported_transport (transport)) {
        std::cout << "UNSUPPORTED," << lib_name << "," << pattern << "," << transport << std::endl;
        return 0;
    }

    ctx_guard_t ctx;
    if (!ctx.valid ())
        return 1;
    socket_guard_t socket (ctx.get (), ZMQ_ROUTER);
    if (!socket.valid ())
        return 1;
    void *server = socket.get ();
    const int one = 1;
    if (zmq_setsockopt (server, ZMQ_ROUTER_MANDATORY, &one, sizeof (one)) != 0
        || (routed_client && zmq_setsockopt (server, ZMQ_ROUTING_ID, "SERVER", 6) != 0))
        return 1;
    if (!configure_socket (server, resolve_bench_settings (), false, true))
        return 1;
    const auto endpoint =
      bind_server_endpoint (server, transport, lib_name + "_" + token + "_server");
    if (endpoint.empty ())
        return 1;

    install_perf_signal_handlers ();
    std::thread watcher ([] {
        std::string line;
        while (std::getline (std::cin, line)) {
            if (line == "STOP" || line == "QUIT")
                break;
        }
        perf_stop_requested ().store (true, std::memory_order_release);
    });
    watcher.detach ();
    std::cout << "READY," << endpoint << std::endl;
    if (relay (server))
        return 0;
    std::cerr << "[multi-relay-server] " << zmq_strerror (zmq_errno ()) << std::endl;
    return 1;
}
