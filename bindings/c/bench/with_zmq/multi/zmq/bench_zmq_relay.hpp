#ifndef BENCH_ZMQ_RELAY_HPP
#define BENCH_ZMQ_RELAY_HPP

#include "bench_zmq_parts.hpp"
#include "bench_zmq_setup.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <string>
#include <string_view>

namespace bench_zmq
{

// Returns every record to the route it came from. A blocked route keeps its
// records in order while the other routes continue, as the zlink relay does
// (bindings/c/perf/multi/common/perf_multi_relay_server.hpp:298-324).
class relay_t
{
  public:
    explicit relay_t (void *server) : _server (server) {}

    bool run (int drain_timeout_ms)
    {
        parts_t record;
        while (!perf_stop_requested ().load (std::memory_order_acquire)) {
            bool drained = false;
            for (size_t i = 0; i < max_burst && !drained && _holding < max_held; ++i) {
                if (record.receive<true> (_server) == 0) {
                    if (!deliver (record))
                        return false;
                } else if (zmq_errno () == EAGAIN || zmq_errno () == EINTR)
                    drained = true;
                else
                    return false;
            }
            if (_routes.empty ()) {
                if (drained && !wait_for_event (_server, ZMQ_POLLIN, perf_aux_poll_wait_ms ()))
                    return false;
                continue;
            }
            // libzmq reports no readiness for one route, and POLLOUT stays set while
            // any other route has room. Try the blocked routes again on every turn.
            if (!retry ())
                return false;
        }

        const auto deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (drain_timeout_ms);
        while (!_routes.empty ()) {
            if (!retry ())
                return false;
            if (std::chrono::steady_clock::now () >= deadline) {
                errno = ETIMEDOUT;
                return false;
            }
            if (!_routes.empty () && zmq_poll (nullptr, 0, 1) < 0 && zmq_errno () != EINTR)
                return false;
        }
        return true;
    }

    uint64_t held () const { return _held; }
    size_t peak () const { return _peak; }
    uint64_t retries () const { return _retries; }

  private:
    // A zlink socket has 65,536 wait tokens for all of its routes together, and the
    // zlink relay stops reading when they run out (core/doc/spec/core/socket/README.ko.md:1135).
    static constexpr size_t max_held = 65536;
    static constexpr size_t max_burst = 64;

    static std::string_view route_of (parts_t &record)
    {
        return {reinterpret_cast<const char *> (record.envelope.data ()), record.envelope.size ()};
    }

    bool deliver (parts_t &record)
    {
        if (!_routes.empty ()) {
            const auto blocked = _routes.find (route_of (record));
            if (blocked != _routes.end ()) {
                hold (blocked->second, record);
                return true;
            }
        }
        if (record.forward (_server) == 0 || zmq_errno () == EHOSTUNREACH)
            return true;
        if (zmq_errno () != EAGAIN && zmq_errno () != EINTR)
            return false;
        hold (_routes[std::string (route_of (record))], record);
        return true;
    }

    void hold (std::deque<parts_t> &records, parts_t &record)
    {
        records.push_back (std::move (record));
        _peak = std::max (_peak, ++_holding);
        ++_held;
    }

    bool retry ()
    {
        for (auto route = _routes.begin (); route != _routes.end ();) {
            auto &records = route->second;
            while (!records.empty ()) {
                ++_retries;
                if (records.front ().forward (_server) != 0 && zmq_errno () != EHOSTUNREACH) {
                    if (zmq_errno () != EAGAIN && zmq_errno () != EINTR)
                        return false;
                    break;
                }
                records.pop_front ();
                --_holding;
            }
            route = records.empty () ? _routes.erase (route) : std::next (route);
        }
        return true;
    }

    void *_server;
    std::map<std::string, std::deque<parts_t>, std::less<>> _routes;
    size_t _holding = 0;
    size_t _peak = 0;
    uint64_t _held = 0;
    uint64_t _retries = 0;
};

} // namespace bench_zmq

#endif
