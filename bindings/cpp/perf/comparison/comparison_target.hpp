/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include "comparison_wire.hpp"

#include <sched.h>

#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <exception>
#include <iostream>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace perf::comparison
{
// Messages received but not finished, per worker. The Framework's default (Balanced) application
// job queue holds the same number per CPU.
inline constexpr size_t queue_limit_per_worker = 128;

// std::thread::hardware_concurrency() counts online CPUs and ignores the affinity mask.
inline size_t usable_cpus ()
{
    cpu_set_t cpus;
    if (sched_getaffinity (0, sizeof cpus, &cpus) != 0)
        throw std::runtime_error ("cannot read the CPU affinity of the target");
    return static_cast<size_t> (CPU_COUNT (&cpus));
}

// Zero workers means that the receiving thread handles the workload itself.
inline size_t worker_count (std::string_view handling)
{
    if (handling == "receive-thread")
        return 0;
    if (handling == "workers")
        return usable_cpus ();
    throw std::runtime_error ("unknown target handling: " + std::string (handling));
}

template <typename T> class blocking_queue_t
{
  public:
    void push (T item)
    {
        {
            std::lock_guard<std::mutex> lock (_mutex);
            _items.push_back (item);
        }
        _changed.notify_one ();
    }

    T pop ()
    {
        std::unique_lock<std::mutex> lock (_mutex);
        _changed.wait (lock, [this] { return !_items.empty (); });
        const T item = _items.front ();
        _items.pop_front ();
        return item;
    }

    // Only for a queue with one waiting thread.
    void wait_for_size (size_t size)
    {
        std::unique_lock<std::mutex> lock (_mutex);
        _changed.wait (lock, [this, size] { return _items.size () == size; });
    }

  private:
    std::mutex _mutex;
    std::condition_variable _changed;
    std::deque<T> _items;
};

// The target's side of the comparison protocol. handle() may run on several threads at once; it
// only reads the run state, which control() and settle() change while no message is being handled.
class target_t
{
  public:
    target_t (zlink::context_t &context,
              zlink::router_socket_t &socket,
              const std::string &mode,
              int size,
              std::string run,
              std::string cell) :
        _context (context),
        _socket (socket),
        _request (mode == "request"),
        _size (size),
        _run (std::move (run)),
        _cell (std::move (cell)),
        _payload (payload_pattern (size))
    {
    }

    // Checks one workload message and answers a request.
    void handle (zlink::received_t &envelope) const
    {
        const auto received = _request ? ticks () : 0;
        const auto &token = envelope.reply_token ();
        if (_streams == 0 || token.has_value () != _request)
            throw std::runtime_error ("unexpected workload operation kind");
        const parsed_t request (body (envelope.first_part ()));
        auto *client = yyjson_obj_get (request.root, "clientId");
        const auto stream = yyjson_get_sint (client);
        const auto sequence = decimal<uint64_t> (request.text ("sequence"));
        if (!yyjson_is_int (client) || stream < 0 || stream >= _streams || sequence == 0)
            throw std::runtime_error ("invalid stream identity");
        const identity_t id{_run, _cell, _phase, static_cast<int> (stream), sequence};
        id.validate (request, _payload);
        decimal<int64_t> (request.text ("sentTicks"));
        if (!yyjson_is_null (yyjson_obj_get (request.root, "returnSpotId"))
            || !yyjson_is_null (yyjson_obj_get (request.root, "returnChannel")))
            throw std::runtime_error ("invalid return address");
        if (token) {
            json_t reply;
            id.encode (reply);
            reply.payload (request.text ("payload"));
            reply.text ("receivedTicks", std::to_string (received));
            reply.text ("clockDomainId", clock_domain);
            auto echo = zlink::message_t::from (reply.serialize ());
            envelope.reply ().message (echo).submit ();
        }
    }

    void control (zlink::received_t &envelope)
    {
        const auto bytes = body (envelope.first_part ());
        const auto &token = envelope.reply_token ();
        if (!token || _barrier)
            throw std::runtime_error ("invalid comparison barrier");
        if (_streams == 0 && bytes.starts_with ("!start ")) {
            const auto split = bytes.rfind (' ');
            if (split <= 7 || bytes.substr (7, split - 7) != _run)
                throw std::runtime_error ("invalid comparison start");
            _streams = decimal<int> (bytes.substr (split + 1));
            if (_streams <= 0)
                throw std::runtime_error ("invalid stream count");
            auto ack = zlink::message_t::from ("OK");
            envelope.reply ().message (ack).submit ();
        } else {
            const std::string_view prefix = _phase == "warmup" ? "!reset " : "!stop ";
            if (_streams == 0 || !bytes.starts_with (prefix))
                throw std::runtime_error ("unexpected comparison barrier");
            _barrier.emplace (*envelope.routing_id (), *token,
                              decimal<uint64_t> (bytes.substr (prefix.size ())));
        }
    }

    bool barrier_pending () const { return _barrier.has_value (); }

    // Answers the pending barrier once `total` messages, every one the source submitted, are
    // finished. Returns the target result when that barrier was !stop.
    std::optional<json_t> settle (uint64_t total)
    {
        if (total > _barrier->total)
            throw std::runtime_error ("target validated more operations than source submitted");
        if (total != _barrier->total)
            return std::nullopt;
        auto ack = zlink::message_t::from ("OK");
        _socket.reply (_barrier->route, _barrier->token).message (ack).submit ();
        _barrier.reset ();
        if (_phase == "measured")
            return result (total);
        _phase = "measured";
        _warmup_total = total;
        _cpu_start = cpu_seconds ();
        _measure_start = ticks ();
        _applied_hwm = _context.core_hwm_budget_snapshot ().total_applied_hwm_bytes ();
        return std::nullopt;
    }

  private:
    struct barrier_t
    {
        zlink::routing_id_t route;
        zlink::reply_token_t token;
        uint64_t total;
    };

    json_t result (uint64_t total) const
    {
        const double elapsed = (ticks () - _measure_start) / 1e9;
        const uint64_t measured = total - _warmup_total;
        const uint64_t bytes_received = measured * _size;
        json_t out;
        out.real ("peerMeasurementSeconds", elapsed);
        out.real ("peerCpuCores", (cpu_seconds () - _cpu_start) / elapsed);
        out.number ("peerFramesReceived", measured);
        out.number ("peerFramesTotal", total);
        out.number ("peerBytesReceived", bytes_received);
        out.real ("peerFramesPerSecond", measured / elapsed);
        out.real ("peerBytesPerSecond", bytes_received / elapsed);
        out.number ("sendHwmBytes", _socket.options ().send_hwm ().bytes ());
        out.number ("appliedHwmBytes", _applied_hwm);
        return out;
    }

    zlink::context_t &_context;
    zlink::router_socket_t &_socket;
    const bool _request;
    const int _size;
    const std::string _run, _cell, _payload;
    int _streams = 0;
    std::string_view _phase = "warmup";
    std::optional<barrier_t> _barrier;
    uint64_t _warmup_total = 0, _applied_hwm = 0;
    int64_t _measure_start = 0;
    double _cpu_start = 0;
};

// Both ways to handle the workload offer the same three calls to serve(): the envelope to receive
// into, hand_over() for the message in it, and finish(), which returns the number of messages
// handled once none is left unfinished.

template <typename THandle> class receive_thread_t
{
  public:
    explicit receive_thread_t (THandle handle) : _handle (std::move (handle)) {}

    zlink::received_t &envelope () { return _envelope; }

    void hand_over ()
    {
        _handle (_envelope);
        ++_handled;
    }

    uint64_t finish () { return _handled; }

  private:
    THandle _handle;
    zlink::received_t _envelope;
    uint64_t _handled = 0;
};

// A fixed set of envelopes circulates between the receiving thread and the workers, so the number
// of envelopes is the limit on unfinished messages: without a free one, nothing is received.
template <typename THandle> class workers_t
{
  public:
    workers_t (size_t count, THandle handle) :
        _handle (std::move (handle)), _envelopes (count * queue_limit_per_worker), _handled (count)
    {
        for (auto &envelope : _envelopes)
            _free.push (&envelope);
        _envelope = _free.pop ();
        _threads.reserve (count);
        for (auto &handled : _handled)
            _threads.emplace_back ([this, &handled] { work (handled.count); });
    }

    ~workers_t ()
    {
        for (size_t i = 0; i < _threads.size (); ++i)
            _received.push (nullptr);
        for (auto &thread : _threads)
            thread.join ();
    }

    zlink::received_t &envelope () { return *_envelope; }

    void hand_over ()
    {
        _received.push (_envelope);
        _envelope = _free.pop ();
    }

    uint64_t finish ()
    {
        // The receiving thread holds one envelope itself.
        _free.wait_for_size (_envelopes.size () - 1);
        uint64_t total = 0;
        for (const auto &handled : _handled)
            total += handled.count;
        return total;
    }

  private:
    struct alignas (64) handled_t
    {
        uint64_t count = 0;
    };

    void work (uint64_t &handled)
    {
        try {
            while (auto *envelope = _received.pop ()) {
                _handle (*envelope);
                envelope->close ();
                ++handled;
                _free.push (envelope);
            }
        }
        catch (const std::exception &error) {
            // The receiving thread may be waiting for a message or an envelope that never comes.
            std::cerr << error.what () << '\n';
            std::_Exit (1);
        }
    }

    THandle _handle;
    std::vector<zlink::received_t> _envelopes;
    std::vector<handled_t> _handled;
    blocking_queue_t<zlink::received_t *> _free, _received;
    zlink::received_t *_envelope = nullptr;
    std::vector<std::thread> _threads;
};

// Runs the receiving thread until !stop is answered.
template <typename THandling>
json_t serve (target_t &target, zlink::router_socket_t &socket, THandling &handling)
{
    while (true) {
        auto &envelope = handling.envelope ();
        if (socket.recv (envelope) != 0)
            throw std::runtime_error ("target receive ended before stop");
        if (!envelope.is_single_part () || !envelope.routing_id ())
            throw std::runtime_error ("expected one routed part");
        if (body (envelope.first_part ()).starts_with ('!')) {
            handling.finish ();
            target.control (envelope);
        } else {
            handling.hand_over ();
        }
        if (!target.barrier_pending ())
            continue;
        if (auto result = target.settle (handling.finish ()))
            return std::move (*result);
    }
}
} // namespace perf::comparison
