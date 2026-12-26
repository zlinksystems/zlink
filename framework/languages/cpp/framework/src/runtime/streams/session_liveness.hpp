/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/streams/stream.hpp>
#include "runtime/dispatch/dispatch_limits.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <queue>

namespace zlink::framework::runtime
{
struct session_liveness_t
{
    using clock_t = std::chrono::steady_clock;
    class reader_t
    {
      public:
        reader_t () noexcept : _resumed_at (clock_t::time_point::min ()) {}

        void observe_permit (bool acquired, std::optional<clock_t::time_point> now = {}) noexcept
        {
            if (!acquired)
                _resumed_at.store (waiting, std::memory_order_relaxed);
            else if (_resumed_at.load (std::memory_order_relaxed) == waiting)
                _resumed_at.store (now ? *now : clock_t::now (), std::memory_order_relaxed);
        }

        clock_t::time_point inbound_due (clock_t::time_point last_activity,
                                         std::chrono::milliseconds timeout) const noexcept
        {
            if (timeout.count () <= 0)
                return clock_t::time_point::max ();
            const auto resumed_at = _resumed_at.load (std::memory_order_relaxed);
            return resumed_at == waiting ? clock_t::time_point::max ()
                                         : due_at (std::max (last_activity, resumed_at), timeout);
        }

      private:
        static constexpr auto waiting = clock_t::time_point::max ();
        // Only the reader writes. Core test-created sessions can read from the test thread.
        std::atomic<clock_t::time_point> _resumed_at;
    };

    clock_t::time_point last_application_inbound;
    clock_t::time_point last_ping_phase;
    clock_t::time_point last_inbound;
    const detail::stream_liveness_options_t options;

    explicit session_liveness_t (clock_t::time_point now = clock_t::now (),
                                 detail::stream_liveness_options_t settings = {}) :
        session_liveness_t (now, now, settings)
    {
    }
    session_liveness_t (clock_t::time_point established,
                        clock_t::time_point application_initial,
                        detail::stream_liveness_options_t settings = {}) :
        last_application_inbound (application_initial),
        last_ping_phase (established),
        last_inbound (established),
        options (settings)
    {
    }
    std::optional<stream_close_reason_t> forced_reason;

    enum class decision_t
    {
        none,
        send_heartbeat,
        idle_timeout,
        heartbeat_timeout
    };

    void record_application_inbound (clock_t::time_point now = clock_t::now ())
    {
        last_application_inbound = std::max (last_application_inbound, now);
    }

    void record_inbound (clock_t::time_point now = clock_t::now (), bool application = false)
    {
        last_inbound = std::max (last_inbound, now);
        if (application)
            last_application_inbound = std::max (last_application_inbound, now);
    }

    clock_t::time_point expiry_due (const reader_t &reader) const noexcept
    {
        return std::min (reader.inbound_due (last_inbound, options.heartbeat_timeout),
                         reader.inbound_due (last_application_inbound, options.idle_timeout));
    }

    decision_t evaluate (clock_t::time_point now = clock_t::now (),
                         const reader_t &reader = {},
                         clock_t::time_point cut = clock_t::time_point::max ())
    {
        if (forced_reason) {
            return decision_t::none;
        }
        const auto expired = [now = std::min (now, cut)] (clock_t::time_point due) {
            return due != clock_t::time_point::max () && now >= due;
        };
        if (expired (reader.inbound_due (last_inbound, options.heartbeat_timeout))) {
            return decision_t::heartbeat_timeout;
        }
        if (expired (reader.inbound_due (last_application_inbound, options.idle_timeout))) {
            return decision_t::idle_timeout;
        }
        if (std::chrono::duration_cast<std::chrono::milliseconds> (now - last_ping_phase)
            >= options.heartbeat_interval) {
            const auto interval =
              std::chrono::duration_cast<clock_t::duration> (options.heartbeat_interval);
            last_ping_phase = now - (now - last_ping_phase) % interval;
            return decision_t::send_heartbeat;
        }
        return decision_t::none;
    }

    clock_t::time_point next_due (const reader_t &reader = {}) const noexcept
    {
        if (forced_reason)
            return clock_t::time_point::max ();
        const auto ping = due_at (last_ping_phase, options.heartbeat_interval);
        return expiry == expiry_t::deferred ? ping : std::min (ping, expiry_due (reader));
    }

    // The reader owns deferred expiry. The timer still drives the ping phase.
    enum class expiry_t
    {
        none,
        scheduled,
        deferred
    };
    expiry_t expiry = expiry_t::none;

    // The connection execution owner records facts and makes terminal decisions.
    bool try_terminate (stream_close_reason_t reason)
    {
        if (forced_reason) {
            return false;
        }
        forced_reason = reason;
        return true;
    }

    std::optional<stream_close_reason_t> forced () { return forced_reason; }

  private:
    static clock_t::time_point due_at (clock_t::time_point baseline,
                                       std::chrono::milliseconds timeout) noexcept
    {
        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds> (
          clock_t::time_point::max () - baseline);
        return timeout >= remaining ? clock_t::time_point::max () : baseline + timeout;
    }
};

// STREAM session §7. Only the reader advances the frame count and settles expiry.
template <typename Session> class session_expiry_queue_t
{
    using time_point = session_liveness_t::clock_t::time_point;
    static constexpr auto batch_size = dispatch_limits::receive_batch_messages;
    struct deadline_t
    {
        time_point due;
        std::weak_ptr<Session> session;

        bool operator< (const deadline_t &other) const noexcept { return due > other.due; }
    };
    struct entry_t
    {
        std::uint64_t expiry_frame_limit;
        time_point due;
        std::weak_ptr<Session> session;

        bool operator< (const entry_t &other) const noexcept
        {
            return expiry_frame_limit > other.expiry_frame_limit;
        }
    };

  public:
    bool empty () const noexcept { return _pending.empty (); }

    std::chrono::milliseconds poll_timeout (bool armed, time_point now) const noexcept
    {
        return armed && (!empty () || (!_upcoming.empty () && _upcoming.top ().due <= now))
                 ? std::chrono::milliseconds::zero ()
                 : std::chrono::milliseconds{-1};
    }

    void begin_turn () noexcept
    {
        _read = 0;
        _cut = time_point::min ();
    }

    // Observe due times before counting a frame, even if timer delivery is delayed.
    template <typename Visit> void advance (time_point now, Visit visit)
    {
        if (_upcoming.empty () || _upcoming.top ().due > now)
            return;
        _allowance.reset ();
        while (!_upcoming.empty () && _upcoming.top ().due <= now) {
            auto entry = _upcoming.top ();
            _upcoming.pop ();
            visit (entry.session, time_point::min ());
        }
    }

    bool record_frame (time_point received_at) noexcept
    {
        _received_at[_read++] = received_at;
        ++_frames_received;
        return !empty () && _pending.top ().expiry_frame_limit <= _frames_received;
    }

    template <typename Visit> void finish_turn (time_point cut, Visit visit)
    {
        _cut = cut;
        _allowance.reset ();
        // Entries from earlier turns all precede a new empty observation.
        // Process them before accepting new deadlines from timer notifications.
        while (!empty ()
               && (_pending.top ().expiry_frame_limit <= _frames_received
                   || _pending.top ().due <= cut)) {
            auto entry = _pending.top ();
            _pending.pop ();
            visit (entry.session, entry.due);
        }
    }

    template <typename Count>
    session_liveness_t::decision_t evaluate (const std::weak_ptr<Session> &session,
                                             session_liveness_t &state,
                                             const session_liveness_t::reader_t &reader,
                                             time_point now,
                                             Count active_session_count,
                                             std::optional<time_point> released = {})
    {
        using expiry_t = session_liveness_t::expiry_t;
        if (released)
            state.expiry = expiry_t::none;
        const auto due = state.expiry_due (reader);
        auto cut = _cut;

        if (released && *released == due)
            cut = std::max (cut, due);
        if (state.forced_reason || state.expiry != expiry_t::none || due <= cut
            || due == time_point::max ())
            return state.evaluate (now, reader, cut);
        if (due > now
            || (released && *released != time_point::min () && _cut != time_point::min ())) {
            _upcoming.push ({due, session});
            state.expiry = expiry_t::scheduled;
        } else {
            if (!_allowance)
                _allowance = std::max<std::uint64_t> (1, active_session_count ()) * batch_size;
            // A timer may join after the receive loop. Count only frames at or after due.
            const auto end = _received_at.begin () + _read;
            const auto received = end - std::lower_bound (_received_at.begin (), end, due);
            const auto limit = _frames_received - received + *_allowance;
            if (limit <= _frames_received)
                cut = due;
            else {
                _pending.push ({limit, due, session});
                state.expiry = expiry_t::deferred;
            }
        }
        return state.evaluate (now, reader, cut);
    }

  private:
    std::uint64_t _frames_received = 0;
    std::array<time_point, batch_size> _received_at;
    std::size_t _read = 0;
    time_point _cut = time_point::min ();
    std::optional<std::uint64_t> _allowance;
    std::priority_queue<deadline_t> _upcoming;
    std::priority_queue<entry_t> _pending;
};

}
