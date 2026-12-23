/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/client_server/client_server_dispatch_queue.hpp"

#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"

#include <string_view>
#include <utility>

namespace zlink::framework::runtime::client_server
{

void trace_record_admission (const dispatch_options_t &options,
                             const std::string &channel_name,
                             client_server_record_t &record)
{
    zlink::framework::detail::message_flow_tracer_t flow (options);
    if (!flow.enabled_for (message_flow_outcome_t::received)
        && !flow.enabled_for (message_flow_outcome_t::admitted))
        return;
    auto &header = record.header;
    auto scope = flow_context_t::enter (header.flow_id, header.flow_origin, flow.mode (),
                                        flow_origin_t::inbound, std::nullopt);
    if (!header.flow_id && flow_context_t::current ()) {
        header.flow_id = flow_context_t::current ()->flow_id;
        header.flow_origin = flow_context_t::current ()->origin;
    }
    for (const auto outcome :
         {message_flow_outcome_t::received, message_flow_outcome_t::admitted}) {
        if (flow.enabled_for (outcome)) {
            flow.trace (
              outcome, header.flow_id ? std::string_view (*header.flow_id) : std::string_view{},
              [&] {
                  message_flow_event_t event{outcome,
                                             dispatch_error_surface_t::channel,
                                             header.kind == messaging::message_kind_t::request
                                               ? dispatch_message_kind_t::request
                                               : dispatch_message_kind_t::send,
                                             header.message_name,
                                             channel_name,
                                             std::nullopt,
                                             header.correlation_id,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt,
                                             std::nullopt};
                  event.flow_id = header.flow_id;
                  event.flow_origin = header.flow_origin;
                  return event;
              });
        }
    }
}

struct client_server_dispatch_queue_t::state_t
{
    explicit state_t (utc_clock_t clock) :
        utc_clock (clock ? std::move (clock)
                         : utc_clock_t ([] { return std::chrono::system_clock::now (); }))
    {
    }

    const utc_clock_t utc_clock;
    mutable std::mutex mutex;
    std::condition_variable settled;
    std::deque<client_server_record_t> pending;
    dispatch_ref_t on_ready;
    reject_ref_t on_reject;
    bool closed = false;
    bool drain_scheduled = false;
    std::size_t receive_turns = 0;
    std::atomic<std::size_t> in_flight{0};
    std::atomic<std::size_t> drain_waiters{0};
};

client_server_dispatch_queue_t::active_guard_t::active_guard_t (
  std::shared_ptr<state_t> state) noexcept :
    _state (std::move (state))
{
}

client_server_dispatch_queue_t::active_guard_t::active_guard_t (active_guard_t &&other) noexcept :
    _state (std::exchange (other._state, nullptr))
{
}

client_server_dispatch_queue_t::active_guard_t &
client_server_dispatch_queue_t::active_guard_t::operator= (active_guard_t &&other) noexcept
{
    if (this != &other) {
        reset ();
        _state = std::exchange (other._state, nullptr);
    }
    return *this;
}

client_server_dispatch_queue_t::active_guard_t::~active_guard_t () noexcept
{
    reset ();
}

void client_server_dispatch_queue_t::active_guard_t::reset () noexcept
{
    if (auto state = std::exchange (_state, nullptr))
        finish_active (*state);
}

client_server_dispatch_queue_t::client_server_dispatch_queue_t (utc_clock_t utc_clock) :
    _state (std::make_shared<state_t> (std::move (utc_clock)))
{
}

void client_server_dispatch_queue_t::bind_dispatch (dispatch_callback_t on_ready,
                                                    reject_callback_t on_reject)
{
    dispatch_ref_t callback;
    if (on_ready)
        callback = std::make_shared<const dispatch_callback_t> (std::move (on_ready));
    reject_ref_t reject;
    if (on_reject)
        reject = std::make_shared<const reject_callback_t> (std::move (on_reject));
    std::lock_guard lock (_state->mutex);
    _state->on_ready = std::move (callback);
    _state->on_reject = std::move (reject);
    if (!_state->on_ready)
        _state->drain_scheduled = false;
}

void client_server_dispatch_queue_t::begin_receive_turn () noexcept
{
    std::lock_guard lock (_state->mutex);
    ++_state->receive_turns;
}

void client_server_dispatch_queue_t::end_receive_turn ()
{
    dispatch_ref_t notify;
    {
        std::lock_guard lock (_state->mutex);
        if (_state->receive_turns != 0)
            --_state->receive_turns;
        if (_state->receive_turns == 0) {
            notify = take_ready_locked ();
            if (_state->pending.empty () && _state->in_flight.load (std::memory_order_acquire) == 0)
                _state->settled.notify_all ();
        }
    }
    invoke_ready (notify);
}

bool client_server_dispatch_queue_t::try_enqueue (
  client_server_record_t &record, const std::function<void (client_server_record_t &)> &on_admitted)
{
    if (record.received_at == std::chrono::system_clock::time_point{})
        record.received_at = _state->utc_clock ();
    dispatch_ref_t notify;
    {
        std::lock_guard lock (_state->mutex);
        if (_state->closed)
            return false;
        record.permit.mark_queued ();
        if (on_admitted)
            on_admitted (record);
        _state->pending.push_back (std::move (record));
        notify = take_ready_locked ();
    }
    invoke_ready (notify);
    return true;
}

std::size_t client_server_dispatch_queue_t::try_enqueue_batch (
  std::vector<client_server_record_t> &records,
  const std::function<void (client_server_record_t &)> &on_admitted)
{
    if (records.empty ())
        return 0;
    for (auto &record : records) {
        if (record.received_at == std::chrono::system_clock::time_point{})
            record.received_at = _state->utc_clock ();
    }
    dispatch_ref_t notify;
    std::size_t count = 0;
    {
        std::lock_guard lock (_state->mutex);
        if (_state->closed)
            return 0;
        for (auto &record : records) {
            record.permit.mark_queued ();
            if (on_admitted)
                on_admitted (record);
            _state->pending.push_back (std::move (record));
            ++count;
        }
        notify = take_ready_locked ();
    }
    invoke_ready (notify);
    return count;
}

std::optional<client_server_dispatch_queue_t::active_record_t>
client_server_dispatch_queue_t::try_pop (bool entering_drain)
{
    std::optional<active_record_t> result;
    dispatch_ref_t notify;
    {
        std::lock_guard lock (_state->mutex);
        if (entering_drain)
            _state->drain_scheduled = false;
        if (_state->pending.empty ())
            return std::nullopt;
        client_server_record_t front = std::move (_state->pending.front ());
        _state->pending.pop_front ();
        _state->in_flight.fetch_add (1, std::memory_order_relaxed);
        result.emplace (active_record_t{std::move (front), active_guard_t (_state)});
        if (entering_drain)
            notify = take_ready_locked ();
    }
    invoke_ready (notify);
    return result;
}

std::optional<client_server_dispatch_queue_t::active_record_t>
client_server_dispatch_queue_t::try_pop_for_rejection () noexcept
{
    std::lock_guard lock (_state->mutex);
    _state->drain_scheduled = false;
    if (_state->pending.empty ())
        return std::nullopt;
    client_server_record_t front = std::move (_state->pending.front ());
    _state->pending.pop_front ();
    _state->in_flight.fetch_add (1, std::memory_order_relaxed);
    return active_record_t{std::move (front), active_guard_t (_state)};
}

void client_server_dispatch_queue_t::close () noexcept
{
    std::lock_guard lock (_state->mutex);
    _state->closed = true;
}

bool client_server_dispatch_queue_t::is_closed () const noexcept
{
    std::lock_guard lock (_state->mutex);
    return _state->closed;
}

std::size_t client_server_dispatch_queue_t::pending_count () const noexcept
{
    std::lock_guard lock (_state->mutex);
    return _state->pending.size ();
}

std::size_t client_server_dispatch_queue_t::in_flight_count () const noexcept
{
    return _state->in_flight.load (std::memory_order_acquire);
}

bool client_server_dispatch_queue_t::wait_until_drained (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    std::unique_lock lock (_state->mutex);
    _state->drain_waiters.fetch_add (1, std::memory_order_seq_cst);
    struct waiter_guard_t
    {
        std::atomic<std::size_t> &count;
        ~waiter_guard_t () noexcept { count.fetch_sub (1, std::memory_order_relaxed); }
    } guard{_state->drain_waiters};
    return _state->settled.wait_until (lock, deadline, [this] {
        return _state->pending.empty () && _state->in_flight.load (std::memory_order_seq_cst) == 0
               && _state->receive_turns == 0;
    });
}

void client_server_dispatch_queue_t::finish_active (state_t &state) noexcept
{
    const auto prev = state.in_flight.fetch_sub (1, std::memory_order_seq_cst);
    if (prev == 1 && state.drain_waiters.load (std::memory_order_seq_cst) != 0) {
        std::lock_guard lock (state.mutex);
        if (state.pending.empty () && state.in_flight.load (std::memory_order_relaxed) == 0
            && state.receive_turns == 0)
            state.settled.notify_all ();
    }
}

client_server_dispatch_queue_t::dispatch_ref_t
client_server_dispatch_queue_t::take_ready_locked () noexcept
{
    if (_state->pending.empty () || _state->receive_turns != 0 || _state->drain_scheduled
        || !_state->on_ready)
        return {};
    auto notify = _state->on_ready;
    _state->drain_scheduled = true;
    return notify;
}

void client_server_dispatch_queue_t::invoke_ready (const dispatch_ref_t &notify)
{
    if (!notify)
        return;
    bool scheduled = false;
    std::exception_ptr failure;
    try {
        scheduled = (*notify) ();
    }
    catch (...) {
        failure = std::current_exception ();
    }
    if (scheduled)
        return;
    reject_ref_t on_reject;
    {
        std::lock_guard lock (_state->mutex);
        _state->drain_scheduled = false;
        on_reject = _state->on_reject;
    }
    if (on_reject) {
        try {
            while (auto claimed = try_pop_for_rejection ())
                (*on_reject) (claimed->record);
        }
        catch (...) {
            if (!failure)
                failure = std::current_exception ();
        }
    }
    if (failure)
        std::rethrow_exception (failure);
}

} // namespace zlink::framework::runtime::client_server
