/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/locations/target_reservation.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/utils/uuid.hpp"

#include <zlink/framework/detail/deadline_scheduler.hpp>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <stdexcept>
#include <utility>

namespace zlink::framework::runtime
{
namespace
{

bool same_owner_token (const std::optional<location_owner_token_t> &left,
                       const location_owner_token_t &right) noexcept
{
    return left && left->owner_id == right.owner_id
           && left->lease_generation == right.lease_generation;
}

std::chrono::steady_clock::time_point default_now ()
{
    return std::chrono::steady_clock::now ();
}

task_t<void> default_delay (std::chrono::milliseconds duration, std::stop_token cancellation)
{
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    auto task = completion->task ();
    if (cancellation.stop_requested () || duration <= std::chrono::milliseconds::zero ()) {
        completion->complete (result_t<void>::success ());
        return task;
    }
    auto state = std::make_shared<detail::deadline_state_t> ();
    auto callback = std::make_shared<std::optional<std::stop_callback<std::function<void ()>>>> ();
    callback->emplace (cancellation, [state, completion] {
        state->cancelled.store (true, std::memory_order_release);
        detail::deadline_scheduler_t::instance ().wake ();
        completion->complete (result_t<void>::success ());
    });
    detail::deadline_scheduler_t::instance ().schedule (
      std::chrono::steady_clock::now () + duration, state, [completion, callback] {
          callback->reset ();
          completion->complete (result_t<void>::success ());
      });
    return task;
}

bool is_data_lost (const std::exception_ptr &failure) noexcept
{
    if (!failure)
        return false;
    try {
        std::rethrow_exception (failure);
    }
    catch (const framework_exception_t &error) {
        return error.kind () == framework_error_kind_t::data_lost;
    }
    catch (...) {
        return false;
    }
}

std::string exception_message (const std::exception_ptr &failure)
{
    if (!failure)
        return {};
    try {
        std::rethrow_exception (failure);
    }
    catch (const std::exception &error) {
        return error.what ();
    }
    catch (...) {
        return "unknown error";
    }
}

bool matches_own_creating (const authority_snapshot_t &candidate,
                           const authority_snapshot_t &reservation,
                           const std::string &reservation_id) noexcept
{
    return candidate.allocation.state == placement_allocation_state_t::reserved
           && candidate.object_generation == reservation.object_generation
           && candidate.authority_owner_generation == reservation.authority_owner_generation
           && candidate.owner.owner_id == reservation.owner.owner_id
           && candidate.owner.lease_generation == reservation.owner.lease_generation
           && candidate.pending_creation
           && candidate.pending_creation->reservation_id == reservation_id;
}

bool creation_expired (const target_reserve_context_t &context,
                       const std::function<std::chrono::steady_clock::time_point ()> &now)
{
    return context.cancellation.stop_requested () || now () >= context.deadline;
}

framework_error_kind_t interruption_kind (const target_reserve_context_t &context) noexcept
{
    return context.cancellation.stop_requested () ? framework_error_kind_t::shutting_down
                                                  : framework_error_kind_t::deadline_exceeded;
}

bool is_live (const target_reservation_ops_t &ops) noexcept
{
    if (!ops.owns_live)
        return true;
    try {
        return ops.owns_live ();
    }
    catch (...) {
        return false;
    }
}

struct observed_state_t
{
    authority_read_result_t authority;
    std::optional<creation_terminal_record_t> terminal;
};

// Location Runtime §7: ALWAYS read authority FIRST, THEN creation terminal.
task_t<observed_state_t>
read_authority_then_terminal (target_reservation_ops_t ops,
                              authority_key_t authority_key,
                              std::optional<creation_operation_identity_t> operation)
{
    auto authority = co_await ops.read_authority (authority_key);
    std::optional<creation_terminal_record_t> terminal;
    if (operation && ops.read_creation_terminal && is_live (ops))
        terminal = co_await ops.read_creation_terminal (*operation);
    co_return observed_state_t{std::move (authority), std::move (terminal)};
}

// A deadline or lease notification can finish the caller while the operation
// is suspended. Keep both the coroutine lambda and its arguments until it returns.
template <class Fn, class... Args>
auto invoke_owned (Fn fn, Args... args) -> decltype (fn (args...))
{
    co_return co_await fn (args...);
}

struct lease_lost_signal_t
{
    std::atomic_bool lost{false};
    std::stop_source stop;
    std::shared_ptr<task_completion_source_t<void>> wake =
      std::make_shared<task_completion_source_t<void>> ();
    std::mutex unsubscribe_mutex;
    std::function<void ()> unsubscribe;

    ~lease_lost_signal_t () { reset (); }

    void reset () noexcept
    {
        std::function<void ()> fn;
        {
            std::lock_guard lock (unsubscribe_mutex);
            fn = std::exchange (unsubscribe, {});
        }
        if (fn) {
            try {
                fn ();
            }
            catch (...) {
            }
        }
    }

    void check_and_trip (const target_reservation_ops_t &ops)
    {
        if (!is_live (ops))
            trip ();
    }

    void trip () noexcept
    {
        if (!lost.exchange (true, std::memory_order_acq_rel)) {
            stop.request_stop ();
            wake->complete (result_t<void>::success ());
        }
    }
};

std::shared_ptr<lease_lost_signal_t> make_lease_lost_signal (const target_reservation_ops_t &ops)
{
    auto signal = std::make_shared<lease_lost_signal_t> ();
    if (ops.on_owner_lease_ended) {
        std::weak_ptr<lease_lost_signal_t> weak_signal = signal;
        auto unsub = ops.on_owner_lease_ended (
          [weak_signal = std::move (weak_signal), owns_live = ops.owns_live] {
              const auto active = weak_signal.lock ();
              if (!active)
                  return;
              if (!owns_live || !owns_live ())
                  active->trip ();
          });
        std::lock_guard lock (signal->unsubscribe_mutex);
        signal->unsubscribe = std::move (unsub);
    }
    signal->check_and_trip (ops);
    return signal;
}

template <typename T>
task_t<std::optional<result_t<T>>>
race_with_lease_lost (task_t<T> pending, std::shared_ptr<lease_lost_signal_t> signal)
{
    if (signal->lost.load (std::memory_order_acquire))
        co_return std::nullopt;
    auto completion = std::make_shared<task_completion_source_t<std::optional<result_t<T>>>> ();
    auto output = completion->task ();
    detail::observe_task_completion (pending, [completion] (const result_t<T> &result) {
        completion->complete (
          result_t<std::optional<result_t<T>>>::success (std::make_optional (result)));
    });
    auto wake_task = signal->wake->task ();
    detail::observe_task_completion (wake_task, [completion] (const result_t<void> &) {
        completion->complete (result_t<std::optional<result_t<T>>>::success (std::nullopt));
    });
    co_return co_await output;
}

} // namespace

std::chrono::milliseconds next_creation_retry_delay (std::chrono::milliseconds current) noexcept
{
    const auto clamped = std::max (kCreationRetryInitialDelay, current);
    return std::min (kCreationRetryMaxDelay, clamped * 2);
}

bool is_indeterminate_creation_error (const std::exception_ptr &failure) noexcept
{
    if (!failure)
        return false;
    try {
        std::rethrow_exception (failure);
    }
    catch (const std::invalid_argument &) {
        return false;
    }
    catch (const std::out_of_range &) {
        return false;
    }
    catch (const framework_exception_t &error) {
        return error.kind () != framework_error_kind_t::data_lost
               && error.kind () != framework_error_kind_t::type_mismatch
               && error.kind () != framework_error_kind_t::invalid_operation
               && error.kind () != framework_error_kind_t::protocol_error;
    }
    catch (...) {
        return true;
    }
}

target_outcome_unconfirmed_exception_t::target_outcome_unconfirmed_exception_t () :
    framework_exception_t (
      framework_error_kind_t::unavailable,
      "Target owner lease or lifecycle ended before creation outcome was confirmed")
{
}

unconfirmed_reservation_tracker_t::write_handle_t::write_handle_t (
  std::function<void (bool)> finish) :
    _settled (std::make_shared<std::atomic_bool> (false)), _finish (std::move (finish))
{
}

void unconfirmed_reservation_tracker_t::write_handle_t::answered ()
{
    if (_finish && !_settled->exchange (true, std::memory_order_acq_rel))
        _finish (false);
}

void unconfirmed_reservation_tracker_t::write_handle_t::unanswered ()
{
    if (_finish && !_settled->exchange (true, std::memory_order_acq_rel))
        _finish (true);
}

unconfirmed_reservation_tracker_t::handle_t::handle_t (
  std::weak_ptr<unconfirmed_reservation_tracker_t> tracker, std::shared_ptr<entry_t> entry) :
    _tracker (std::move (tracker)), _entry (std::move (entry))
{
}

std::optional<unconfirmed_reservation_tracker_t::write_handle_t>
unconfirmed_reservation_tracker_t::handle_t::write_submitted ()
{
    const auto tracker = _tracker.lock ();
    if (!tracker || !_entry)
        return std::nullopt;
    std::lock_guard lock (tracker->_mutex);
    if (_entry->state != state_t::processing)
        return std::nullopt;
    ++_entry->in_flight_writes;
    tracker->_entries[_entry->reservation_id] = _entry;
    return write_handle_t{[weak = _tracker, entry = _entry] (bool unanswered) {
        const auto owner = weak.lock ();
        if (!owner)
            return;
        std::lock_guard inner_lock (owner->_mutex);
        if (entry->in_flight_writes > 0)
            --entry->in_flight_writes;
        if (unanswered)
            ++entry->unanswered_writes;
        if (entry->processing_ended && entry->in_flight_writes == 0)
            owner->resolve_or_await_cleanup_locked (entry);
    }};
}

bool unconfirmed_reservation_tracker_t::handle_t::try_continue ()
{
    const auto tracker = _tracker.lock ();
    if (!tracker || !_entry)
        return true;
    std::lock_guard lock (tracker->_mutex);
    if (_entry->state != state_t::processing)
        return false;
    // The handle still owns the reservation until creation or its cleanup finishes.
    _entry->state = state_t::continued;
    if (_entry->in_flight_writes == 0 && _entry->unanswered_writes == 0)
        tracker->_entries.erase (_entry->reservation_id);
    return true;
}

void unconfirmed_reservation_tracker_t::handle_t::mark_creation_finished ()
{
    const auto tracker = _tracker.lock ();
    if (!tracker || !_entry)
        return;
    std::lock_guard lock (tracker->_mutex);
    _entry->state = state_t::resolved;
    tracker->_entries.erase (_entry->reservation_id);
}

void unconfirmed_reservation_tracker_t::handle_t::finish_processing ()
{
    const auto tracker = _tracker.lock ();
    if (!tracker || !_entry)
        return;
    std::lock_guard lock (tracker->_mutex);
    _entry->processing_ended = true;
    if (_entry->in_flight_writes == 0)
        tracker->resolve_or_await_cleanup_locked (_entry);
}

void unconfirmed_reservation_tracker_t::handle_t::finish_unconfirmed_cleanup ()
{
    const auto tracker = _tracker.lock ();
    if (!tracker || !_entry)
        return;
    std::lock_guard lock (tracker->_mutex);
    _entry->processing_ended = true;
    ++_entry->unanswered_writes;
    tracker->_entries[_entry->reservation_id] = _entry;
    if (_entry->in_flight_writes == 0)
        tracker->resolve_or_await_cleanup_locked (_entry);
}

std::shared_ptr<unconfirmed_reservation_tracker_t> unconfirmed_reservation_tracker_t::create ()
{
    return std::make_shared<unconfirmed_reservation_tracker_t> ();
}

unconfirmed_reservation_tracker_t::handle_t
unconfirmed_reservation_tracker_t::track (object_creation_key_t key,
                                          authority_key_t authority_key,
                                          std::string reservation_id,
                                          location_owner_token_t owner)
{
    auto entry = std::make_shared<entry_t> ();
    entry->key = std::move (key);
    entry->authority_key = std::move (authority_key);
    entry->reservation_id = std::move (reservation_id);
    entry->owner = std::move (owner);
    return handle_t (weak_from_this (), std::move (entry));
}

void unconfirmed_reservation_tracker_t::finish_reservation (const std::string &reservation_id)
{
    std::lock_guard lock (_mutex);
    const auto found = _entries.find (reservation_id);
    if (found == _entries.end ())
        return;
    found->second->state = state_t::resolved;
    _entries.erase (found);
}

std::size_t unconfirmed_reservation_tracker_t::size () const
{
    std::lock_guard lock (_mutex);
    return _entries.size ();
}

void unconfirmed_reservation_tracker_t::resolve_or_await_cleanup_locked (
  const std::shared_ptr<entry_t> &entry)
{
    if (entry->state == state_t::cleaning || entry->state == state_t::resolved)
        return;
    if (entry->unanswered_writes > 0) {
        entry->state = state_t::awaiting_cleanup;
    } else {
        entry->state = state_t::resolved;
        _entries.erase (entry->reservation_id);
    }
}

bool unconfirmed_reservation_tracker_t::try_begin_cleanup_locked (
  const std::shared_ptr<entry_t> &entry, const std::optional<location_owner_token_t> &current_owner)
{
    if (entry->in_flight_writes > 0)
        return false;
    // A continued reservation can need another cleanup even after every write was answered.
    if (entry->state == state_t::awaiting_cleanup
        || (entry->state == state_t::continued
            && !same_owner_token (current_owner, entry->owner))) {
        entry->state = state_t::cleaning;
        return true;
    }
    return false;
}

void unconfirmed_reservation_tracker_t::end_cleanup_locked (const std::shared_ptr<entry_t> &entry,
                                                            bool resolved)
{
    if (entry->state != state_t::cleaning)
        return;
    if (resolved) {
        entry->state = state_t::resolved;
        _entries.erase (entry->reservation_id);
    } else {
        entry->state = state_t::awaiting_cleanup;
    }
}

task_t<void> unconfirmed_reservation_tracker_t::settle_on_renewal (
  cleanup_discarded_reservation_fn cleanup,
  std::function<std::optional<location_owner_token_t> ()> owner)
{
    const auto keepalive = shared_from_this ();
    if (!cleanup)
        co_return;
    co_await settle_on_renewal_checked (
      [cleanup = std::move (cleanup)] (const discarded_reservation_t &item) -> task_t<bool> {
          co_await cleanup (item);
          co_return true;
      },
      std::move (owner));
}

task_t<void> unconfirmed_reservation_tracker_t::settle_on_renewal_checked (
  cleanup_discarded_reservation_bool_fn cleanup,
  std::function<std::optional<location_owner_token_t> ()> owner)
{
    const auto keepalive = shared_from_this ();
    if (!cleanup)
        co_return;
    std::vector<std::shared_ptr<entry_t>> snapshot;
    {
        std::lock_guard lock (_mutex);
        if (_entries.empty () || _settling)
            co_return;
        _settling = true;
        snapshot.reserve (_entries.size ());
        for (const auto &[id, entry] : _entries)
            snapshot.push_back (entry);
    }
    struct reset_guard_t
    {
        unconfirmed_reservation_tracker_t *self;
        ~reset_guard_t ()
        {
            std::lock_guard lock (self->_mutex);
            self->_settling = false;
        }
    } guard{this};

    std::exception_ptr first_data_lost;
    std::exception_ptr first_other;
    for (const auto &entry : snapshot) {
        const auto current_owner = owner ? owner () : std::optional<location_owner_token_t>{};
        {
            std::lock_guard lock (_mutex);
            if (!try_begin_cleanup_locked (entry, current_owner))
                continue;
        }
        bool resolved = false;
        if (current_owner) {
            discarded_reservation_t item;
            item.key = entry->key;
            item.authority_key = entry->authority_key;
            item.reservation_id = entry->reservation_id;
            item.owner = entry->owner;
            item.stored = false;
            const auto result = co_await await_result (cleanup (item));
            if (result) {
                resolved = result.value ();
            } else if (is_data_lost (result.exception ())) {
                if (!first_data_lost)
                    first_data_lost = result.exception ();
            } else if (!first_other) {
                first_other = result.exception ();
            }
        }
        {
            std::lock_guard lock (_mutex);
            end_cleanup_locked (entry, resolved);
        }
    }
    if (first_other)
        std::rethrow_exception (first_other);
    if (first_data_lost)
        std::rethrow_exception (first_data_lost);
}

task_t<bool>
abort_reservation_without_terminal (target_reservation_ops_t ops,
                                    unconfirmed_reservation_tracker_t::handle_t tracked,
                                    object_creation_key_t key,
                                    object_reservation_fence_t fence)
{
    if (!ops.abort || !is_live (ops)) {
        tracked.finish_unconfirmed_cleanup ();
        co_return false;
    }
    const auto aborted = co_await await_result (
      invoke_owned (std::move (ops.abort), object_abort_request_t{std::move (key), fence}));
    if (aborted) {
        const auto &result = aborted.value ();
        if (std::holds_alternative<object_aborted_t> (result)
            || std::holds_alternative<object_already_aborted_t> (result)) {
            tracked.mark_creation_finished ();
            co_return true;
        }
        if (const auto *conflict = std::get_if<object_abort_conflict_t> (&result)) {
            const auto *current = std::get_if<authority_snapshot_t> (&conflict->current);
            if (!current || !current->pending_creation
                || current->pending_creation->reservation_id != fence.reservation_id) {
                // A previous Reserve with no answer may still arrive after this read (§7.1).
                tracked.finish_processing ();
                co_return true;
            }
        }
    }
    // Stale supplies no snapshot to rule out a late Reserve.
    tracked.finish_unconfirmed_cleanup ();
    co_return false;
}

task_t<result_t<std::optional<creation_terminal_record_t>>>
confirm_remote_abort (target_reservation_ops_t ops,
                      unconfirmed_reservation_tracker_t::handle_t tracked,
                      object_creation_key_t key,
                      object_reservation_fence_t fence,
                      creation_operation_identity_t operation,
                      std::chrono::steady_clock::time_point deadline)
{
    if (!ops.cleanup_discarded_reservation || !ops.read_creation_terminal
        || std::chrono::steady_clock::now () >= deadline)
        co_return result_t<std::optional<creation_terminal_record_t>>::failure (
          framework_error_kind_t::unavailable, "Reservation cleanup unavailable");
    const auto authority = key.kind == placement_object_kind_t::actor
                             ? actor_authority_key (key.global_id)
                             : spot_authority_key (key.global_id);
    auto removed = std::make_shared<task_completion_source_t<void>> ();
    // Registration transfers responsibility. Only the Store can confirm removal (§7).
    auto submitted = co_await observe_until (
      invoke_owned (ops.cleanup_discarded_reservation,
                    discarded_reservation_t{key, authority, fence.reservation_id,
                                            fence.target.owner, true, removed}),
      deadline);
    if (submitted) {
        tracked.mark_creation_finished ();
        auto confirmed = co_await observe_until (removed->task (), deadline);
        if (confirmed && ops.target_owner) {
            // §7: removal may be confirmed under a new lease. Fence the final read itself.
            const auto before = ops.target_owner ();
            if (before) {
                auto terminal = co_await observe_until (
                  invoke_owned (ops.read_creation_terminal, operation), deadline);
                if (same_owner_token (ops.target_owner (), *before))
                    co_return terminal;
            }
        }
    }
    co_return result_t<std::optional<creation_terminal_record_t>>::failure (
      framework_error_kind_t::unavailable, "Reservation removal unconfirmed");
}

void finish_late_reserve (const target_reservation_ops_t &ops,
                          unconfirmed_reservation_tracker_t::handle_t tracked,
                          const object_creation_key_t &key,
                          unconfirmed_reservation_tracker_t::write_handle_t write,
                          const result_t<target_reserve_result_t> &late)
{
    if (!late) {
        bool definite_no_write = false;
        try {
            std::rethrow_exception (late.exception ());
        }
        catch (const target_definite_reserve_failure_exception_t &) {
            definite_no_write = true;
        }
        catch (...) {
            definite_no_write = !is_indeterminate_creation_error (late.exception ());
        }
        if (definite_no_write)
            write.answered ();
        else
            write.unanswered ();
        tracked.finish_processing ();
        return;
    }
    write.answered ();
    if (const auto *reserved = std::get_if<object_reserved_t> (&late.value ())) {
        auto abort_task =
          abort_reservation_without_terminal (ops, std::move (tracked), key, reserved->fence);
        detail::observe_task_completion (abort_task, [] (const result_t<bool> &) {});
        return;
    }
    tracked.finish_processing ();
}

task_t<target_reserve_outcome_t>
abort_and_throw_reserve (const target_reservation_ops_t &ops,
                         unconfirmed_reservation_tracker_t::handle_t tracked,
                         object_creation_key_t key,
                         std::string reservation_id,
                         const authority_snapshot_t &snapshot,
                         framework_error_kind_t kind,
                         std::string message)
{
    object_reservation_fence_t fence;
    fence.reservation_id = std::move (reservation_id);
    fence.expected_store_version = snapshot.store_version;
    fence.object_generation = snapshot.object_generation;
    fence.authority_owner_generation = snapshot.authority_owner_generation;
    fence.target = snapshot.allocation.target;
    fence.capacity_bundle = snapshot.allocation.capacity_bundle;
    const bool confirmed = co_await abort_reservation_without_terminal (
      ops, std::move (tracked), std::move (key), std::move (fence));
    if (!confirmed && !is_live (ops))
        throw target_outcome_unconfirmed_exception_t ();
    throw framework_exception_t (kind, std::move (message));
}

task_t<target_reserve_outcome_t> reserve_target_creation (target_reserve_context_t context)
{
    const auto now = context.ops.now ? context.ops.now : default_now;
    const auto delay = context.ops.delay ? context.ops.delay : default_delay;
    const auto reservation_id =
      context.ops.new_reservation_id ? context.ops.new_reservation_id () : detail::new_uuid_v4 ();
    const auto authority_key = context.request.key.kind == placement_object_kind_t::actor
                                 ? actor_authority_key (context.request.key.global_id)
                                 : spot_authority_key (context.request.key.global_id);
    if (context.operation && !context.request.operation)
        context.request.operation = context.operation;
    auto tracker = context.tracker ? context.tracker : unconfirmed_reservation_tracker_t::create ();
    auto tracked = tracker->track (context.request.key, authority_key, reservation_id,
                                   context.request.target.owner);
    const auto require_live_outcome = [&] {
        if (!is_live (context.ops)) {
            tracked.finish_processing ();
            throw target_outcome_unconfirmed_exception_t ();
        }
    };

    auto retry_delay = kCreationRetryInitialDelay;
    for (;;) {
        if (creation_expired (context, now)) {
            tracked.finish_processing ();
            throw framework_exception_t (interruption_kind (context),
                                         "Creation exceeded its end-to-end deadline");
        }
        if (!is_live (context.ops)) {
            tracked.finish_processing ();
            throw framework_exception_t (
              framework_error_kind_t::unavailable,
              "Owner lease or target lifecycle ended before reservation");
        }
        auto write = tracked.write_submitted ();
        if (!write)
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Reservation cleanup has already started");

        auto pending_attempt =
          await_result (invoke_owned (context.ops.reserve, context.request, reservation_id));
        const auto observed_attempt = co_await observe_until (
          std::move (pending_attempt), context.deadline, context.cancellation, now,
          [ops = context.ops, tracked, key = context.request.key,
           write_handle = *write] (const result_t<target_reserve_result_t> &late) {
              finish_late_reserve (ops, tracked, key, write_handle, late);
          });
        if (!observed_attempt) {
            throw framework_exception_t (observed_attempt.error_kind (),
                                         "Creation exceeded its end-to-end deadline");
        }
        const auto &attempt = observed_attempt.value ();
        if (attempt) {
            write->answered ();
            const auto &res = attempt.value ();
            if (const auto *reserved = std::get_if<object_reserved_t> (&res)) {
                if (creation_expired (context, now)) {
                    co_return co_await abort_and_throw_reserve (
                      context.ops, tracked, context.request.key, reservation_id, reserved->creating,
                      interruption_kind (context), "Creation exceeded its end-to-end deadline");
                }
                if (!is_live (context.ops)) {
                    co_return co_await abort_and_throw_reserve (
                      context.ops, tracked, context.request.key, reservation_id, reserved->creating,
                      framework_error_kind_t::unavailable,
                      "Owner lease or target lifecycle changed after reservation");
                }
                if (!tracked.try_continue ()) {
                    co_return co_await abort_and_throw_reserve (
                      context.ops, tracked, context.request.key, reservation_id, reserved->creating,
                      framework_error_kind_t::unavailable,
                      "Reservation cleanup has already started");
                }
                co_return target_reserve_outcome_t{res, tracked, false};
            }
            if (std::holds_alternative<target_reserve_already_completed_t> (res))
                require_live_outcome ();
            if (!std::holds_alternative<object_reserve_conflict_t> (res)
                || creation_expired (context, now)) {
                tracked.finish_processing ();
                co_return target_reserve_outcome_t{res, tracked, false};
            }
        } else {
            std::exception_ptr definite_cause;
            try {
                std::rethrow_exception (attempt.exception ());
            }
            catch (const target_definite_reserve_failure_exception_t &wrapped) {
                definite_cause = wrapped.cause ();
            }
            catch (...) {
            }
            if (definite_cause) {
                write->answered ();
                tracked.finish_processing ();
                std::rethrow_exception (definite_cause);
            }
            if (!is_indeterminate_creation_error (attempt.exception ())) {
                write->answered ();
                tracked.finish_processing ();
                std::rethrow_exception (attempt.exception ());
            }
            write->unanswered ();
            if (creation_expired (context, now)) {
                tracked.finish_processing ();
                throw framework_exception_t (interruption_kind (context),
                                             "Creation exceeded its end-to-end deadline");
            }
        }

        // Location Runtime §7: read authority FIRST, THEN creation terminal.
        const auto observed = co_await await_result (
          read_authority_then_terminal (context.ops, authority_key, context.operation));
        require_live_outcome ();
        if (!observed) {
            tracked.finish_processing ();
            if (creation_expired (context, now))
                throw framework_exception_t (interruption_kind (context),
                                             "Creation exceeded its end-to-end deadline");
            std::rethrow_exception (observed.exception ());
        }
        if (observed.value ().terminal) {
            tracked.finish_processing ();
            co_return target_reserve_outcome_t{
              target_reserve_already_completed_t{*observed.value ().terminal}, tracked, false};
        }
        const auto *snapshot = std::get_if<authority_snapshot_t> (&observed.value ().authority);
        if (!snapshot) {
            if (attempt) {
                // Confirmed Conflict with Missing authority (e.g. lease ended or descriptor
                // not Serving): return original conflict without retrying.
                tracked.finish_processing ();
                co_return target_reserve_outcome_t{attempt.value (), tracked, false};
            }
            if (creation_expired (context, now)) {
                tracked.finish_processing ();
                throw framework_exception_t (interruption_kind (context),
                                             "Creation exceeded its end-to-end deadline");
            }
            const auto remaining =
              std::chrono::duration_cast<std::chrono::milliseconds> (context.deadline - now ());
            if (remaining <= std::chrono::milliseconds::zero ()) {
                tracked.finish_processing ();
                throw framework_exception_t (interruption_kind (context),
                                             "Creation exceeded its end-to-end deadline");
            }
            co_await delay (std::min (retry_delay, remaining), context.cancellation);
            retry_delay = next_creation_retry_delay (retry_delay);
            continue;
        }
        if (snapshot->pending_creation
            && snapshot->pending_creation->reservation_id == reservation_id) {
            const bool owner_matches =
              snapshot->owner.owner_id == context.request.target.owner.owner_id
              && snapshot->owner.lease_generation == context.request.target.owner.lease_generation
              && is_live (context.ops);
            if (!creation_expired (context, now) && owner_matches && tracked.try_continue ()) {
                object_reservation_fence_t fence;
                fence.reservation_id = reservation_id;
                fence.expected_store_version = snapshot->store_version;
                fence.object_generation = snapshot->object_generation;
                fence.authority_owner_generation = snapshot->authority_owner_generation;
                fence.target = snapshot->allocation.target;
                fence.capacity_bundle = snapshot->allocation.capacity_bundle;
                co_return target_reserve_outcome_t{object_reserved_t{std::move (fence), *snapshot},
                                                   tracked, false};
            }
            co_return co_await abort_and_throw_reserve (
              context.ops, tracked, context.request.key, reservation_id, *snapshot,
              creation_expired (context, now) ? interruption_kind (context)
                                              : framework_error_kind_t::unavailable,
              creation_expired (context, now)
                ? "Creation exceeded its end-to-end deadline"
                : "Owner lease or target lifecycle changed after reservation");
        }
        // Another reservation or owner holds the authority; unanswered writes stay tracked.
        tracked.finish_processing ();
        if (snapshot->allocation.object_kind != context.request.key.kind
            || snapshot->allocation.stable_type != context.request.intent.stable_type)
            co_return target_reserve_outcome_t{object_type_mismatch_t{*snapshot}, tracked, false};
        if (snapshot->allocation.state == placement_allocation_state_t::active)
            co_return target_reserve_outcome_t{object_already_exists_t{*snapshot}, tracked, false};
        co_return target_reserve_outcome_t{object_reserve_conflict_t{*snapshot}, tracked, false};
    }
}

bool matches_own_created_terminal (const target_settle_result_t &settled,
                                   const creation_operation_identity_t &operation,
                                   const std::vector<std::byte> &created_envelope,
                                   placement_object_kind_t kind,
                                   const object_reservation_fence_t &fence) noexcept
{
    if (!settled.terminal || !settled.authority)
        return false;
    const auto &stored = *settled.terminal;
    const auto *snapshot = std::get_if<authority_snapshot_t> (&*settled.authority);
    // The batch can commit between the two reads. Only the exact Creating
    // reservation or its Ready generation can own the submitted Created result.
    return stored.operation.operation_id == operation.operation_id
           && stored.operation.source_node_rid.value () == operation.source_node_rid.value ()
           && stored.operation.source_node_generation == operation.source_node_generation
           && stored.terminal_envelope == created_envelope && snapshot
           && snapshot->allocation.object_kind == kind
           && (snapshot->allocation.state == placement_allocation_state_t::active
               || (snapshot->allocation.state == placement_allocation_state_t::reserved
                   && snapshot->pending_creation
                   && snapshot->pending_creation->reservation_id == fence.reservation_id
                   && snapshot->store_version == fence.expected_store_version))
           && same_owner_token (snapshot->allocation.target.owner, fence.target.owner)
           && snapshot->object_generation == fence.object_generation
           && snapshot->authority_owner_generation == fence.authority_owner_generation
           && snapshot->owner.owner_id == fence.target.owner.owner_id
           && snapshot->owner.lease_generation == fence.target.owner.lease_generation
           && snapshot->allocation.target.mesh_name == fence.target.mesh_name
           && snapshot->allocation.target.node_rid.value () == fence.target.node_rid.value ()
           && snapshot->allocation.target.node_lifecycle_generation
                == fence.target.node_lifecycle_generation;
}

template <typename Matches>
static task_t<target_settle_result_t> settle_owned_creation (target_settle_context_t context,
                                                             Matches still_owned)
{
    const auto delay = context.ops.delay ? context.ops.delay : default_delay;
    if (!is_live (context.ops))
        co_return target_settle_result_t{settle_outcome_t::lease_ended, std::nullopt, std::nullopt};
    auto lease_lost = make_lease_lost_signal (context.ops);
    struct lease_lost_guard_t
    {
        std::shared_ptr<lease_lost_signal_t> signal;
        ~lease_lost_guard_t ()
        {
            if (signal)
                signal->reset ();
        }
    } lease_lost_guard{lease_lost};
    if (lease_lost->lost.load (std::memory_order_acquire))
        co_return target_settle_result_t{settle_outcome_t::lease_ended, std::nullopt, std::nullopt};

    auto current = context.initial_authority;
    auto retry_delay = kCreationRetryInitialDelay;
    for (;;) {
        const auto submit_race =
          co_await race_with_lease_lost (invoke_owned (context.submit, current), lease_lost);
        if (!submit_race || !is_live (context.ops)
            || lease_lost->lost.load (std::memory_order_acquire))
            co_return target_settle_result_t{settle_outcome_t::lease_ended, std::nullopt,
                                             std::nullopt};
        const auto &submitted = *submit_race;
        if (submitted) {
            if (submitted.value ()) {
                co_return target_settle_result_t{settle_outcome_t::applied, std::nullopt,
                                                 std::nullopt};
            }
        } else if (!is_indeterminate_creation_error (submitted.exception ())) {
            std::rethrow_exception (submitted.exception ());
        }

        // Conflict, lost answer, or indeterminate failure: recover WITHOUT deadline (§7).
        for (;;) {
            if (!is_live (context.ops) || lease_lost->lost.load (std::memory_order_acquire))
                co_return target_settle_result_t{settle_outcome_t::lease_ended, std::nullopt,
                                                 std::nullopt};
            const auto observed_race = co_await race_with_lease_lost (
              read_authority_then_terminal (context.ops, context.authority_key, context.operation),
              lease_lost);
            if (!observed_race)
                co_return target_settle_result_t{settle_outcome_t::lease_ended, std::nullopt,
                                                 std::nullopt};
            // §7: A readback that finishes after owner lease or lifecycle ended sends NO reply.
            if (!is_live (context.ops) || lease_lost->lost.load (std::memory_order_acquire))
                co_return target_settle_result_t{settle_outcome_t::lease_ended, std::nullopt,
                                                 std::nullopt};
            const auto &observed = *observed_race;
            if (!observed) {
                if (!is_indeterminate_creation_error (observed.exception ()))
                    std::rethrow_exception (observed.exception ());
                (void) co_await race_with_lease_lost (
                  invoke_owned (delay, retry_delay, lease_lost->stop.get_token ()), lease_lost);
                retry_delay = next_creation_retry_delay (retry_delay);
                continue;
            }
            if (observed.value ().terminal) {
                co_return target_settle_result_t{settle_outcome_t::terminal_found,
                                                 *observed.value ().terminal,
                                                 observed.value ().authority};
            }
            const auto *snapshot = std::get_if<authority_snapshot_t> (&observed.value ().authority);
            if (!snapshot || !still_owned (*snapshot, context)) {
                co_return target_settle_result_t{settle_outcome_t::reservation_ended, std::nullopt,
                                                 observed.value ().authority};
            }
            current = *snapshot;
            (void) co_await race_with_lease_lost (
              invoke_owned (delay, retry_delay, lease_lost->stop.get_token ()), lease_lost);
            retry_delay = next_creation_retry_delay (retry_delay);
            if (!is_live (context.ops) || lease_lost->lost.load (std::memory_order_acquire))
                co_return target_settle_result_t{settle_outcome_t::lease_ended, std::nullopt,
                                                 std::nullopt};
            break;
        }
    }
}


task_t<target_settle_result_t> settle_target_creation (target_settle_context_t context)
{
    return settle_owned_creation (std::move (context), [] (const authority_snapshot_t &snapshot,
                                                           const target_settle_context_t &context) {
        return matches_own_creating (snapshot, context.initial_authority, context.reservation_id);
    });
}

task_t<void> release_uncommitted_spot (std::shared_ptr<location_repository_t> store,
                                       target_reservation_ops_t ops,
                                       authority_key_t key,
                                       authority_snapshot_t ready)
{
    // The Created terminal survives withdrawal. Recover a lost delete answer from
    // the authority alone and retry only while our exact version is still present.
    auto erase = [store, key] (const authority_snapshot_t &current) -> task_t<bool> {
        const auto result = co_await store->compare_exchange_authority (key, current.store_version,
                                                                        authority_delete_t{});
        if (std::holds_alternative<authority_conflict_t> (result))
            co_return false;
        if (!std::holds_alternative<authority_deleted_t> (result))
            throw framework_exception_t (framework_error_kind_t::unavailable,
                                         "Spot authority release failed");
        co_return true;
    };
    target_settle_context_t context{std::move (ops), std::move (key),  std::move (ready), {},
                                    std::nullopt,    std::move (erase)};
    (void) co_await settle_owned_creation (
      std::move (context),
      [] (const authority_snapshot_t &current, const target_settle_context_t &initial) {
          return initial.initial_authority.store_version == current.store_version
                 && initial.initial_authority.same_incarnation (current);
      });
}

task_t<stored_terminal_read_result_t>
read_stored_creation_terminal_once (stored_terminal_read_context_t context)
{
    const auto now = context.now ? context.now : default_now;
    const auto delay = context.delay ? context.delay : default_delay;
    if (context.caller_cancellation.stop_requested ())
        co_return stored_terminal_read_result_t{stored_terminal_status_t::cancelled, std::nullopt,
                                                "Creation was cancelled"};
    if (now () >= context.caller_deadline)
        co_return stored_terminal_read_result_t{stored_terminal_status_t::deadline_exceeded,
                                                std::nullopt,
                                                "Creation deadline elapsed before terminal lookup"};
    if (context.renew_timeout <= std::chrono::milliseconds::zero ()
        || !context.read_creation_terminal)
        co_return stored_terminal_read_result_t{stored_terminal_status_t::unreachable, std::nullopt,
                                                "Stored terminal lookup is unavailable"};

    enum class winner_t
    {
        read_done,
        renew_timeout,
        deadline_exceeded,
        cancelled
    };
    struct outcome_t
    {
        winner_t winner;
        result_t<std::optional<creation_terminal_record_t>> read_result =
          result_t<std::optional<creation_terminal_record_t>>::success (std::nullopt);
    };

    auto completion = std::make_shared<task_completion_source_t<outcome_t>> ();
    auto output = completion->task ();
    auto timer_stop = std::make_shared<std::stop_source> ();

    // Separate caller cancellation hook: aborts immediately without waiting for the Store read.
    auto cancel_cb = std::make_shared<std::optional<std::stop_callback<std::function<void ()>>>> ();
    cancel_cb->emplace (context.caller_cancellation, [completion, timer_stop] {
        completion->complete (result_t<outcome_t>::success (outcome_t{winner_t::cancelled}));
        timer_stop->request_stop ();
    });

    // Separate caller deadline timer (scheduled first so ties prefer deadline_exceeded).
    const auto caller_remaining =
      std::chrono::ceil<std::chrono::milliseconds> (context.caller_deadline - now ());
    auto deadline_task = invoke_owned (delay, caller_remaining, timer_stop->get_token ());
    detail::observe_task_completion (deadline_task, [completion] (const result_t<void> &) {
        completion->complete (
          result_t<outcome_t>::success (outcome_t{winner_t::deadline_exceeded}));
    });

    // Separate renew_timeout timer bounding only the Store read.
    auto renew_task = invoke_owned (delay, context.renew_timeout, timer_stop->get_token ());
    detail::observe_task_completion (renew_task, [completion] (const result_t<void> &) {
        completion->complete (result_t<outcome_t>::success (outcome_t{winner_t::renew_timeout}));
    });

    try {
        auto read_task = invoke_owned (context.read_creation_terminal, context.operation);
        detail::observe_task_completion (
          read_task,
          [completion] (const result_t<std::optional<creation_terminal_record_t>> &result) {
              completion->complete (
                result_t<outcome_t>::success (outcome_t{winner_t::read_done, result}));
          });
    }
    catch (...) {
        const auto failure = std::current_exception ();
        completion->complete (result_t<outcome_t>::success (outcome_t{
          winner_t::read_done, result_t<std::optional<creation_terminal_record_t>>::failure (
                                 is_data_lost (failure) ? framework_error_kind_t::data_lost
                                                        : framework_error_kind_t::unavailable,
                                 exception_message (failure))}));
    }

    const auto settled = co_await output;
    timer_stop->request_stop ();
    cancel_cb->reset ();

    const auto &outcome = settled;
    switch (outcome.winner) {
        case winner_t::cancelled:
            co_return stored_terminal_read_result_t{stored_terminal_status_t::cancelled,
                                                    std::nullopt, "Creation was cancelled"};
        case winner_t::deadline_exceeded:
            co_return stored_terminal_read_result_t{
              stored_terminal_status_t::deadline_exceeded, std::nullopt,
              "Creation deadline elapsed during terminal lookup"};
        case winner_t::renew_timeout:
            if (now () >= context.caller_deadline)
                co_return stored_terminal_read_result_t{
                  stored_terminal_status_t::deadline_exceeded, std::nullopt,
                  "Creation deadline elapsed during terminal lookup"};
            co_return stored_terminal_read_result_t{
              stored_terminal_status_t::renew_timeout, std::nullopt,
              "Stored terminal lookup exceeded renew timeout"};
        case winner_t::read_done: {
            if (!outcome.read_result) {
                if (is_data_lost (outcome.read_result.exception ()))
                    co_return stored_terminal_read_result_t{
                      stored_terminal_status_t::data_lost, std::nullopt,
                      exception_message (outcome.read_result.exception ())};
                if (context.caller_cancellation.stop_requested ())
                    co_return stored_terminal_read_result_t{stored_terminal_status_t::cancelled,
                                                            std::nullopt, "Creation was cancelled"};
                if (now () >= context.caller_deadline)
                    co_return stored_terminal_read_result_t{
                      stored_terminal_status_t::deadline_exceeded, std::nullopt,
                      "Creation deadline elapsed during terminal lookup"};
                co_return stored_terminal_read_result_t{
                  stored_terminal_status_t::unreachable, std::nullopt,
                  exception_message (outcome.read_result.exception ())};
            }
            if (outcome.read_result.value ())
                co_return stored_terminal_read_result_t{
                  stored_terminal_status_t::found, *outcome.read_result.value (), {}};
            co_return stored_terminal_read_result_t{
              stored_terminal_status_t::missing, std::nullopt, {}};
        }
    }
    co_return stored_terminal_read_result_t{
      stored_terminal_status_t::unreachable, std::nullopt, {}};
}

} // namespace zlink::framework::runtime
