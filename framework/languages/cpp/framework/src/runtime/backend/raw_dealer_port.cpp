/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"
#include <zlink/framework/detail/deadline_scheduler.hpp>

#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Messaging/request_result.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>

#include <algorithm>
#include <cerrno>
#include <map>
#include <stdexcept>
#include <stop_token>
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
#include <thread>
#endif
#include <utility>

namespace zlink::framework::detail::backend
{

// Spec 01-submit-and-completion.ko.md §10.1:
// Operation-owner deadline index for BACKPRESSURED DEALER requests.
// Immediately-OK requests never enter this index (Core request timeout decides).
// BACKPRESSURED requests stay registered until completion (including after late
// admission) in a single deadline-ordered multimap with at most one scheduled
// owner visit at the earliest pending deadline.
// A deadline withdraws a request that still waits for admission before it reports
// the terminal. A stopped caller withdraws it too; an admitted request goes on.
struct dealer_deadline_index_t : std::enable_shared_from_this<dealer_deadline_index_t>
{
    using clock_t = std::chrono::steady_clock;
    using time_point_t = clock_t::time_point;

    struct sink_base_t
    {
        virtual ~sink_base_t () = default;
        virtual void invoke (result_t<raw_request_completion_t> result) = 0;
    };

    template <typename TCallback> struct sink_t final : sink_base_t
    {
        explicit sink_t (TCallback callback) : callback (std::move (callback)) {}
        void invoke (result_t<raw_request_completion_t> result) override
        {
            callback (std::move (result));
        }
        TCallback callback;
    };

    struct entry_t;
    using map_t = std::multimap<time_point_t, std::shared_ptr<entry_t>>;

    struct cancellation_t
    {
        std::weak_ptr<entry_t> entry;
        void operator() () const noexcept
        {
            if (const auto pending = entry.lock ())
                pending->withdrawal.withdraw (
                  detail::make_cancellation_exception ("request was cancelled"));
        }
    };

    struct entry_t
    {
        map_t::iterator position;
        bool in_map = false;
        std::unique_ptr<sink_base_t> sink;
        std::shared_ptr<std::atomic_size_t> pending;
        bool pending_active = false;
        request_withdrawal_t withdrawal;
        std::optional<std::stop_callback<cancellation_t>> cancellation;
    };

    ~dealer_deadline_index_t () noexcept
    {
        std::shared_ptr<deadline_state_t> visit;
        std::vector<std::shared_ptr<entry_t>> dropped_refs;
        std::vector<std::unique_ptr<sink_base_t>> dropped_sinks;
        {
            std::lock_guard lock (_mutex);
            visit = std::move (_scheduled_visit);
            dropped_refs.reserve (_entries.size ());
            for (auto &[_, entry] : _entries) {
                entry->in_map = false;
                release_pending_locked (*entry);
                if (entry->sink)
                    dropped_sinks.push_back (std::move (entry->sink));
                dropped_refs.push_back (std::move (entry));
            }
            _entries.clear ();
        }
        if (visit)
            visit->cancelled.store (true, std::memory_order_release);
        dropped_sinks.clear ();
        dropped_refs.clear ();
    }

    template <typename TCallback>
    std::pair<std::shared_ptr<entry_t>, map_t::node_type>
    prepare (time_point_t deadline,
             TCallback callback,
             std::shared_ptr<std::atomic_size_t> deferred_pending = {})
    {
        auto entry = std::make_shared<entry_t> ();
        entry->sink = std::make_unique<sink_t<TCallback>> (std::move (callback));
        entry->pending = std::move (deferred_pending);
        map_t scratch;
        scratch.emplace (deadline, entry);
        return {std::move (entry), scratch.extract (scratch.begin ())};
    }

    // Registers an entry after its observer has suspended (or already finished).
    // Inserting the extracted node does not allocate; stop_callback is attached
    // outside _mutex.
    void watch (const std::shared_ptr<entry_t> &entry,
                map_t::node_type node,
                time_point_t deadline,
                const std::stop_token &wait_owner)
    {
        std::shared_ptr<deadline_state_t> schedule_visit;
        {
            std::lock_guard lock (_mutex);
            if (!entry->sink)
                return;
            entry->position = _entries.insert (std::move (node));
            entry->in_map = true;
            if (!_scheduled_visit || deadline < _scheduled_at) {
                auto next_visit = std::make_shared<deadline_state_t> ();
                if (_scheduled_visit)
                    _scheduled_visit->cancelled.store (true, std::memory_order_release);
                schedule_visit = next_visit;
                _scheduled_visit = std::move (next_visit);
                _scheduled_at = deadline;
            }
        }
        if (schedule_visit) {
            try {
                schedule_owner_visit (deadline, schedule_visit);
            }
            catch (...) {
                std::lock_guard lock (_mutex);
                if (_scheduled_visit == schedule_visit) {
                    _scheduled_visit.reset ();
                    _scheduled_at = time_point_t::max ();
                }
                throw;
            }
        }
        if (wait_owner.stop_possible ())
            entry->cancellation.emplace (wait_owner, cancellation_t{entry});
    }

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    template <typename TCallback>
    std::shared_ptr<entry_t> register_pending (time_point_t deadline, TCallback callback)
    {
        auto [entry, node] = prepare (deadline, std::move (callback));
        watch (entry, std::move (node), deadline, {});
        return entry;
    }
#endif

    void on_admitted (const std::shared_ptr<entry_t> &entry) noexcept
    {
        std::lock_guard lock (_mutex);
        if (entry->sink && entry->pending && !entry->pending_active) {
            entry->pending_active = true;
            entry->pending->fetch_add (1, std::memory_order_relaxed);
        }
    }

    void complete (const std::shared_ptr<entry_t> &entry, result_t<raw_request_completion_t> result)
    {
        std::unique_ptr<sink_base_t> sink;
        std::shared_ptr<entry_t> ref;
        {
            std::lock_guard lock (_mutex);
            release_pending_locked (*entry);
            sink = std::move (entry->sink);
            if (entry->in_map) {
                entry->in_map = false;
                ref = std::move (entry->position->second);
                _entries.erase (entry->position);
            }
        }
        ref.reset ();
        if (sink)
            sink->invoke (std::move (result));
    }

    void expire_due (const std::shared_ptr<deadline_state_t> &visit)
    {
        struct expired_t
        {
            std::shared_ptr<entry_t> entry;
            std::unique_ptr<sink_base_t> sink;
        };
        std::vector<expired_t> expired;
        std::shared_ptr<deadline_state_t> next_visit;
        time_point_t next_at{};
        {
            std::lock_guard lock (_mutex);
            if (_scheduled_visit != visit)
                return;
            _scheduled_visit.reset ();
            _scheduled_at = time_point_t::max ();

            const auto now = clock_t::now ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            std::size_t inspected = 0;
#endif
            while (!_entries.empty ()) {
                auto it = _entries.begin ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                ++inspected;
#endif
                if (it->first > now)
                    break;
                auto entry = std::move (it->second);
                entry->in_map = false;
                _entries.erase (it);
                release_pending_locked (*entry);
                auto sink = std::move (entry->sink);
                expired.push_back ({std::move (entry), std::move (sink)});
            }
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            _last_expire_inspected.store (inspected, std::memory_order_release);
#endif
            if (!_entries.empty ()) {
                next_at = _entries.begin ()->first;
                next_visit = std::make_shared<deadline_state_t> ();
                _scheduled_visit = next_visit;
                _scheduled_at = next_at;
            }
        }
        if (next_visit)
            schedule_owner_visit (next_at, std::move (next_visit));
        for (auto &[entry, sink] : expired) {
            if (!sink)
                continue;
            const auto failure = std::make_exception_ptr (detail::make_boundary_exception (
              detail::boundary_error_t::timed_out, "request deadline expired"));
            entry->withdrawal.withdraw (failure);
            sink->invoke (detail::result_access_t::failure<raw_request_completion_t> (failure));
        }
    }

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::size_t last_expire_inspected () const noexcept
    {
        return _last_expire_inspected.load (std::memory_order_acquire);
    }
#endif

  private:
    static void release_pending_locked (entry_t &entry) noexcept
    {
        if (entry.pending_active) {
            entry.pending_active = false;
            if (entry.pending)
                entry.pending->fetch_sub (1, std::memory_order_release);
        }
    }

    void schedule_owner_visit (time_point_t at, std::shared_ptr<deadline_state_t> visit)
    {
        std::weak_ptr<dealer_deadline_index_t> weak = shared_from_this ();
        deadline_scheduler_t::instance ().schedule (at, visit, [weak, visit] {
            if (const auto active = weak.lock ())
                active->expire_due (visit);
        });
    }

    std::mutex _mutex;
    map_t _entries;
    std::shared_ptr<deadline_state_t> _scheduled_visit;
    time_point_t _scheduled_at = time_point_t::max ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::atomic_size_t _last_expire_inspected{0};
#endif
};

raw_dealer_port_t::raw_dealer_port_t (zlink::dealer_socket_t &socket,
                                      std::shared_ptr<std::mutex> shared_socket_mutex,
                                      zlink::poller_t *shared_poller,
                                      std::uintptr_t poller_slot) :
    raw_dealer_port_t (std::shared_ptr<zlink::dealer_socket_t> (std::shared_ptr<void>{}, &socket),
                       std::move (shared_socket_mutex),
                       shared_poller,
                       poller_slot)
{
}

raw_dealer_port_t::raw_dealer_port_t (std::shared_ptr<zlink::dealer_socket_t> socket,
                                      std::shared_ptr<std::mutex> shared_socket_mutex,
                                      zlink::poller_t *shared_poller,
                                      std::uintptr_t poller_slot) :
    _lifetime (std::move (socket)),
    _owned_poller (shared_poller == nullptr ? std::make_unique<zlink::poller_t> () : nullptr),
    _poller (shared_poller != nullptr ? shared_poller : _owned_poller.get ()),
    _poller_slot (poller_slot == 0 ? 1 : poller_slot),
    _socket (_lifetime.get ()),
    _socket_mutex (shared_socket_mutex ? std::move (shared_socket_mutex)
                                       : std::make_shared<std::mutex> ()),
    _deadline_index (std::make_shared<dealer_deadline_index_t> ())
{
    // Async sends and requests use Core POLLCOMPLETION (WRITABLE wait tokens) rather
    // than POLLOUT; subscribing to POLLOUT on a shared poller can leave a DEALER socket
    // level-ready after send-recovery and spin/starve other sockets on the same poller.
    _poller->add (*_lifetime,
                  zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollcompletion,
                  _poller_slot);
}

task_t<bool> raw_dealer_port_t::send (const raw_message_t &parts)
{
    co_return (co_await send_result (parts)) == zlink::submit_result_t::ok;
}

task_t<zlink::submit_result_t> raw_dealer_port_t::send_result (const raw_message_t &parts)
{
    return send_result (materialize_binding_parts (parts));
}

namespace
{

// A caller can finish before the physical request. Only the binding
// observer releases this drain credit.
class physical_request_credit_t
{
  public:
    explicit physical_request_credit_t (std::shared_ptr<std::atomic_size_t> pending) noexcept :
        _pending (std::move (pending))
    {
        if (_pending)
            _pending->fetch_add (1, std::memory_order_relaxed);
    }

    physical_request_credit_t (physical_request_credit_t &&) noexcept = default;

    ~physical_request_credit_t () { release (); }

    void release () noexcept
    {
        if (_pending) {
            _pending->fetch_sub (1, std::memory_order_release);
            _pending.reset ();
        }
    }

    std::shared_ptr<std::atomic_size_t> release_and_take () noexcept
    {
        if (!_pending)
            return {};
        _pending->fetch_sub (1, std::memory_order_release);
        return std::move (_pending);
    }

  private:
    std::shared_ptr<std::atomic_size_t> _pending;
};

// The binding's reply timeout starts at admission. A parked dealer request
// keeps the original Framework deadline through both admission and reply via
// the port's single operation-owner deadline index.
// When count_only_when_admitted is true (ClientServer), outbound_pending was
// incremented BEFORE submit (S10): immediate OK keeps it with zero extra
// allocations (P1), while BACKPRESSURED releases it while parked (so shutdown
// does not wait on unadmitted requests) and re-acquires it on admission.
template <typename TCompletion>
void observe_dealer_request_completion (
  std::shared_ptr<dealer_deadline_index_t> deadline_index,
  request_submission_stages_t stages,
  TCompletion completion,
  runtime::mesh::service_liveness_registry_t::connection_t admission,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  std::chrono::steady_clock::time_point deadline,
  const std::stop_token &wait_owner,
  physical_request_credit_t credit,
  bool count_only_when_admitted)
{
    if (!stages.admission) {
        observe_request_completion (
          std::move (stages),
          [completion = std::move (completion),
           credit = std::move (credit)] (result_t<raw_request_completion_t> result) mutable {
              credit.release ();
              completion (std::move (result));
          },
          std::move (admission), std::move (admitted));
        return;
    }

    using withdrawal_ptr_t = std::shared_ptr<request_withdrawal_t>;
    const auto watch_or_fail = [&] (const std::shared_ptr<dealer_deadline_index_t::entry_t> &entry,
                                    dealer_deadline_index_t::map_t::node_type &&node) {
        try {
            deadline_index->watch (entry, std::move (node), deadline, wait_owner);
        }
        catch (...) {
            const auto failure = std::current_exception ();
            entry->withdrawal.withdraw (failure);
            deadline_index->complete (
              entry, detail::result_access_t::failure<raw_request_completion_t> (failure));
        }
    };
    if (count_only_when_admitted) {
        auto deferred_pending = credit.release_and_take ();
        auto prepared =
          deadline_index->prepare (deadline, std::move (completion), std::move (deferred_pending));
        auto entry = std::move (prepared.first);
        observe_request_completion (
          std::move (stages),
          [deadline_index, entry] (result_t<raw_request_completion_t> result) mutable {
              deadline_index->complete (entry, std::move (result));
          },
          std::move (admission), std::move (admitted), {}, {},
          request_waiting_t{
            withdrawal_ptr_t (entry, &entry->withdrawal),
            [deadline_index, entry] () noexcept { deadline_index->on_admitted (entry); }});
        watch_or_fail (entry, std::move (prepared.second));
        return;
    }

    auto prepared = deadline_index->prepare (deadline, std::move (completion));
    auto entry = std::move (prepared.first);
    auto waiting = request_waiting_t{withdrawal_ptr_t (entry, &entry->withdrawal)};
    observe_request_completion (
      std::move (stages),
      [deadline_index, entry,
       credit = std::move (credit)] (result_t<raw_request_completion_t> result) mutable {
          credit.release ();
          deadline_index->complete (entry, std::move (result));
      },
      std::move (admission), std::move (admitted), {}, {}, std::move (waiting));
    watch_or_fail (entry, std::move (prepared.second));
}


task_t<zlink::submit_result_t> await_dealer_send_result (zlink::async_result_t<void> pending)
{
    try {
        co_await std::move (pending);
        co_return zlink::submit_result_t::ok;
    }
    catch (const zlink::submit_error_t &error) {
        co_return runtime::messaging::map_submit_completion_result (error.result ());
    }
}

task_t<void> await_dealer_send_mapped (zlink::async_result_t<void> pending,
                                       const char *failure_context)
{
    try {
        co_await std::move (pending);
        co_return;
    }
    catch (const zlink::submit_error_t &error) {
        if (runtime::messaging::is_submit_message_too_large (error))
            throw framework_exception_t (framework_error_kind_t::rejected, failure_context);
        throw runtime::messaging::map_submit_result_exception (
          runtime::messaging::map_submit_completion_result (error.result ()), failure_context);
    }
}

// Admits one built send and maps its pending completion; shared by the one-part and multi-part sends.
task_t<void> finish_send_mapped (zlink::send_submit_operation_t operation,
                                 const char *failure_context)
{
    try {
        auto submission = std::move (operation).async ();
        auto pending = take_submission_admission (submission);
        if (!pending)
            return task_t<void> (result_t<void>::success ());
        return await_dealer_send_mapped (std::move (*pending), failure_context);
    }
    catch (const zlink::submit_error_t &error) {
        return task_t<void> (detail::result_access_t::failure<void> (
          runtime::messaging::map_submit_error_exception (error, failure_context)));
    }
}

task_t<void> terminated_send_mapped (const char *failure_context)
{
    return task_t<void> (
      detail::result_access_t::failure<void> (runtime::messaging::map_submit_result_exception (
        zlink::submit_result_t::terminated, failure_context)));
}

} // namespace

task_t<zlink::submit_result_t>
raw_dealer_port_t::send_result (std::vector<zlink::message_t> messages)
{
    if (messages.empty ())
        throw std::invalid_argument ("raw dealer send requires message parts");
    try {
        auto *socket = _socket.load (std::memory_order_acquire);
        if (!socket)
            return task_t<zlink::submit_result_t> (
              result_t<zlink::submit_result_t>::success (zlink::submit_result_t::terminated));
        auto operation = std::move (socket->send ()).message (messages[0]);
        for (std::size_t index = 1; index < messages.size (); ++index)
            operation = std::move (operation).message (messages[index]);
        auto submission = std::move (operation).async ();
        auto pending = take_submission_admission (submission);
        if (!pending)
            return task_t<zlink::submit_result_t> (
              result_t<zlink::submit_result_t>::success (zlink::submit_result_t::ok));
        return await_dealer_send_result (std::move (*pending));
    }
    catch (const zlink::submit_error_t &error) {
        return task_t<zlink::submit_result_t> (
          result_t<zlink::submit_result_t>::success (error.result ()));
    }
}

task_t<void> raw_dealer_port_t::send_message_mapped (zlink::message_t message,
                                                     const char *failure_context)
{
    try {
        auto *socket = _socket.load (std::memory_order_acquire);
        if (!socket)
            return terminated_send_mapped (failure_context);
        return finish_send_mapped (std::move (socket->send ()).message (message), failure_context);
    }
    catch (const zlink::submit_error_t &error) {
        return task_t<void> (detail::result_access_t::failure<void> (
          runtime::messaging::map_submit_error_exception (error, failure_context)));
    }
}

task_t<raw_request_completion_t>
raw_dealer_port_t::request (const raw_message_t &parts,
                            std::chrono::milliseconds timeout,
                            runtime::mesh::service_liveness_registry_t::connection_t admission,
                            std::shared_ptr<task_completion_source_t<void>> admitted,
                            std::optional<std::chrono::steady_clock::time_point> deadline,
                            std::shared_ptr<std::atomic_size_t> pending)
{
    return request (materialize_binding_parts (parts), timeout, std::move (admission),
                    std::move (admitted), deadline, std::move (pending));
}

task_t<raw_request_completion_t>
raw_dealer_port_t::request (std::vector<zlink::message_t> messages,
                            std::chrono::milliseconds timeout,
                            runtime::mesh::service_liveness_registry_t::connection_t admission,
                            std::shared_ptr<task_completion_source_t<void>> admitted,
                            std::optional<std::chrono::steady_clock::time_point> deadline,
                            std::shared_ptr<std::atomic_size_t> pending,
                            bool count_only_when_admitted)
try {
    physical_request_credit_t credit (std::move (pending));
    if (messages.empty () || timeout <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("raw dealer request requires parts and timeout");
    const auto wait_owner = detail::current_wait_owner ();
    const auto expires_at = deadline ? *deadline : std::chrono::steady_clock::now () + timeout;
    auto source = std::make_shared<task_completion_source_t<raw_request_completion_t>> ();
    auto observation = source->task ();
    observe_raw_request_admission_failure (observation, admitted);
    auto *socket = _socket.load (std::memory_order_acquire);
    if (!socket) {
        source->complete (detail::boundary_failure<raw_request_completion_t> (
          detail::boundary_error_t::shutdown, "raw dealer is closed"));
        return observation;
    }
    if (wait_owner.stop_requested ()) {
        source->complete (detail::result_access_t::failure<raw_request_completion_t> (
          detail::make_cancellation_exception ("request was cancelled")));
        return observation;
    }
    try {
        auto operation = std::move (socket->request ()).message (messages[0]);
        for (std::size_t index = 1; index < messages.size (); ++index)
            operation = std::move (operation).message (messages[index]);
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          expires_at - std::chrono::steady_clock::now ());
        if (remaining <= std::chrono::milliseconds::zero ()) {
            source->complete (detail::boundary_failure<raw_request_completion_t> (
              detail::boundary_error_t::timed_out, "request deadline expired"));
            return observation;
        }
        auto stages =
          submit_request_once ([&] { return std::move (operation).timeout (remaining).async (); });
        observe_dealer_request_completion (
          _deadline_index, std::move (stages),
          [source] (result_t<raw_request_completion_t> completion) {
              source->complete (std::move (completion));
          },
          std::move (admission), admitted, expires_at, wait_owner, std::move (credit),
          count_only_when_admitted);
    }
    catch (const zlink::submit_error_t &error) {
        source->complete (
          raw_request_failure_result (error, raw_request_failure_phase_t::initial_admission));
    }
    catch (...) {
        source->complete (detail::current_exception_result<raw_request_completion_t> ());
    }
    return observation;
}
catch (...) {
    return task_t<raw_request_completion_t> (
      detail::current_exception_result<raw_request_completion_t> ());
}

void raw_dealer_port_t::request_message (
  zlink::message_t message,
  std::chrono::milliseconds timeout,
  runtime::mesh::service_liveness_registry_t::connection_t admission,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  std::optional<std::chrono::steady_clock::time_point> deadline,
  detail::request_callback_t<const result_t<raw_request_completion_t> &> completion,
  std::shared_ptr<std::atomic_size_t> pending,
  bool count_only_when_admitted)
{
    physical_request_credit_t credit (std::move (pending));
    auto finish = [completion = std::move (completion),
                   admitted] (const result_t<raw_request_completion_t> &result) mutable {
        if (admitted && (!result || result.value ().terminal != zlink::request_result_t::ok))
            admitted->complete (raw_request_admission_failure (result));
        completion (result);
    };
    try {
        if (timeout <= std::chrono::milliseconds::zero ())
            throw std::invalid_argument ("raw dealer request requires positive timeout");
        const auto wait_owner = detail::current_wait_owner ();
        const auto expires_at = deadline ? *deadline : std::chrono::steady_clock::now () + timeout;
        auto *socket = _socket.load (std::memory_order_acquire);
        if (!socket) {
            finish (detail::boundary_failure<raw_request_completion_t> (
              detail::boundary_error_t::shutdown, "raw dealer is closed"));
            return;
        }
        if (wait_owner.stop_requested ()) {
            finish (detail::result_access_t::failure<raw_request_completion_t> (
              detail::make_cancellation_exception ("request was cancelled")));
            return;
        }
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          expires_at - std::chrono::steady_clock::now ());
        if (remaining <= std::chrono::milliseconds::zero ()) {
            finish (detail::boundary_failure<raw_request_completion_t> (
              detail::boundary_error_t::timed_out, "request deadline expired"));
            return;
        }
        auto stages = submit_request_once ([&] {
            auto operation = std::move (socket->request ()).message (message);
            return std::move (operation).timeout (remaining).async ();
        });
        observe_dealer_request_completion (
          _deadline_index, std::move (stages),
          [finish = std::move (finish)] (result_t<raw_request_completion_t> result) mutable {
              finish (result);
          },
          std::move (admission), std::move (admitted), expires_at, wait_owner, std::move (credit),
          count_only_when_admitted);
    }
    catch (const zlink::submit_error_t &error) {
        finish (raw_request_failure_result (error, raw_request_failure_phase_t::initial_admission));
    }
    catch (...) {
        finish (detail::current_exception_result<raw_request_completion_t> ());
    }
}

std::optional<raw_message_t> raw_dealer_port_t::try_receive ()
{
    std::lock_guard lock (*_socket_mutex);
    auto *socket = _socket.load (std::memory_order_acquire);
    if (!socket) {
        return std::nullopt;
    }
    // Only a poller's owner waits on it. A shared transport poller belongs to the runtime
    // worker, so this port reads its socket directly and the non-blocking receive below
    // reports an empty socket.
    if (_owned_poller) {
        zlink::poll_event_t event;
        if (_poller->wait (&event, 1, std::chrono::milliseconds::zero ()) != 1
            || event.slot != _poller_slot
            || (static_cast<short> (event.revents)
                & static_cast<short> (zlink::poll_event_flag_t::pollin))
                 == 0) {
            return std::nullopt;
        }
    }
    const auto result = socket->recv (_received, zlink::recv_flags_t::dontwait);
    if (result == static_cast<int> (zlink::recv_result_t::no_data)
        || result == static_cast<int> (zlink::recv_result_t::busy)
        || (result == -1 && (errno == EAGAIN || errno == EWOULDBLOCK))) {
        return std::nullopt;
    }
    if (result != 0) {
        throw std::runtime_error ("raw dealer receive failed");
    }
    binding_received_release_t received_release (_received);
    auto parts = copy_binding_parts (_received.parts ());
    return parts;
}

void raw_dealer_port_t::close ()
{
    std::lock_guard lock (*_socket_mutex);
    auto *socket = _socket.load (std::memory_order_acquire);
    if (_owned_poller) {
        _owned_poller->close ();
    } else if (socket != nullptr) {
        _poller->remove (*socket);
    }
    _socket.store (nullptr, std::memory_order_release);
}

#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
dealer_deadline_index_probe_result_t
probe_dealer_deadline_index_10k_for_tests (std::size_t total_entries)
{
    auto index = std::make_shared<dealer_deadline_index_t> ();
    auto &scheduler = deadline_scheduler_t::instance ();
    const auto before_sched = scheduler.scheduled_count ();
    const auto now = std::chrono::steady_clock::now ();

    std::atomic_size_t expired{0};
    std::vector<std::shared_ptr<dealer_deadline_index_t::entry_t>> entries;
    entries.reserve (total_entries);
    entries.push_back (index->register_pending (
      now + std::chrono::milliseconds (25), [&expired] (result_t<raw_request_completion_t>) {
          expired.fetch_add (1, std::memory_order_release);
      }));
    for (std::size_t i = 1; i < total_entries; ++i) {
        entries.push_back (
          index->register_pending (now + std::chrono::seconds (60) + std::chrono::microseconds (i),
                                   [&expired] (result_t<raw_request_completion_t>) {
                                       expired.fetch_add (1, std::memory_order_release);
                                   }));
    }

    const auto wait_limit = std::chrono::steady_clock::now () + std::chrono::seconds (3);
    while (expired.load (std::memory_order_acquire) == 0
           && std::chrono::steady_clock::now () < wait_limit) {
        std::this_thread::sleep_for (std::chrono::milliseconds (1));
    }

    dealer_deadline_index_probe_result_t result;
    result.expired_count = expired.load (std::memory_order_acquire);
    result.inspected_count = index->last_expire_inspected ();
    result.scheduled_delta = scheduler.scheduled_count () - before_sched;
    entries.clear ();
    index.reset ();
    return result;
}
#endif

} // namespace zlink::framework::detail::backend
