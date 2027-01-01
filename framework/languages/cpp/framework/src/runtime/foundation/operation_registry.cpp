/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/foundation/operation_registry.hpp"
#include "runtime/diagnostics/mesh_request_metrics.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/execution/task_result.hpp"

#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/detail/deadline_scheduler.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cassert>
#include <cstdint>
#include <memory>
#include <new>
#include <stdexcept>
#include <utility>

namespace zlink::framework::detail
{

#if defined(__GNUC__) || defined(__clang__)
__attribute__ ((visibility ("default")))
#endif
std::size_t &
deadline_scheduler_t::retired_count () noexcept
{
    static std::size_t count = 0;
    return count;
}

#if defined(__GNUC__) || defined(__clang__)
__attribute__ ((visibility ("default")))
#endif
deadline_scheduler_t &
deadline_scheduler_t::instance ()
{
    // Keep the worker and pending callbacks alive through CRT teardown.
    static auto *scheduler = new deadline_scheduler_t ();
    return *scheduler;
}

} // namespace zlink::framework::detail

namespace zlink::framework::runtime::foundation
{

result_t<zlink::message_t> completion_sink_t::take_frame (operation_terminal_t &terminal,
                                                          completion_payload_t payload)
{
    if (terminal == operation_terminal_t::completed
        && (payload.reply_status () || payload.application () || payload.sealed ())) {
        terminal = operation_terminal_t::protocol_error;
        return result_t<zlink::message_t>::failure (
          framework_error_kind_t::protocol_error,
          "Typed reply delivered to a frame-only completion");
    }
    return std::move (payload).take_frame ();
}

// The failure an admission waiter observes when its operation ends first.
static std::exception_ptr admission_failure (operation_terminal_t terminal)
{
    if (terminal == operation_terminal_t::cancelled)
        return detail::make_cancellation_exception ("request was cancelled");
    return std::make_exception_ptr (detail::make_boundary_exception (
      terminal == operation_terminal_t::timed_out  ? detail::boundary_error_t::timed_out
      : terminal == operation_terminal_t::shutdown ? detail::boundary_error_t::shutdown
                                                   : detail::boundary_error_t::disconnected,
      "request ended before admission"));
}

void completion_sink_t::operator() (operation_terminal_t terminal,
                                    completion_payload_t payload) const
{
    if (_admitted && terminal != operation_terminal_t::completed)
        _admitted->complete (detail::result_access_t::failure<void> (admission_failure (terminal)));
    if (const auto *frame = std::get_if<frame_callback_t> (&_complete)) {
        auto result = take_frame (terminal, std::move (payload));
        (*frame) (terminal, std::move (result));
    } else {
        std::get<reply_callback_t> (_complete) (terminal, std::move (payload));
    }
}

struct completion_item_delete_t
{
    void operator() (operation_completion_item_t *item) const noexcept;
};
using completion_item_ptr_t =
  std::unique_ptr<operation_completion_item_t, completion_item_delete_t>;
struct operation_registry_drain_state_t;

class operation_registry_state_t : public std::enable_shared_from_this<operation_registry_state_t>
{
  public:
    using clock_t = std::chrono::steady_clock;
    using callback_t = operation_registry_t::callback_t;
    using before_dispatch_t = std::function<void ()>;
    // The management budget reads this clock; tests inject a deterministic one.
    using now_t = clock_t::time_point (*) ();

    using request_identity_t = operation_registry_t::request_identity_t;
    std::optional<request_identity_t> request_identity (call_id_t id, call_id_t operation) const;

    explicit operation_registry_state_t (now_t now, std::function<void ()> deadline_changed = {});
    explicit operation_registry_state_t (runtime::state_lane_t &owner,
                                         now_t now = &clock_t::now,
                                         std::function<void ()> deadline_changed = {});
    ~operation_registry_state_t () noexcept;

    bool register_operation (call_id_t id,
                             clock_t::time_point deadline,
                             callback_t &&callback,
                             std::vector<std::uint8_t> target_routing_id,
                             mesh_request_metric_t request_metric,
                             std::optional<request_identity_t> request,
                             std::stop_token cancellation,
                             operation_submission_t *submission,
                             bool submitted,
                             operation_scope_t scope);
    bool continue_operation (call_id_t id,
                             callback_t &&callback,
                             std::vector<std::uint8_t> target_routing_id,
                             operation_submission_t *submission,
                             bool submitted);
    operation_submission_t begin_submission (const call_id_t &id);
    bool mark_submitted (const call_id_t &id) noexcept;
    std::size_t cancel_unsent (clock_t::time_point deadline);
    bool is_draining () const noexcept;
    std::optional<clock_t::time_point> deadline (const call_id_t &id) const;
    bool contains (const call_id_t &id) const;
    std::size_t fail_target (const std::vector<std::uint8_t> &target_routing_id,
                             operation_terminal_t terminal);
    bool complete (const call_id_t &id, completion_payload_t payload);
    // Packed infrastructure replies retain their delivery terminal and payload
    // for the caller to decode; request_terminal observes their semantic result.
    bool complete (const call_id_t &id,
                   completion_payload_t payload,
                   before_dispatch_t before_dispatch,
                   operation_terminal_t request_terminal = operation_terminal_t::completed);
    bool complete_async (const call_id_t &id, std::function<task_t<void> ()> before_dispatch);
    bool cancel (const call_id_t &id);
    bool
    fail (const call_id_t &id, operation_terminal_t terminal, completion_payload_t payload = {});
    bool fail (const call_id_t &id,
               operation_terminal_t terminal,
               completion_payload_t payload,
               before_dispatch_t before_dispatch,
               std::optional<operation_terminal_t> request_terminal = {});
    bool unregister (const call_id_t &id);
    task_t<std::size_t> expire (clock_t::time_point now);
    std::size_t expire_on_owner (clock_t::time_point now);
    // An already reserved visit survives terminal removal, including the last entry.
    std::optional<clock_t::time_point> next_deadline () const;
    std::size_t shutdown ();
    std::size_t size () const;
    std::size_t drain_blocking_size () const;
    std::size_t index_size () const;

  public:
    using id_hash_t = runtime::call_id_hash_t;

    static constexpr std::size_t deadline_slot_count = 256;
    static constexpr auto deadline_tick_duration = std::chrono::milliseconds (1);

    struct pending_t
    {
        completion_item_ptr_t completion;
        std::vector<std::uint8_t> target_routing_id;
        call_id_t id;
        clock_t::time_point deadline;
        std::size_t deadline_slot = deadline_slot_count;
        pending_t *deadline_previous = nullptr;
        pending_t *deadline_next = nullptr;
        std::optional<request_identity_t> request;
        bool submitted = false;
        operation_scope_t scope = operation_scope_t::request;

        bool blocks_drain () const noexcept
        {
            return scope == operation_scope_t::request
                   || scope == operation_scope_t::relocation_unit;
        }
    };

    // Registration, cancellation and the final submit claim all hold _mutex.
    bool admits (operation_scope_t scope, bool submitted = false) const noexcept
    {
        if (_closed)
            return false;
        if (!_drain_deadline || submitted)
            return true;
        const bool control = scope == operation_scope_t::session_cleanup
                             || scope == operation_scope_t::relocation_unit;
        return control && _now () < *_drain_deadline;
    }

    template <typename Map> static auto find_pending (Map &pending, const call_id_t &id)
    {
        const auto [begin, end] = pending.equal_range (id);
        const auto found = std::find_if (
          begin, end, [] (const auto &entry) { return bool (entry.second.completion); });
        return found == end ? pending.end () : found;
    }
    // C1's single terminal take; an empty completion is the only settled marker.
    completion_item_ptr_t take_completion (pending_t &pending)
    {
        auto completion = std::exchange (pending.completion, {});
        if (completion) {
            --_pending_count;
            if (pending.blocks_drain ())
                --_drain_blocking_count;
        }
        return completion;
    }
    bool take (const call_id_t &id, completion_item_ptr_t &completion);
    bool index_deadline (const call_id_t &id, clock_t::time_point deadline, pending_t &pending);
    void unindex_deadline (pending_t &pending) noexcept;
    void clear_deadlines () noexcept;
    void reserve_deadline_visit (std::weak_ptr<operation_registry_state_t> self);

    runtime::state_lane_t *_owner = nullptr;
    std::shared_ptr<operation_registry_drain_state_t> _drain_state;
    mutable std::mutex _mutex;
    // C1 owns completion take. A taken entry remains as index storage until
    // management visits it; a reused identity may coexist with its taken entry.
    std::unordered_multimap<call_id_t, pending_t, id_hash_t> _entries;
    // Observation only: terminal authority remains the completion slot above.
    // Map size also includes taken entries retained solely as index storage.
    std::size_t _pending_count = 0;
    std::size_t _drain_blocking_count = 0;
    const now_t _now;
    const clock_t::time_point _deadline_origin;
    std::function<void ()> _deadline_changed;
    std::shared_ptr<detail::deadline_state_t> _deadline_visit;
    std::array<pending_t *, deadline_slot_count> _deadline_heads{};
    std::array<pending_t *, deadline_slot_count> _deadline_tails{};
    std::atomic_size_t _index_size{0};
    // The owner's single reservation is also the polling resource's wake snapshot.
    std::atomic<clock_t::duration::rep> _next_visit{clock_t::duration::max ().count ()};
    // Minimum deadline found in the current budgeted scan, not the published wake.
    clock_t::time_point _scan_minimum_deadline;
    std::size_t _visit_slot = deadline_slot_count;
    pending_t *_deadline_cursor = nullptr;
    std::optional<clock_t::time_point> _drain_deadline;
    bool _closed = false;
};


struct operation_registry_drain_state_t
{
    void admit () noexcept { outstanding.fetch_add (1, std::memory_order_relaxed); }
    void release () noexcept
    {
        if (outstanding.fetch_sub (1, std::memory_order_release) == 1)
            outstanding.notify_all ();
    }
    void wait () noexcept
    {
        auto count = outstanding.load (std::memory_order_acquire);
        while (count != 0) {
            outstanding.wait (count, std::memory_order_acquire);
            count = outstanding.load (std::memory_order_acquire);
        }
    }
    std::atomic<std::size_t> outstanding{0};
};

struct operation_cancellation_t
{
    operation_registry_state_t *registry;
    call_id_t id;
    void operator() () const noexcept { registry->cancel (id); }
};

struct operation_completion_item_t
{
    explicit operation_completion_item_t (
      operation_registry_state_t::callback_t callback,
      std::shared_ptr<operation_registry_drain_state_t> drain_state,
      detail::completion_dispatcher_borrow_t dispatcher) :
        callback (std::move (callback)),
        drain_state (std::move (drain_state)),
        dispatcher (std::move (dispatcher))
    {
        this->drain_state->admit ();
    }

    ~operation_completion_item_t ()
    {
        callback = nullptr;
        if (drain_state)
            drain_state->release ();
    }

    void finish_metrics (operation_terminal_t terminal) noexcept
    {
        request_metric.complete (terminal);
    }

    std::shared_ptr<void> storage_owner;
    std::optional<std::stop_callback<operation_cancellation_t>> cancellation;
    detail::completion_dispatcher_borrow_t dispatcher{};
    operation_registry_state_t::callback_t callback;
    std::shared_ptr<operation_registry_drain_state_t> drain_state;
    operation_terminal_t terminal = operation_terminal_t::transport_failed;
    // Set under C1's mutex while the entry is pending. The first of the submission's
    // end and the taken terminal clears it; the other one then finishes this item.
    std::atomic_bool submitting{false};
    // Only end(port->request(...)) crosses this boundary. A readiness check
    // releases its submission without calling the binding.
    bool submitted_to_binding = false;
    // Present once the terminal is decided.
    std::optional<completion_payload_t> payload;
    completion_item_ptr_t next;
    mesh_request_metric_t request_metric;
    std::unique_ptr<waiting_submission_t> waiting;
};

static_assert (sizeof (operation_completion_item_t)
               <= detail::request_capture_storage_t::completion_storage_size);
static_assert (alignof (operation_completion_item_t) <= alignof (std::max_align_t));

// The registry is done with the item. True when a submission is still open, which
// then owns the item.
static bool leave_to_submission (operation_completion_item_t &item) noexcept
{
    return item.submitting.load (std::memory_order_acquire)
           && item.submitting.exchange (false, std::memory_order_acq_rel);
}

void completion_item_delete_t::operator() (operation_completion_item_t *item) const noexcept
{
    if (leave_to_submission (*item))
        return;
    if (auto owner = std::move (item->storage_owner))
        std::destroy_at (item);
    else
        delete item;
}

struct operation_completion_chain_t
{
    void append (completion_item_ptr_t completion,
                 operation_terminal_t terminal,
                 completion_payload_t payload = {},
                 std::optional<operation_terminal_t> request_terminal = {}) noexcept
    {
        completion->finish_metrics (request_terminal.value_or (terminal));
        completion->terminal = terminal;
        completion->payload = std::move (payload);
        auto *next_tail = completion.get ();
        if (tail)
            tail->next = std::move (completion);
        else
            head = std::move (completion);
        tail = next_tail;
        ++size;
    }

    completion_item_ptr_t head;
    operation_completion_item_t *tail = nullptr;
    std::size_t size = 0;
};

namespace
{

void post_completion (completion_item_ptr_t completion) noexcept
{
    // A submission still waiting for admission is withdrawn first, so no
    // caller observes a failure while its request can still go out.
    if (const auto waiting = std::move (completion->waiting);
        waiting && completion->terminal != operation_terminal_t::completed)
        waiting->withdraw (admission_failure (completion->terminal));
    const auto *owner = completion->drain_state.get ();
    // The existing reservation owns the callback and drain lifetime.
    // Capture one raw pointer; the independent turn immediately reclaims it.
    detail::dispatch_completion (
      [item = completion.get ()] {
          // Keep the TLS drain identity valid through callback-capture destruction.
          const auto drain_lifetime = item->drain_state;
          const completion_item_ptr_t completion (item);
          try {
              completion->payload->submitted_to_binding = completion->submitted_to_binding;
              completion->callback (completion->terminal, std::move (*completion->payload));
          }
          catch (...) {
              // A consumer failure must still release its drain reservation.
          }
      },
      false, owner, std::move (completion->dispatcher));
    (void) completion.release ();
}

void post_completions (operation_completion_chain_t completions) noexcept
{
    // Stop subscriptions before any callback can release the registry owner.
    // Destroying a stop callback may join it, so this runs outside C1's mutex.
    for (auto *item = completions.head.get (); item; item = item->next.get ())
        item->cancellation.reset ();
    while (completions.head) {
        auto completion = std::move (completions.head);
        completions.head = std::move (completion->next);
        if (leave_to_submission (*completion))
            (void) completion.release ();
        else
            post_completion (std::move (completion));
    }
}

} // namespace

void operation_submission_t::begin (operation_registry_state_t &registry,
                                    call_id_t id,
                                    operation_completion_item_t &item) noexcept
{
    assert (!_item && !item.submitting.load (std::memory_order_relaxed));
    item.submitting.store (true, std::memory_order_relaxed);
    _registry = &registry;
    _id = id;
    _item = &item;
}

bool operation_submission_t::commit_submit () noexcept
{
    if (!_registry || !_item)
        return false;
    std::lock_guard lock (_registry->_mutex);
    const auto entry = operation_registry_state_t::find_pending (_registry->_entries, _id);
    if (entry == _registry->_entries.end () || entry->second.completion.get () != _item
        || !_registry->admits (entry->second.scope))
        return false;
    entry->second.submitted = true;
    return true;
}

void operation_submission_t::end (std::unique_ptr<waiting_submission_t> waiting) noexcept
{
    if (!_item)
        return;
    _item->submitted_to_binding = true;
    _item->waiting = std::move (waiting);
    finish ();
}

void operation_submission_t::finish () noexcept
{
    auto *item = std::exchange (_item, nullptr);
    _registry = nullptr;
    _id = {};
    if (!item)
        return;
    if (item->submitting.exchange (false, std::memory_order_acq_rel))
        return;
    completion_item_ptr_t completion (item);
    if (completion->payload)
        post_completion (std::move (completion));
}

void operation_registry_state_t::reserve_deadline_visit (
  std::weak_ptr<operation_registry_state_t> self)
{
    // Registration, management and shutdown serialize this reservation on C2's lane.
    if (_deadline_visit)
        _deadline_visit->cancelled.store (true, std::memory_order_release);
    _deadline_visit.reset ();
    const auto at = next_deadline ();
    if (!at)
        return;
    auto visit = std::make_shared<detail::deadline_state_t> ();
    _deadline_visit = visit;
    detail::deadline_scheduler_t::instance ().schedule (*at, visit, [self, visit] {
        if (const auto active = self.lock ()) {
            // Serialize lane admission with close using the existing C1 mutex.
            // Once closed, a delayed scheduler callback cannot touch the borrowed lane.
            std::lock_guard lock (active->_mutex);
            if (!active->_closed)
                (void) active->_owner->try_post ([active, visit] {
                    if (active->_deadline_visit != visit)
                        return;
                    (void) active->expire (clock_t::now ());
                });
        }
    });
}

operation_registry_state_t::operation_registry_state_t (now_t now,
                                                        std::function<void ()> deadline_changed) :
    _drain_state (std::make_shared<operation_registry_drain_state_t> ()),
    _now (now),
    _deadline_origin (now ()),
    _deadline_changed (std::move (deadline_changed))
{
}

operation_registry_state_t::operation_registry_state_t (runtime::state_lane_t &owner,
                                                        now_t now,
                                                        std::function<void ()> deadline_changed) :
    _owner (&owner),
    _drain_state (std::make_shared<operation_registry_drain_state_t> ()),
    _now (now),
    _deadline_origin (now ()),
    _deadline_changed (std::move (deadline_changed))
{
}

operation_registry_state_t::~operation_registry_state_t () noexcept
{
    clear_deadlines ();
}

void operation_registry_state_t::clear_deadlines () noexcept
{
    for (auto *&head : _deadline_heads)
        while (head)
            unindex_deadline (*head);
    _entries.clear ();
    _next_visit.store (clock_t::duration::max ().count (), std::memory_order_release);
    _visit_slot = deadline_slot_count;
    _deadline_cursor = nullptr;
    if (_deadline_visit) {
        _deadline_visit->cancelled.store (true, std::memory_order_release);
        _deadline_visit.reset ();
        detail::deadline_scheduler_t::instance ().wake ();
    }
}


namespace
{
void notify (completion_item_ptr_t completion,
             operation_terminal_t terminal,
             completion_payload_t payload,
             std::optional<operation_terminal_t> request_terminal = {}) noexcept
{
    operation_completion_chain_t completions;
    completions.append (std::move (completion), terminal, std::move (payload), request_terminal);
    post_completions (std::move (completions));
}
}

bool operation_registry_state_t::register_operation (call_id_t id,
                                                     clock_t::time_point deadline,
                                                     callback_t &&callback,
                                                     std::vector<std::uint8_t> target_routing_id,
                                                     mesh_request_metric_t request_metric,
                                                     std::optional<request_identity_t> request,
                                                     std::stop_token cancellation,
                                                     operation_submission_t *submission,
                                                     bool submitted,
                                                     operation_scope_t scope)
{
    if (!callback) {
        throw std::invalid_argument ("operation callback is required");
    }
    if (id.high == 0 && id.low == 0) {
        throw std::invalid_argument ("operation id must not be zero");
    }
    pending_t prepared;
    prepared.target_routing_id = std::move (target_routing_id);
    prepared.request = std::move (request);
    prepared.id = id;
    prepared.deadline = deadline;
    prepared.submitted = submitted;
    prepared.scope = scope;
    auto storage = callback.completion_storage ();
    auto *completion =
      storage
        ? std::construct_at (static_cast<operation_completion_item_t *> (storage.get ()),
                             callback_t{}, _drain_state, detail::borrow_completion_dispatcher ())
        : new operation_completion_item_t (callback_t{}, _drain_state,
                                           detail::borrow_completion_dispatcher ());
    prepared.completion.reset (completion);
    completion->storage_owner = std::move (storage);
    prepared.completion->request_metric = std::move (request_metric);
    if (cancellation.stop_possible ())
        prepared.completion->cancellation.emplace (cancellation,
                                                   operation_cancellation_t{this, id});
    bool earlier = false;
    bool accepted = true;
    std::exception_ptr publication_error;
    {
        std::lock_guard lock (_mutex);
        if (!admits (scope, submitted) || find_pending (_entries, id) != _entries.end ())
            return false;
        if (_drain_deadline && !submitted)
            prepared.deadline = std::min (deadline, *_drain_deadline);
        // Allocate the node and any buckets before transferring the stop
        // subscription. Allocation failure must not join cancellation under C1.
        auto position = _entries.emplace (id, pending_t{});
        position->second = std::move (prepared);
        auto *entry = &position->second;
        ++_pending_count;
        if (entry->blocks_drain ())
            ++_drain_blocking_count;
        entry->completion->request_metric.start ();
        if (_owner && runtime::state_lane_t::current () != _owner) {
            try {
                accepted = _owner->try_post ([self = shared_from_this (), id, entry] {
                    bool earlier = false;
                    {
                        std::lock_guard lock (self->_mutex);
                        if (self->_closed)
                            return;
                        // Compare addresses without dereferencing a possibly retired
                        // capture. A close on the current lane may precede this turn.
                        const auto [begin, end] = self->_entries.equal_range (id);
                        const auto found = std::find_if (
                          begin, end, [entry] (const auto &item) { return &item.second == entry; });
                        if (found == end || found->second.deadline_slot != deadline_slot_count)
                            return;
                        earlier = self->index_deadline (id, found->second.deadline, found->second);
                    }
                    if (earlier && self->_deadline_changed)
                        self->_deadline_changed ();
                });
            }
            catch (const std::bad_alloc &) {
                publication_error = std::current_exception ();
                accepted = false;
            }
            if (!accepted) {
                prepared.completion = take_completion (position->second);
                _entries.erase (position);
            }
        } else {
            earlier = index_deadline (id, entry->deadline, *entry);
        }
        // C1 publication transfers delivery ownership before any later
        // deadline reservation or cancellation can throw or deliver.
        if (accepted) {
            entry->completion->callback = std::move (callback);
            if (submission)
                submission->begin (*this, id, *entry->completion);
        }
    }
    if (publication_error)
        std::rethrow_exception (publication_error);
    if (!accepted)
        return false;
    if (earlier && _deadline_changed)
        _deadline_changed ();
    // A cancellation between subscription and C1 publication saw no entry.
    if (cancellation.stop_requested ())
        cancel (id);
    return true;
}

std::optional<operation_registry_state_t::request_identity_t>
operation_registry_state_t::request_identity (call_id_t id, call_id_t operation) const
{
    std::lock_guard lock (_mutex);
    const auto found = find_pending (_entries, id);
    if (found == _entries.end () || !found->second.request
        || found->second.request->operation != operation)
        return std::nullopt;
    return found->second.request;
}

bool operation_registry_state_t::index_deadline (const call_id_t &id,
                                                 clock_t::time_point deadline,
                                                 pending_t &pending)
{
    const auto relative =
      deadline <= _deadline_origin
        ? std::chrono::milliseconds::zero ()
        : std::chrono::ceil<std::chrono::milliseconds> (deadline - _deadline_origin);
    const auto slot = static_cast<std::size_t> (relative.count ()) & (deadline_slot_count - 1);
    pending.id = id;
    pending.deadline = deadline;
    pending.deadline_slot = slot;
    pending.deadline_previous = _deadline_tails[slot];
    if (pending.deadline_previous)
        pending.deadline_previous->deadline_next = &pending;
    else
        _deadline_heads[slot] = &pending;
    _deadline_tails[slot] = &pending;
    ++_index_size;
    const auto reserved = next_deadline ();
    const auto next =
      !reserved
        ? std::min (deadline,
                    _now () + deadline_tick_duration * static_cast<int> (deadline_slot_count))
        : std::min (deadline, *reserved);
    _next_visit.store (next.time_since_epoch ().count (), std::memory_order_release);
    if (_visit_slot < deadline_slot_count)
        _scan_minimum_deadline = std::min (_scan_minimum_deadline, deadline);
    return !reserved || next < *reserved;
}

void operation_registry_state_t::unindex_deadline (pending_t &pending) noexcept
{
    const auto slot = pending.deadline_slot;
    auto *previous = pending.deadline_previous;
    auto *next = pending.deadline_next;
    if (previous)
        previous->deadline_next = next;
    else
        _deadline_heads[slot] = next;
    if (next)
        next->deadline_previous = previous;
    else
        _deadline_tails[slot] = previous;
    --_index_size;
    const auto [begin, end] = _entries.equal_range (pending.id);
    const auto found = std::find_if (
      begin, end, [&pending] (const auto &entry) { return &entry.second == &pending; });
    _entries.erase (found);
}

bool operation_registry_state_t::take (const call_id_t &id, completion_item_ptr_t &completion)
{
    {
        std::lock_guard lock (_mutex);
        const auto found = find_pending (_entries, id);
        if (found == _entries.end ())
            return false;
        completion = take_completion (found->second);
    }
    completion->cancellation.reset ();
    return true;
}

bool operation_registry_state_t::complete (const call_id_t &id, completion_payload_t payload)
{
    return complete (id, std::move (payload), {});
}

bool operation_registry_state_t::complete (const call_id_t &id,
                                           completion_payload_t payload,
                                           before_dispatch_t before_dispatch,
                                           operation_terminal_t request_terminal)
{
    completion_item_ptr_t completion;
    if (!take (id, completion)) {
        return false;
    }
    try {
        if (before_dispatch)
            before_dispatch ();
    }
    catch (...) {
        payload = {};
        notify (std::move (completion), operation_terminal_t::transport_failed,
                result_t<zlink::message_t>::success ({}));
        return true;
    }
    notify (std::move (completion), operation_terminal_t::completed, std::move (payload),
            request_terminal);
    return true;
}

namespace
{
task_t<void> finish_completion_async (completion_item_ptr_t completion,
                                      std::function<task_t<void> ()> before_dispatch)
{
    const auto prepared = co_await runtime::await_result (before_dispatch ());
    notify (std::move (completion),
            prepared ? operation_terminal_t::completed : operation_terminal_t::transport_failed,
            result_t<zlink::message_t>::success ({}));
}
} // namespace

bool operation_registry_state_t::complete_async (const call_id_t &id,
                                                 std::function<task_t<void> ()> before_dispatch)
{
    completion_item_ptr_t completion;
    if (!take (id, completion))
        return false;
    // The existing completion reservation retains the drain until preparation ends.
    (void) finish_completion_async (std::move (completion), std::move (before_dispatch));
    return true;
}

bool operation_registry_state_t::cancel (const call_id_t &id)
{
    completion_item_ptr_t completion;
    if (!take (id, completion)) {
        return false;
    }
    notify (std::move (completion), operation_terminal_t::cancelled,
            result_t<zlink::message_t>::success ({}));
    return true;
}

bool operation_registry_state_t::fail (const call_id_t &id,
                                       operation_terminal_t terminal,
                                       completion_payload_t payload)
{
    return fail (id, terminal, std::move (payload), {});
}

bool operation_registry_state_t::fail (const call_id_t &id,
                                       operation_terminal_t terminal,
                                       completion_payload_t payload,
                                       before_dispatch_t before_dispatch,
                                       std::optional<operation_terminal_t> request_terminal)
{
    if (terminal == operation_terminal_t::completed) {
        throw std::invalid_argument ("failure terminal cannot be completed");
    }
    completion_item_ptr_t completion;
    if (!take (id, completion)) {
        return false;
    }
    try {
        if (before_dispatch)
            before_dispatch ();
    }
    catch (...) {
        terminal = operation_terminal_t::transport_failed;
        request_terminal.reset ();
        payload = {};
    }
    notify (std::move (completion), terminal, std::move (payload), request_terminal);
    return true;
}

bool operation_registry_state_t::unregister (const call_id_t &id)
{
    completion_item_ptr_t completion;
    if (!take (id, completion))
        return false;
    completion.reset ();
    return true;
}

bool operation_registry_state_t::continue_operation (call_id_t id,
                                                     callback_t &&callback,
                                                     std::vector<std::uint8_t> target_routing_id,
                                                     operation_submission_t *submission,
                                                     bool submitted)
{
    callback_t previous;
    completion_item_ptr_t expired;
    {
        std::lock_guard lock (_mutex);
        auto entry = find_pending (_entries, id);
        if (entry == _entries.end () || !admits (entry->second.scope, submitted))
            return false;
        if (entry->second.deadline > _now ()) {
            previous = std::exchange (entry->second.completion->callback, std::move (callback));
            entry->second.target_routing_id = std::move (target_routing_id);
            if (submitted)
                entry->second.submitted = true;
            if (submission)
                submission->begin (*this, id, *entry->second.completion);
        } else
            expired = take_completion (entry->second);
    }
    if (!expired)
        return true;
    expired->cancellation.reset ();
    notify (std::move (expired), operation_terminal_t::timed_out,
            result_t<zlink::message_t>::success ({}));
    return false;
}

operation_submission_t operation_registry_state_t::begin_submission (const call_id_t &id)
{
    operation_submission_t submission;
    std::lock_guard lock (_mutex);
    const auto entry = find_pending (_entries, id);
    if (entry != _entries.end () && admits (entry->second.scope, entry->second.submitted))
        submission.begin (*this, id, *entry->second.completion);
    return submission;
}

bool operation_registry_state_t::mark_submitted (const call_id_t &id) noexcept
{
    std::lock_guard lock (_mutex);
    const auto entry = find_pending (_entries, id);
    if (entry == _entries.end () || !admits (entry->second.scope))
        return false;
    entry->second.submitted = true;
    return true;
}

std::size_t operation_registry_state_t::cancel_unsent (clock_t::time_point deadline)
{
    operation_completion_chain_t completions;
    {
        std::lock_guard lock (_mutex);
        if (!_drain_deadline)
            _drain_deadline = deadline;
        if (!_closed) {
            for (auto &[id, pending] : _entries) {
                static_cast<void> (id);
                if (pending.completion && !admits (pending.scope, pending.submitted))
                    completions.append (take_completion (pending), operation_terminal_t::shutdown);
            }
        }
    }
    const auto cancelled = completions.size;
    post_completions (std::move (completions));
    return cancelled;
}

bool operation_registry_state_t::is_draining () const noexcept
{
    std::lock_guard lock (_mutex);
    return _drain_deadline.has_value () || _closed;
}

std::optional<operation_registry_state_t::clock_t::time_point>
operation_registry_state_t::deadline (const call_id_t &id) const
{
    std::lock_guard lock (_mutex);
    const auto entry = find_pending (_entries, id);
    return entry == _entries.end () ? std::nullopt : std::optional{entry->second.deadline};
}

bool operation_registry_state_t::contains (const call_id_t &id) const
{
    std::lock_guard lock (_mutex);
    return find_pending (_entries, id) != _entries.end ();
}

std::size_t
operation_registry_state_t::fail_target (const std::vector<std::uint8_t> &target_routing_id,
                                         operation_terminal_t terminal)
{
    if (target_routing_id.empty () || terminal == operation_terminal_t::completed)
        throw std::invalid_argument ("target failure requires a target and failure terminal");
    operation_completion_chain_t completions;
    {
        std::lock_guard lock (_mutex);
        for (auto entry = _entries.begin (); entry != _entries.end ();) {
            if (!entry->second.completion || entry->second.target_routing_id != target_routing_id) {
                ++entry;
                continue;
            }
            completions.append (take_completion (entry->second), terminal);
            ++entry;
        }
    }
    const auto failed = completions.size;
    post_completions (std::move (completions));
    return failed;
}

task_t<std::size_t> operation_registry_state_t::expire (clock_t::time_point now)
{
    if (!_owner || runtime::state_lane_t::current () == _owner)
        return task_t<std::size_t> (result_t<std::size_t>::success (expire_on_owner (now)));

    auto completion = std::make_shared<task_completion_source_t<std::size_t>> ();
    auto task = completion->task ();
    auto deliver = [completion, dispatcher = detail::borrow_completion_dispatcher ()] (
                     result_t<std::size_t> result) {
        detail::dispatch_completion (
          [completion, result = std::move (result)] () mutable {
              completion->complete (std::move (result));
          },
          false, completion.get (), dispatcher);
    };
    // C1 serializes admission with close, so a closed registry never touches
    // its borrowed lane. TryPost cannot run the turn inline under this mutex.
    std::lock_guard lock (_mutex);
    if (_closed
        || !_owner->try_post (
          [self = shared_from_this (), now, deliver] {
              try {
                  deliver (result_t<std::size_t>::success (self->expire_on_owner (now)));
              }
              catch (...) {
                  deliver (detail::current_exception_result<std::size_t> ());
              }
          },
          [deliver] (std::exception_ptr error) {
              deliver (detail::result_access_t::failure<std::size_t> (std::move (error)));
          })) {
        deliver (result_t<std::size_t>::failure (framework_error_kind_t::shutting_down,
                                                 "operation registry owner is closed"));
    }
    return task;
}

std::size_t operation_registry_state_t::expire_on_owner (clock_t::time_point now)
{
    operation_completion_chain_t completions;
    {
        std::unique_lock lock (_mutex);
        const auto visit = next_deadline ();
        if (!visit || now < *visit)
            return 0;
        const auto started = _now ();
        if (_visit_slot == deadline_slot_count) {
            _scan_minimum_deadline =
              now + deadline_tick_duration * static_cast<int> (deadline_slot_count);
            _visit_slot = 0;
            _deadline_cursor = _deadline_heads[0];
        }
        // The same index supplies both cleanup and the next deadline. Budget exhaustion
        // retains the cursor and the due reservation; completion never edits either.
        while (_visit_slot < deadline_slot_count) {
            if (!_deadline_cursor) {
                if (++_visit_slot < deadline_slot_count)
                    _deadline_cursor = _deadline_heads[_visit_slot];
                continue;
            }
            if (_now () - started >= runtime::dispatch_limits::receive_batch_time)
                break;
            auto *current = _deadline_cursor;
            _deadline_cursor = current->deadline_next;
            completion_item_ptr_t completion;
            if (current->completion && current->deadline <= now)
                completion = take_completion (*current);
            const bool live = bool (current->completion);
            if (completion)
                completions.append (std::move (completion), operation_terminal_t::timed_out);
            if (!live)
                unindex_deadline (*current);
            else
                _scan_minimum_deadline = std::min (_scan_minimum_deadline, current->deadline);
        }
        if (_visit_slot == deadline_slot_count) {
            _next_visit.store (_index_size ? _scan_minimum_deadline.time_since_epoch ().count ()
                                           : clock_t::duration::max ().count (),
                               std::memory_order_release);
        }
        const bool reschedule = _deadline_visit && _deadline_changed;
        lock.unlock ();
        if (reschedule)
            _deadline_changed ();
    }
    const auto expired = completions.size;
    post_completions (std::move (completions));
    return expired;
}

std::optional<operation_registry_state_t::clock_t::time_point>
operation_registry_state_t::next_deadline () const
{
    const auto ticks = _next_visit.load (std::memory_order_acquire);
    return ticks == clock_t::duration::max ().count ()
             ? std::nullopt
             : std::optional{clock_t::time_point{clock_t::duration{ticks}}};
}

std::size_t operation_registry_state_t::index_size () const
{
    return _index_size.load (std::memory_order_acquire);
}

std::size_t operation_registry_state_t::shutdown ()
{
    operation_completion_chain_t completions;
    {
        std::lock_guard lock (_mutex);
        if (!_closed) {
            _closed = true;
            for (auto &[id, pending] : _entries) {
                static_cast<void> (id);
                if (pending.completion)
                    completions.append (take_completion (pending), operation_terminal_t::shutdown);
            }
            // Entries also own storage for publications not yet indexed on the lane.
            if (!_entries.empty ()) {
                if (_owner && runtime::state_lane_t::current () != _owner) {
                    // FIFO follows every accepted index publication. The state, including
                    // retired entries, outlives the public registry until cleanup finishes.
                    (void) _owner->try_post ([self = shared_from_this ()] {
                        std::lock_guard lock (self->_mutex);
                        self->clear_deadlines ();
                    });
                    // A closing lane may reject cleanup while its final turn runs.
                    // The last state reference then clears storage in the destructor.
                } else {
                    clear_deadlines ();
                }
            }
        }
    }
    const auto stopped = completions.size;
    post_completions (std::move (completions));
    // A callback cannot wait for its own reservation. Other completion turns
    // still drain before registry shutdown returns.
    if (detail::current_completion_owner () != _drain_state.get ())
        _drain_state->wait ();
    return stopped;
}

std::size_t operation_registry_state_t::size () const
{
    std::lock_guard lock (_mutex);
    return _pending_count;
}

std::size_t operation_registry_state_t::drain_blocking_size () const
{
    std::lock_guard lock (_mutex);
    return _drain_blocking_count;
}

operation_registry_t::operation_registry_t () : operation_registry_t (&clock_t::now)
{
}
operation_registry_t::operation_registry_t (now_t now, std::function<void ()> changed) :
    _state (std::make_shared<operation_registry_state_t> (now, std::move (changed)))
{
}
operation_registry_t::operation_registry_t (runtime::state_lane_t &owner,
                                            now_t now,
                                            std::function<void ()> changed) :
    _state (std::make_shared<operation_registry_state_t> (owner, now, std::move (changed)))
{
}
operation_registry_t::~operation_registry_t () noexcept
{
    _state->shutdown ();
}
std::shared_ptr<operation_registry_t>
operation_registry_t::create_scheduled (runtime::state_lane_t &owner)
{
    auto registry = std::make_shared<operation_registry_t> (owner);
    const std::weak_ptr<operation_registry_state_t> weak = registry->_state;
    registry->_state->_deadline_changed = [weak] {
        if (const auto active = weak.lock ())
            active->reserve_deadline_visit (weak);
    };
    return registry;
}

std::optional<operation_registry_t::request_identity_t>
operation_registry_t::request_identity (call_id_t id, call_id_t operation) const
{
    return _state->request_identity (std::move (id), std::move (operation));
}

bool operation_registry_t::register_operation (call_id_t id,
                                               clock_t::time_point deadline,
                                               callback_t &&callback,
                                               std::vector<std::uint8_t> target_routing_id,
                                               mesh_request_metric_t request_metric,
                                               std::optional<request_identity_t> request,
                                               std::stop_token cancellation,
                                               operation_submission_t *submission,
                                               bool submitted,
                                               operation_scope_t scope)
{
    return _state->register_operation (std::move (id), std::move (deadline), std::move (callback),
                                       std::move (target_routing_id), std::move (request_metric),
                                       std::move (request), std::move (cancellation), submission,
                                       submitted, scope);
}

bool operation_registry_t::continue_operation (call_id_t id,
                                               callback_t &&callback,
                                               std::vector<std::uint8_t> target_routing_id,
                                               operation_submission_t *submission,
                                               bool submitted)
{
    return _state->continue_operation (id, std::move (callback), std::move (target_routing_id),
                                       submission, submitted);
}

operation_submission_t operation_registry_t::begin_submission (const call_id_t &id)
{
    return _state->begin_submission (id);
}

bool operation_registry_t::mark_submitted (const call_id_t &id) noexcept
{
    return _state->mark_submitted (id);
}

std::size_t operation_registry_t::cancel_unsent (clock_t::time_point deadline)
{
    return _state->cancel_unsent (deadline);
}

bool operation_registry_t::is_draining () const noexcept
{
    return _state->is_draining ();
}

std::optional<operation_registry_t::clock_t::time_point>
operation_registry_t::deadline (const call_id_t &id) const
{
    return _state->deadline (id);
}

bool operation_registry_t::contains (const call_id_t &id) const
{
    return _state->contains (std::move (id));
}

std::size_t operation_registry_t::fail_target (const std::vector<std::uint8_t> &target_routing_id,
                                               operation_terminal_t terminal)
{
    return _state->fail_target (std::move (target_routing_id), std::move (terminal));
}

bool operation_registry_t::complete (const call_id_t &id, completion_payload_t payload)
{
    return _state->complete (std::move (id), std::move (payload));
}

bool operation_registry_t::complete (const call_id_t &id,
                                     completion_payload_t payload,
                                     before_dispatch_t before_dispatch,
                                     operation_terminal_t request_terminal)
{
    return _state->complete (std::move (id), std::move (payload), std::move (before_dispatch),
                             std::move (request_terminal));
}

bool operation_registry_t::complete_async (const call_id_t &id,
                                           std::function<task_t<void> ()> before_dispatch)
{
    return _state->complete_async (std::move (id), std::move (before_dispatch));
}

bool operation_registry_t::cancel (const call_id_t &id)
{
    return _state->cancel (std::move (id));
}

bool operation_registry_t::fail (const call_id_t &id,
                                 operation_terminal_t terminal,
                                 completion_payload_t payload)
{
    return _state->fail (std::move (id), std::move (terminal), std::move (payload));
}

bool operation_registry_t::fail (const call_id_t &id,
                                 operation_terminal_t terminal,
                                 completion_payload_t payload,
                                 before_dispatch_t before_dispatch,
                                 std::optional<operation_terminal_t> request_terminal)
{
    return _state->fail (std::move (id), std::move (terminal), std::move (payload),
                         std::move (before_dispatch), std::move (request_terminal));
}

bool operation_registry_t::unregister (const call_id_t &id)
{
    return _state->unregister (std::move (id));
}

task_t<std::size_t> operation_registry_t::expire (clock_t::time_point now)
{
    return _state->expire (std::move (now));
}

std::optional<operation_registry_t::clock_t::time_point>
operation_registry_t::next_deadline () const
{
    return _state->next_deadline ();
}

std::size_t operation_registry_t::shutdown ()
{
    // A delivered callback may release the public registry while shutdown drains.
    const auto state = _state;
    return state->shutdown ();
}

std::size_t operation_registry_t::size () const
{
    return _state->size ();
}

std::size_t operation_registry_t::drain_blocking_size () const
{
    return _state->drain_blocking_size ();
}

std::size_t operation_registry_t::index_size () const
{
    return _state->index_size ();
}

} // namespace zlink::framework::runtime::foundation
