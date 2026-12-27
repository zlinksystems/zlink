/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/operations/call_id.hpp"
#include "runtime/protocol/operation_reply.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/foundation/operation_terminal.hpp"
#include "runtime/diagnostics/mesh_request_metrics.hpp"

#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/dispatch/request_task.hpp>

#include <chrono>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <unordered_map>
#include <utility>
#include <vector>

namespace zlink::framework
{
struct location_owner_token_t;
namespace detail
{
struct deadline_state_t;
}
}

namespace zlink::framework::runtime::foundation
{

using call_id_t = runtime::call_id_t;
struct operation_registry_state_t;

struct completion_payload_t
{
    using frame_t = result_t<zlink::message_t>;
    using sealed_t = std::shared_ptr<const service::v1::SessionRelocationSealed>;

    bool submitted_to_binding = false;

    completion_payload_t () : _value (frame_t::success ({})) {}
    completion_payload_t (zlink::message_t message) :
        _value (frame_t::success (std::move (message)))
    {
    }
    completion_payload_t (frame_t frame) : _value (std::move (frame)) {}
    completion_payload_t (protocol::operation_reply_t reply) : _value (std::move (reply)) {}
    completion_payload_t (protocol::reply_header_t status) :
        _value (protocol::operation_reply_t{status, {}})
    {
    }
    completion_payload_t (sealed_t sealed) : _value (std::move (sealed)) {}

    const frame_t &frame () const noexcept
    {
        if (const auto *frame = std::get_if<frame_t> (&_value))
            return *frame;
        static const auto empty = frame_t::success ({});
        return empty;
    }

    frame_t take_frame () &&
    {
        if (auto *frame = std::get_if<frame_t> (&_value))
            return std::move (*frame);
        return frame_t::success ({});
    }

    const protocol::reply_header_t *reply_status () const noexcept
    {
        const auto *reply = std::get_if<protocol::operation_reply_t> (&_value);
        if (!reply)
            return nullptr;
        return std::visit (
          [] (const auto &value) -> const protocol::reply_header_t * {
              using value_t = std::decay_t<decltype (value)>;
              if constexpr (std::is_same_v<value_t, protocol::reply_header_t>)
                  return &value;
              else if constexpr (requires { value.header; })
                  return &value.header;
              else
                  return nullptr;
          },
          reply->value);
    }

    template <typename T> T *typed_reply () noexcept
    {
        auto *reply = std::get_if<protocol::operation_reply_t> (&_value);
        return reply ? std::get_if<T> (&reply->value) : nullptr;
    }

    template <typename T> T take_typed_reply ()
    {
        if (auto *value = typed_reply<T> ())
            return std::move (*value);
        T value{};
        if (const auto *status = typed_reply<protocol::reply_header_t> ())
            value.header = *status;
        return value;
    }

    const protocol::application_payload_t *application () const noexcept
    {
        const auto *reply = std::get_if<protocol::operation_reply_t> (&_value);
        return reply && reply->application ? &*reply->application : nullptr;
    }

    protocol::application_payload_t *application () noexcept
    {
        return const_cast<protocol::application_payload_t *> (std::as_const (*this).application ());
    }

    const sealed_t *sealed () const noexcept { return std::get_if<sealed_t> (&_value); }

  private:
    std::variant<frame_t, protocol::operation_reply_t, sealed_t> _value;
};

// The pending entry carries the receiver and its admission phase together.
// Copies share receiver ownership; synchronous codec projections add no task state.
class completion_sink_t
{
    using frame_callback_t =
      detail::request_callback_t<operation_terminal_t, result_t<zlink::message_t>>;
    using reply_callback_t = detail::request_callback_t<operation_terminal_t, completion_payload_t>;

  public:
    completion_sink_t () = default;
    completion_sink_t (std::nullptr_t) {}
    template <typename TCallback>
        requires (!std::is_same_v<std::decay_t<TCallback>, completion_sink_t>)
    completion_sink_t (TCallback &&callback) :
        _complete (frame_callback_t (std::forward<TCallback> (callback)))
    {
    }

    template <typename TOwner, typename TInvoke>
    completion_sink_t (std::shared_ptr<TOwner> owner, TInvoke)
    {
        if constexpr (std::is_invocable_v<TInvoke, TOwner &, operation_terminal_t,
                                          completion_payload_t>) {
            _complete = reply_callback_t (std::move (owner), TInvoke{});
        } else {
            _complete = frame_callback_t (std::move (owner), TInvoke{});
        }
    }

    template <typename TCallback> static completion_sink_t with_reply (TCallback &&callback)
    {
        completion_sink_t sink;
        sink._complete = reply_callback_t (std::forward<TCallback> (callback));
        return sink;
    }

    explicit operator bool () const noexcept
    {
        return std::visit ([] (const auto &callback) { return bool (callback); }, _complete);
    }
    std::shared_ptr<void> completion_storage () const noexcept
    {
        return std::visit ([] (const auto &callback) { return callback.completion_storage (); },
                           _complete);
    }
    completion_sink_t &&with_admission (std::shared_ptr<task_completion_source_t<void>> admitted) &&
    {
        _admitted = std::move (admitted);
        return std::move (*this);
    }
    void operator() (operation_terminal_t terminal, completion_payload_t payload) const;

  private:
    static result_t<zlink::message_t> take_frame (operation_terminal_t &terminal,
                                                  completion_payload_t payload);
    std::variant<frame_callback_t, reply_callback_t> _complete;
    std::shared_ptr<task_completion_source_t<void>> _admitted;
};

struct operation_completion_item_t;

// Covers one submission of a registered operation, from before it starts until
// the registry holds what it left waiting. A terminal taken meanwhile stays here
// and is reported by end(), after the waiting submission is withdrawn. So no
// caller observes a failure while its own submission can still start another one.
class operation_submission_t
{
  public:
    operation_submission_t () = default;
    operation_submission_t (operation_submission_t &&other) noexcept :
        _registry (std::exchange (other._registry, nullptr)),
        _id (std::exchange (other._id, {})),
        _item (std::exchange (other._item, nullptr))
    {
    }
    operation_submission_t &operator= (operation_submission_t &&) = delete;
    ~operation_submission_t () { finish (); }

    explicit operator bool () const noexcept { return _item != nullptr; }
    // Atomically marks the operation submitted under C1's mutex. Returns false
    // once draining, close, timeout, or cancellation has claimed it.
    bool commit_submit () noexcept;
    // `waiting` is set only when the submission still waits for admission.
    void end (std::unique_ptr<waiting_submission_t> waiting = {}) noexcept;

  private:
    friend class operation_registry_state_t;
    void begin (operation_registry_state_t &registry,
                call_id_t id,
                operation_completion_item_t &item) noexcept;
    void finish () noexcept;
    operation_registry_state_t *_registry = nullptr;
    call_id_t _id{};
    // Whoever ends later, this submission or the terminal, owns the item.
    operation_completion_item_t *_item = nullptr;
};

// Session cleanup waits for Core admission. A relocation unit waits for its reply.
enum class operation_scope_t
{
    request,
    one_way,
    session_cleanup,
    relocation_unit
};

class operation_registry_t
{
  public:
    using clock_t = std::chrono::steady_clock;
    using callback_t = completion_sink_t;
    using before_dispatch_t = std::function<void ()>;
    // The management budget reads this clock; tests inject a deterministic one.
    using now_t = clock_t::time_point (*) ();

    struct request_identity_t
    {
        call_id_t operation;
        std::shared_ptr<const location_owner_token_t> lease;
    };
    std::optional<request_identity_t> request_identity (call_id_t id, call_id_t operation) const;

    operation_registry_t ();
    operation_registry_t (const operation_registry_t &) = delete;
    operation_registry_t &operator= (const operation_registry_t &) = delete;
    // The scheduler posts management visits to the existing owner lane.
    static std::shared_ptr<operation_registry_t> create_scheduled (runtime::state_lane_t &owner);
    explicit operation_registry_t (now_t now, std::function<void ()> deadline_changed = {});
    explicit operation_registry_t (runtime::state_lane_t &owner,
                                   now_t now = &clock_t::now,
                                   std::function<void ()> deadline_changed = {});
    ~operation_registry_t () noexcept;

    // A caller that submits right away passes `submission`; it begins together
    // with the publication of the entry.
    bool register_operation (call_id_t id,
                             clock_t::time_point deadline,
                             callback_t &&callback,
                             std::vector<std::uint8_t> target_routing_id = {},
                             mesh_request_metric_t request_metric = {},
                             std::optional<request_identity_t> request = {},
                             std::stop_token cancellation = {},
                             operation_submission_t *submission = nullptr,
                             bool submitted = false,
                             operation_scope_t scope = operation_scope_t::request);
    bool continue_operation (call_id_t id,
                             callback_t &&callback,
                             std::vector<std::uint8_t> target_routing_id = {},
                             operation_submission_t *submission = nullptr,
                             bool submitted = false);
    // Empty when the operation's terminal is already taken.
    operation_submission_t begin_submission (const call_id_t &id);
    // Atomically marks an already-registered operation submitted under C1.
    bool mark_submitted (const call_id_t &id) noexcept;
    // A host drain keeps termination controls open until its original deadline.
    std::size_t cancel_unsent (clock_t::time_point deadline = clock_t::time_point::min ());
    bool is_draining () const noexcept;
    std::optional<clock_t::time_point> deadline (const call_id_t &id) const;
    bool contains (const call_id_t &id) const;
    std::size_t fail_target (const std::vector<std::uint8_t> &target_routing_id,
                             operation_terminal_t terminal);
    bool complete (const call_id_t &id, completion_payload_t payload);
    // The delivery terminal and request metric can observe different outcomes.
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
    // An already reserved visit survives terminal removal, including the last entry.
    std::optional<clock_t::time_point> next_deadline () const;
    std::size_t shutdown ();
    std::size_t size () const;
    std::size_t drain_blocking_size () const;
    std::size_t index_size () const;

  private:
    std::shared_ptr<operation_registry_state_t> _state;
};

} // namespace zlink::framework::runtime::foundation
