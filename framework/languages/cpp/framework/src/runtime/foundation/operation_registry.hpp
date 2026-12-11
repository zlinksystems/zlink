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
    result_t<zlink::message_t> frame = result_t<zlink::message_t>::success ({});
    protocol::operation_reply_value_t reply;
    std::shared_ptr<protocol::application_payload_t> application;

    completion_payload_t () = default;
    completion_payload_t (zlink::message_t message) :
        frame (result_t<zlink::message_t>::success (std::move (message)))
    {
    }
    completion_payload_t (result_t<zlink::message_t> frame) : frame (std::move (frame)) {}
    completion_payload_t (protocol::operation_reply_t reply) :
        reply (std::move (reply.value)), application (std::move (reply.application))
    {
    }

    completion_payload_t (protocol::reply_header_t status) : reply (status) {}

    const protocol::reply_header_t *reply_status () const noexcept
    {
        return std::visit (
          [] (const auto &value) -> const protocol::reply_header_t * {
              using value_t = std::decay_t<decltype (value)>;
              if constexpr (std::is_same_v<value_t, std::monostate>)
                  return nullptr;
              else if constexpr (std::is_same_v<value_t, protocol::reply_header_t>)
                  return &value;
              else
                  return &value.header;
          },
          reply);
    }

    template <typename T> T take_typed_reply ()
    {
        if (auto *value = std::get_if<T> (&reply))
            return std::move (*value);
        T value{};
        if (const auto *status = std::get_if<protocol::reply_header_t> (&reply))
            value.header = *status;
        return value;
    }
};

// The pending entry carries the receiver and its admission phase together.
// Copies share receiver ownership; synchronous codec projections add no task state.
class completion_sink_t
{
  public:
    completion_sink_t () = default;
    completion_sink_t (std::nullptr_t) {}
    template <typename TCallback>
        requires (!std::is_same_v<std::decay_t<TCallback>, completion_sink_t>)
    completion_sink_t (TCallback &&callback)
    {
        if constexpr (requires { static_cast<bool> (callback); }) {
            if (!callback)
                return;
        }
        _complete = [callback = std::forward<TCallback> (callback)] (
                      operation_terminal_t terminal, completion_payload_t payload) mutable {
            auto frame = take_frame (terminal, std::move (payload));
            callback (terminal, std::move (frame));
        };
    }

    template <typename TOwner, typename TInvoke>
    completion_sink_t (std::shared_ptr<TOwner> owner, TInvoke) :
        _complete (std::move (owner), [] (TOwner &stored, operation_terminal_t terminal,
                                         completion_payload_t payload) {
            if constexpr (std::is_invocable_v<TInvoke, TOwner &, operation_terminal_t,
                                              completion_payload_t>)
                TInvoke{} (stored, terminal, std::move (payload));
            else {
                auto frame = take_frame (terminal, std::move (payload));
                TInvoke{} (stored, terminal, std::move (frame));
            }
        })
    {
    }

    template <typename TCallback> static completion_sink_t with_reply (TCallback &&callback)
    {
        completion_sink_t sink;
        sink._complete = std::forward<TCallback> (callback);
        return sink;
    }

    explicit operator bool () const noexcept { return bool (_complete); }
    std::shared_ptr<void> completion_storage () const noexcept
    {
        return _complete.completion_storage ();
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
    detail::request_callback_t<operation_terminal_t, completion_payload_t> _complete;
    std::shared_ptr<task_completion_source_t<void>> _admitted;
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

    bool register_operation (call_id_t id,
                             clock_t::time_point deadline,
                             callback_t &&callback,
                             std::vector<std::uint8_t> target_routing_id = {},
                             mesh_request_metric_t request_metric = {},
                             std::optional<request_identity_t> request = {},
                             std::stop_token cancellation = {});
    bool continue_operation (call_id_t id,
                             callback_t &&callback,
                             std::vector<std::uint8_t> target_routing_id = {});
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
    bool fail (const call_id_t &id,
               operation_terminal_t terminal,
               completion_payload_t payload = {});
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
    std::size_t index_size () const;

  private:
    std::shared_ptr<operation_registry_state_t> _state;
};

} // namespace zlink::framework::runtime::foundation
