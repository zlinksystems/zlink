/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "actor_gateway_runtime.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/stateful/stream_session_registry.hpp"

namespace zlink::framework::detail
{

bool restore_session_stream_on_lane (const std::shared_ptr<actor_gateway_state_t> &state,
                                     const std::string &actor_id,
                                     const std::string &session_id,
                                     std::uint64_t binding_token,
                                     actor_session_binding_snapshot_t snapshot);

class bound_session_delivery_fence_t
{
  public:
    explicit bound_session_delivery_fence_t (std::shared_ptr<actor_gateway_state_t> state) :
        _state (std::move (state))
    {
    }

    bool try_add ()
    {
        std::lock_guard lock (_mutex);
        if (_sealed)
            return false;
        ++_pending;
        return true;
    }

    void complete (result_t<void> result)
    {
        std::function<void (result_t<void>)> settled;
        std::optional<result_t<void>> terminal;
        {
            std::lock_guard lock (_mutex);
            if (!result && !_failure)
                _failure.emplace (std::move (result));
            if (_pending != 0)
                --_pending;
            take_terminal_unlocked (settled, terminal);
        }
        if (settled) {
            invoke_settled (settled, std::move (*terminal));
        }
    }

    void seal (result_t<void> result, std::function<void (result_t<void>)> settled)
    {
        std::function<void (result_t<void>)> ready;
        std::optional<result_t<void>> terminal;
        {
            std::lock_guard lock (_mutex);
            if (!result && !_failure)
                _failure.emplace (std::move (result));
            _sealed = true;
            _settled = std::move (settled);
            take_terminal_unlocked (ready, terminal);
        }
        if (ready) {
            invoke_settled (ready, std::move (*terminal));
        }
    }

  private:
    void invoke_settled (const std::function<void (result_t<void>)> &settled,
                         result_t<void> terminal) noexcept
    {
        try {
            settled (std::move (terminal));
        }
        catch (...) {
            dispatch_error_reporter_t (_state->dispatch).report_lazy ([&] {
                return message_dispatch_error_event_t{
                  .surface = dispatch_error_surface_t::spot_actor,
                  .message_kind = dispatch_message_kind_t::control,
                  .reason = dispatch_error_reason_t::handler_exception,
                  .action = dispatch_error_action_t::drop,
                  .exception = std::current_exception ()};
            });
        }
    }

    void take_terminal_unlocked (std::function<void (result_t<void>)> &settled,
                                 std::optional<result_t<void>> &terminal)
    {
        if (!_sealed || _pending != 0 || !_settled)
            return;
        settled = std::move (_settled);
        terminal.emplace (_failure ? std::move (*_failure) : result_t<void>::success ());
    }

    std::shared_ptr<actor_gateway_state_t> _state;
    std::mutex _mutex;
    std::size_t _pending = 0;
    bool _sealed = false;
    std::optional<result_t<void>> _failure;
    std::function<void (result_t<void>)> _settled;
};

} // namespace zlink::framework::detail

namespace zlink::framework::actor_gateway_detail
{

inline constexpr std::uint16_t actor_binding_generation = 1;

void require_valid_raw_message (const zlink::message_t &message);
using session_relay_queue_key_t = detail::actor_gateway_state_t::session_relay_queue_key_t;

struct queued_session_disconnect_t
{
    std::shared_ptr<detail::session_disconnect_t> disconnect;
    // Set when the caller has to call start_session_relays after the lane turn.
    std::optional<session_relay_queue_key_t> start;
};
/* The one way a disconnect reaches the Actor: behind the relays its binding
 * queued. A binding disconnected before keeps its first notification. */
queued_session_disconnect_t
queue_session_disconnect_on_lane (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                                  detail::actor_record_t &record,
                                  detail::session_disconnect_snapshot_t capture,
                                  detail::session_disconnect_cleanup_t cleanup,
                                  detail::bound_session_stop_reason_t reason);
void start_session_relays (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                           const session_relay_queue_key_t &key);
/* Ends the wait of one binding at the lifecycle deadline: refuses its relays
 * that are still queued and submits its notification (§7). */
void submit_overdue_session_disconnect (const std::shared_ptr<detail::actor_gateway_state_t> &state,
                                        const session_relay_queue_key_t &key);

void observe_bound_session_write (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  std::string actor_id,
  task_t<void> task,
  std::shared_ptr<detail::bound_session_delivery_fence_t> fence = {});
actor_ref_t merge_actor_type (const actor_ref_t &candidate, const actor_ref_t &current);
bool actor_types_compatible (const actor_ref_t &left, const actor_ref_t &right) noexcept;
std::string join_completion_delivery_key (const actor_ref_t &actor_ref);
std::shared_ptr<detail::session_disconnect_t>
actor_disconnect_terminal (const std::shared_ptr<detail::session_disconnect_t> &current = {});
void trace_detached_bound_session_send_failure (
  const std::shared_ptr<detail::actor_gateway_state_t> &state,
  const std::string &actor_id,
  std::string_view result,
  message_flow_reason_t reason,
  const zlink::routing_id_t *session_rid,
  const std::string *session_rid_hex);

} // namespace zlink::framework::actor_gateway_detail
