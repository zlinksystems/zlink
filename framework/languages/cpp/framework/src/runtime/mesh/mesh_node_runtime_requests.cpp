/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/mesh_node_runtime_internal.hpp"
#include "runtime/mesh/mesh_metadata_codec.hpp"
#include "runtime/messaging/request_failure_mapper.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string_view>
#include <utility>

namespace wire_pb = ::zlink::framework::service::v1;

namespace zlink::framework::detail
{
using mesh_node_runtime_internal::configuration_error;

result_t<mesh_node_runtime_t::operation_completion_t>
mesh_node_runtime_t::wait_for_completion (const host::pending_operation_t &operation,
                                          std::chrono::milliseconds timeout,
                                          std::optional<zlink::routing_id_t> target)
{
    struct completion_wait_scope_t final
    {
        completion_wait_scope_t (std::atomic_uint64_t &count,
                                 std::condition_variable &settled,
                                 bool active) :
            count (count), settled (settled), active (active)
        {
            if (active)
                count.fetch_add (1, std::memory_order_acq_rel);
        }
        ~completion_wait_scope_t ()
        {
            if (active) {
                count.fetch_sub (1, std::memory_order_acq_rel);
                settled.notify_all ();
            }
        }
        std::atomic_uint64_t &count;
        std::condition_variable &settled;
        bool active;
    } completion_wait (_active_completion_waiters, _completion_ready,
                       target
                         && (!routing_id () || target->to_bytes () != routing_id ()->to_bytes ()));
    struct wait_state_t
    {
        std::mutex mutex;
        std::condition_variable ready;
        std::optional<result_t<operation_completion_t>> result;
    };
    auto state = std::make_shared<wait_state_t> ();
    auto pending = operation.completion->task ();
    detail::observe_task_completion (pending, [state] (const auto &result) {
        {
            std::lock_guard lock (state->mutex);
            state->result.emplace (result);
        }
        state->ready.notify_one ();
    });
    std::unique_lock lock (state->mutex);
    if (!state->ready.wait_for (lock, timeout, [&] { return state->result.has_value (); })) {
        const auto local = routing_id ();
        const bool targets_local_node =
          target && local && target->to_bytes () == local->to_bytes ();
        if (target && !targets_local_node
            && !_node->transport ().topology ().peer (target->to_bytes ())) {
            return result_t<operation_completion_t>::failure (
              framework_error_kind_t::unavailable,
              "MeshNode target RouteMesh peer became unavailable");
        }
        return detail::boundary_failure<operation_completion_t> (
          detail::boundary_error_t::timed_out, "MeshNode operation timed out");
    }
    return std::move (*state->result);
}

task_t<mesh_node_runtime_t::operation_completion_t>
mesh_node_runtime_t::await_completion (const host::pending_operation_t &operation)
{
    return operation.completion->task ();
}

namespace
{
std::exception_ptr request_completion_failure (std::uint32_t terminal,
                                               std::uint32_t failure_code,
                                               std::string_view operation_name)
{
    if (terminal == wire_pb::REQUEST_TERMINAL_RESULT_OK)
        return {};
    return std::make_exception_ptr (
      runtime::messaging::request_failure_mapper_t{}.reply_header_exception (
        terminal, failure_code, std::string (operation_name)));
}

std::exception_ptr
request_completion_failure (const result_t<host::operation_completion_t> &completion,
                            std::string_view operation_name)
{
    if (!completion)
        return completion.exception ();
    const auto &record = completion.value ().record;
    return request_completion_failure (static_cast<std::uint32_t> (record.terminal_result),
                                       static_cast<std::uint32_t> (record.failure_errno),
                                       operation_name);
}

result_t<result_t<runtime::messaging::message_parts_t>>
decode_request_reply (const result_t<host::operation_completion_t> &result,
                      std::string_view operation_name)
try {
    using reply_result_t = result_t<runtime::messaging::message_parts_t>;
    auto failure = request_completion_failure (result, operation_name);
    auto reply = failure ? detail::result_access_t::failure<runtime::messaging::message_parts_t> (
                             std::move (failure))
                         : reply_result_t::success (
                             runtime::messaging::message_parts_t::borrow (result.value ().parts));
    return result_t<reply_result_t>::success (std::move (reply));
}
catch (...) {
    return detail::current_exception_result<result_t<runtime::messaging::message_parts_t>> ();
}

}

task_t<void> mesh_node_runtime_t::register_actor_request (
  host::pending_operation_t &operation,
  std::chrono::milliseconds timeout,
  std::shared_ptr<task_completion_source_t<void>> admitted)
{
    if (!_node)
        throw framework_exception_t (framework_error_kind_t::unavailable,
                                     "Actor request source has not started");
    co_await _node->register_actor_request (operation, timeout);
    observe_request_failure (operation, admitted, "Actor request");
}

void mesh_node_runtime_t::prepare_actor_request_reply (
  host::pending_operation_t &operation,
  request_receiver_t<result_t<runtime::messaging::message_parts_t>> receiver)
{
    operation.receiver = [receiver] (const auto &result) mutable {
        receiver.complete (decode_request_reply (result, "Actor request"));
    };
    auto completion = operation.completion->task ();
    observe_task_terminal (completion, [fail = receiver.fail_public] (const auto &result) {
        if (auto failure = request_completion_failure (result, "Actor request"))
            fail (std::move (failure));
    });
}

void mesh_node_runtime_t::observe_request_failure (
  const host::pending_operation_t &operation,
  const std::shared_ptr<task_completion_source_t<void>> &admitted,
  std::string_view operation_name)
{
    auto completion = await_completion (operation);
    detail::observe_task_terminal (completion, [admitted, operation_name] (const auto &result) {
        if (auto failure = request_completion_failure (result, operation_name))
            admitted->complete (detail::result_access_t::failure<void> (std::move (failure)));
    });
}

task_t<result_t<runtime::messaging::message_parts_t>>
mesh_node_runtime_t::await_request_reply (const host::pending_operation_t &operation,
                                          std::string_view operation_name)
{
    using reply_result_t = result_t<runtime::messaging::message_parts_t>;
    auto completion = await_completion (operation);
    return detail::project_task_terminal<reply_result_t> (
      completion, [operation_name] (const result_t<host::operation_completion_t> &result) {
          return decode_request_reply (result, operation_name);
      });
}

std::optional<zlink::submit_result_t>
mesh_node_runtime_t::classify_node_target_from_topology (const zlink::routing_id_t &target,
                                                         bool &unknown) const
{
    using node_target_t = runtime::mesh::raw_mesh_node_owner_t::node_target_t;
    const auto classified =
      _node->transport ().classify_node_target ({target.data (), target.size ()});
    unknown = classified == node_target_t::unknown;
    if (classified == node_target_t::object_client)
        return zlink::submit_result_t::not_found;
    return std::nullopt;
}

task_t<std::optional<zlink::submit_result_t>>
mesh_node_runtime_t::classify_unknown_node_target (const zlink::routing_id_t &target) const
{
    if (!_user_spot_store)
        return task_t<std::optional<zlink::submit_result_t>> (
          result_t<std::optional<zlink::submit_result_t>>::success (std::nullopt));
    return lookup_unknown_node_target (target);
}

task_t<std::optional<zlink::submit_result_t>>
mesh_node_runtime_t::lookup_unknown_node_target (zlink::routing_id_t target) const
{
    try {
        location_page_request_t page;
        for (;;) {
            const auto listed =
              co_await _user_spot_store->list_mesh_nodes (_state->mesh_name, page);
            const auto found = std::find_if (listed.items.begin (), listed.items.end (),
                                             [&target] (const mesh_node_descriptor_t &descriptor) {
                                                 return descriptor.rid == target;
                                             });
            if (found != listed.items.end ()) {
                co_return found->object_role == object_role_t::client
                  ? std::optional<zlink::submit_result_t> (zlink::submit_result_t::not_found)
                  : std::nullopt;
            }
            if (!listed.continuation_token) {
                /* The target being absent from this page of the Location
                 * Store is not proof it does not exist as a live direct-send
                 * peer: route-only mesh members (object_role=none, e.g. a
                 * RouteMesh client with no spot hosting) are never published
                 * to the Location Store, so an admitted transport-level peer
                 * legitimately never appears here. Returning not_found
                 * unconditionally in this branch used to short-circuit
                 * every direct requestToNode/sendToNode before the real
                 * admission check (raw_mesh_node_owner_t's
                 * _topology.peer() gate) ever ran, permanently classifying
                 * such peers as not found regardless of admission state.
                 * Falling through with nullopt lets the caller consult the
                 * actual transport-level topology instead. */
                co_return std::nullopt;
            }
            page.continuation_token = listed.continuation_token;
        }
    }
    catch (...) {
        co_return std::nullopt;
    }
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::send_to_node (const zlink::routing_id_t &target,
                                   const std::vector<zlink::message_t> &parts,
                                   std::vector<std::uint8_t> metadata)
{
    try {
        if (!_node)
            throw configuration_error ("MeshNode has not started");
        bool unknown_target = false;
        if (const auto classified = classify_node_target_from_topology (target, unknown_target))
            return task_t<zlink::submit_result_t> (
              result_t<zlink::submit_result_t>::success (*classified));
        if (unknown_target)
            return send_to_unknown_node (target, parts);
        (void) metadata;
        return _node->send_to_node (target, parts);
    }
    catch (...) {
        return task_t<zlink::submit_result_t> (current_exception_result<zlink::submit_result_t> ());
    }
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::send_to_node (const zlink::routing_id_t &target,
                                   std::vector<zlink::message_t> &&parts,
                                   std::vector<std::uint8_t> metadata)
{
    try {
        if (!_node)
            throw configuration_error ("MeshNode has not started");
        bool unknown_target = false;
        if (const auto classified = classify_node_target_from_topology (target, unknown_target))
            return task_t<zlink::submit_result_t> (
              result_t<zlink::submit_result_t>::success (*classified));
        if (unknown_target)
            return send_to_unknown_node (target, std::move (parts));
        (void) metadata;
        return _node->send_to_node (target, std::move (parts));
    }
    catch (...) {
        return task_t<zlink::submit_result_t> (current_exception_result<zlink::submit_result_t> ());
    }
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::send_to_unknown_node (zlink::routing_id_t target,
                                           std::vector<zlink::message_t> parts)
{
    if (const auto classified = co_await classify_unknown_node_target (target))
        co_return *classified;
    co_return co_await _node->send_to_node (target, std::move (parts));
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::send_to_node (const zlink::routing_id_t &target,
                                   const std::vector<zlink::message_t> &parts,
                                   const std::map<std::string, std::string> &metadata)
{
    const auto encoded = mesh_metadata_codec_t::encode (metadata);
    co_return co_await send_to_node (target, parts, std::vector<std::uint8_t> (encoded));
}

/* Submission of a known target is the host runtime's own task (hot path E4):
 * no coroutine wraps it to forward the same result. Only a target unknown to
 * the topology suspends, for the Location Store classification. A failure
 * stays the returned task's result, as it was inside a coroutine. */
template <typename Classified, typename Known, typename Unknown>
auto mesh_node_runtime_t::dispatch_node_request (const zlink::routing_id_t &target,
                                                 Classified &&classified,
                                                 Known &&known,
                                                 Unknown &&unknown) -> decltype (known ())
{
    if (!_node)
        throw configuration_error ("MeshNode has not started");
    bool unknown_target = false;
    if (const auto result = classify_node_target_from_topology (target, unknown_target))
        return classified (*result);
    if (unknown_target) {
        auto classification = classify_unknown_node_target (target);
        if (!classification.await_ready ())
            return unknown (std::move (classification));
        if (const auto result = detail::task_result_access_t::read (classification).value ())
            return classified (*result);
    }
    return known ();
}

namespace
{
using node_reply_t = result_t<runtime::messaging::message_parts_t>;
node_reply_t node_submission_failure (zlink::submit_result_t submitted)
{
    return detail::result_access_t::failure<runtime::messaging::message_parts_t> (
      runtime::messaging::map_node_request_submit_exception (submitted));
}
}

namespace
{
template <typename TPrepare, typename TAccepted>
void compose_node_request_submission (task_t<zlink::submit_result_t> submission,
                                      request_receiver_t<node_reply_t> receiver,
                                      TPrepare prepare,
                                      TAccepted accepted)
{
    const auto *immediate =
      submission.await_ready () ? &detail::task_result_access_t::read (submission) : nullptr;
    if (immediate && (!*immediate || immediate->value () != zlink::submit_result_t::ok)) {
        auto failure = *immediate ? node_submission_failure (immediate->value ())
                                  : result_access_t::failure<runtime::messaging::message_parts_t> (
                                      immediate->exception ());
        receiver.admitted->complete (result_access_t::failure<void> (failure.exception ()));
        receiver.complete (result_t<node_reply_t>::success (std::move (failure)));
        return;
    }
    // Pending/accepted submissions retain the earlier physical-failure observation.
    prepare ();
    auto deliver = [receiver = std::move (receiver), accepted = std::move (accepted)] (
                     const result_t<zlink::submit_result_t> &submitted) mutable {
        if (!submitted) {
            receiver.admitted->complete (result_access_t::failure<void> (submitted.exception ()));
            receiver.complete (result_access_t::failure<node_reply_t> (submitted.exception ()));
            return;
        }
        if (submitted.value () != zlink::submit_result_t::ok) {
            auto failure = node_submission_failure (submitted.value ());
            receiver.admitted->complete (result_access_t::failure<void> (failure.exception ()));
            receiver.complete (result_t<node_reply_t>::success (std::move (failure)));
            return;
        }
        receiver.admitted->complete (result_t<void>::success ());
        accepted (std::move (receiver));
    };
    if (immediate)
        deliver (*immediate);
    else
        // Preserve the suspended admission's existing resume/cancellation owner.
        observe_task_completion (submission, std::move (deliver));
}

} // namespace

void mesh_node_runtime_t::compose_node_request_reply (host::pending_operation_t operation,
                                                      task_t<zlink::submit_result_t> submission,
                                                      request_receiver_t<node_reply_t> receiver)
{
    const auto admitted = receiver.admitted;
    compose_node_request_submission (
      std::move (submission), std::move (receiver),
      [this, operation, admitted] {
          observe_request_failure (operation, admitted, "MeshNode request");
      },
      [operation] (request_receiver_t<node_reply_t> receiver) mutable {
          auto completion = operation.completion->task ();
          observe_task_terminal (
            completion, [receiver = std::move (receiver)] (const auto &result) mutable {
                receiver.complete (decode_request_reply (result, "MeshNode request"));
            });
      });
}

void mesh_node_runtime_t::submit_node_request_reply (const zlink::routing_id_t &target,
                                                     runtime::messaging::message_parts_t parts,
                                                     std::chrono::milliseconds timeout,
                                                     request_receiver_t<node_reply_t> receiver)
{
    runtime::foundation::operation_registry_t::callback_t completion;
    try {
        completion = runtime::foundation::completion_sink_t::with_reply (
          receiver.complete.template capture<runtime::foundation::operation_terminal_t,
                                             runtime::foundation::completion_payload_t> (
            [host = _node, complete = receiver.complete.borrow (), admitted = receiver.admitted] (
              runtime::foundation::operation_terminal_t terminal,
              runtime::foundation::completion_payload_t payload) mutable {
                try {
                    const auto &message = payload.frame ().value ();
                    const auto *reply_status = payload.reply_status ();
                    const auto status = runtime::messaging::request_failure_mapper_t{}
                                          .operation_reply_status (terminal, reply_status)
                                          .value ();
                    if (const auto failure = request_completion_failure (
                          status.terminal_result, status.failure_code, "MeshNode request"))
                        std::rethrow_exception (failure);
                    if (message.is_empty () && reply_status) {
                        complete (result_t<node_reply_t>::success (node_reply_t::success ({})));
                        return;
                    }
                    auto views = runtime::protocol::decode_service_multipart_views (
                      runtime::protocol::message_bytes (message), complete.resource ());
                    complete (result_t<node_reply_t>::success (
                      node_reply_t::success (runtime::messaging::message_parts_t::borrow (views))));
                }
                catch (const runtime::protocol::service_wire_error_t &) {
                    auto failure = result_access_t::failure<runtime::messaging::message_parts_t> (
                      runtime::messaging::request_failure_mapper_t{}.reply_header_exception (
                        wire_pb::REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR,
                        wire_pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED, "MeshNode request"));
                    admitted->complete (result_access_t::failure<void> (failure.exception ()));
                    complete (result_t<node_reply_t>::success (std::move (failure)));
                }
                catch (...) {
                    auto failure = current_exception_result<runtime::messaging::message_parts_t> ();
                    admitted->complete (result_access_t::failure<void> (failure.exception ()));
                    complete (result_t<node_reply_t>::success (std::move (failure)));
                }
            }));
        // The stored callback now owns this receiver, including submission failures
        // before registration. Keep no independent physical fallback after transfer.
        receiver.complete = {};
        _node->transport ().submit_node_request (
          {target.data (), target.size ()}, std::move (parts).take_application_payload (), timeout,
          std::move (completion), receiver.admitted);
    }
    catch (...) {
        const auto failure = std::current_exception ();
        receiver.admitted->complete (result_access_t::failure<void> (failure));
        if (completion)
            completion (runtime::foundation::operation_terminal_t::transport_failed,
                        result_access_t::failure<zlink::message_t> (failure));
        else if (receiver.complete)
            receiver.complete (result_access_t::failure<node_reply_t> (failure));
    }
}

void mesh_node_runtime_t::request_node_reply (const zlink::routing_id_t &target,
                                              runtime::messaging::message_parts_t parts,
                                              std::chrono::milliseconds timeout,
                                              request_receiver_t<node_reply_t> receiver)
{
    dispatch_node_request (
      target,
      [&] (zlink::submit_result_t result) {
          auto failure = node_submission_failure (result);
          receiver.admitted->complete (result_access_t::failure<void> (failure.exception ()));
          receiver.complete (result_t<node_reply_t>::success (std::move (failure)));
      },
      [&] { submit_node_request_reply (target, std::move (parts), timeout, std::move (receiver)); },
      [&] (auto classification) {
          request_unknown_node_reply (target, std::move (parts), timeout,
                                      std::move (classification), std::move (receiver));
      });
}

void mesh_node_runtime_t::request_unknown_node_reply (
  zlink::routing_id_t target,
  runtime::messaging::message_parts_t parts,
  std::chrono::milliseconds timeout,
  task_t<std::optional<zlink::submit_result_t>> classification,
  request_receiver_t<node_reply_t> receiver)
{
    observe_task_completion (
      classification, [this, target = std::move (target), parts = std::move (parts), timeout,
                       receiver = std::move (receiver)] (const auto &classified) mutable {
          try {
              if (!classified)
                  classified.value ();
              if (classified.value ()) {
                  auto failure = node_submission_failure (*classified.value ());
                  receiver.admitted->complete (
                    result_access_t::failure<void> (failure.exception ()));
                  receiver.complete (result_t<node_reply_t>::success (std::move (failure)));
                  return;
              }
              submit_node_request_reply (target, std::move (parts), timeout, receiver);
          }
          catch (...) {
              auto failure = current_exception_result<node_reply_t> ();
              receiver.admitted->complete (result_access_t::failure<void> (failure.exception ()));
              receiver.complete (std::move (failure));
          }
      });
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::request_to_node (const zlink::routing_id_t &target,
                                      std::vector<zlink::message_t> parts,
                                      host::pending_operation_t &operation_id,
                                      std::chrono::milliseconds timeout,
                                      std::vector<std::uint8_t> metadata)
try {
    (void) metadata;
    return dispatch_node_request (
      target,
      [] (zlink::submit_result_t result) {
          return task_t<zlink::submit_result_t> (
            result_t<zlink::submit_result_t>::success (result));
      },
      [&] { return _node->request_to_node (target, std::move (parts), operation_id, timeout); },
      [&] (auto classification) {
          return request_to_unknown_node (target, std::move (parts), operation_id, timeout,
                                          std::move (classification));
      });
}
catch (...) {
    return task_t<zlink::submit_result_t> (
      detail::current_exception_result<zlink::submit_result_t> ());
}

task_t<zlink::submit_result_t> mesh_node_runtime_t::request_to_unknown_node (
  const zlink::routing_id_t &target,
  std::vector<zlink::message_t> parts,
  host::pending_operation_t &operation_id,
  std::chrono::milliseconds timeout,
  task_t<std::optional<zlink::submit_result_t>> classification)
{
    if (const auto classified = co_await classification)
        co_return *classified;
    co_return co_await _node->request_to_node (target, std::move (parts), operation_id, timeout);
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::request_to_node (const zlink::routing_id_t &target,
                                      const std::vector<zlink::message_t> &parts,
                                      host::pending_operation_t &operation_id,
                                      std::chrono::milliseconds timeout,
                                      const std::map<std::string, std::string> &metadata)
try {
    const auto encoded = mesh_metadata_codec_t::encode (metadata);
    return request_to_node (target, parts, operation_id, timeout,
                            std::vector<std::uint8_t> (encoded));
}
catch (...) {
    return task_t<zlink::submit_result_t> (
      detail::current_exception_result<zlink::submit_result_t> ());
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::send_to_channel (const std::string &channel_name,
                                      const std::vector<zlink::message_t> &parts,
                                      std::vector<std::uint8_t> metadata)
{
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    (void) metadata;
    co_return co_await _node->send_to_channel (channel_name, parts);
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::send_to_channel (const std::string &channel_name,
                                      const std::vector<zlink::message_t> &parts,
                                      const std::map<std::string, std::string> &metadata)
{
    const auto encoded = mesh_metadata_codec_t::encode (metadata);
    co_return co_await send_to_channel (channel_name, parts, std::vector<std::uint8_t> (encoded));
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::request_to_channel (const std::string &channel_name,
                                         const std::vector<zlink::message_t> &parts,
                                         host::pending_operation_t &operation_id,
                                         std::chrono::milliseconds timeout,
                                         std::vector<std::uint8_t> metadata)
try {
    if (!_node) {
        throw configuration_error ("MeshNode has not started");
    }
    (void) metadata;
    return _node->request_to_channel (channel_name, parts, operation_id, timeout);
}
catch (...) {
    return task_t<zlink::submit_result_t> (
      detail::current_exception_result<zlink::submit_result_t> ());
}

task_t<zlink::submit_result_t>
mesh_node_runtime_t::request_to_channel (const std::string &channel_name,
                                         const std::vector<zlink::message_t> &parts,
                                         host::pending_operation_t &operation_id,
                                         std::chrono::milliseconds timeout,
                                         const std::map<std::string, std::string> &metadata)
try {
    const auto encoded = mesh_metadata_codec_t::encode (metadata);
    return request_to_channel (channel_name, parts, operation_id, timeout,
                               std::vector<std::uint8_t> (encoded));
}
catch (...) {
    return task_t<zlink::submit_result_t> (
      detail::current_exception_result<zlink::submit_result_t> ());
}

task_t<std::size_t> mesh_node_runtime_t::dispatch_ready (
  runtime::mesh::service_mailbox_t::application_dispatch_t dispatch,
  bool accept_application_receive,
  std::function<bool ()> next_application_receive,
  std::optional<zlink::poll_event_flag_t> waited)
{
    try {
        if (!dispatch)
            throw configuration_error ("MeshNode dispatch callback is required");
        return _node->dispatch_ready (std::move (dispatch), accept_application_receive,
                                      std::move (next_application_receive), waited);
    }
    catch (...) {
        return task_t<std::size_t> (detail::current_exception_result<std::size_t> ());
    }
}

task_t<std::size_t> mesh_node_runtime_t::dispatch_hosted_ready (
  runtime::mesh::service_mailbox_t::application_dispatch_t dispatch,
  bool accept_application_receive,
  std::function<bool ()> next_application_receive,
  std::optional<zlink::poll_event_flag_t> waited)
{
    try {
        if (!dispatch)
            throw configuration_error ("MeshNode dispatch callback is required");
        return _node->dispatch_hosted_ready (std::move (dispatch), accept_application_receive,
                                             std::move (next_application_receive), waited);
    }
    catch (...) {
        return task_t<std::size_t> (detail::current_exception_result<std::size_t> ());
    }
}
} // namespace zlink::framework::detail
