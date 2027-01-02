/* SPDX-License-Identifier: Elastic-2.0 */

#include <boost/unordered/unordered_flat_map.hpp>
#include "runtime/spots/join_settlement_test_probe.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/dispatch_options_access.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"

#include "runtime/mesh/raw_mesh_node_internal.hpp"
#include "runtime/disconnect_rid.hpp"
#include "runtime/mesh/receive_path_probe.hpp"
#include "runtime/shutdown_linger.hpp"
#include <zlink/framework/contracts/configuration/mesh_node.hpp>
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/mesh/service_channel_membership.hpp"
#include "runtime/backend/raw_binding_adapter.hpp"

#include <array>
#include "runtime/mesh/user_spot_terminal_mapping.hpp"
#include "runtime/dispatch/application_job_receive_flow.hpp"
#include "runtime/dispatch/blocking_task.hpp"
#include "runtime/transport/listener_identity.hpp"

#include "runtime/protocol/service_record_codec.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/protocol/operation_id_sequence.hpp"
#include "runtime/streams/stream_runtime.hpp"


#include <zlink/Contracts/Core/byte_count.hpp>
#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Errors/errors.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>


#include <opentelemetry/metrics/provider.h>

#include <algorithm>
#include <cstdlib>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>

namespace zlink::framework::detail
{
std::uint64_t next_connection_intent_id ()
{
    static std::atomic_uint64_t next{1};
    return next.fetch_add (1, std::memory_order_relaxed);
}
}

namespace zlink::framework::runtime::mesh
{

using receive_detail::trace_mesh_enabled;
using ::zlink::framework::detail::mesh_trace_enabled;

// Admission records keep the Core selected-route generation as their opaque
// connection identity (Core ROUTER §10.1); only equality is meaningful.
using detail::backend::route_connection_id;

namespace receive_detail
{
void trace_mesh_enabled (const std::string &message)
{
    ::zlink::framework::detail::format_diagnostic_stderr (
      [&] (std::ostream &line) { line << "zlink mesh " << message; });
}

std::size_t raw_received_bytes (const service_mailbox_record_t &received) noexcept
{
    std::size_t total = 0;
    for (const auto &part : received.parts ()) {
        if (part.size () > std::numeric_limits<std::size_t>::max () - total)
            return std::numeric_limits<std::size_t>::max ();
        total += part.size ();
    }
    return total;
}

} // namespace receive_detail

namespace raw_mesh_reply_detail
{
foundation::operation_terminal_t
request_metric_terminal (const protocol::reply_header_t &reply) noexcept
{
    if (reply.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK)
        return foundation::operation_terminal_t::completed;
    // Reuse the canonical reply classification, including workerTimedOut;
    // metrics must not introduce another wire failure-code table.
    switch (user_spot_terminal::map_user_spot_wire_failure (reply, false)) {
        case framework_error_kind_t::deadline_exceeded:
            return foundation::operation_terminal_t::timed_out;
        case framework_error_kind_t::shutting_down:
            return foundation::operation_terminal_t::shutdown;
        default:
            return foundation::operation_terminal_t::transport_failed;
    }
}
} // namespace raw_mesh_reply_detail

using raw_mesh_reply_detail::request_metric_terminal;

namespace
{

protocol::reply_header_t request_failure_status (std::uint64_t correlation,
                                                 zlink::request_result_t terminal)
{
    const auto result = messaging::wire_terminal_result (terminal);
    return {correlation, result, messaging::request_failure_mapper_t{}.reply_failure_code (result)};
}

const char *admission_rejection_reason (peer_admission_result_t result) noexcept
{
    switch (result) {
        case peer_admission_result_t::mesh_mismatch:
            return "mesh_mismatch";
        case peer_admission_result_t::invalid_descriptor:
            return "invalid_descriptor";
        case peer_admission_result_t::stale_descriptor:
            return "stale_descriptor";
        default:
            return "admission_rejected";
    }
}

void log_admission_rejection (const raw_mesh_node_options_t &options,
                              std::string reason,
                              std::string intent_endpoint,
                              std::string advertised_endpoint) noexcept
{
    detail::diagnostic_event_sink_t::log_if_configured (
      detail::dispatch_options_access_t::logger (options.dispatch), log_level_t::warn,
      "RouteMesh peer admission rejected",
      {{"reason", std::move (reason)},
       {"intent_endpoint", std::move (intent_endpoint)},
       {"advertised_endpoint", std::move (advertised_endpoint)}});
}

std::string trace_owner_key (const void *owner)
{
    std::ostringstream stream;
    stream << std::hex << reinterpret_cast<std::uintptr_t> (owner);
    return stream.str ();
}

foundation::operation_registry_t::clock_t::time_point
capture_request_deadline (std::chrono::milliseconds timeout)
{
    if (timeout <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("raw mesh request timeout must be positive");
    return foundation::operation_registry_t::clock_t::now () + timeout;
}

// Binding completion delivers the registered operation's terminal envelope.
void observe_infrastructure_request (
  result_t<detail::backend::raw_request_completion_t> settled,
  std::shared_ptr<foundation::operation_registry_t> operations,
  foundation::call_id_t operation,
  std::function<protocol::operation_reply_t (std::vector<zlink::message_t>)> decode_reply)
{
    using terminal_t = foundation::operation_terminal_t;
    if (!settled) {
        (void) operations->fail (operation, terminal_t::transport_failed);
        return;
    }
    auto &result = settled.value ();
    trace_mesh ("infrastructure-request-result operation=" + std::to_string (operation.low)
                + " result=" + std::to_string (static_cast<int> (result.terminal)));
    if (result.terminal != zlink::request_result_t::ok) {
        if (const auto terminal =
              messaging::request_failure_mapper_t{}.transport_terminal (result.terminal))
            (void) operations->fail (operation, *terminal);
        else
            (void) operations->complete (operation,
                                         request_failure_status (operation.low, result.terminal));
        return;
    }
    try {
        protocol::retain_service_reply_fields (result.parts);
        (void) operations->complete (operation, decode_reply (std::move (result.parts)));
    }
    catch (const protocol::service_wire_error_t &) {
        (void) operations->fail (operation, terminal_t::protocol_error);
    }
}

enum class request_submit_outcome_t
{
    not_ready,
    submitted,
    cancelled
};

template <typename Parts>
request_submit_outcome_t
start_admitted_request (const std::shared_ptr<detail::backend::raw_route_port_t> &port,
                        const admitted_peer_t *peer,
                        std::span<const std::uint8_t> target_routing_id,
                        Parts &request_parts,
                        foundation::operation_registry_t::clock_t::time_point deadline,
                        const std::shared_ptr<task_completion_source_t<void>> &admitted,
                        detail::backend::raw_request_callback_t completion,
                        foundation::operation_submission_t submission)
{
    if (!peer || !peer->ready)
        return request_submit_outcome_t::not_ready;
    const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
      deadline - foundation::operation_registry_t::clock_t::now ());
    if (remaining <= std::chrono::milliseconds::zero ())
        return request_submit_outcome_t::not_ready;
    if (!submission.commit_submit ())
        return request_submit_outcome_t::cancelled;
    submission.end (port->request (target_routing_id, std::move (request_parts), remaining,
                                   std::move (completion), peer->liveness, admitted));
    return request_submit_outcome_t::submitted;
}

// The registry owns the terminal claim for delivered and never-submitted requests.
void deliver_request_terminal (const std::shared_ptr<foundation::operation_registry_t> &operations,
                               foundation::call_id_t operation,
                               foundation::operation_terminal_t terminal,
                               foundation::completion_payload_t payload,
                               const raw_mesh_node_owner_t::physical_receiver_t &receiver,
                               std::optional<foundation::operation_terminal_t> metric = {})
{
    const auto receive = [&] {
        if (receiver)
            receiver (terminal, payload, true);
    };
    auto public_payload = receiver ? payload : std::move (payload);
    const bool claimed =
      terminal == foundation::operation_terminal_t::completed
        ? operations->complete (operation, std::move (public_payload), receive,
                                metric.value_or (terminal))
        : operations->fail (operation, terminal,
                            public_payload.frame () ? std::move (public_payload)
                                                    : result_t<zlink::message_t>::success ({}),
                            receive, metric);
    if (!claimed && receiver)
        receiver (terminal, std::move (payload), false);
}

// Readiness waits observe the same final completion as the caller. The
// registry owns timeout; a ready peer admits one binding submission.
template <typename TTerminal, typename Parts>
task_t<void> run_request_admission (
  std::shared_ptr<detail::backend::raw_route_port_t> port,
  service_topology_registry_t::peer_observer_t observe_peer,
  std::shared_ptr<foundation::operation_registry_t> operations,
  foundation::call_id_t operation,
  std::vector<std::uint8_t> target_routing_id,
  Parts request_parts,
  std::function<protocol::operation_reply_t (std::vector<zlink::message_t>)> decode_reply,
  foundation::operation_registry_t::clock_t::time_point deadline,
  task_t<TTerminal> terminal,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  detail::backend::raw_request_callback_t observe = {},
  raw_mesh_node_owner_t::physical_receiver_t receiver = {},
  std::uint64_t target_lifecycle_generation = 0)
{
    struct wait_subscriptions_t
    {
        std::stop_source owner;
        ~wait_subscriptions_t () { owner.request_stop (); }
    };
    struct admission_baseline_t
    {
        std::optional<std::pair<std::uint64_t, std::uint64_t>> attempt;
        std::shared_ptr<const service_node_descriptor_t> expectation;
    } baseline;
    bool waiting = false;
    while (auto submission = operations->begin_submission (operation)) {
        auto observation = observe_peer ();
        const auto *peer = observation.peer
                               && (target_lifecycle_generation == 0
                                   || observation.peer->descriptor.lifecycle_generation
                                        == target_lifecycle_generation)
                             ? &*observation.peer
                             : nullptr;
        const auto expectation =
          observation.expectation
              && (target_lifecycle_generation == 0
                  || observation.expectation->lifecycle_generation == 0
                  || observation.expectation->lifecycle_generation == target_lifecycle_generation)
            ? observation.expectation
            : nullptr;
        // A waiting request checks failure history even if admission recovered.
        const auto attempt =
          waiting || !peer || !peer->ready ? observation.connection_attempt () : std::nullopt;
        if (waiting
            && ((baseline.expectation
                 && (!expectation
                     || baseline.expectation->lifecycle_generation
                          != expectation->lifecycle_generation
                     || baseline.expectation->advertised_endpoint
                          != expectation->advertised_endpoint
                     || baseline.expectation->security_identity != expectation->security_identity))
                || (baseline.attempt
                    && (!attempt || baseline.attempt->first != attempt->intent_id
                        || baseline.attempt->second != attempt->last_failure_id))
                || (!baseline.attempt && attempt && attempt->last_failure_id != 0))) {
            deliver_request_terminal (operations, operation,
                                      foundation::operation_terminal_t::route_unavailable,
                                      result_t<zlink::message_t>::success ({}), receiver);
            co_return;
        }
        auto finish = observe ? observe
                              : [operations, operation, decode_reply] (
                                  result_t<detail::backend::raw_request_completion_t> result) {
                                    observe_infrastructure_request (std::move (result), operations,
                                                                    operation, decode_reply);
                                };
        const auto started =
          start_admitted_request (port, peer, target_routing_id, request_parts, deadline, admitted,
                                  std::move (finish), std::move (submission));
        if (started == request_submit_outcome_t::submitted)
            co_return;
        if (started == request_submit_outcome_t::cancelled)
            break;
        if (foundation::operation_registry_t::clock_t::now () >= deadline) {
            deliver_request_terminal (operations, operation,
                                      foundation::operation_terminal_t::timed_out,
                                      result_t<zlink::message_t>::success ({}), receiver);
            co_return;
        }
        if ((!peer || peer->connection_id.empty ()) && attempt
            && attempt->state == zlink::connection_attempt_state_t::attempt_failed) {
            deliver_request_terminal (operations, operation,
                                      foundation::operation_terminal_t::route_unavailable,
                                      result_t<zlink::message_t>::success ({}), receiver);
            co_return;
        }
        if (!baseline.attempt && attempt)
            baseline.attempt = std::pair{attempt->intent_id, attempt->last_failure_id};
        if (!baseline.expectation && expectation)
            baseline.expectation = expectation;
        waiting = true;
        auto wake = std::make_shared<task_completion_source_t<void>> ();
        auto notified = wake->task ();
        const auto notify = [weak = std::weak_ptr{wake}] (const auto &) {
            if (const auto signal = weak.lock ())
                signal->complete (result_t<void>::success ());
        };
        wait_subscriptions_t subscriptions;
        {
            detail::ambient_context_scope_t subscription_scope (
              nullptr, nullptr, subscriptions.owner.get_token (), false, true);
            detail::observe_task_completion (observation.changed, notify);
            detail::observe_task_completion (terminal, notify);
        }
        co_await notified;
    }
    if (receiver) {
        // Only external registry terminals can end this wait without a binding
        // request. Observe the existing admission failure before releasing its receiver.
        auto ended = foundation::operation_terminal_t::route_unavailable;
        try {
            (void) co_await terminal;
        }
        catch (const framework_exception_t &error) {
            if (error.kind () == framework_error_kind_t::deadline_exceeded)
                ended = foundation::operation_terminal_t::timed_out;
            else if (error.kind () == framework_error_kind_t::shutting_down)
                ended = foundation::operation_terminal_t::shutdown;
        }
        catch (const std::system_error &error) {
            if (!detail::is_cancellation_exception (error))
                throw;
            ended = foundation::operation_terminal_t::cancelled;
        }
        deliver_request_terminal (operations, operation, ended,
                                  result_t<zlink::message_t>::success ({}), receiver);
    }
}
template <typename TTerminal, typename Parts>
task_t<bool> submit_registered_request (
  std::shared_ptr<detail::backend::raw_route_port_t> port,
  service_topology_registry_t::peer_observer_t observe_peer,
  std::shared_ptr<foundation::operation_registry_t> operations,
  foundation::call_id_t operation,
  std::vector<std::uint8_t> target_routing_id,
  Parts request_parts,
  std::function<protocol::operation_reply_t (std::vector<zlink::message_t>)> decode_reply,
  foundation::operation_registry_t::clock_t::time_point deadline,
  task_t<TTerminal> terminal,
  std::shared_ptr<task_completion_source_t<void>> admitted = {},
  detail::backend::raw_request_callback_t observe = {},
  raw_mesh_node_owner_t::physical_receiver_t receiver = {},
  std::uint64_t target_lifecycle_generation = 0)
{
    if (!port) {
        deliver_request_terminal (operations, operation,
                                  foundation::operation_terminal_t::route_unavailable,
                                  result_t<zlink::message_t>::success ({}), receiver);
        co_return false;
    }
    // Infrastructure progress releases the initiating handler's turn.
    detail::serial_turn_scope_t turn_scope (nullptr);
    detail::ambient_context_scope_t infrastructure_scope (nullptr, nullptr, {}, false, true);
    auto running = std::make_shared<task_t<void>> (run_request_admission (
      std::move (port), std::move (observe_peer), operations, operation,
      std::move (target_routing_id), std::move (request_parts), std::move (decode_reply), deadline,
      std::move (terminal), std::move (admitted), std::move (observe), receiver,
      target_lifecycle_generation));
    detail::observe_task_terminal (
      *running, [operations, operation, receiver, running] (const result_t<void> &settled) {
          if (!settled)
              deliver_request_terminal (operations, operation,
                                        foundation::operation_terminal_t::transport_failed,
                                        result_t<zlink::message_t>::success ({}), receiver);
      });
    co_return true;
}

task_t<bool> await_request_admission (task_t<void> admitted)
try {
    auto convert = [] (const result_t<void> &result) {
        if (!result)
            return detail::result_access_t::failure<bool> (result.exception ());
        return result_t<bool>::success (true);
    };
    if (admitted.await_ready ())
        return task_t<bool> (convert (detail::task_result_access_t::read (admitted)));
    return detail::project_task_terminal<bool> (admitted, std::move (convert));
}
catch (...) {
    return task_t<bool> (detail::current_exception_result<bool> ());
}

} // namespace

struct raw_mesh_node_owner_t::remote_request_index_t
{
    using key_t = std::pair<std::uint64_t, std::uint64_t>;
    struct slot_t
    {
        std::shared_ptr<remote_request_index_t> index;
        key_t key;
        std::weak_ptr<foundation::operation_registry_t> owner;
        pending_bound_session_request_t request;

        std::atomic_bool attached{true};
        void detach ()
        {
            if (!attached.exchange (false, std::memory_order_acq_rel))
                return;
            std::lock_guard lock (index->mutex);
            auto it = index->slots.find (key);
            // A previous completion must never remove a reused wire ID.
            if (it != index->slots.end () && !it->second.owner_before (self)
                && !self.owner_before (it->second))
                index->slots.erase (it);
        }
        std::weak_ptr<slot_t> self;
        ~slot_t () { detach (); }
    };
    std::mutex mutex;
    boost::unordered_flat_map<key_t, std::weak_ptr<slot_t>> slots;
};

std::optional<raw_mesh_node_owner_t::pending_bound_session_request_t>
raw_mesh_node_owner_t::remote_request (foundation::call_id_t wire_id,
                                       bool take,
                                       const protocol::bound_session_reply_t *reply) const
{
    std::shared_ptr<remote_request_index_t::slot_t> slot;
    std::lock_guard lock (_remote_requests->mutex);
    auto it = _remote_requests->slots.find ({wire_id.high, wire_id.low});
    if (it == _remote_requests->slots.end () || !(slot = it->second.lock ()))
        return std::nullopt;
    auto &request = slot->request;
    if (reply
        && (request.binding_generation != reply->source_binding_generation
            || request.session_sequence != reply->source_session_sequence))
        return std::nullopt;
    if (!take)
        return request;
    _remote_requests->slots.erase (it);
    slot->attached.store (false, std::memory_order_release);
    request.operations = slot->owner.lock ();
    if (!request.operations)
        return std::nullopt;
    return std::move (request);
}

raw_mesh_node_owner_t::raw_mesh_node_owner_t (raw_mesh_node_options_t options,
                                              std::shared_ptr<zlink::context_t> context) :
    _options (std::move (options)),
    _owns_context (!context),
    _context (context ? std::move (context) : std::make_shared<zlink::context_t> ()),
    _liveness (_lane),
    _topology (_lane,
               _options.descriptor,
               _options.metric_channel_names,
               &_liveness,
               _options.metric_provider),
    _mailbox (),
    _request_metrics (std::make_shared<mesh_request_metrics_t> (_options.descriptor.mesh_name,
                                                                _options.metric_provider)),
    _operations (foundation::operation_registry_t::create_scheduled (_lane))
{
    _remote_requests = std::make_shared<remote_request_index_t> ();
    if (!_options.runtime_failures)
        throw std::invalid_argument ("A host runtime failure collector is required");
    _topology.on_peer_changed (_options.peer_changed);
    auto meter = _options.metric_provider->GetMeter ("zlink.framework");
    if (!meter)
        return;
    constexpr std::array names{"zlink.mesh_node.peers.configured",
                               "zlink.mesh_node.peers.connected", "zlink.mesh_node.peers.ready",
                               "zlink.mesh_node.channels.ready_members"};
    for (std::size_t index = 0; index < names.size (); ++index) {
        auto &registration = _peer_metrics[index];
        registration.owner = this;
        registration.index = index;
        registration.instrument =
          meter->CreateDoubleObservableGauge (names[index], "", index == 3 ? "{member}" : "{peer}");
        if (registration.instrument)
            registration.instrument->AddCallback (&publish_peer_metrics, &registration);
    }
}

raw_mesh_node_owner_t::~raw_mesh_node_owner_t () noexcept
{
    for (auto &registration : _peer_metrics)
        if (registration.instrument)
            registration.instrument->RemoveCallback (&publish_peer_metrics, &registration);
    if (!_options.runtime_failures->capture ([&] { close (); })) {
        _options.runtime_failures->retain (
          [context = std::move (_context), socket_mutex = std::move (_socket_mutex),
           router = std::move (_router), poller = std::move (_ingress_poller),
           port = std::move (_port)] () mutable {
              (void) context;
              (void) socket_mutex;
              runtime_failure_collector_t::close_resources (port);
              runtime_failure_collector_t::close_resources (poller, router);
          });
    }
}

std::exception_ptr raw_mesh_node_owner_t::deliver_topology_notifications (
  std::vector<std::function<void ()>> &notifications, std::exception_ptr failure) noexcept
{
    // Consume before callbacks can re-enter: every committed publication is delivered once.
    for (auto &changed : std::exchange (notifications, {})) {
        try {
            changed ();
        }
        catch (...) {
            if (failure)
                _options.runtime_failures->report (std::current_exception ());
            else
                failure = std::current_exception ();
        }
    }
    return failure;
}

void raw_mesh_node_owner_t::start ()
{
    std::vector<std::function<void ()>> notifications;
    try {
        _lane
          .run ([this, &notifications] {
              auto descriptor = _topology.local_descriptor ();
              {
                  std::lock_guard lifecycle_lock (_lifecycle_mutex);
                  if (_port) {
                      return;
                  }
                  if (_closed) {
                      throw std::logic_error ("raw mesh node owner cannot restart after close");
                  }
                  auto router = std::make_unique<zlink::router_socket_t> (*_context);
                  router->options ().handover (true);
                  router->options ().mandatory (true);
                  router->options ().linger (std::chrono::milliseconds (0));
                  if (_options.receive_timeout)
                      router->options ().recv_timeout (*_options.receive_timeout);
                  router->set_routing_id (
                    zlink::routing_id_t::from (_options.descriptor.node_routing_id));
                  application_job_queue_t::receive_flow_registration_t receive_flow_registration;
                  if (_options.application_jobs) {
                      receive_flow_registration =
                        _options.application_jobs->register_receive_flow_socket (
                          [socket = router.get ()] (application_job_queue_pressure_state_t state) {
                              return apply_application_job_receive_flow_state (*socket, state);
                          });
                  }
                  router->bind (_options.descriptor.advertised_endpoint);

                  if (descriptor.descriptor_revision
                      == std::numeric_limits<std::uint64_t>::max ()) {
                      throw std::overflow_error ("service descriptor revision is exhausted");
                  }
                  descriptor.advertised_endpoint = transport::advertised_tcp_endpoint (
                    router->options ().last_endpoint (), _options.advertise_host, "MeshNode");
                  ++descriptor.descriptor_revision;

                  auto ingress_poller = std::make_unique<zlink::poller_t> ();
                  // The ingress poller is this ROUTER's one route observer: POLLROUTE
                  // wakes the host and pump_one reads the selected-route snapshot.
                  _port = std::make_shared<detail::backend::raw_route_port_t> (
                    *router, _socket_mutex,
                    zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollroute
                      | zlink::poll_event_flag_t::pollconnect,
                    ingress_poller.get (), 1);
                  _port->set_request_receive_source ([this] (std::span<const std::uint8_t> target) {
                      const auto peer = _topology.peer (target);
                      return peer ? peer->liveness : service_liveness_registry_t::connection_t{};
                  });
                  _ingress_poller = std::move (ingress_poller);
                  _router = std::move (router);
                  _receive_flow_registration = std::move (receive_flow_registration);
                  // Keep the descriptor in preparing until the receive port, completion
                  // control, and route observation can accept the first admitted message.
                  descriptor.state = service_node_state_t::serving;
              }
              auto changed = _topology.publish_local_on_lane (std::move (descriptor));
              if (changed)
                  notifications.push_back (std::move (changed));
          })
          .get ();
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
    if (auto failure = deliver_topology_notifications (notifications))
        std::rethrow_exception (failure);
}

// Every read of the local descriptor that is submitted to a route, and every
// revision change, runs in an owner turn together with its submission, so a
// route never receives a lower revision after a higher one (wire-protocol §4
// DescriptorRevision ordering).
std::size_t raw_mesh_node_owner_t::cancel_unsent_operations (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    return _operations ? _operations->cancel_unsent (deadline) : 0;
}

task_t<void> raw_mesh_node_owner_t::publish_draining ()
{
    return runtime::run_blocking_step<void> ([this] () -> task_t<void> {
        // Close admission for unsent requests before touching the descriptor
        // lane or sending updates so a lane/send failure cannot leave them open.
        (void) cancel_unsent_operations ();
        std::vector<std::function<void ()>> notifications;
        try {
            _lane
              .run ([this, &notifications] {
                  auto publication = _topology.publish_draining_on_lane ();
                  if (std::get<2> (publication))
                      notifications.push_back (std::move (std::get<2> (publication)));
                  send_descriptor_update_on_lane (std::get<0> (publication),
                                                  std::get<1> (publication));
              })
              .get ();
        }
        catch (...) {
            std::rethrow_exception (
              deliver_topology_notifications (notifications, std::current_exception ()));
        }
        if (auto failure = deliver_topology_notifications (notifications))
            std::rethrow_exception (failure);
        co_return;
    });
}

service_node_descriptor_t raw_mesh_node_owner_t::publish_descriptor_update (
  const std::function<void (service_node_descriptor_t &)> &change)
{
    std::vector<std::function<void ()>> notifications;
    try {
        auto descriptor = _lane
                            .run ([this, &change, &notifications] {
                                auto descriptor = _topology.local_descriptor ();
                                change (descriptor);
                                auto changed = _topology.publish_local_on_lane (descriptor);
                                if (changed)
                                    notifications.push_back (std::move (changed));
                                const auto peers = _topology.peers_on_lane ();
                                send_descriptor_update_on_lane (descriptor, peers);
                                return descriptor;
                            })
                            .get ();
        if (auto failure = deliver_topology_notifications (notifications))
            std::rethrow_exception (failure);
        return descriptor;
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
}

void raw_mesh_node_owner_t::send_descriptor_update_on_lane (
  const service_node_descriptor_t &descriptor, const std::vector<admitted_peer_t> &peers)
{
    for (const auto &peer : peers) {
        if (!peer.ready)
            continue;
        (void) submit_header_only_on_lane (
          peer.descriptor.node_routing_id,
          protocol::encode_route_mesh_admission (protocol::service_command_t::kUpdate, descriptor));
    }
}

void raw_mesh_node_owner_t::disable_shutdown_linger () noexcept
{
    _linger_disabled.store (true, std::memory_order_release);
    try {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        if (_router && _router->valid ()) {
            std::lock_guard socket_lock (*_socket_mutex);
            if (_router && _router->valid ())
                _router->options ().linger (std::chrono::milliseconds (0));
        }
    }
    catch (...) {
    }
}

void raw_mesh_node_owner_t::close (
  std::optional<std::chrono::steady_clock::time_point> shutdown_deadline)
{
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::function<void (zlink::router_socket_t &)> before_router_close;
#endif
    auto [resources, operations, owned_context] =
      _lane
        .run ([&] {
            std::shared_ptr<foundation::operation_registry_t> operations;
            // Only the owner that created the Core context ends it. A context
            // passed in stays with its creator.
            auto owned_context = std::exchange (_owns_context, false)
                                   ? _context
                                   : std::shared_ptr<zlink::context_t> ();
            if (!_closed) {
                _receive_flow_registration.close ();
                _mailbox.close ();
                _routes.clear ();
                operations = _operations;
            }
            std::lock_guard lifecycle_lock (_lifecycle_mutex);
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
            before_router_close = _before_router_close;
#endif
            return std::tuple{
              std::tuple{std::move (_port), std::move (_ingress_poller), std::move (_router)},
              std::move (operations), std::move (owned_context)};
        })
        .get ();
    // Only an open owner's close borrows the Registry for draining outside
    // the lane. The existing owner state decides whether shutdown is needed.
    if (operations)
        operations->shutdown ();
    std::exception_ptr failure;
    try {
        auto &[port, poller, router] = resources;
        runtime_failure_collector_t::close_resources (port);
        if (router && router->valid ()) {
            try {
                std::lock_guard socket_lock (*_socket_mutex);
                if (router && router->valid ()) {
                    const auto effective_deadline =
                      _linger_disabled.load (std::memory_order_acquire) ? std::nullopt
                                                                        : shutdown_deadline;
                    apply_shutdown_linger (*router, effective_deadline, std::chrono::seconds (1));
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
                    if (before_router_close)
                        before_router_close (*router);
#endif
                }
            }
            catch (...) {
            }
        }
        runtime_failure_collector_t::close_resources (poller, router);
    }
    catch (const std::exception &) {
        failure = std::current_exception ();
    }
    _lane
      .run ([this, &resources, &failure, &owned_context] {
          std::lock_guard lifecycle_lock (_lifecycle_mutex);
          std::tie (_port, _ingress_poller, _router) = std::move (resources);
          _closed = !failure;
          _owns_context = failure && owned_context;
      })
      .get ();
    if (failure)
        std::rethrow_exception (failure);
    // The sockets and poller are closed, so termination does not wait on them.
    if (owned_context)
        owned_context->term ();
}

bool raw_mesh_node_owner_t::started () const noexcept
{
    try {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        return static_cast<bool> (_port);
    }
    catch (...) {
        return false;
    }
}

std::string raw_mesh_node_owner_t::endpoint () const
{
    return _topology.local_descriptor ().advertised_endpoint;
}

zlink::context_t &raw_mesh_node_owner_t::context ()
{
    return _lane
      .run ([this] () -> zlink::context_t & {
          std::lock_guard lifecycle_lock (_lifecycle_mutex);
          if (!_router || !_context) {
              throw std::logic_error ("raw mesh node owner is not started");
          }
          return *_context;
      })
      .get ();
}

service_topology_registry_t &raw_mesh_node_owner_t::topology () noexcept
{
    return _topology;
}

service_liveness_registry_t &raw_mesh_node_owner_t::liveness () noexcept
{
    return _liveness;
}

service_mailbox_t &raw_mesh_node_owner_t::mailbox () noexcept
{
    return _mailbox;
}

task_t<bool>
raw_mesh_node_owner_t::request_to_node (std::span<const std::uint8_t> target_routing_id,
                                        const protocol::application_payload_t &application_payload,
                                        std::chrono::milliseconds timeout,
                                        foundation::operation_registry_t::callback_t &&callback,
                                        std::optional<std::uint64_t> correlation,
                                        std::shared_ptr<task_completion_source_t<void>> admitted)
try {
    const auto deadline = capture_request_deadline (timeout);
    return request_with_header (
      target_routing_id,
      [&application_payload] (std::uint64_t correlation, std::size_t payload_size) {
          return protocol::encode_route_mesh_send ({}, application_payload, payload_size,
                                                   correlation);
      },
      protocol::service_command_t::kNodeRequest, application_payload, deadline,
      std::move (callback), correlation, false,
      mesh_request_metric_t (_request_metrics, mesh_request_surface_t::node), {},
      std::move (admitted));
}
catch (...) {
    return task_t<bool> (detail::current_exception_result<bool> ());
}

zlink::submit_result_t raw_mesh_node_owner_t::node_request_submission_result (
  std::span<const std::uint8_t> target_routing_id, bool accepted) const
{
    if (accepted)
        return zlink::submit_result_t::ok;
    // The error model classifies a rejected target absent from the live peer
    // table as NotFound. An expected descriptor alone is not a live peer.
    return _topology.peer (target_routing_id) ? zlink::submit_result_t::not_connected
                                              : zlink::submit_result_t::not_found;
}

void raw_mesh_node_owner_t::submit_node_request (
  std::span<const std::uint8_t> target_routing_id,
  const protocol::application_payload_t &application_payload,
  std::chrono::milliseconds timeout,
  foundation::operation_registry_t::callback_t &&callback,
  std::shared_ptr<task_completion_source_t<void>> admitted)
{
    const auto deadline = capture_request_deadline (timeout);
    auto source = start_request_with_header (
      target_routing_id,
      [&application_payload] (std::uint64_t correlation, std::size_t payload_size) {
          return protocol::encode_route_mesh_send ({}, application_payload, payload_size,
                                                   correlation);
      },
      protocol::service_command_t::kNodeRequest, application_payload, deadline,
      std::move (callback), {}, false,
      mesh_request_metric_t (_request_metrics, mesh_request_surface_t::node), {},
      std::move (admitted));
    if (!source)
        throw messaging::map_node_request_submit_exception (
          node_request_submission_result (target_routing_id, false));
}

task_t<bool> raw_mesh_node_owner_t::request_to_channel (
  const std::string &channel_name,
  const protocol::application_payload_t &application_payload,
  std::chrono::milliseconds timeout,
  foundation::operation_registry_t::callback_t callback,
  std::optional<std::uint64_t> correlation)
{
    const auto deadline = capture_request_deadline (timeout);
    mesh_request_metric_t request_metric (_request_metrics, mesh_request_surface_t::channel);
    auto selected = _topology.select (channel_name);
    if (!selected) {
        throw *selected.error ();
    }
    co_return co_await request_with_header (
      std::move (selected.value ()),
      [&channel_name, &application_payload] (std::uint64_t correlation, std::size_t payload_size) {
          return protocol::encode_route_mesh_send (channel_name, application_payload, payload_size,
                                                   correlation);
      },
      protocol::service_command_t::kChannelRequest, application_payload, deadline,
      std::move (callback), correlation, true, std::move (request_metric));
}

void raw_mesh_node_owner_t::observe_request (
  std::shared_ptr<foundation::operation_registry_t> operations,
  foundation::call_id_t operation,
  std::uint64_t correlation,
  result_t<detail::backend::raw_request_completion_t> settled,
  protocol::service_command_t request_command,
  physical_receiver_t receiver,
  bool expect_bound_session_reply,
  bool forwarded_bound_session)
{
    const auto deliver = [&] (foundation::operation_terminal_t terminal,
                              foundation::completion_payload_t payload,
                              std::optional<foundation::operation_terminal_t> metric = {}) {
        deliver_request_terminal (operations, operation, terminal, std::move (payload), receiver,
                                  metric);
    };
    if (!settled) {
        deliver (foundation::operation_terminal_t::transport_failed,
                 detail::result_access_t::failure<zlink::message_t> (settled.exception ()));
        return;
    }
    auto &completion = settled.value ();
    trace_mesh ("request-completion correlation=" + std::to_string (correlation)
                + " result=" + std::to_string (static_cast<int> (completion.terminal))
                + " parts=" + std::to_string (completion.parts.size ()));
    if (completion.terminal != zlink::request_result_t::ok) {
        const auto terminal = messaging::request_failure_mapper_t{}
                                .transport_terminal (completion.terminal)
                                .value_or (foundation::operation_terminal_t::transport_failed);
        deliver (terminal, request_failure_status (correlation, completion.terminal));
        return;
    }
    try {
        auto &parts = completion.parts;
        protocol::retain_service_reply_fields (parts);
        const bool stateful = request_command == protocol::service_command_t::kActorRequest
                              || request_command == protocol::service_command_t::kSpotRequest;
        std::pair<std::string, std::string> descriptor;
        const auto reply = protocol::decode_route_mesh_reply (
          request_command, correlation, protocol::message_bytes (parts.front ()),
          parts.size () == 2 ? std::optional{parts[1].size ()} : std::nullopt,
          stateful ? &descriptor : nullptr);
        if (reply.bound_session_replied) {
            if (expect_bound_session_reply)
                return;
            if (forwarded_bound_session) {
                deliver (foundation::operation_terminal_t::completed, reply);
                return;
            }
            deliver (foundation::operation_terminal_t::protocol_error,
                     request_failure_status (correlation, zlink::request_result_t::protocol_error));
            return;
        }
        if (reply.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
            deliver (foundation::operation_terminal_t::transport_failed, reply,
                     request_metric_terminal (reply));
        } else if (parts.size () == 1) {
            deliver (foundation::operation_terminal_t::completed, reply);
        } else {
            auto body = std::move (parts[1]);
            if (stateful) {
                auto payload = protocol::application_payload_t::from_service_frame (
                  std::move (descriptor.first), std::move (descriptor.second), std::move (body));
                deliver (foundation::operation_terminal_t::completed,
                         protocol::operation_reply_t{{}, std::move (payload)});
                return;
            }
            deliver (foundation::operation_terminal_t::completed,
                     result_t<zlink::message_t>::success (std::move (body)));
        }
    }
    catch (const protocol::service_wire_error_t &) {
        deliver (foundation::operation_terminal_t::protocol_error,
                 request_failure_status (correlation, zlink::request_result_t::protocol_error));
    }
}

void raw_mesh_node_owner_t::trace_admission_phase (const std::vector<std::uint8_t> &node_routing_id,
                                                   std::uint64_t lifecycle_generation,
                                                   protocol::service_command_t command,
                                                   peer_admission_result_t result)
{
    if (!mesh_trace_enabled ()
        || (result != peer_admission_result_t::admitted
            && result != peer_admission_result_t::duplicate_connection))
        return;
    const auto peer = _topology.peer (node_routing_id);
    const auto peer_generation = peer ? peer->descriptor.lifecycle_generation : 0;
    const auto admission_context = " owner=" + trace_owner_key (this)
                                   + " source=" + owner_key (node_routing_id)
                                   + " result=" + std::to_string (static_cast<int> (result))
                                   + " peer=" + (peer ? std::string ("present") : "absent")
                                   + " peerGeneration=" + std::to_string (peer_generation);
    if (command == protocol::service_command_t::kHello) {
        trace_mesh ("handshake phase=local-admission-awaiting-remote-admit" + admission_context);
        return;
    }
    if (command != protocol::service_command_t::kAdmit)
        return;
    if (lifecycle_generation != 0)
        trace_mesh ("handshake phase=bilateral-ready" + admission_context);
}

service_topology_registry_t::peer_observer_t raw_mesh_node_owner_t::observe_request_peer (
  const std::vector<std::uint8_t> &target_routing_id) const
{
    return _lane.run_sync ([&] { return observe_request_peer_on_lane (target_routing_id); });
}

service_topology_registry_t::peer_observer_t raw_mesh_node_owner_t::observe_request_peer_on_lane (
  const std::vector<std::uint8_t> &target_routing_id) const
{
    return _topology.observe_peer (target_routing_id);
}

std::shared_ptr<task_completion_source_t<void>> raw_mesh_node_owner_t::start_request_with_header (
  std::span<const std::uint8_t> target_routing_id,
  const std::function<zlink::message_t (std::uint64_t, std::size_t)> &header,
  protocol::service_command_t request_command,
  const protocol::application_payload_t &application_payload,
  foundation::operation_registry_t::clock_t::time_point deadline,
  foundation::operation_registry_t::callback_t &&callback,
  std::optional<std::uint64_t> requested_correlation,
  bool target_claimed,
  mesh_request_metric_t request_metric,
  std::optional<foundation::operation_registry_t::request_identity_t> request,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  physical_receiver_t receiver,
  std::uint64_t target_lifecycle_generation,
  std::shared_ptr<foundation::operation_registry_t> registered,
  std::optional<foundation::call_id_t> registered_operation,
  foundation::operation_scope_t scope,
  std::optional<bound_session_request_info_t> bound_session)
{
    const auto wait_owner = detail::current_wait_owner ();
    const auto operations = registered ? registered : _operations;
    struct request_start_t
    {
        foundation::call_id_t operation;
        std::uint64_t correlation = 0;
        std::shared_ptr<task_completion_source_t<void>> admitted;
        bool registered = false;
    };
    auto start = _lane.run_sync_result ([this, operations, registered_operation, &header,
                                         &request_metric, &target_routing_id, &application_payload,
                                         request = std::move (request), request_command,
                                         requested_correlation, target_claimed, deadline,
                                         wait_owner, target_lifecycle_generation, &callback,
                                         admitted = std::move (admitted),
                                         receiver = std::move (receiver), scope,
                                         bound_session = std::move (bound_session)] () mutable {
        const auto observed_peer = _topology.peer (target_routing_id);
        const auto *peer =
          observed_peer
              && (target_lifecycle_generation == 0
                  || observed_peer->descriptor.lifecycle_generation == target_lifecycle_generation)
            ? observed_peer.get ()
            : nullptr;
        if (!target_claimed && !peer && !_topology.expected_peers ()->contains (target_routing_id))
            return std::optional<request_start_t>{};
        const auto &port = _port;
        if (!port)
            return std::optional<request_start_t>{};
        request_start_t value;
        value.admitted =
          admitted ? std::move (admitted) : std::make_shared<task_completion_source_t<void>> ();
        value.correlation = registered_operation
                              ? registered_operation->low
                              : take_reply_route_id_locked (requested_correlation);
        value.operation = registered_operation.value_or (
          operation_id (_options.descriptor.lifecycle_generation, value.correlation));
        std::vector<zlink::message_t> wire;
        wire.push_back (
          protocol::encode_service_application_record (application_payload, [&] (std::size_t size) {
              return header (value.correlation, size);
          }));
        if (request && request->operation == foundation::call_id_t{})
            request->operation = value.operation;
        const auto wire_operation =
          (bound_session && bound_session->wire_operation)
            ? *bound_session->wire_operation
            : (request && request->operation != foundation::call_id_t{} ? request->operation
                                                                        : value.operation);
        const bool expect_bound_session_reply = bound_session && !bound_session->forwarded;
        const bool forwarded_bound_session = bound_session && bound_session->forwarded;
        try {
            auto target =
              peer && peer->ready
                ? std::vector<std::uint8_t>{}
                : std::vector<std::uint8_t> (target_routing_id.begin (), target_routing_id.end ());
            const auto op_key = std::make_pair (wire_operation.high, wire_operation.low);
            if (expect_bound_session_reply) {
                auto slot = std::make_shared<remote_request_index_t::slot_t> ();
                slot->index = _remote_requests;
                slot->key = op_key;
                slot->owner = operations;
                slot->self = slot;
                slot->request = pending_bound_session_request_t{{},
                                                                value.operation,
                                                                value.correlation,
                                                                bound_session->actor_id,
                                                                bound_session->object_generation,
                                                                bound_session->binding_generation,
                                                                bound_session->session_sequence,
                                                                receiver,
                                                                bound_session->reply_submission};
                callback = foundation::completion_sink_t::with_reply (
                  [inner = std::move (callback), slot] (foundation::operation_terminal_t terminal,
                                                        foundation::completion_payload_t payload) {
                      slot->detach ();
                      inner (terminal, std::move (payload));
                  });
                std::lock_guard lock (_remote_requests->mutex);
                _remote_requests->slots.insert_or_assign (op_key, slot);
            }
            foundation::operation_submission_t submission;
            value.registered =
              registered_operation
                ? operations->continue_operation (
                    value.operation, std::move (callback).with_admission (value.admitted),
                    std::move (target), &submission)
                : operations->register_operation (
                    value.operation, deadline, std::move (callback).with_admission (value.admitted),
                    std::move (target), std::move (request_metric), std::move (request), wait_owner,
                    &submission, false, scope);
            if (value.registered) {
                auto finish = [operations, operation = value.operation,
                               correlation = value.correlation, request_command, receiver,
                               expect_bound_session_reply, forwarded_bound_session] (auto result) {
                    observe_request (operations, operation, correlation, std::move (result),
                                     request_command, receiver, expect_bound_session_reply,
                                     forwarded_bound_session);
                };
                const auto started =
                  start_admitted_request (port, peer, target_routing_id, wire, deadline,
                                          value.admitted, finish, std::move (submission));
                if (started == request_submit_outcome_t::not_ready
                    || (started == request_submit_outcome_t::cancelled && receiver)) {
                    std::vector<std::uint8_t> target_owner (target_routing_id.begin (),
                                                            target_routing_id.end ());
                    auto peer_observer = observe_request_peer_on_lane (target_owner);
                    (void) submit_registered_request (
                      port, std::move (peer_observer), operations, value.operation,
                      std::move (target_owner), std::move (wire), {}, deadline,
                      value.admitted->task (), value.admitted, std::move (finish), receiver,
                      target_lifecycle_generation);
                }
            }
        }
        catch (...) {
            // An empty callback was consumed at C1 publication, even if
            // deadline reservation failed before registration returned.
            if (!callback)
                deliver_request_terminal (
                  operations, value.operation, foundation::operation_terminal_t::transport_failed,
                  detail::current_exception_result<zlink::message_t> (), receiver);
            throw;
        }
        return std::optional<request_start_t>{std::move (value)};
    });
    if (!start)
        return {};
    if (!start->registered) {
        if (operations->is_draining () && callback) {
            auto sink = std::move (callback);
            sink (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
            return std::move (start->admitted);
        }
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "raw mesh request registry is closed");
    }
    return std::move (start->admitted);
}

task_t<bool> raw_mesh_node_owner_t::request_with_header (
  std::span<const std::uint8_t> target_routing_id,
  const std::function<zlink::message_t (std::uint64_t, std::size_t)> &header,
  protocol::service_command_t request_command,
  const protocol::application_payload_t &application_payload,
  foundation::operation_registry_t::clock_t::time_point deadline,
  foundation::operation_registry_t::callback_t &&callback,
  std::optional<std::uint64_t> requested_correlation,
  bool target_claimed,
  mesh_request_metric_t request_metric,
  std::optional<foundation::operation_registry_t::request_identity_t> request,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  physical_receiver_t receiver,
  std::uint64_t target_lifecycle_generation,
  std::shared_ptr<foundation::operation_registry_t> registered,
  std::optional<foundation::call_id_t> registered_operation,
  foundation::operation_scope_t scope,
  std::optional<bound_session_request_info_t> bound_session)
try {
    auto source = start_request_with_header (
      target_routing_id, header, request_command, application_payload, deadline,
      std::move (callback), requested_correlation, target_claimed, std::move (request_metric),
      std::move (request), std::move (admitted), std::move (receiver), target_lifecycle_generation,
      std::move (registered), registered_operation, scope, std::move (bound_session));
    if (!source)
        return task_t<bool> (result_t<bool>::success (false));
    return await_request_admission (source->task ());
}
catch (...) {
    return task_t<bool> (detail::current_exception_result<bool> ());
}

struct raw_mesh_node_owner_t::send_completion_state_t
{
    std::shared_ptr<task_completion_source_t<zlink::submit_result_t>> source;
    std::optional<zlink::submit_result_t> result;
};

raw_mesh_node_owner_t::send_start_result_t
raw_mesh_node_owner_t::start_send (std::span<const std::uint8_t> target_routing_id,
                                   std::span<zlink::message_t> parts,
                                   bool needs_public_completion,
                                   detail::backend::raw_send_stage_trace_t trace)
{
    // run_sync_result returns only after the binding has consumed or snapshotted the parts.
    return _lane.run_sync_result ([this, parts, trace = std::move (trace), needs_public_completion,
                                   &target_routing_id] () mutable {
        return start_send_on_lane (target_routing_id, parts, needs_public_completion,
                                   std::move (trace));
    });
}

raw_mesh_node_owner_t::send_start_result_t raw_mesh_node_owner_t::start_send_on_lane (
  std::span<const std::uint8_t> target_routing_id,
  std::span<zlink::message_t> parts,
  bool needs_public_completion,
  detail::backend::raw_send_stage_trace_t trace,
  std::shared_ptr<detail::backend::raw_send_receipt_t> receipt)
{
    struct send_start_t
    {
        foundation::call_id_t operation;
        std::shared_ptr<task_t<zlink::submit_result_t>> public_completion;
        bool registered = false;
    };
    const auto &port = _port;
    if (!port) {
        if (trace)
            trace ("router_admission_submit", "terminated");
        return send_start_result_t{send_start_state_t::terminated, std::nullopt, {}};
    }
    // The owner turn keeps the port in place until submission returns.
    // raw_route_port_t serializes native submission versus close with its socket gate.
    auto submission =
      port->submit_send (target_routing_id, parts, std::move (trace), std::move (receipt));
    if (submission.state == detail::backend::raw_send_submission_state_t::immediate) {
        return send_start_result_t{
          send_start_state_t::started, std::move (submission.immediate_result), {}};
    }
    foundation::call_id_t operation;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        operation =
          operation_id (_options.descriptor.lifecycle_generation, take_reply_route_id_locked ());
    }
    send_start_t value{.operation = operation};
    auto completion = std::make_shared<send_completion_state_t> ();
    if (needs_public_completion) {
        completion->source = std::make_shared<task_completion_source_t<zlink::submit_result_t>> ();
        value.public_completion =
          std::make_shared<task_t<zlink::submit_result_t>> (completion->source->task ());
    }
    // Backpressured one-way sends stay tracked in _operations for observability
    // and close termination, but do not block graceful drain before router close
    // linger (05-transport-liveness.ko.md §7).
    value.registered = _operations->register_operation (
      operation, foundation::operation_registry_t::clock_t::time_point::max (),
      [completion] (foundation::operation_terminal_t terminal, auto) {
          const auto result =
            completion->result.value_or (terminal == foundation::operation_terminal_t::shutdown
                                           ? zlink::submit_result_t::terminated
                                           : zlink::submit_result_t::internal_error);
          if (completion->source) {
              completion->source->complete (result_t<zlink::submit_result_t>::success (result));
          } else if (result != zlink::submit_result_t::ok && mesh_trace_enabled ()) {
              trace_mesh_enabled (
                std::string ("control-send terminal=")
                + (terminal == foundation::operation_terminal_t::shutdown ? "shutdown"
                   : terminal == foundation::operation_terminal_t::transport_failed
                     ? "transport-failed"
                     : "completed")
                + " result=" + std::to_string (static_cast<int> (result)));
          }
      },
      {}, {}, {}, {}, nullptr, true, foundation::operation_scope_t::one_way);
    if (value.registered) {
        try {
            auto running = std::move (submission.pending_completion);
            if (!running) {
                (void) _operations->unregister (operation);
                return send_start_result_t{send_start_state_t::terminated, std::nullopt, {}};
            }
            const auto operations = _operations;
            detail::observe_task_terminal (
              *running, [operations, operation, completion,
                         running] (const result_t<zlink::submit_result_t> &settled) {
                  if (!settled) {
                      (void) operations->fail (operation,
                                               foundation::operation_terminal_t::transport_failed);
                      return;
                  }
                  const auto result = settled.value ();
                  (void) operations->complete (
                    operation, {}, [completion, result] { completion->result = result; });
              });
        }
        catch (...) {
            (void) _operations->unregister (operation);
            throw;
        }
    }
    if (!value.registered) {
        return send_start_result_t{send_start_state_t::terminated, std::nullopt, {}};
    }
    return send_start_result_t{send_start_state_t::started, std::nullopt,
                               std::move (value.public_completion)};
}

task_t<zlink::submit_result_t>
raw_mesh_node_owner_t::send_with_header_result (std::span<const std::uint8_t> target_routing_id,
                                                application_send_header_t header,
                                                protocol::application_payload_t payload,
                                                detail::backend::raw_send_stage_trace_t trace,
                                                bool target_claimed,
                                                std::uint64_t target_lifecycle_generation)
{
    try {
        if (!target_claimed) {
            // Submit/completion §5: a stateful send names the owner lifecycle
            // generation G its Location authority resolved. Only a ready peer of
            // that generation is its route; any other peer is NotConnected.
            const auto peer = _topology.peer (target_routing_id);
            if (!peer || !peer->ready
                || (target_lifecycle_generation != 0
                    && peer->descriptor.lifecycle_generation != target_lifecycle_generation)) {
                if (trace)
                    trace ("router_admission_submit", "not_connected");
                return task_t<zlink::submit_result_t> (result_t<zlink::submit_result_t>::success (
                  zlink::submit_result_t::not_connected));
            }
        }
        auto wire = protocol::encode_service_application_record (
          payload, [&] (std::size_t size) { return header (payload, size); });
        return submit_owned_send_result (target_routing_id, std::span (&wire, 1),
                                         std::move (trace));
    }
    catch (...) {
        return task_t<zlink::submit_result_t> (
          detail::current_exception_result<zlink::submit_result_t> ());
    }
}

task_t<zlink::submit_result_t>
raw_mesh_node_owner_t::submit_owned_send_result (std::span<const std::uint8_t> target_routing_id,
                                                 std::span<zlink::message_t> parts,
                                                 detail::backend::raw_send_stage_trace_t trace)
{
    auto started = start_send (target_routing_id, parts, true, std::move (trace));
    if (started.state == send_start_state_t::terminated)
        return task_t<zlink::submit_result_t> (
          result_t<zlink::submit_result_t>::success (zlink::submit_result_t::terminated));
    if (started.immediate_result)
        return task_t<zlink::submit_result_t> (std::move (*started.immediate_result));
    return std::move (*started.pending_completion);
}

task_t<bool>
raw_mesh_node_owner_t::send_header_only (const std::vector<std::uint8_t> &target_routing_id,
                                         std::vector<std::uint8_t> header)
{
    std::array parts{protocol::encode_record (protocol::record_kind_t::service,
                                              std::as_bytes (std::span (header)))};
    auto started = start_send (target_routing_id, parts, true);
    if (started.state == send_start_state_t::terminated)
        co_return false;
    if (started.immediate_result)
        co_return started.immediate_result->value () == zlink::submit_result_t::ok;
    co_return co_await *started.pending_completion == zlink::submit_result_t::ok;
}

raw_mesh_node_owner_t::send_start_state_t
raw_mesh_node_owner_t::submit_header_only (const std::vector<std::uint8_t> &target_routing_id,
                                           std::vector<std::uint8_t> header)
{
    return _lane.run_sync ([this, &target_routing_id, &header] {
        return submit_header_only_on_lane (target_routing_id, std::move (header));
    });
}

raw_mesh_node_owner_t::send_start_state_t raw_mesh_node_owner_t::submit_header_only_on_lane (
  const std::vector<std::uint8_t> &target_routing_id, std::vector<std::uint8_t> header)
{
    std::array parts{protocol::encode_record (protocol::record_kind_t::service,
                                              std::as_bytes (std::span (header)))};
    auto started = start_send_on_lane (target_routing_id, parts, false, {});
    if (started.state != send_start_state_t::started && mesh_trace_enabled ())
        trace_mesh_enabled ("control-send start=terminated");
    return started.state;
}

task_t<bool> raw_mesh_node_owner_t::send_control (std::vector<std::uint8_t> target_routing_id,
                                                  detail::backend::raw_message_t parts)
{
    try {
        auto wire = detail::backend::materialize_binding_parts (std::move (parts));
        return send_control_parts (std::move (target_routing_id), std::move (wire));
    }
    catch (...) {
        return task_t<bool> (detail::current_exception_result<bool> ());
    }
}

task_t<zlink::submit_result_t>
raw_mesh_node_owner_t::send_control_parts_result (std::vector<std::uint8_t> target_routing_id,
                                                  std::vector<zlink::message_t> parts)
{
    const auto local = _topology.local_descriptor ();
    if (target_routing_id == local.node_routing_id) {
        const auto accepted =
          admit_control (local, local,
                         service_mailbox_record_t::from_parts (
                           owner_key (local.node_routing_id),
                           service_mailbox_domain_t::infrastructure, std::move (parts),
                           local.node_routing_id, std::nullopt, local.lifecycle_generation))
          == raw_mesh_pump_result_t::infrastructure;
        if (accepted)
            signal_activity ();
        co_return accepted ? zlink::submit_result_t::ok : zlink::submit_result_t::internal_error;
    }
    // The owner borrows the target id during its synchronous submission.
    auto wire = protocol::service_wire_parts (parts);
    co_return co_await submit_owned_send_result (target_routing_id, wire, {});
}

task_t<bool> raw_mesh_node_owner_t::send_control_parts (std::vector<std::uint8_t> target_routing_id,
                                                        std::vector<zlink::message_t> parts)
{
    co_return co_await send_control_parts_result (std::move (target_routing_id), std::move (parts))
      == zlink::submit_result_t::ok;
}

task_t<bool> raw_mesh_node_owner_t::send_session_relocation_route (
  const std::vector<std::uint8_t> &target_routing_id,
  const protocol::session_relocation_route_t &route)
{
    return send_control (target_routing_id, {protocol::encode_session_relocation_route (route)});
}

task_t<bool> raw_mesh_node_owner_t::send_session_relocation_seal (
  const std::vector<std::uint8_t> &target_routing_id,
  const protocol::session_relocation_seal_t &seal)
{
    co_return co_await send_header_only (target_routing_id,
                                         protocol::encode_session_relocation_seal (seal));
}

task_t<bool> raw_mesh_node_owner_t::request_session_relocation_seal (
  const std::vector<std::uint8_t> &target_routing_id,
  const protocol::session_relocation_seal_t &seal,
  std::chrono::milliseconds timeout,
  foundation::operation_registry_t::callback_t callback,
  foundation::operation_scope_t scope)
{
    if (timeout <= std::chrono::milliseconds::zero ())
        throw std::invalid_argument ("Session relocation seal timeout must be positive");
    const auto operation = operation_id (seal.relocation.high, seal.relocation.low);
    auto sink = std::move (callback);
    if (!_operations->register_operation (
          operation, foundation::operation_registry_t::clock_t::now () + timeout, std::move (sink),
          {}, {}, {}, detail::current_wait_owner (), nullptr, false, scope)) {
        if (_operations->is_draining () && sink)
            sink (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
        co_return _operations->is_draining ();
    }
    if (!_operations->mark_submitted (operation))
        co_return true;
    if (co_await send_session_relocation_seal (target_routing_id, seal))
        co_return true;
    (void) _operations->fail (operation, foundation::operation_terminal_t::transport_failed);
    co_return false;
}

task_t<bool> raw_mesh_node_owner_t::send_session_relocation_sealed (
  const std::vector<std::uint8_t> &target_routing_id,
  const protocol::session_relocation_sealed_t &sealed)
{
    co_return co_await send_header_only (target_routing_id,
                                         protocol::encode_session_relocation_sealed (sealed));
}

task_t<bool> raw_mesh_node_owner_t::send_reply_relay_frames (
  const std::vector<std::uint8_t> &target_routing_id,
  const std::vector<std::vector<std::uint8_t>> &frames)
{
    return send_control (target_routing_id, frames);
}

task_t<bool> raw_mesh_node_owner_t::send_reply_relay (
  const std::vector<std::uint8_t> &target_routing_id,
  const protocol::reply_relay_t &relay,
  std::optional<protocol::application_payload_t> application_reply)
{
    if (relay.terminal_result != protocol::pb::REQUEST_TERMINAL_RESULT_OK && application_reply) {
        throw std::invalid_argument ("failed reply relay cannot carry an application payload");
    }
    co_return co_await send_control (target_routing_id,
                                     protocol::encode_reply_relay_service_record (
                                       relay, application_reply ? &*application_reply : nullptr));
}

task_t<bool>
raw_mesh_node_owner_t::send_reply_relay_ack (const std::vector<std::uint8_t> &target_routing_id,
                                             const protocol::reply_relay_ack_t &ack)
{
    return send_control (target_routing_id, {protocol::encode_reply_relay_ack (ack)});
}

task_t<bool> raw_mesh_node_owner_t::send_actor_left (std::vector<std::uint8_t> target_routing_id,
                                                     std::vector<std::uint8_t> frame)
{
    return send_control (std::move (target_routing_id), {std::move (frame)});
}

task_t<bool> raw_mesh_node_owner_t::send_actor_destroy (protocol::actor_destroy_command_t command)
{
    auto parts = detail::backend::raw_message_t{protocol::encode_actor_destroy (command)};
    return send_control (std::move (command.actor.target_node_routing_id), std::move (parts));
}

task_t<bool>
raw_mesh_node_owner_t::send_message_follow (const std::vector<std::uint8_t> &target_routing_id,
                                            const protocol::message_follow_notice_t &notice)
{
    co_return co_await send_header_only (target_routing_id,
                                         protocol::encode_message_follow (notice));
}

task_t<bool>
raw_mesh_node_owner_t::send_relocation_control (const std::vector<std::uint8_t> &target_routing_id,
                                                const protocol::relocation_control_t &control)
{
    if (const auto *data = std::get_if<protocol::relocation_data_t> (&control)) {
        if (!data->outbound_frames)
            co_return co_await send_control_parts (target_routing_id,
                                                   protocol::encode_relocation_data_parts (*data));
        std::vector<zlink::message_t> parts;
        parts.reserve (data->outbound_frames->size ());
        for (const auto &part : *data->outbound_frames)
            parts.push_back (part.copy ());
        co_return co_await send_control_parts (target_routing_id, std::move (parts));
    }
    detail::backend::raw_message_t frames;
    frames.push_back (protocol::encode_relocation_service_record (control));
    co_return co_await send_control (target_routing_id, std::move (frames));
}

task_t<zlink::submit_result_t> raw_mesh_node_owner_t::send_relocation_control_result (
  const std::vector<std::uint8_t> &target_routing_id, const protocol::relocation_control_t &control)
{
    detail::backend::raw_message_t frames;
    frames.push_back (protocol::encode_relocation_service_record (control));
    auto wire = detail::backend::materialize_binding_parts (std::move (frames));
    co_return co_await send_control_parts_result (target_routing_id, std::move (wire));
}

task_t<relocation_prepare_response_t> raw_mesh_node_owner_t::request_relocation_prepare (
  const std::vector<std::uint8_t> &target_routing_id,
  const protocol::relocation_prepare_t &prepare,
  std::chrono::milliseconds timeout,
  foundation::operation_scope_t scope)
{
    const auto deadline = foundation::operation_registry_t::clock_t::now () + timeout;
    using completion_t = std::pair<foundation::operation_terminal_t, zlink::message_t>;
    auto completion = std::make_shared<task_completion_source_t<completion_t>> ();
    auto pending = completion->task ();
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    foundation::call_id_t id{};
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
        if (!port || timeout <= std::chrono::milliseconds::zero ())
            co_return relocation_prepare_response_t{.shutting_down = _operations->is_draining ()};
        id = operation_id (_topology.local_descriptor ().lifecycle_generation,
                           take_reply_route_id_locked ());
    }
    if (!_operations->register_operation (
          id, deadline,
          [completion] (auto terminal, auto frame) {
              completion->complete (
                result_t<completion_t>::success ({terminal, std::move (frame.value ())}));
          },
          target_routing_id, {}, {}, detail::current_wait_owner (), nullptr, false, scope))
        co_return relocation_prepare_response_t{.shutting_down = _operations->is_draining ()};
    auto transport_result = std::make_shared<std::atomic<int>> (-1);
    auto observe = [operations = _operations, id, transport_result] (
                     result_t<detail::backend::raw_request_completion_t> settled) {
        if (!settled) {
            (void) operations->fail (id, foundation::operation_terminal_t::transport_failed);
            return;
        }
        auto &completion = settled.value ();
        if (completion.terminal != zlink::request_result_t::ok) {
            transport_result->store (static_cast<int> (completion.terminal),
                                     std::memory_order_release);
            const auto terminal = messaging::request_failure_mapper_t{}
                                    .transport_terminal (completion.terminal)
                                    .value_or (foundation::operation_terminal_t::transport_failed);
            (void) operations->fail (id, terminal);
            return;
        }
        auto &frames = completion.parts;
        try {
            protocol::retain_service_reply_fields (frames);
            if (frames.size () != 1)
                throw protocol::service_wire_error_t ("Unexpected relocation reply payload");
        }
        catch (const protocol::service_wire_error_t &) {
            (void) operations->fail (id, foundation::operation_terminal_t::protocol_error);
            return;
        }
        (void) operations->complete (id, std::move (frames.front ()));
    };
    detail::backend::raw_message_t parts{protocol::encode_relocation_service_record (prepare)};
    (void) co_await submit_registered_request (
      std::move (port), observe_request_peer (target_routing_id), _operations, id,
      target_routing_id, protocol::service_wire_parts (parts), {}, deadline, completion->task (),
      {}, std::move (observe), {}, prepare.target.target_node_generation);
    const auto [terminal, frame] = co_await pending;
    if (terminal == foundation::operation_terminal_t::shutdown)
        co_return relocation_prepare_response_t{.shutting_down = true};
    if (terminal != foundation::operation_terminal_t::completed) {
        std::optional<framework_error_kind_t> failure_kind;
        if (terminal == foundation::operation_terminal_t::timed_out) {
            failure_kind = framework_error_kind_t::deadline_exceeded;
        } else if (terminal == foundation::operation_terminal_t::route_unavailable) {
            failure_kind = framework_error_kind_t::unavailable;
        } else {
            const int raw_result = transport_result->load (std::memory_order_acquire);
            if (raw_result == static_cast<int> (zlink::request_result_t::not_connected)
                || raw_result == static_cast<int> (zlink::request_result_t::not_found))
                failure_kind = framework_error_kind_t::unavailable;
        }
        co_return relocation_prepare_response_t{.failure_kind = failure_kind};
    }
    // Exact-identity fencing (spec 15 §4.2 / spec 28): a reply whose
    // identity fields do not match the prepare this call sent is a stale
    // or wrong-attempt reply and must not resolve this call either way —
    // neither as ready nor as an explicit failure.
    const auto identity_matches =
      [&prepare] (const auto &relocation, std::uint64_t target_attempt_generation,
                  const auto &coordinator, const auto &target, const auto &object) {
          return relocation == prepare.relocation
                 && target_attempt_generation == prepare.target_attempt_generation
                 && coordinator == prepare.coordinator && target == prepare.target
                 && object == prepare.object;
      };
    relocation_prepare_response_t response;
    try {
        const auto control =
          protocol::decode_relocation_service_reply (protocol::message_bytes (frame));
        if (const auto *ready = std::get_if<protocol::relocation_ready_t> (&control)) {
            if (identity_matches (ready->relocation, ready->target_attempt_generation,
                                  ready->coordinator, ready->target, ready->object))
                response.ready = *ready;
        } else if (const auto *failed = std::get_if<protocol::relocation_failed_t> (&control)) {
            // The bug this closes: previously only relocation_ready_t was
            // ever extracted here — an explicit, identity-matched
            // relocationFailed(53) reply fell through to the same "no
            // result" the caller also observes on a genuine timeout,
            // discarding both the fast, explicit rejection and its
            // failure_code.
            if (identity_matches (failed->relocation, failed->target_attempt_generation,
                                  failed->coordinator, failed->target, failed->object))
                response.failed = *failed;
        }
    }
    catch (const protocol::service_wire_error_t &) {
    }
    co_return response;
}

task_t<std::function<bool ()>>
raw_mesh_node_owner_t::prepare_relocation_ready_reply (service_mailbox_reply_view_t request,
                                                       const protocol::relocation_ready_t &ready)
{
    if (request.source_routing_id.empty () || !request.reply_token ())
        co_return std::function<bool ()>{};
    auto port = co_await _lane.run_task ([this] { return _port; });
    if (!port)
        co_return std::function<bool ()>{};
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    if (detail::before_relocation_ready_reply_submit)
        co_await detail::before_relocation_ready_reply_submit ();
#endif
    co_return std::function<bool ()>{
      [port = std::move (port), source = request.source_rid (), token = request.reply_token (),
       parts = detail::backend::raw_message_t{
         protocol::encode_relocation_service_record (ready)}] () mutable {
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
          if (detail::fail_relocation_ready_submit && detail::fail_relocation_ready_submit ())
              return false;
#endif
          return port->reply (source, *token, protocol::service_wire_parts (parts));
      }};
}

bool raw_mesh_node_owner_t::reply_relocation_failed (service_mailbox_reply_view_t request,
                                                     const protocol::relocation_failed_t &failure)
{
    if (request.source_routing_id.empty () || !request.reply_token ())
        return false;
    const auto port = _lane.run ([this] { return _port; }).get ();
    if (!port)
        return false;
    detail::backend::raw_message_t parts{protocol::encode_relocation_service_record (failure)};
    return port->reply (request.source_rid (), *request.reply_token (),
                        protocol::service_wire_parts (parts));
}

bool raw_mesh_node_owner_t::reply (service_mailbox_reply_view_t request,
                                   const protocol::application_payload_t &application_payload)
{
    if (request.source_routing_id.empty () || !request.reply_token ())
        return false;
    if (!request.correlation) {
        throw std::invalid_argument ("raw mesh reply requires a request mailbox record");
    }
    const auto port = _lane.run_sync ([this] { return _port; });
    if (!port)
        return false;
    if (!request.request_command)
        return false;
    std::vector<zlink::message_t> parts;
    parts.push_back (
      protocol::encode_service_application_record (application_payload, [&] (std::size_t size) {
          return detail::backend::materialize_binding_part (protocol::encode_route_mesh_reply (
            *request.request_command,
            {*request.correlation, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
             protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
            &application_payload, size));
      }));
    return port->reply (request.source_rid (), *request.reply_token (), std::move (parts));
}

bool raw_mesh_node_owner_t::reply_bound_session_replied (service_mailbox_reply_view_t request)
{
    if (request.source_routing_id.empty () || !request.reply_token () || !request.correlation)
        return false;
    const auto port = _lane.run_sync ([this] { return _port; });
    if (!port)
        return false;
    std::vector<zlink::message_t> parts;
    parts.push_back (detail::backend::materialize_binding_part (
      protocol::encode_bound_session_replied_reply (*request.correlation)));
    return port->reply (request.source_rid (), *request.reply_token (),
                        protocol::service_wire_parts (parts));
}

bool raw_mesh_node_owner_t::reply_failure (service_mailbox_reply_view_t request,
                                           std::uint32_t terminal_result,
                                           std::uint32_t failure_code)
{
    if (request.source_routing_id.empty () || !request.correlation
        || terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
        throw std::invalid_argument (
          "raw mesh failed reply requires a request and terminal result");
    }
    const auto local = _topology.local_descriptor ();
    if (request.source_routing_id == local.node_routing_id) {
        auto error = messaging::request_failure_mapper_t{}.reply_header_exception (
          terminal_result, failure_code, "Local request");
        return _operations->fail (
          operation_id (local.lifecycle_generation, *request.correlation),
          foundation::operation_terminal_t::transport_failed,
          detail::result_access_t::failure<zlink::message_t> (std::move (error)));
    }
    if (!request.reply_token ())
        return false;
    const auto port = _lane.run_sync ([this] { return _port; });
    if (!port)
        return false;
    if (!request.request_command)
        return false;
    std::vector<zlink::message_t> parts;
    parts.push_back (detail::backend::materialize_binding_part (protocol::encode_route_mesh_reply (
      *request.request_command, {*request.correlation, terminal_result, failure_code})));
    return port->reply (request.source_rid (), *request.reply_token (),
                        protocol::service_wire_parts (parts));
}

task_t<std::size_t>
raw_mesh_node_owner_t::expire_requests (foundation::operation_registry_t::clock_t::time_point now)
{
    return _operations->expire (now);
}

task_t<std::optional<raw_mesh_node_owner_t::local_operation_reservation_t>>
raw_mesh_node_owner_t::prepare_local_operation_async (
  std::optional<foundation::call_id_t> requested)
{
    return _lane.run_task ([this, requested] () -> std::optional<local_operation_reservation_t> {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        if (!_port)
            return std::nullopt;
        foundation::call_id_t operation;
        if (requested) {
            (void) take_reply_route_id_locked (requested->low);
            operation = *requested;
        } else {
            operation = operation_id (_options.descriptor.lifecycle_generation,
                                      take_reply_route_id_locked ());
        }
        return local_operation_reservation_t{operation, _port};
    });
}

bool raw_mesh_node_owner_t::register_prepared_local_operation (
  const local_operation_reservation_t &reservation,
  foundation::operation_registry_t::clock_t::time_point deadline,
  foundation::operation_registry_t::callback_t &&callback,
  mesh_request_surface_t request_surface,
  bool submitted)
{
    if (!callback)
        throw std::invalid_argument ("local operation callback is required");
    const auto operation = reservation.first;
    if (!_operations->register_operation (
          operation, deadline, std::move (callback), {},
          mesh_request_metric_t (_request_metrics, request_surface),
          request_surface == mesh_request_surface_t::spot
              || request_surface == mesh_request_surface_t::actor
            ? request_identity (protocol::wire_operation_id_t{operation.high, operation.low})
            : std::nullopt,
          detail::current_wait_owner (), nullptr, submitted))
        return false;
    return true;
}

task_t<std::optional<foundation::call_id_t>> raw_mesh_node_owner_t::register_local_operation_async (
  foundation::operation_registry_t::clock_t::time_point deadline,
  foundation::operation_registry_t::callback_t callback,
  std::optional<foundation::call_id_t> requested,
  mesh_request_surface_t request_surface,
  bool submitted)
{
    const auto reservation = co_await prepare_local_operation_async (requested);
    if (!reservation
        || !register_prepared_local_operation (*reservation, deadline, std::move (callback),
                                               request_surface, submitted))
        co_return std::nullopt;
    co_return reservation->first;
}


bool raw_mesh_node_owner_t::complete_local_operation (
  const foundation::call_id_t &operation,
  foundation::operation_registry_t::before_dispatch_t before_dispatch)
{
    return _operations->complete (operation, {}, std::move (before_dispatch));
}

bool raw_mesh_node_owner_t::complete_local_operation_async (
  const foundation::call_id_t &operation, std::function<task_t<void> ()> before_dispatch)
{
    return _operations->complete_async (operation, std::move (before_dispatch));
}

bool raw_mesh_node_owner_t::fail_local_operation (
  const foundation::call_id_t &operation,
  foundation::operation_terminal_t terminal,
  foundation::operation_registry_t::before_dispatch_t before_dispatch)
{
    return _operations->fail (operation, terminal, {}, std::move (before_dispatch));
}

bool raw_mesh_node_owner_t::unregister_local_operation (
  const foundation::call_id_t &operation) noexcept
{
    try {
        return _operations->unregister (operation);
    }
    catch (...) {
        return false;
    }
}

std::optional<foundation::operation_registry_t::request_identity_t>
raw_mesh_node_owner_t::request_identity (
  std::optional<protocol::wire_operation_id_t> operation) const
{
    const auto lease = _local_request_lease ? _local_request_lease () : nullptr;
    if (!lease || lease->owner_id.empty () || lease->lease_generation <= 0)
        return std::nullopt;
    return foundation::operation_registry_t::request_identity_t{
      operation ? foundation::call_id_t{operation->high, operation->low} : foundation::call_id_t{},
      lease};
}

std::optional<raw_mesh_node_owner_t::operation_owner_t>
raw_mesh_node_owner_t::local_operation_owner (foundation::call_id_t operation,
                                              std::uint64_t reply_route_id) const
{
    const foundation::call_id_t slot{_options.descriptor.lifecycle_generation, reply_route_id};
    if (!_operations->request_identity (slot, operation))
        return std::nullopt;
    return operation_owner_t{_operations, slot};
}

void raw_mesh_node_owner_t::set_operation_owner_resolver (operation_owner_resolver_t resolver)
{
    if (!resolver)
        throw std::invalid_argument ("Request operation owner resolver is required");
    _lane.run_sync ([this, resolver = std::move (resolver)] () mutable {
        _operation_owner_resolver = std::move (resolver);
    });
}

std::optional<protocol::request_source_fence_t>
raw_mesh_node_owner_t::relocated_request_source (const protocol::wire_operation_id_t &operation,
                                                 std::uint64_t reply_route_id) const
{
    const auto owner = _operation_owner_resolver ({operation.high, operation.low}, reply_route_id);
    const auto identity =
      owner ? owner->first->request_identity (owner->second, {operation.high, operation.low})
            : std::nullopt;
    if (!identity)
        return std::nullopt;
    return protocol::request_source_fence_t{
      identity->lease->owner_id, static_cast<std::uint64_t> (identity->lease->lease_generation),
      _options.descriptor.node_routing_id, _options.descriptor.lifecycle_generation};
}

std::optional<protocol::request_source_fence_t>
raw_mesh_node_owner_t::local_relocation_reply_source () const
{
    const auto identity = request_identity (std::nullopt);
    if (!identity)
        return std::nullopt;
    return protocol::request_source_fence_t{
      identity->lease->owner_id, static_cast<std::uint64_t> (identity->lease->lease_generation),
      _options.descriptor.node_routing_id, _options.descriptor.lifecycle_generation};
}

bool raw_mesh_node_owner_t::authenticates_relocation_reply (
  const service_mailbox_record_t &record,
  const protocol::relocation_coordinator_fence_t &peer) const
{
    if (record.source_routing_id != peer.node_routing_id
        || record.source_node_generation != peer.node_generation)
        return false;
    if (peer.node_routing_id == _options.descriptor.node_routing_id) {
        const auto source = local_relocation_reply_source ();
        return source && source->node_generation == peer.node_generation
               && source->owner_id == peer.owner_id
               && source->lease_generation == peer.lease_generation;
    }
    if (!_request_sources)
        return false;
    const auto source = _request_sources->cached_request_source (
      _options.descriptor.mesh_name, peer.node_routing_id, peer.node_generation);
    return source && *source && (*source)->owner_id == peer.owner_id
           && static_cast<std::uint64_t> ((*source)->lease_generation) == peer.lease_generation;
}

bool raw_mesh_node_owner_t::complete_relocated_request (
  const protocol::reply_relay_t &relay,
  const std::optional<protocol::application_payload_t> &reply,
  std::shared_ptr<void> pre_reserved_ticket)
{
    const foundation::call_id_t operation{relay.operation.high, relay.operation.low};
    if (relay.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK && !reply)
        return false;
    const auto owner = _operation_owner_resolver (operation, relay.reply_route_id);
    if (!owner || !owner->first->request_identity (owner->second, operation))
        return false;
    auto bound_session = remote_request (operation, true);
    const auto op_key = std::make_pair (operation.high, operation.low);
    if (!bound_session) {
        std::lock_guard lock (*_local_hop_bound_session_requests_mutex);
        const auto found = _local_hop_bound_session_requests->find (op_key);
        if (found != _local_hop_bound_session_requests->end ()) {
            bound_session = std::move (found->second);
            _local_hop_bound_session_requests->erase (found);
        }
    }
    if (bound_session) {
        if (relay.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK && reply)
            return deliver_bound_session_reply (
              std::move (*bound_session), foundation::operation_terminal_t::completed,
              protocol::operation_reply_t{
                protocol::reply_header_t{relay.reply_route_id,
                                         protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                         protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
                reply},
              std::nullopt, std::move (pre_reserved_ticket));
        const protocol::reply_header_t failure{relay.reply_route_id, relay.terminal_result,
                                               static_cast<std::uint32_t> (relay.failure_code)};
        return deliver_bound_session_reply (
          std::move (*bound_session), foundation::operation_terminal_t::transport_failed, failure,
          request_metric_terminal (failure), std::move (pre_reserved_ticket));
    }
    const auto &id = owner->second;
    const auto &operations = owner->first;
    if (relay.terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK && reply)
        return operations->complete (
          id,
          protocol::operation_reply_t{
            protocol::reply_header_t{relay.reply_route_id, protocol::pb::REQUEST_TERMINAL_RESULT_OK,
                                     protocol::pb::FRAMEWORK_ERROR_CODE_UNSPECIFIED},
            reply});
    const protocol::reply_header_t failure{relay.reply_route_id, relay.terminal_result,
                                           static_cast<std::uint32_t> (relay.failure_code)};
    return operations->fail (id, foundation::operation_terminal_t::transport_failed, failure, {},
                             request_metric_terminal (failure));
}

void raw_mesh_node_owner_t::set_bound_session_outbound_order (bound_session_outbound_order_t order)
{
    std::lock_guard lock (_order_registration_mutex);
    if (!order.reserve_slot && !order.reserve_turn) {
        _bound_session_outbound_order.store (nullptr, std::memory_order_release);
        return;
    }
    auto &registration = _order_registrations.emplace_back (
      std::make_unique<const bound_session_outbound_order_t> (std::move (order)));
    _bound_session_outbound_order.store (registration.get (), std::memory_order_release);
}

void raw_mesh_node_owner_t::register_local_bound_session_request (
  std::shared_ptr<foundation::operation_registry_t> operations,
  foundation::call_id_t operation,
  std::string actor_id,
  std::uint64_t object_generation,
  std::uint64_t binding_generation,
  std::uint64_t session_sequence,
  std::shared_ptr<detail::stream_reply_submission_t> reply_submission)
{
    if (!operations || binding_generation == 0 || session_sequence == 0)
        return;
    std::lock_guard lock (*_local_hop_bound_session_requests_mutex);
    for (auto it = _local_hop_bound_session_requests->begin ();
         it != _local_hop_bound_session_requests->end ();) {
        if (!it->second.operations || !it->second.operations->contains (it->second.operation))
            it = _local_hop_bound_session_requests->erase (it);
        else
            ++it;
    }
    _local_hop_bound_session_requests->insert_or_assign (
      std::make_pair (operation.high, operation.low),
      pending_bound_session_request_t{std::move (operations),
                                      operation,
                                      operation.low,
                                      std::move (actor_id),
                                      object_generation,
                                      binding_generation,
                                      session_sequence,
                                      {},
                                      std::move (reply_submission)});
}

void raw_mesh_node_owner_t::erase_local_bound_session_request (
  foundation::call_id_t operation) noexcept
{
    std::lock_guard lock (*_local_hop_bound_session_requests_mutex);
    _local_hop_bound_session_requests->erase (std::make_pair (operation.high, operation.low));
}

bool raw_mesh_node_owner_t::deliver_bound_session_reply (
  pending_bound_session_request_t pending,
  foundation::operation_terminal_t terminal,
  foundation::completion_payload_t payload,
  std::optional<foundation::operation_terminal_t> metric,
  std::shared_ptr<void> pre_reserved_ticket)
{
    const auto *order = _bound_session_outbound_order.load (std::memory_order_acquire);
    using reply_turn_t = std::variant<std::shared_ptr<void>, stateful::outbound_turn_t>;
    auto deliver = [operations = std::move (pending.operations), operation = pending.operation,
                    terminal, payload = std::move (payload),
                    receiver = std::move (pending.receiver),
                    reply_submission = std::move (pending.reply_submission),
                    metric] (reply_turn_t ticket) mutable -> bool {
        const auto receive = [&] {
            if (receiver)
                receiver (terminal, payload, true);
        };
        auto public_payload = receiver ? payload : std::move (payload);
        const bool claimed =
          terminal == foundation::operation_terminal_t::completed
            ? operations->complete (operation, std::move (public_payload), receive,
                                    metric.value_or (terminal))
            : operations->fail (operation, terminal, std::move (public_payload), receive, metric);
        if (!claimed && receiver)
            receiver (terminal, std::move (payload), false);
        if (claimed && reply_submission) {
            struct observed_submission_t
            {
                task_t<void> terminal_task;
                reply_turn_t turn;
            };
            auto observer = std::make_shared<observed_submission_t> (reply_submission->terminal (),
                                                                     std::move (ticket));
            detail::observe_task_completion (
              observer->terminal_task,
              [observer] (const result_t<void> &) { observer->turn.emplace<0> (); });
        }
        return claimed;
    };
    if (pre_reserved_ticket || !order || !order->reserve_turn)
        return deliver (std::move (pre_reserved_ticket));

    // The registry calls the factory under the queue lock only for a deferred reply.
    // The drainer owns that turn from publication onward, even if it runs before we return.
    auto [immediate, ticket] = order->reserve_turn (
      pending.actor_id, pending.object_generation, pending.binding_generation,
      [&] (std::weak_ptr<stateful::stream_outbound_order_state_t> state, std::uint64_t token) {
          return [invoke = std::move (deliver), state = std::move (state), token] () mutable {
              invoke (stateful::outbound_turn_t{std::move (state), token});
          };
      });
    if (immediate)
        return deliver (std::move (ticket));
    return true;
}

bool raw_mesh_node_owner_t::operation_pending (const foundation::call_id_t &operation) const
{
    return _operations->contains (operation);
}

std::size_t raw_mesh_node_owner_t::pending_operation_count () const
{
    return _operations->size ();
}

std::size_t raw_mesh_node_owner_t::pending_drain_operation_count () const
{
    return _operations->drain_blocking_size ();
}

task_t<bool>
raw_mesh_node_owner_t::send_to_channel (const std::string &channel_name,
                                        protocol::application_payload_t application_payload)
{
    co_return co_await send_to_channel_result (channel_name, std::move (application_payload))
      == zlink::submit_result_t::ok;
}

task_t<zlink::submit_result_t>
raw_mesh_node_owner_t::send_to_channel_result (const std::string &channel_name,
                                               protocol::application_payload_t application_payload)
{
    auto selected = _topology.select (channel_name);
    if (!selected) {
        throw *selected.error ();
    }
    co_return co_await send_with_header_result (
      std::move (selected.value ()),
      [&channel_name] (const auto &application, std::size_t bytes) {
          return protocol::encode_route_mesh_send (channel_name, application, bytes);
      },
      std::move (application_payload), {}, true);
}

task_t<bool>
raw_mesh_node_owner_t::send_to_spot (const std::vector<std::uint8_t> &target_routing_id,
                                     const std::string &source_spot_id,
                                     const protocol::spot_route_fence_t &target,
                                     protocol::application_payload_t application_payload,
                                     std::optional<protocol::wire_operation_id_t> operation,
                                     std::uint8_t message_follow_hop_count)
{
    co_return co_await send_to_spot_result (target_routing_id, source_spot_id, target,
                                            std::move (application_payload), operation,
                                            message_follow_hop_count)
      == zlink::submit_result_t::ok;
}

task_t<zlink::submit_result_t>
raw_mesh_node_owner_t::send_to_spot_result (const std::vector<std::uint8_t> &target_routing_id,
                                            const std::string &source_spot_id,
                                            const protocol::spot_route_fence_t &target,
                                            protocol::application_payload_t application_payload,
                                            std::optional<protocol::wire_operation_id_t> operation,
                                            std::uint8_t message_follow_hop_count)
{
    const auto sequence = co_await next_operation_sequence_async ();
    if (!sequence)
        co_return zlink::submit_result_t::terminated;
    const auto local = _topology.local_descriptor ();
    co_return co_await send_with_header_result (
      target_routing_id,
      [route = protocol::spot_message_header_t{operation.value_or (protocol::wire_operation_id_t{
                                                 local.lifecycle_generation, *sequence}),
                                               message_follow_hop_count, std::nullopt,
                                               source_spot_id, target}] (const auto &application,
                                                                         std::size_t bytes) {
          return protocol::encode_route_mesh_spot (route, application, bytes);
      },
      std::move (application_payload), {}, false, target.target_node_generation);
}

task_t<bool>
raw_mesh_node_owner_t::request_to_spot (const std::vector<std::uint8_t> &target_routing_id,
                                        const std::string &source_spot_id,
                                        const protocol::spot_route_fence_t &target,
                                        const protocol::application_payload_t &application_payload,
                                        std::chrono::milliseconds timeout,
                                        foundation::operation_registry_t::callback_t callback,
                                        std::optional<protocol::wire_operation_id_t> operation,
                                        std::optional<std::uint64_t> correlation,
                                        std::uint8_t message_follow_hop_count)
{
    const auto deadline = capture_request_deadline (timeout);
    const auto local = _topology.local_descriptor ();
    if (!operation) {
        const auto sequence = co_await next_operation_sequence_async ();
        if (!sequence)
            co_return false;
        operation = protocol::wire_operation_id_t{local.lifecycle_generation, *sequence};
    }
    co_return co_await request_with_header (
      target_routing_id,
      [source_spot_id, target, local, operation, message_follow_hop_count,
       &application_payload] (std::uint64_t correlation, std::size_t bytes) {
          const auto exact = operation.value_or (
            protocol::wire_operation_id_t{local.lifecycle_generation, correlation});
          return protocol::encode_route_mesh_spot (
            {exact, message_follow_hop_count, correlation, source_spot_id, target},
            application_payload, bytes);
      },
      protocol::service_command_t::kSpotRequest, application_payload, deadline,
      std::move (callback), correlation, true,
      mesh_request_metric_t (_request_metrics, mesh_request_surface_t::spot),
      request_identity (operation), {}, {}, target.target_node_generation);
}

task_t<bool> raw_mesh_node_owner_t::send_to_actor (
  const std::vector<std::uint8_t> &target_routing_id,
  const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
  const protocol::actor_route_fence_t &target,
  protocol::application_payload_t application_payload,
  std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source,
  std::optional<protocol::wire_operation_id_t> operation,
  std::uint8_t message_follow_hop_count)
{
    co_return co_await send_to_actor_result (
      target_routing_id, source_actor, target, std::move (application_payload),
      std::move (bound_session_source), operation, message_follow_hop_count)
      == zlink::submit_result_t::ok;
}

task_t<zlink::submit_result_t> raw_mesh_node_owner_t::send_to_actor_result (
  const std::vector<std::uint8_t> &target_routing_id,
  const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
  const protocol::actor_route_fence_t &target,
  protocol::application_payload_t application_payload,
  std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source,
  std::optional<protocol::wire_operation_id_t> operation,
  std::uint8_t message_follow_hop_count)
{
    const auto sequence = co_await next_operation_sequence_async ();
    if (!sequence)
        co_return zlink::submit_result_t::terminated;
    const auto local = _topology.local_descriptor ();
    co_return co_await send_with_header_result (
      target_routing_id,
      [route =
         protocol::actor_message_header_t{operation.value_or (protocol::wire_operation_id_t{
                                            local.lifecycle_generation, *sequence}),
                                          message_follow_hop_count, std::nullopt, source_actor,
                                          target, std::move (bound_session_source)}] (
        const auto &application, std::size_t bytes) {
          return protocol::encode_route_mesh_actor (route, application, bytes);
      },
      std::move (application_payload), {}, false, target.target_node_generation);
}

task_t<bool> raw_mesh_node_owner_t::request_to_actor (
  const std::vector<std::uint8_t> &target_routing_id,
  const std::optional<std::pair<std::string, std::uint64_t>> &source_actor,
  const protocol::actor_route_fence_t &target,
  const protocol::application_payload_t &application_payload,
  std::chrono::milliseconds timeout,
  foundation::operation_registry_t::callback_t &&callback,
  std::optional<protocol::wire_operation_id_t> operation,
  std::optional<protocol::actor_message_header_t::bound_session_source_t> bound_session_source,
  std::optional<std::uint64_t> correlation,
  std::uint8_t message_follow_hop_count,
  physical_receiver_t receiver,
  std::shared_ptr<foundation::operation_registry_t> registered,
  std::optional<foundation::operation_registry_t::clock_t::time_point> original_deadline,
  foundation::operation_scope_t scope,
  std::shared_ptr<detail::stream_reply_submission_t> bound_session_reply_submission,
  actor_wire_deadline_t wire_deadline)
{
    const auto deadline =
      original_deadline ? *original_deadline : capture_request_deadline (timeout);
    const auto wire_deadline_unix_ms =
      wire_deadline.mode == actor_wire_deadline_t::mode_t::compute_from_request
        ? std::optional<std::uint64_t>{messaging::request_deadline_unix_ms (deadline)}
        : wire_deadline.deadline_unix_ms;
    const auto local = _topology.local_descriptor ();
    std::optional<bound_session_request_info_t> bound_session_info;
    if (bound_session_source && bound_session_source->binding_generation != 0
        && bound_session_source->session_sequence != 0) {
        bound_session_info = bound_session_request_info_t{
          target.actor_id,
          target.object_generation,
          bound_session_source->binding_generation,
          bound_session_source->session_sequence,
          std::move (bound_session_reply_submission),
          message_follow_hop_count > 0,
          operation ? std::optional<foundation::call_id_t>{{operation->high, operation->low}}
                    : std::nullopt};
    }
    return request_with_header (
      target_routing_id,
      [source_actor, target, local, operation, message_follow_hop_count, &application_payload,
       bound_session_source = std::move (bound_session_source),
       wire_deadline_unix_ms] (std::uint64_t correlation, std::size_t bytes) {
          const auto exact = operation.value_or (
            protocol::wire_operation_id_t{local.lifecycle_generation, correlation});
          return protocol::encode_route_mesh_actor ({exact, message_follow_hop_count, correlation,
                                                     source_actor, target, bound_session_source,
                                                     wire_deadline_unix_ms},
                                                    application_payload, bytes);
      },
      protocol::service_command_t::kActorRequest, application_payload, deadline,
      std::move (callback), correlation, true,
      mesh_request_metric_t (_request_metrics, mesh_request_surface_t::actor),
      request_identity (operation), {}, std::move (receiver), target.target_node_generation,
      registered,
      registered && operation
        ? std::optional<foundation::call_id_t>{{operation->high, operation->low}}
        : std::nullopt,
      scope, std::move (bound_session_info));
}

task_t<bool> raw_mesh_node_owner_t::request_user_spot_create (
  const std::vector<std::uint8_t> &target_routing_id,
  protocol::user_spot_create_header_t request,
  std::vector<std::uint8_t> creation_payload,
  std::chrono::milliseconds timeout,
  foundation::operation_registry_t::callback_t callback)
{
    const auto deadline = capture_request_deadline (timeout);
    const auto local = _topology.local_descriptor ();
    if (request.source_node_routing_id != local.node_routing_id
        || request.source_node_generation != local.lifecycle_generation
        || request.target_node_routing_id != target_routing_id
        || request.target_node_generation == 0) {
        throw std::invalid_argument ("User Spot create source or target fence is inconsistent");
    }
    if (creation_payload.size () > protocol::kMaxCreationRequestPayloadBytes)
        throw std::invalid_argument ("User Spot creation request exceeds 1 MiB");
    if (request.payload_descriptor.packet_name.empty ())
        request.payload_descriptor.packet_name = std::string (protocol::kCreationRequestPacketName);
    if (request.payload_descriptor.content_type.empty ())
        request.payload_descriptor.content_type = "application/octet-stream";
    const auto target_generation = request.target_node_generation;
    const auto payload_size = creation_payload.size ();
    co_return co_await request_infrastructure (
      target_routing_id,
      [request = std::move (request), payload_size] (std::uint64_t correlation) mutable {
          request.correlation = correlation;
          return protocol::encode_user_spot_create_header (request, payload_size);
      },
      [] (std::vector<zlink::message_t> parts, std::uint64_t correlation) {
          return protocol::complete_service_infrastructure_reply (
            protocol::service_command_t::kUserSpotCreate, correlation, std::move (parts));
      },
      deadline, std::move (callback), target_generation, {}, std::move (creation_payload));
}

task_t<zlink::submit_result_t> raw_mesh_node_owner_t::send_bound_session_result (
  const std::vector<std::uint8_t> &session_owner_routing_id,
  protocol::bound_session_send_t record,
  protocol::application_payload_t application_payload,
  detail::backend::raw_send_stage_trace_t trace)
{
    const auto local = _topology.local_descriptor ();
    if (record.actor.target_node_routing_id != local.node_routing_id
        || record.actor.target_node_generation != local.lifecycle_generation) {
        throw std::invalid_argument ("bound Session send Actor authority source is inconsistent");
    }
    if (session_owner_routing_id == local.node_routing_id) {
        // A node is never its own peer; admit the record as the Session owner would on receipt.
        auto body = protocol::encode_service_payload_frame (application_payload);
        auto head =
          protocol::encode_bound_session_service_send (record, application_payload, body.size ());
        std::vector<zlink::message_t> parts;
        parts.push_back (std::move (head));
        parts.push_back (std::move (body));
        const auto admitted = enqueue_received (
          service_mailbox_record_t::from_parts (
            "bound-session:" + record.actor.actor_id, service_mailbox_domain_t::application,
            std::move (parts), local.node_routing_id, std::nullopt, local.lifecycle_generation),
          raw_mesh_pump_result_t::application);
        if (admitted == raw_mesh_pump_result_t::application) {
            if (trace)
                trace ("router_admission_submit", "local");
            signal_activity ();
            co_return zlink::submit_result_t::ok;
        }
        const bool closed = _mailbox.is_closed ();
        if (trace)
            trace ("router_admission_submit", closed ? "terminated" : "backpressured");
        co_return closed ? zlink::submit_result_t::terminated
                         : zlink::submit_result_t::backpressured;
    }
    co_return co_await send_with_header_result (
      session_owner_routing_id,
      [&record] (const auto &application, std::size_t bytes) {
          return protocol::encode_bound_session_service_send (record, application, bytes);
      },
      std::move (application_payload), std::move (trace));
}

task_t<zlink::submit_result_t> raw_mesh_node_owner_t::send_bound_session_reply_result (
  const std::vector<std::uint8_t> &session_owner_routing_id,
  protocol::bound_session_reply_t record,
  std::optional<protocol::application_payload_t> application_payload)
{
    if (application_payload) {
        co_return co_await send_with_header_result (
          session_owner_routing_id,
          [&record] (const auto &application, std::size_t bytes) {
              return protocol::encode_bound_session_service_reply (record, &application, bytes);
          },
          std::move (*application_payload));
    }
    const auto header =
      protocol::encode_bound_session_service_reply (record, nullptr, std::nullopt);
    std::array parts{protocol::encode_record (protocol::record_kind_t::service,
                                              std::as_bytes (protocol::message_bytes (header)))};
    co_return co_await submit_owned_send_result (session_owner_routing_id, parts, {});
}

task_t<bool> raw_mesh_node_owner_t::request_bound_session_bind (
  const std::vector<std::uint8_t> &actor_owner_routing_id,
  protocol::bound_session_bind_t record,
  std::chrono::milliseconds timeout,
  foundation::operation_registry_t::callback_t callback,
  std::shared_ptr<task_completion_source_t<void>> admitted,
  foundation::operation_scope_t scope)
{
    if (record.actor.target_node_routing_id != actor_owner_routing_id) {
        throw std::invalid_argument ("bound Session bind Actor authority target is inconsistent");
    }
    if (timeout <= std::chrono::milliseconds::zero ()) {
        throw std::invalid_argument ("bound Session bind request timeout must be positive");
    }

    const auto target_routing_id = actor_owner_routing_id;
    const auto target_generation = record.actor.target_node_generation;
    const auto deadline = foundation::operation_registry_t::clock_t::now () + timeout;
    const auto local = _topology.local_descriptor ();
    const auto operations = _operations;
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    std::uint64_t correlation = 0;
    foundation::call_id_t id{};
    detail::backend::raw_message_t request_parts;
    bool registered = false;
    auto terminal_wake = std::make_shared<task_completion_source_t<void>> ();
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
        if (port) {
            correlation = take_reply_route_id_locked ();
            id = operation_id (local.lifecycle_generation, correlation);
            record.correlation = correlation;
            request_parts = {protocol::encode_bound_session_bind (record)};
        }
    }
    if (!port) {
        callback (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
        co_return true;
    }
    auto sink = foundation::completion_sink_t::with_reply (
      [callback = std::move (callback), terminal_wake] (auto terminal, auto payload) {
          terminal_wake->complete (result_t<void>::success ());
          callback (terminal, std::move (payload));
      });
    registered =
      operations->register_operation (id, deadline, std::move (sink), target_routing_id, {}, {},
                                      detail::current_wait_owner (), nullptr, false, scope);
    if (!registered) {
        if (operations->is_draining () && sink) {
            sink (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
            co_return true;
        }
        co_return false;
    }

    auto peer_observer = co_await _lane.run_task (
      [this, target_routing_id] { return observe_request_peer_on_lane (target_routing_id); });
    co_return co_await submit_registered_request (
      std::move (port), std::move (peer_observer), operations, id, target_routing_id,
      protocol::service_wire_parts (request_parts),
      [correlation,
       active = record.binding.state == protocol::bound_session_binding_state_t::active] (
        std::vector<zlink::message_t> parts) {
          return protocol::complete_service_infrastructure_reply (
            protocol::service_command_t::kBoundSessionBind, correlation, std::move (parts), {},
            active);
      },
      deadline, terminal_wake->task (), std::move (admitted), {}, {}, target_generation);
}

task_t<bool> raw_mesh_node_owner_t::send_bound_session_replaced (
  const std::vector<std::uint8_t> &retired_session_owner_routing_id,
  const protocol::bound_session_replaced_t &record)
{
    const auto local = _topology.local_descriptor ();
    if (record.actor_authority.target_node_routing_id != local.node_routing_id
        || record.actor_authority.target_node_generation != local.lifecycle_generation
        || record.retired_session.session_owner_node_routing_id
             != retired_session_owner_routing_id) {
        throw std::invalid_argument ("bound Session replacement source or target is inconsistent");
    }
    detail::backend::raw_message_t parts{protocol::encode_bound_session_replaced (record)};
    co_return co_await send_control (retired_session_owner_routing_id, std::move (parts));
}

task_t<bool>
raw_mesh_node_owner_t::send_bound_session_unbound (protocol::bound_session_unbound_t record)
{
    const auto target = record.session.session_owner_node_routing_id;
    detail::backend::raw_message_t parts{protocol::encode_bound_session_unbound (record)};
    co_return co_await send_control (target, std::move (parts));
}

task_t<void>
raw_mesh_node_owner_t::request_bound_session_close (protocol::bound_session_close_t record,
                                                    std::chrono::milliseconds timeout,
                                                    infrastructure_submit_t submit)
{
    const auto deadline = capture_request_deadline (timeout);
    const auto target = record.session.session_owner_node_routing_id;
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    const auto submitted = co_await request_infrastructure (
      target,
      [record = std::move (record)] (std::uint64_t correlation) mutable {
          record.correlation = correlation;
          return protocol::encode_bound_session_close (record);
      },
      [] (std::vector<zlink::message_t> parts, std::uint64_t correlation) {
          return protocol::complete_service_infrastructure_reply (
            protocol::service_command_t::kBoundSessionClose, correlation, std::move (parts));
      },
      deadline,
      foundation::completion_sink_t::with_reply (
        [completion] (foundation::operation_terminal_t terminal,
                      foundation::completion_payload_t payload) {
            const auto *reply = payload.reply_status ();
            if (terminal == foundation::operation_terminal_t::completed && reply
                && reply->terminal_result == protocol::pb::REQUEST_TERMINAL_RESULT_OK) {
                completion->complete (result_t<void>::success ());
                return;
            }
            completion->complete (result_t<void>::failure (
              user_spot_terminal::map_user_spot_operation_failure (
                terminal, reply ? *reply : protocol::reply_header_t{}, false),
              "Bound Session close failed"));
        }),
      0, std::move (submit));
    if (!submitted)
        completion->complete (result_t<void>::failure (_operations->is_draining ()
                                                         ? framework_error_kind_t::shutting_down
                                                         : framework_error_kind_t::unavailable,
                                                       "Session close was not admitted"));
    co_await completion->task ();
}

bool raw_mesh_node_owner_t::reply_bound_session_bind (
  const service_mailbox_record_t &request,
  std::uint32_t terminal_result,
  std::uint32_t failure_code,
  std::optional<protocol::stream_bind_reply_tail_t> binding)
{
    if (!request.correlation)
        throw std::invalid_argument ("bound Session bind reply requires a correlation");
    const auto wire = request.service_header ();
    const bool active =
      wire.kind == protocol::service_command_t::kBoundSessionBind
      && protocol::read_bound_session_bind (request.service_control->record.bound_session_bind ())
             .binding.state
           == protocol::bound_session_binding_state_t::active;
    const protocol::reply_header_t reply{*request.correlation, terminal_result, failure_code};
    const auto local = _topology.local_descriptor ();
    if (request.source_routing_id == local.node_routing_id) {
        const auto id = operation_id (local.lifecycle_generation, *request.correlation);
        if (active)
            return _operations->complete (
              id, protocol::operation_reply_t{
                    protocol::stream_bind_reply_t{reply, std::move (binding)}, std::nullopt});
        return _operations->complete (id, reply);
    }
    return reply_infrastructure (
      request, wire.kind == protocol::service_command_t::kBoundSessionClose
                 ? protocol::encode_route_mesh_reply (wire.kind, reply)
                 : protocol::encode_service_binding_reply (reply, binding, active));
}

task_t<bool>
raw_mesh_node_owner_t::request_actor_create (std::vector<std::uint8_t> target_routing_id,
                                             protocol::actor_create_header_t request,
                                             std::vector<std::uint8_t> creation_payload,
                                             std::chrono::milliseconds timeout,
                                             foundation::operation_registry_t::callback_t callback)
{
    const auto deadline = capture_request_deadline (timeout);
    const auto local = _topology.local_descriptor ();
    if (request.source_node_routing_id != local.node_routing_id
        || request.source_node_generation != local.lifecycle_generation
        || request.target_node_routing_id != target_routing_id
        || request.target_node_generation == 0)
        throw std::invalid_argument ("Actor create source or target fence is inconsistent");
    if (creation_payload.size () > protocol::kMaxCreationRequestPayloadBytes)
        throw std::invalid_argument ("Actor creation request exceeds 1 MiB");
    if (request.payload_descriptor.packet_name.empty ())
        request.payload_descriptor.packet_name = std::string (protocol::kCreationRequestPacketName);
    if (request.payload_descriptor.content_type.empty ())
        request.payload_descriptor.content_type = "application/octet-stream";

    if (target_routing_id == local.node_routing_id) {
        const auto payload_size = creation_payload.size ();
        co_return co_await request_infrastructure (
          target_routing_id,
          [request = std::move (request), payload_size] (std::uint64_t correlation) mutable {
              request.correlation = correlation;
              return protocol::encode_actor_create_header (request, payload_size);
          },
          [target_routing_id] (std::vector<zlink::message_t> parts, std::uint64_t correlation) {
              return protocol::complete_service_infrastructure_reply (
                protocol::service_command_t::kActorCreate, correlation, std::move (parts),
                target_routing_id);
          },
          deadline, std::move (callback), 0, {}, std::move (creation_payload));
    }

    const auto operations = _operations;
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    std::uint64_t correlation = 0;
    foundation::call_id_t id{};
    detail::backend::raw_message_t request_parts;
    bool registered = false;
    auto terminal_wake = std::make_shared<task_completion_source_t<void>> ();
    const auto target_generation = request.target_node_generation;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
        if (port) {
            correlation = take_reply_route_id_locked ();
            id = operation_id (local.lifecycle_generation, correlation);
            request.correlation = correlation;
            request_parts = {
              protocol::encode_actor_create_header (request, creation_payload.size ()),
              std::move (creation_payload)};
        }
    }
    if (!port) {
        callback (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
        co_return true;
    }
    auto sink = foundation::completion_sink_t::with_reply (
      [callback = std::move (callback), terminal_wake] (auto terminal, auto payload) {
          terminal_wake->complete (result_t<void>::success ());
          callback (terminal, std::move (payload));
      });
    registered = operations->register_operation (id, deadline, std::move (sink), target_routing_id,
                                                 {}, {}, detail::current_wait_owner ());
    if (!registered) {
        if (operations->is_draining () && sink) {
            sink (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
            co_return true;
        }
        co_return false;
    }

    co_return co_await submit_registered_request (
      std::move (port), observe_request_peer (target_routing_id), operations, id, target_routing_id,
      protocol::service_wire_parts (request_parts),
      [target_routing_id, correlation] (std::vector<zlink::message_t> parts) {
          return protocol::complete_service_infrastructure_reply (
            protocol::service_command_t::kActorCreate, correlation, std::move (parts),
            target_routing_id);
      },
      deadline, terminal_wake->task (), {}, {}, {}, target_generation);
}

task_t<actor_join_wire_outcome_t> raw_mesh_node_owner_t::request_actor_join (
  const std::vector<std::uint8_t> &target_routing_id,
  const protocol::actor_join_request_t &request,
  const std::optional<protocol::application_payload_t> &payload,
  std::chrono::milliseconds timeout)
{
    const auto deadline = foundation::operation_registry_t::clock_t::now () + timeout;
    actor_join_wire_outcome_t outcome;
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
    }
    if (!port) {
        outcome.failure = actor_join_wire_failure_t::unavailable;
        co_return outcome;
    }
    if (timeout <= std::chrono::milliseconds::zero ()) {
        //  The caller's deadline is already spent before the wire is
        //  touched — spec 32 classifies this as DeadlineExceeded, not a
        //  routing failure.
        outcome.failure = actor_join_wire_failure_t::deadline_exceeded;
        co_return outcome;
    }
    if (request.correlation == 0) {
        // The generated actorJoin codec rejects an unfenced request as a
        // wire-contract violation.
        outcome.failure = actor_join_wire_failure_t::protocol_error;
        co_return outcome;
    }
    auto peer_observer = observe_request_peer (target_routing_id);
    if (request.entry) {
        const auto observation = peer_observer ();
        if (observation.expectation && observation.expectation->lifecycle_generation != 0
            && observation.expectation->lifecycle_generation
                 != request.target_spot.target_node_generation) {
            outcome.failure = actor_join_wire_failure_t::unavailable;
            co_return outcome;
        }
    }
    const auto write_head = [&] (std::optional<std::size_t> size) {
        return protocol::encode_actor_join_service_record (request, payload ? &*payload : nullptr,
                                                           size);
    };
    std::vector<zlink::message_t> parts;
    if (payload) {
        parts.push_back (protocol::encode_service_application_record (*payload, write_head));
    } else {
        const auto head = write_head (std::nullopt);
        parts.push_back (protocol::encode_record (protocol::record_kind_t::service, head.bytes ()));
    }
    using terminal_t = foundation::operation_terminal_t;
    using reply_t = decltype (protocol::decode_actor_join_service_reply (0, {}));
    using completion_t = std::pair<terminal_t, std::optional<reply_t>>;
    auto completion = std::make_shared<task_completion_source_t<completion_t>> ();
    auto pending = completion->task ();
    foundation::call_id_t id{};
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        id = operation_id (_topology.local_descriptor ().lifecycle_generation,
                           take_reply_route_id_locked ());
    }
    if (!_operations->register_operation (
          id, deadline,
          foundation::completion_sink_t::with_reply (
            [completion] (terminal_t terminal, foundation::completion_payload_t payload) {
                std::optional<reply_t> reply;
                if (auto *value = payload.typed_reply<protocol::actor_join_reply_tail_t> ()) {
                    auto *application = payload.application ();
                    reply.emplace (std::move (*value), application
                                                         ? std::optional{std::move (*application)}
                                                         : std::nullopt);
                }
                completion->complete (
                  result_t<completion_t>::success ({terminal, std::move (reply)}));
            }),
          target_routing_id, {}, {}, detail::current_wait_owner ())) {
        outcome.failure = _operations->is_draining () ? actor_join_wire_failure_t::shutting_down
                                                      : actor_join_wire_failure_t::unavailable;
        co_return outcome;
    }
    auto observe = [operations = _operations, id, correlation = request.correlation] (
                     result_t<detail::backend::raw_request_completion_t> settled) {
        if (!settled) {
            (void) operations->fail (id, terminal_t::transport_failed);
            return;
        }
        auto &result = settled.value ();
        if (result.terminal != zlink::request_result_t::ok) {
            (void) operations->fail (id, messaging::request_failure_mapper_t{}
                                           .transport_terminal (result.terminal)
                                           .value_or (terminal_t::transport_failed));
            return;
        }
        try {
            protocol::retain_service_reply_fields (result.parts);
            auto [reply, application] =
              protocol::decode_actor_join_service_reply (correlation, std::move (result.parts));
            (void) operations->complete (
              id, protocol::operation_reply_t{std::move (reply), std::move (application)});
        }
        catch (const protocol::service_wire_error_t &) {
            (void) operations->fail (id, terminal_t::protocol_error);
        }
    };
    (void) co_await submit_registered_request (
      std::move (port), std::move (peer_observer), _operations, id, target_routing_id,
      std::move (parts), {}, deadline, completion->task (), {}, std::move (observe), {},
      request.target_spot.target_node_generation);
    auto [terminal, reply] = co_await pending;
    if (!reply) {
        outcome.failure =
          terminal == terminal_t::timed_out        ? actor_join_wire_failure_t::deadline_exceeded
          : terminal == terminal_t::protocol_error ? actor_join_wire_failure_t::protocol_error
          : terminal == terminal_t::shutdown       ? actor_join_wire_failure_t::shutting_down
                                                   : actor_join_wire_failure_t::unavailable;
        co_return outcome;
    }
    outcome.reply = std::move (reply->first);
    outcome.application_reply = std::move (reply->second);
    co_return outcome;
}

task_t<bool> raw_mesh_node_owner_t::send_instance_spot_follow (
  const protocol::instance_spot_activation_header_t &source,
  const protocol::spot_route_fence_t &target,
  std::uint8_t hop,
  std::optional<std::map<std::string, std::string>> metadata,
  protocol::application_payload_t application)
{
    co_return co_await send_with_header_result (
      target.target_node_routing_id,
      application_send_header_t{
        [&] (const protocol::application_payload_t &payload, std::size_t size) {
            return detail::backend::materialize_binding_part (
              protocol::encode_instance_spot_follow_service_record (source, target, hop, metadata,
                                                                    payload.packet_name (),
                                                                    payload.content_type (), size));
        }},
      std::move (application), {}, false, target.target_node_generation)
      == zlink::submit_result_t::ok;
}

task_t<bool> raw_mesh_node_owner_t::relay_instance_spot_send (
  protocol::instance_spot_activation_header_t header,
  std::optional<std::map<std::string, std::string>> metadata,
  protocol::application_payload_t application)
{
    co_return co_await send_with_header_result (
      header.target.target_node_routing_id,
      application_send_header_t{[&] (const protocol::application_payload_t &payload,
                                     std::size_t size) {
          return detail::backend::materialize_binding_part (
            protocol::encode_instance_spot_service_record (header, metadata, payload.packet_name (),
                                                           payload.content_type (), size));
      }},
      std::move (application), {}, false, header.target.target_node_generation)
      == zlink::submit_result_t::ok;
}

namespace
{
service_mailbox_record_t local_instance_spot_record (std::string owner,
                                                     const service_node_descriptor_t &local,
                                                     service::v1::ServiceRecord wire,
                                                     std::vector<zlink::message_t> parts,
                                                     std::optional<std::uint64_t> correlation)
{
    auto record = service_mailbox_record_t::from_parts (
      std::move (owner), service_mailbox_domain_t::infrastructure, std::move (parts),
      local.node_routing_id, correlation, local.lifecycle_generation);
    record.classify ({protocol::service_command_t::kInstanceSpot, 0});
    record.instance_spot = std::make_unique<protocol::instance_spot_service_record_t> (
      protocol::read_instance_spot_service_record (wire));
    record.service_control =
      std::make_shared<protocol::service_control_record_t> (std::move (wire));
    return record;
}
} // namespace

task_t<bool> raw_mesh_node_owner_t::send_instance_spot_activation (
  const std::vector<std::uint8_t> &target_routing_id,
  protocol::instance_spot_activation_header_t request,
  std::optional<std::map<std::string, std::string>> metadata,
  protocol::application_payload_t application_payload)
{
    const auto local = _topology.local_descriptor ();
    if (request.request || request.reply_route_id != 0
        || request.source_node_routing_id != local.node_routing_id
        || request.source_node_generation != local.lifecycle_generation
        || request.target.target_node_routing_id != target_routing_id
        || request.has_metadata != metadata.has_value ()) {
        throw std::invalid_argument (
          "Instance Spot send source, target, metadata, or operation kind is inconsistent");
    }
    if (target_routing_id != local.node_routing_id)
        co_return co_await relay_instance_spot_send (std::move (request), std::move (metadata),
                                                     std::move (application_payload));
    auto payload = protocol::encode_service_payload_frame (application_payload);
    auto wire = protocol::make_instance_spot_service_record (
      request, metadata, application_payload.packet_name (), application_payload.content_type ());
    std::vector<zlink::message_t> parts;
    parts.push_back (protocol::encode_service_record_frame (wire, payload.size ()));
    parts.push_back (std::move (payload));
    const auto accepted = _mailbox.try_enqueue (local_instance_spot_record (
      owner_key (local.node_routing_id), local, std::move (wire), std::move (parts), std::nullopt));
    if (accepted)
        signal_activity ();
    co_return accepted;
}

task_t<bool> raw_mesh_node_owner_t::request_instance_spot_activation (
  const std::vector<std::uint8_t> &target_routing_id,
  protocol::instance_spot_activation_header_t request,
  std::optional<std::map<std::string, std::string>> metadata,
  protocol::application_payload_t application_payload,
  std::chrono::milliseconds timeout,
  foundation::operation_registry_t::callback_t callback)
{
    if (timeout <= std::chrono::milliseconds::zero ()) {
        throw std::invalid_argument ("Instance Spot activation timeout must be positive");
    }
    const auto deadline = foundation::operation_registry_t::clock_t::now () + timeout;
    const auto local = _topology.local_descriptor ();
    if (!request.request || request.source_node_routing_id != local.node_routing_id
        || request.source_node_generation != local.lifecycle_generation
        || request.target.target_node_routing_id != target_routing_id
        || request.has_metadata != metadata.has_value ()) {
        throw std::invalid_argument (
          "Instance Spot activation source, target, or metadata fence is inconsistent");
    }
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    std::uint64_t correlation = 0;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
        if (!port) {
            co_return false;
        }
        correlation = take_reply_route_id_locked ();
    }
    request.reply_route_id = correlation;
    const bool local_target = target_routing_id == local.node_routing_id;
    auto wire = protocol::make_instance_spot_service_record (
      request, metadata, application_payload.packet_name (), application_payload.content_type ());
    std::vector<zlink::message_t> parts;
    if (local_target) {
        auto payload = protocol::encode_service_payload_frame (application_payload);
        parts.push_back (protocol::encode_service_record_frame (wire, payload.size ()));
        parts.push_back (std::move (payload));
    } else {
        parts.push_back (
          protocol::encode_service_application_record (application_payload, [&] (std::size_t size) {
              return protocol::encode_service_record_frame (wire, size);
          }));
    }
    const auto id = operation_id (local.lifecycle_generation, correlation);
    auto admitted = std::make_shared<task_completion_source_t<void>> ();
    auto sink = std::move (callback).with_admission (admitted);
    if (!_operations->register_operation (
          id, deadline, std::move (sink), target_routing_id,
          mesh_request_metric_t (_request_metrics, mesh_request_surface_t::instance_spot),
          request_identity (request.operation), detail::current_wait_owner (), nullptr,
          local_target)) {
        if (_operations->is_draining () && sink) {
            sink (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
            co_return co_await await_request_admission (admitted->task ());
        }
        co_return false;
    }
    if (local_target) {
        const auto accepted = _mailbox.try_enqueue (
          local_instance_spot_record (owner_key (local.node_routing_id), local, std::move (wire),
                                      std::move (parts), correlation));
        if (!accepted)
            (void) _operations->fail (id, foundation::operation_terminal_t::transport_failed);
        if (accepted)
            signal_activity ();
        co_return accepted;
    }
    const auto operations = _operations;
    auto observe = [operations, id,
                    correlation] (result_t<detail::backend::raw_request_completion_t> settled) {
        if (!settled) {
            (void) operations->fail (id, foundation::operation_terminal_t::transport_failed);
            return;
        }
        auto &completion = settled.value ();
        if (completion.terminal != zlink::request_result_t::ok) {
            if (const auto terminal =
                  messaging::request_failure_mapper_t{}.transport_terminal (completion.terminal)) {
                (void) operations->fail (id, *terminal);
            } else {
                (void) operations->complete (
                  id, request_failure_status (correlation, completion.terminal));
            }
            return;
        }
        try {
            auto &parts = completion.parts;
            protocol::retain_service_reply_fields (parts);
            std::pair<std::string, std::string> descriptor;
            const auto reply = protocol::decode_instance_spot_service_reply (
              correlation, protocol::message_bytes (parts.front ()),
              parts.size () > 1 ? std::optional{parts[1].size ()} : std::nullopt, descriptor);
            std::optional<protocol::application_payload_t> application;
            if (parts.size () == 2)
                application = protocol::application_payload_t::from_service_frame (
                  std::move (descriptor.first), std::move (descriptor.second),
                  std::move (parts[1]));
            (void) operations->complete (
              id, protocol::operation_reply_t{reply, std::move (application)}, {},
              request_metric_terminal (reply));
        }
        catch (const protocol::service_wire_error_t &) {
            (void) operations->complete (
              id, request_failure_status (correlation, zlink::request_result_t::protocol_error), {},
              foundation::operation_terminal_t::protocol_error);
        }
    };
    (void) co_await submit_registered_request (
      std::move (port), observe_request_peer (target_routing_id), operations, id, target_routing_id,
      std::move (parts), {}, deadline, admitted->task (), admitted, std::move (observe), {},
      request.target.target_node_generation);
    co_return co_await await_request_admission (admitted->task ());
}

task_t<bool> raw_mesh_node_owner_t::request_user_spot_close (
  std::vector<std::uint8_t> target_routing_id,
  protocol::user_spot_close_header_t request,
  std::chrono::steady_clock::time_point deadline,
  foundation::operation_registry_t::callback_t callback)
{
    const auto local = _topology.local_descriptor ();
    if (request.source_node_routing_id != local.node_routing_id
        || request.source_node_generation != local.lifecycle_generation
        || request.target.target_node_routing_id != target_routing_id) {
        throw std::invalid_argument ("User Spot close source or target fence is inconsistent");
    }
    // Submit/completion §5: the close target's owner generation G admits the request.
    const auto target_generation = request.target.target_node_generation;
    co_return co_await request_infrastructure (
      target_routing_id,
      [request = std::move (request)] (std::uint64_t correlation) mutable {
          request.correlation = correlation;
          return protocol::encode_user_spot_close_header (request);
      },
      [] (std::vector<zlink::message_t> parts, std::uint64_t correlation) {
          return protocol::complete_service_infrastructure_reply (
            protocol::service_command_t::kUserSpotClose, correlation, std::move (parts));
      },
      deadline, std::move (callback), target_generation);
}

task_t<bool> raw_mesh_node_owner_t::request_infrastructure (
  const std::vector<std::uint8_t> &target_routing_id,
  const std::function<std::vector<std::uint8_t> (std::uint64_t)> &header,
  const std::function<protocol::operation_reply_t (std::vector<zlink::message_t>, std::uint64_t)>
    &decode_reply,
  foundation::operation_registry_t::clock_t::time_point deadline,
  foundation::operation_registry_t::callback_t callback,
  std::uint64_t target_lifecycle_generation,
  infrastructure_submit_t submit,
  std::optional<std::vector<std::uint8_t>> payload_frame)
{
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    std::uint64_t correlation = 0;
    const auto local = _topology.local_descriptor ();
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
        if (!port) {
            co_return false;
        }
        correlation = take_reply_route_id_locked ();
    }
    const auto id = operation_id (local.lifecycle_generation, correlation);
    auto ended = std::make_shared<task_completion_source_t<void>> ();
    auto sink = foundation::completion_sink_t::with_reply (
      [ended, callback = std::move (callback)] (auto terminal, auto payload) {
          ended->complete (result_t<void>::success ());
          callback (terminal, std::move (payload));
      });
    if (!_operations->register_operation (id, deadline, std::move (sink), target_routing_id, {}, {},
                                          detail::current_wait_owner ())) {
        if (_operations->is_draining () && sink) {
            sink (foundation::operation_terminal_t::shutdown,
                  result_t<zlink::message_t>::success ({}));
            co_return true;
        }
        co_return false;
    }
    auto dispatch = [this, target_routing_id, header, decode_reply, deadline,
                     port = std::move (port), local, correlation, id, ended,
                     target_lifecycle_generation,
                     payload_frame = std::move (payload_frame)] () mutable -> task_t<bool> {
        if (ended->task ().await_ready ())
            co_return true;
        if (foundation::operation_registry_t::clock_t::now () >= deadline) {
            (void) _operations->fail (id, foundation::operation_terminal_t::timed_out);
            co_return true;
        }
        detail::backend::raw_message_t request_parts{header (correlation)};
        if (payload_frame)
            request_parts.push_back (std::move (*payload_frame));
        if (target_routing_id == local.node_routing_id) {
            if (!_operations->mark_submitted (id))
                co_return true;
            const auto accepted = _mailbox.try_enqueue (service_mailbox_record_t::from_parts (
              owner_key (local.node_routing_id), service_mailbox_domain_t::infrastructure,
              detail::backend::materialize_binding_parts (std::move (request_parts)),
              local.node_routing_id, correlation));
            if (!accepted)
                (void) _operations->fail (id, foundation::operation_terminal_t::transport_failed);
            if (accepted)
                signal_activity ();
            co_return accepted;
        }
        const auto operations = _operations;
        const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
          deadline - foundation::operation_registry_t::clock_t::now ());
        if (remaining <= std::chrono::milliseconds::zero ())
            co_return true;
        co_return co_await submit_registered_request (
          std::move (port), observe_request_peer (target_routing_id), std::move (operations), id,
          target_routing_id, protocol::service_wire_parts (request_parts),
          [decode_reply, correlation] (auto parts) {
              return decode_reply (std::move (parts), correlation);
          },
          deadline, ended->task (), {}, {}, {}, target_lifecycle_generation);
    };
    if (submit) {
        const bool accepted = submit (
          [dispatch = std::move (dispatch), ended] () mutable -> task_t<bool> {
              return [] (decltype (dispatch) action, decltype (ended) completion) -> task_t<bool> {
                  const bool submitted = co_await action ();
                  if (submitted)
                      co_await completion->task ();
                  co_return submitted;
              }(std::move (dispatch), ended);
          },
          [operations = _operations, id] (result_t<void> terminal) {
              if (!terminal)
                  (void) operations->fail (id, foundation::operation_terminal_t::transport_failed);
          });
        if (!accepted)
            (void) _operations->fail (id, foundation::operation_terminal_t::transport_failed);
        co_return accepted;
    }
    co_return co_await dispatch ();
}

void raw_mesh_node_owner_t::publish_peer_metrics (opentelemetry::metrics::ObserverResult result,
                                                  void *state)
{
    const auto &registration = *static_cast<peer_metric_registration_t *> (state);
    auto &owner = *registration.owner;
    if (registration.index == 3) {
        const auto closed = owner._lane.run ([&] { return owner._closed; }).get ();
        owner._topology.observe_channel_metrics (result, closed);
        return;
    }
    const auto count =
      owner._lane
        .run ([&] () -> std::size_t {
            if (registration.index == 1)
                return owner._closed ? 0 : owner._routes.size ();
            const auto peers = owner._topology.peers_on_lane ();
            if (registration.index == 2)
                return owner._closed
                         ? 0
                         : std::count_if (peers.begin (), peers.end (), [] (const auto &peer) {
                               return peer.ready
                                      && peer.descriptor.state == service_node_state_t::serving;
                           });
            const auto expected_peers = owner._topology.expected_peers ();
            std::size_t configured =
              expected_peers->size ()
              - expected_peers->count (owner._options.descriptor.node_routing_id);
            for (const auto &peer : peers)
                configured += !expected_peers->contains (peer.descriptor.node_routing_id);
            for (const auto &peer : owner._topology.not_required_peers_on_lane ())
                configured += !expected_peers->contains (peer.node_routing_id);
            return configured;
        })
        .get ();
    auto observer = opentelemetry::nostd::get<
      opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObserverResultT<double>>> (result);
    observer->Observe (static_cast<double> (count),
                       {{"mesh_name", owner._options.descriptor.mesh_name},
                        {"source", owner._options.metric_source}});
}

raw_mesh_pump_result_t
raw_mesh_node_owner_t::enqueue_received (service_mailbox_record_t record,
                                         raw_mesh_pump_result_t accepted_result)
{
    detail::message_flow_tracer_t flow (_options.dispatch);
    std::function<void ()> admitted;
    std::optional<message_flow_event_t> event;
    try {
        if (flow.enabled_for (message_flow_outcome_t::received)
            && record.domain == service_mailbox_domain_t::application
            && record.parts ().size () >= 2) {
            const auto wire = record.service_header ();
            if (wire.kind == protocol::service_command_t::kChannelSend
                || wire.kind == protocol::service_command_t::kChannelRequest) {
                using part_view_t = std::span<const std::byte>;
                alignas (part_view_t) std::array<std::byte, 2 * sizeof (part_view_t)> storage;
                std::pmr::monotonic_buffer_resource resource (storage.data (), storage.size ());
                const auto parts = protocol::decode_service_multipart_views (
                  protocol::message_bytes (record.parts ()[1]), &resource);
                if (!parts.empty ()) {
                    auto decoded =
                      messaging::envelope_codec_t{}.decode_header (parts.front (), true);
                    if (decoded) {
                        auto &header = decoded.value ();
                        auto scope =
                          flow_context_t::enter (header.flow_id, header.flow_origin, flow.mode (),
                                                 flow_origin_t::inbound, std::nullopt);
                        if (!header.flow_id && flow_context_t::current ()) {
                            header.flow_id = flow_context_t::current ()->flow_id;
                            header.flow_origin = flow_context_t::current ()->origin;
                            record.envelope_header.flow_id = header.flow_id;
                            record.envelope_header.flow_origin = header.flow_origin;
                        }
                        event.emplace (message_flow_event_t{
                          message_flow_outcome_t::received,
                          dispatch_error_surface_t::route_mesh_channel,
                          wire.kind == protocol::service_command_t::kChannelRequest
                            ? dispatch_message_kind_t::request
                            : dispatch_message_kind_t::send,
                          header.message_name, header.channel_name, header.topic,
                          header.correlation_id,
                          std::string (record.source_routing_id.begin (),
                                       record.source_routing_id.end ()),
                          std::nullopt, std::nullopt, std::nullopt});
                        event->flow_id = header.flow_id;
                        event->flow_origin = header.flow_origin;
                        event->mesh_name = _options.descriptor.mesh_name;
                        event->channel_route_kind = "route_mesh";
                        if (flow.enabled_for (message_flow_outcome_t::received)) {
                            flow.trace (message_flow_outcome_t::received,
                                        event->flow_id ? std::string_view (*event->flow_id)
                                                       : std::string_view{},
                                        [&] { return *event; });
                        }
                        admitted = [&] {
                            event->outcome = message_flow_outcome_t::admitted;
                            if (flow.enabled_for (message_flow_outcome_t::admitted)) {
                                flow.trace (message_flow_outcome_t::admitted,
                                            event->flow_id ? std::string_view (*event->flow_id)
                                                           : std::string_view{},
                                            [&] { return *event; });
                            }
                        };
                    }
                }
            }
        }
    }
    catch (const protocol::service_wire_error_t &) {
        // Body parsing and rejection belong to the mailbox consumer.
    }
    if (_mailbox.try_enqueue (std::move (record), admitted)) {
        if (_options.application_jobs)
            _options.application_jobs->publish_pressure ();
        return accepted_result;
    }
    return raw_mesh_pump_result_t::backpressured;
}

task_t<raw_mesh_pump_result_t>
raw_mesh_node_owner_t::pump_one (service_liveness_registry_t::clock_t::time_point now,
                                 bool accept_application_receive)
{
    _last_pump_bytes.store (0, std::memory_order_relaxed);
    const auto readiness = begin_receive_turn ({}, accept_application_receive, now);
    if (!readiness)
        co_return raw_mesh_pump_result_t::protocol_error;
    // The ROUTER carries every ordinary record, including control and
    // malformed input.  Without the host-wide supply permit none of those
    // records may be dequeued and classified after receive; terminal
    // reply/error completion progresses on its separate path.
    if (!accept_application_receive
        || (static_cast<short> (*readiness) & static_cast<short> (zlink::poll_event_flag_t::pollin))
             == 0)
        co_return raw_mesh_pump_result_t::no_data;
    co_return receive_next (readiness, now);
}

std::shared_ptr<detail::backend::raw_route_port_t> raw_mesh_node_owner_t::lease_receive_port ()
{
    std::lock_guard lifecycle_lock (_lifecycle_mutex);
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    if (receive_path_probe)
        ++receive_path_probe->port_leases;
#endif
    return _port;
}

raw_mesh_node_owner_t::receive_turn_t
raw_mesh_node_owner_t::begin_receive_turn (std::optional<zlink::poll_event_flag_t> waited,
                                           bool accept_application_receive,
                                           service_liveness_registry_t::clock_t::time_point now)
{
    auto port = lease_receive_port ();
    if (!port)
        return {std::move (port), zlink::poll_event_flag_t::none};
    zlink::poll_event_flag_t readiness = zlink::poll_event_flag_t::none;
    try {
        // Both callers of a turn read no record without supply. Withholding POLLIN here
        // would also rebuild the poller at every change of supply.
        readiness = waited ? *waited
                           : port->poll (std::chrono::milliseconds::zero ())
                               .value_or (zlink::poll_event_flag_t::none);
    }
    catch (...) {
        return {std::move (port), std::nullopt, std::current_exception ()};
    }
    // POLLROUTE stays ready until a snapshot sees every change; the host
    // wakes on it and this observer reads the snapshot (Core ROUTER §10.1).
    (void) apply_route_snapshot (readiness);
    // A wait without supply did not ask for POLLIN. While a peer still waits for
    // its first read, the ROUTER itself answers whether it holds a record.
    if ((_liveness.begin_receive_turn (accept_application_receive, now)
         || _topology.has_retired_ended_admissions ())
        && accept_application_receive)
        readiness = readiness | zlink::poll_event_flag_t::pollin;
    return {std::move (port), readiness};
}

raw_mesh_pump_result_t raw_mesh_node_owner_t::dispatch_admission_record (
  const std::vector<std::uint8_t> &source_routing_id,
  std::uint64_t route_generation,
  std::uint64_t read,
  protocol::service_command_t kind,
  std::optional<service_node_descriptor_t> incoming,
  service_liveness_registry_t::clock_t::time_point now)
{
    std::vector<std::function<void ()>> notifications;
    try {
        _lane.run_sync ([&, this] {
            if (!route_current_locked (source_routing_id, route_generation))
                return;
            if (kind == protocol::service_command_t::kAdmit) {
                const auto &receipt = _routes.find (source_routing_id)->second.hello_receipt;
                if (!receipt || !receipt->accepted_before (read))
                    return;
            }
            if (kind == protocol::service_command_t::kHello && _options.shutdown_admission_seal
                && _options.shutdown_admission_seal->load (std::memory_order_acquire))
                return;

            const auto connection_id = route_connection_id (route_generation);
            if (kind == protocol::service_command_t::kReject) {
                auto publication = _topology.disconnect_on_lane (source_routing_id, connection_id);
                if (publication.second)
                    notifications.push_back (std::move (publication.second));
                (void) _liveness.disconnect_owned (source_routing_id, connection_id);
                refresh_admission_due_on_lane ();
                return;
            }
            if (kind == protocol::service_command_t::kUpdate
                && !_topology.claim_ingress_peer (source_routing_id, route_generation, false))
                return;

            const auto &descriptor = *incoming;
            const auto expected_peers = _topology.expected_peers ();
            const auto found = expected_peers->find (source_routing_id);
            const auto *expected = found == expected_peers->end () ? nullptr : &found->second;
            const auto intent_endpoint = expected ? expected->advertised_endpoint : std::string{};
            if (expected
                && (expected->mesh_name != descriptor.mesh_name
                    || expected->node_routing_id != descriptor.node_routing_id
                    || expected->advertised_endpoint != descriptor.advertised_endpoint
                    || expected->security_identity != descriptor.security_identity
                    || (expected->lifecycle_generation != 0
                        && expected->lifecycle_generation != descriptor.lifecycle_generation))) {
                log_admission_rejection (_options, "expected_route_mismatch", intent_endpoint,
                                         descriptor.advertised_endpoint);
                (void) submit_header_only_on_lane (
                  source_routing_id,
                  protocol::encode_service_reject (
                    ::zlink::framework::service::v1::REJECT_REASON_IDENTITY_MISMATCH));
                return;
            }
            auto publication = _topology.admit_on_lane (
              descriptor, connection_id,
              expected && expected->lifecycle_generation != 0 ? expected : nullptr, now, kind);
            if (publication.second)
                notifications.push_back (std::move (publication.second));
            const auto result = publication.first;
            trace_admission_phase (source_routing_id, descriptor.lifecycle_generation, kind,
                                   result);
            refresh_admission_due_on_lane ();
            if (result == peer_admission_result_t::admitted && _request_sources) {
                notifications.push_back (
                  [sources = _request_sources, mesh_name = _options.descriptor.mesh_name,
                   rid = source_routing_id, generation = descriptor.lifecycle_generation] {
                      sources->prefetch_request_source (mesh_name, rid, generation);
                  });
            }
            if (result != peer_admission_result_t::not_required
                && result != peer_admission_result_t::admitted
                && result != peer_admission_result_t::duplicate_connection) {
                log_admission_rejection (_options, admission_rejection_reason (result),
                                         intent_endpoint, descriptor.advertised_endpoint);
                namespace pb = ::zlink::framework::service::v1;
                const auto reason = result == peer_admission_result_t::mesh_mismatch
                                      ? pb::REJECT_REASON_TOPOLOGY_MISMATCH
                                    : result == peer_admission_result_t::stale_descriptor
                                      ? pb::REJECT_REASON_DESCRIPTOR_REVISION_STALE
                                      : pb::REJECT_REASON_DUPLICATE_CONNECTION;
                (void) submit_header_only_on_lane (source_routing_id,
                                                   protocol::encode_service_reject (reason));
                return;
            }

            auto &hello = _routes.find (source_routing_id)->second.hello;
            if (kind == protocol::service_command_t::kHello) {
                // The exchange owns the descriptor until the remote ADMIT.
                const auto local = hello ? *hello : _topology.local_descriptor ();
                (void) submit_header_only_on_lane (source_routing_id,
                                                   protocol::encode_route_mesh_admission (
                                                     protocol::service_command_t::kAdmit, local));
            } else {
                if (kind == protocol::service_command_t::kAdmit && hello) {
                    const auto sent = std::exchange (hello, std::nullopt);
                    const auto local = _topology.local_descriptor ();
                    if (*sent != local) {
                        const auto peer = _topology.peer (source_routing_id);
                        if (peer)
                            send_descriptor_update_on_lane (local, {*peer});
                    }
                }
                if (result == peer_admission_result_t::not_required) {
                    // NotRequired ends this configured connection intent.
                    std::lock_guard lifecycle_lock (_lifecycle_mutex);
                    try {
                        std::lock_guard socket_lock (*_socket_mutex);
                        if (_router)
                            _router->disconnect (descriptor.advertised_endpoint);
                    }
                    catch (...) {
                    }
                }
            }
        });
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
    if (auto failure = deliver_topology_notifications (notifications))
        std::rethrow_exception (failure);
    return raw_mesh_pump_result_t::infrastructure;
}

raw_mesh_pump_result_t
raw_mesh_node_owner_t::admit_control (const service_node_descriptor_t &local,
                                      const service_node_descriptor_t &actual_source,
                                      service_mailbox_record_t record)
{
    try {
        if (record.parts ().empty () || record.reply_token ()
            || record.source_routing_id != actual_source.node_routing_id
            || record.source_node_generation != actual_source.lifecycle_generation)
            return raw_mesh_pump_result_t::protocol_error;
        const auto header = record.service_header ();
        switch (header.kind) {
            case protocol::service_command_t::kActorLeft:
                if (!record.service_control)
                    return raw_mesh_pump_result_t::protocol_error;
                break;
            case protocol::service_command_t::kActorDestroy: {
                if (!record.service_control)
                    return raw_mesh_pump_result_t::protocol_error;
                const auto command =
                  protocol::read_actor_destroy (record.service_control->record.actor_destroy ());
                if (command.actor.target_node_routing_id != local.node_routing_id
                    || command.actor.target_node_generation != local.lifecycle_generation)
                    return raw_mesh_pump_result_t::protocol_error;
                break;
            }
            case protocol::service_command_t::kReplyRelay:
                if (!record.service_control
                    || !record.service_control->record.reply_relay ().context ().has_case_2 ())
                    return raw_mesh_pump_result_t::protocol_error;
                break;
            case protocol::service_command_t::kReplyRelayAck: {
                if (!record.service_control)
                    return raw_mesh_pump_result_t::protocol_error;
                const auto ack = protocol::read_reply_relay_ack (
                  record.service_control->record.reply_relay_ack ());
                if (ack.request_source.node_routing_id != actual_source.node_routing_id
                    || ack.request_source.node_generation != actual_source.lifecycle_generation)
                    return raw_mesh_pump_result_t::protocol_error;
                break;
            }
            case protocol::service_command_t::kBoundSessionReplaced: {
                if (!record.service_control)
                    return raw_mesh_pump_result_t::protocol_error;
                const auto replacement = protocol::read_bound_session_replaced (
                  record.service_control->record.bound_session_replaced ());
                if (replacement.actor_authority.target_node_routing_id
                      != actual_source.node_routing_id
                    || replacement.actor_authority.target_node_generation
                         != actual_source.lifecycle_generation
                    || replacement.retired_session.session_owner_node_routing_id
                         != local.node_routing_id
                    || replacement.retired_session.session_owner_node_generation
                         != local.lifecycle_generation)
                    return raw_mesh_pump_result_t::protocol_error;
                break;
            }
            case protocol::service_command_t::kBoundSessionUnbound: {
                if (!record.service_control)
                    return raw_mesh_pump_result_t::protocol_error;
                if (!record.outbound_ticket) {
                    const auto unbound = protocol::read_bound_session_unbound (
                      record.service_control->record.bound_session_unbound ());
                    const auto *order =
                      _bound_session_outbound_order.load (std::memory_order_acquire);
                    if (order && order->reserve_slot) {
                        auto [ready, ticket] =
                          order->reserve_slot (unbound.actor_id, unbound.object_generation,
                                               unbound.session.retired_binding_generation);
                        record.outbound_ready.emplace (std::move (ready));
                        record.outbound_ticket = std::move (ticket);
                    }
                }
                break;
            }
            case protocol::service_command_t::kSessionRelocationRoute: {
                if (!record.service_control)
                    return raw_mesh_pump_result_t::protocol_error;
                const auto route = protocol::read_session_relocation_route (
                  record.service_control->record.session_relocation_route ());
                const auto &expected_rid = route.sender_role == protocol::pb::RELOCATION_ROLE_TARGET
                                             ? route.route.target_node_routing_id
                                             : route.coordinator.node_routing_id;
                const auto expected_generation =
                  route.sender_role == protocol::pb::RELOCATION_ROLE_TARGET
                    ? route.route.target_node_generation
                    : route.coordinator.node_generation;
                if (route.session_owner_node_routing_id != local.node_routing_id
                    || route.session_owner_node_generation != local.lifecycle_generation
                    || expected_rid != actual_source.node_routing_id
                    || expected_generation != actual_source.lifecycle_generation)
                    return raw_mesh_pump_result_t::protocol_error;
                break;
            }
            default:
                return raw_mesh_pump_result_t::protocol_error;
        }
        return enqueue_received (std::move (record), raw_mesh_pump_result_t::infrastructure);
    }
    catch (const protocol::service_wire_error_t &) {
        return raw_mesh_pump_result_t::protocol_error;
    }
}

std::optional<zlink::poll_event_flag_t>
raw_mesh_node_owner_t::wait_for_activity (std::chrono::milliseconds timeout,
                                          bool accept_application_receive) noexcept
{
    return wait_for_activity_impl<false> (timeout, accept_application_receive);
}

std::optional<zlink::poll_event_flag_t>
raw_mesh_node_owner_t::wait_for_hosted_activity (std::chrono::milliseconds timeout,
                                                 bool accept_application_receive) noexcept
{
    return wait_for_activity_impl<true> (timeout, accept_application_receive);
}

template <bool Hosted>
std::optional<zlink::poll_event_flag_t>
raw_mesh_node_owner_t::wait_for_activity_impl (std::chrono::milliseconds timeout,
                                               bool accept_application_receive) noexcept
{
    if (_mailbox.pending_messages (service_mailbox_domain_t::infrastructure) != 0
        || (accept_application_receive && _topology.has_retired_ended_admissions ())
        || (accept_application_receive && !Hosted && !_mailbox.has_application_dispatch ()
            && _mailbox.pending_messages (service_mailbox_domain_t::application) != 0))
        return zlink::poll_event_flag_t::none;

    std::shared_ptr<detail::backend::raw_route_port_t> port;
    try {
        auto next_activity = _liveness.next_activity ();
        if (next_activity) {
            const auto now = foundation::operation_registry_t::clock_t::now ();
            const auto remaining =
              *next_activity <= now
                ? std::chrono::milliseconds::zero ()
                : std::chrono::ceil<std::chrono::milliseconds> (*next_activity - now);
            if (timeout < std::chrono::milliseconds::zero () || remaining < timeout)
                timeout = remaining;
        }
        {
            std::lock_guard lock (_lifecycle_mutex);
            port = _port;
        }
    }
    catch (...) {
        return std::nullopt;
    }
    if (!port)
        return std::nullopt;
    try {
        return port->poll (timeout, accept_application_receive);
    }
    catch (...) {
        if constexpr (Hosted)
            store_receive_poll_failure (std::current_exception ());
        return std::nullopt;
    }
}

void raw_mesh_node_owner_t::store_receive_poll_failure (std::exception_ptr failure) noexcept
{
    std::lock_guard lock (_lifecycle_mutex);
    _receive_poll_failure = std::move (failure);
}

std::exception_ptr raw_mesh_node_owner_t::take_receive_poll_failure () noexcept
{
    std::lock_guard lock (_lifecycle_mutex);
    return std::exchange (_receive_poll_failure, {});
}

void raw_mesh_node_owner_t::signal_activity () noexcept
{
    _activity_sequence.fetch_add (1, std::memory_order_release);
    wake_activity_waiter ();
}

void raw_mesh_node_owner_t::wake_activity_waiter () noexcept
{
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    try {
        std::lock_guard lock (_lifecycle_mutex);
        port = _port;
    }
    catch (...) {
        return;
    }
    if (port)
        port->signal_activity ();
}

task_t<std::optional<std::uint64_t>> raw_mesh_node_owner_t::next_operation_sequence_async ()
{
    return _lane.run_task ([this] { return next_operation_sequence_on_lane (); });
}

std::optional<std::uint64_t> raw_mesh_node_owner_t::next_operation_sequence_on_lane ()
{
    std::lock_guard lifecycle_lock (_lifecycle_mutex);
    if (!_port)
        return std::nullopt;
    return take_operation_sequence_locked ();
}


std::uint64_t raw_mesh_node_owner_t::take_operation_sequence_locked ()
{
    return protocol::next_operation_sequence ();
}

std::size_t raw_mesh_node_owner_t::last_pump_bytes () const
{
    return _last_pump_bytes.load (std::memory_order_relaxed);
}

std::uint64_t
raw_mesh_node_owner_t::take_reply_route_id_locked (std::optional<std::uint64_t> requested)
{
    if (_next_reply_route_id == 0) {
        throw std::overflow_error ("raw mesh reply route id is exhausted");
    }
    if (requested && (*requested == 0 || *requested < _next_reply_route_id)) {
        throw std::invalid_argument (
          "raw mesh reply route id must be unique in the current lifecycle");
    }
    const auto reply_route_id = requested.value_or (_next_reply_route_id);
    _next_reply_route_id =
      reply_route_id == std::numeric_limits<std::uint64_t>::max () ? 0 : reply_route_id + 1;
    return reply_route_id;
}

bool raw_mesh_node_owner_t::route_current_locked (const std::vector<std::uint8_t> &node_routing_id,
                                                  std::uint64_t route_generation) const
{
    const auto route = _routes.find (node_routing_id);
    return route != _routes.end () && route->second.generation == route_generation;
}

raw_mesh_node_owner_t::node_target_t
raw_mesh_node_owner_t::classify_node_target (std::span<const std::uint8_t> target_routing_id) const
{
    // An Object Client is never a Node direct application target, even when
    // a channel connection admitted it (02-channel-messaging.ko.md section 8).
    if (const auto peer = _topology.peer (target_routing_id))
        return peer->descriptor.object_role == service_object_role_t::client
                 ? node_target_t::object_client
                 : node_target_t::application;
    for (const auto &descriptor : _topology.not_required_peers ()) {
        if (std::ranges::equal (descriptor.node_routing_id, target_routing_id))
            return node_target_t::object_client;
    }
    return node_target_t::unknown;
}

std::pair<std::uint64_t, bool>
raw_mesh_node_owner_t::peer_route (const std::vector<std::uint8_t> &rid,
                                   std::optional<std::uint64_t> lifecycle_generation) const
{
    return _lane
      .run ([this, &rid, lifecycle_generation] {
          return peer_route_on_lane (rid, lifecycle_generation);
      })
      .get ();
}

std::pair<std::uint64_t, bool>
raw_mesh_node_owner_t::peer_route_on_lane (const std::vector<std::uint8_t> &rid,
                                           std::optional<std::uint64_t> lifecycle_generation) const
{
    const auto selected = _routes.find (rid);
    if (selected == _routes.end ())
        return std::pair<std::uint64_t, bool>{0, false};
    const auto peer = _topology.peer (rid);
    return std::pair{
      selected->second.generation,
      peer && peer->ready
        && (!lifecycle_generation || peer->descriptor.lifecycle_generation == *lifecycle_generation)
        && detail::backend::is_route_connection (peer->connection_id, selected->second.generation)};
}

std::size_t raw_mesh_node_owner_t::observe_routes ()
{
    // Core applies route changes while the socket is polled; poll through the
    // ingress poller (zero timeout) before reading the snapshot.
    std::shared_ptr<detail::backend::raw_route_port_t> port;
    {
        std::lock_guard lifecycle_lock (_lifecycle_mutex);
        port = _port;
    }
    if (!port)
        return 0;
    const auto readiness =
      port->poll (std::chrono::milliseconds::zero ()).value_or (zlink::poll_event_flag_t::none);
    return apply_route_snapshot (readiness);
}

std::size_t raw_mesh_node_owner_t::apply_route_snapshot (zlink::poll_event_flag_t readiness)
{
    const auto ready = [&] (zlink::poll_event_flag_t flag) {
        return (static_cast<short> (readiness) & static_cast<short> (flag)) != 0;
    };
    if (!ready (zlink::poll_event_flag_t::pollroute)
        && !ready (zlink::poll_event_flag_t::pollconnect))
        return 0;
    std::vector<std::function<void ()>> notifications;
    try {
        const auto result =
          _lane
            .run ([this, &notifications, &ready] {
                std::size_t changes = 0;
                {
                    if (!_router)
                        return changes;
                    if (ready (zlink::poll_event_flag_t::pollconnect)) {
                        std::vector<zlink::connection_attempt_t> attempts;
                        {
                            std::lock_guard socket_lock (*_socket_mutex);
                            attempts = _router->connection_attempts_snapshot ();
                        }
                        notifications.push_back (
                          _topology.publish_connection_attempts_on_lane (std::move (attempts)));
                        ++changes;
                    }
                    if (!ready (zlink::poll_event_flag_t::pollroute))
                        return changes;
                    std::vector<zlink::router_route_t> snapshot;
                    {
                        std::lock_guard socket_lock (*_socket_mutex);
                        snapshot = _router->routes_snapshot ();
                    }
                    decltype (_routes) observed;
                    for (const auto &route : snapshot) {
                        const auto rid = route.routing_id.to_bytes ();
                        auto previous = _routes.find (rid);
                        observed.emplace (rid, previous != _routes.end ()
                                                   && previous->second.generation
                                                        == route.route_generation
                                                 ? std::move (previous->second)
                                                 : selected_route_t{route.route_generation, {}});
                    }
                    // Ending the selected route removes active admission and liveness.
                    // Core may still return records buffered on that admitted route.
                    for (const auto &[node_routing_id, route] : _routes) {
                        const auto still = observed.find (node_routing_id);
                        if (still != observed.end ()
                            && still->second.generation == route.generation)
                            continue;
                        ++changes;
                        const auto connection_id = route_connection_id (route.generation);
                        trace_mesh ("route-ended routing=" + owner_key (node_routing_id)
                                    + " connection=" + owner_key (connection_id));
                        auto publication = _topology.disconnect_on_lane (
                          node_routing_id, connection_id,
                          service_topology_registry_t::peer_disconnect_t::route_end);
                        if (publication.second)
                            notifications.push_back (std::move (publication.second));
                        const auto removed = publication.first;
                        (void) _liveness.disconnect_owned (node_routing_id, connection_id);
                        if (removed)
                            end_peer_operations_if_disconnected_locked (node_routing_id);
                    }
                    for (const auto &[node_routing_id, route] : observed) {
                        if (route_current_locked (node_routing_id, route.generation))
                            continue;
                        if (!_routes.contains (node_routing_id))
                            ++changes;
                        trace_mesh ("route-selected routing=" + owner_key (node_routing_id)
                                    + " connection="
                                    + owner_key (route_connection_id (route.generation)));
                    }
                    _routes = std::move (observed);
                }
                if (changes != 0) {
                    _liveness.restart_first_read_owned ();
                    submit_pending_hellos_on_lane ();
                }
                return changes;
            })
            .get ();
        if (auto failure = deliver_topology_notifications (notifications))
            std::rethrow_exception (failure);
        return result;
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
}

bool raw_mesh_node_owner_t::route_needs_hello_on_lane (const std::vector<std::uint8_t> &rid,
                                                       std::uint64_t generation) const
{
    if (_options.shutdown_admission_seal
        && _options.shutdown_admission_seal->load (std::memory_order_acquire))
        return false;
    const auto peer = _topology.peer (rid);
    return !peer || !peer->ready
           || !detail::backend::is_route_connection (peer->connection_id, generation);
}

void raw_mesh_node_owner_t::refresh_admission_due_on_lane ()
{
    _liveness.set_admission_pending_owned (
      std::any_of (_routes.begin (), _routes.end (), [this] (const auto &route) {
          return route_needs_hello_on_lane (route.first, route.second.generation);
      }));
}

void raw_mesh_node_owner_t::submit_pending_hellos_on_lane ()
{
    bool pending = false;
    for (auto &[rid, route] : _routes) {
        if (!route_needs_hello_on_lane (rid, route.generation))
            continue;
        pending = true;
        if (!route.hello)
            route.hello = _topology.local_descriptor ();
        if (!_port)
            continue;
        if (!route.hello_receipt)
            route.hello_receipt = _port->track_send ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
        if (_hello_submit_probe) {
            if (auto task = _hello_submit_probe (rid)) {
                detail::observe_task_terminal (
                  *task, [task, receipt = route.hello_receipt] (
                           const result_t<zlink::submit_result_t> &result) {
                      if (result && result.value () == zlink::submit_result_t::ok)
                          receipt->accept ();
                  });
                continue;
            }
        }
#endif
        const auto header =
          protocol::encode_route_mesh_admission (protocol::service_command_t::kHello, *route.hello);
        std::array parts{protocol::encode_record (protocol::record_kind_t::service,
                                                  std::as_bytes (std::span (header)))};
        (void) start_send_on_lane (rid, parts, false, {}, route.hello_receipt);
    }
    _liveness.set_admission_pending_owned (pending);
}

task_t<service_liveness_tick_t>
raw_mesh_node_owner_t::tick_liveness (service_liveness_registry_t::clock_t::time_point now)
{
    if (!_liveness.due (now))
        return task_t<service_liveness_tick_t> (
          result_t<service_liveness_tick_t>::success (service_liveness_tick_t{}));
    return tick_due_liveness (now);
}

task_t<service_liveness_tick_t>
raw_mesh_node_owner_t::tick_due_liveness (service_liveness_registry_t::clock_t::time_point now)
{
    std::vector<std::function<void ()>> notifications;
    std::vector<std::exception_ptr> failures;
    try {
        const auto [result, port] =
          _lane
            .run ([this, now, &notifications, &failures] {
                auto tick = _liveness.tick_owned (now);
                std::shared_ptr<detail::backend::raw_route_port_t> port;
                {
                    std::lock_guard lifecycle_lock (_lifecycle_mutex);
                    port = _port;
                }
                if (!_router)
                    return std::pair{std::move (tick), port};
                for (const auto &timed_out : tick.timed_out_nodes) {
                    const auto peer = _topology.peer (timed_out);
                    if (!peer)
                        continue;
                    auto publication =
                      _topology.disconnect_on_lane (timed_out, peer->connection_id);
                    if (publication.second)
                        notifications.push_back (std::move (publication.second));
                    const auto removed = publication.first;
                    if (removed) {
                        {
                            std::lock_guard socket_lock (*_socket_mutex);
                            try {
                                disconnect_rid_if_present ([this, &timed_out] {
                                    _router->disconnect_rid (zlink::routing_id_t::from (timed_out));
                                });
                            }
                            catch (...) {
                                failures.push_back (std::current_exception ());
                            }
                        }
                        end_peer_operations_if_disconnected_locked (timed_out);
                    }
                }
                submit_pending_hellos_on_lane ();
                return std::pair{std::move (tick), port};
            })
            .get ();
        auto failure = deliver_topology_notifications (
          notifications, failures.empty () ? std::exception_ptr{} : failures.front ());
        for (std::size_t index = 1; index < failures.size (); ++index)
            _options.runtime_failures->report (failures[index]);
        if (failure)
            std::rethrow_exception (failure);
        if (!port)
            co_return result;
        for (const auto &probe : result.probes) {
            (void) submit_header_only (
              probe.node_routing_id,
              protocol::encode_liveness (protocol::service_command_t::kLivenessProbe,
                                         probe.probe_id));
        }
        co_return result;
    }
    catch (...) {
        std::rethrow_exception (
          deliver_topology_notifications (notifications, std::current_exception ()));
    }
}

void raw_mesh_node_owner_t::confirm_peer (const std::vector<std::uint8_t> &node_routing_id,
                                          std::span<const std::uint8_t> connection_id,
                                          std::uint64_t confirmation,
                                          service_liveness_registry_t::clock_t::time_point now)
{
    // The location lane submits confirmations in order. Only the matching
    // probe acknowledgment completes one, not submission to the transport.
    auto submit = [this, node_routing_id,
                   connection =
                     std::vector<std::uint8_t> (connection_id.begin (), connection_id.end ()),
                   confirmation, now] {
        if (!_port)
            return;
        const auto probe = _liveness.confirm_owned (node_routing_id, connection, confirmation, now);
        if (probe)
            (void) submit_header_only_on_lane (
              node_routing_id, protocol::encode_liveness (
                                 protocol::service_command_t::kLivenessProbe, probe->probe_id));
    };
    if (_lane.is_on_lane ())
        submit ();
    else
        (void) _lane.try_post ([failures = _options.runtime_failures, submit = std::move (submit)] {
            (void) failures->capture (submit);
        });
}

std::string raw_mesh_node_owner_t::owner_key (const std::vector<std::uint8_t> &routing_id)
{
    std::ostringstream stream;
    stream << std::hex << std::setfill ('0');
    for (const auto byte : routing_id) {
        stream << std::setw (2) << static_cast<unsigned int> (byte);
    }
    return stream.str ();
}

foundation::call_id_t raw_mesh_node_owner_t::operation_id (std::uint64_t lifecycle_generation,
                                                           std::uint64_t correlation)
{
    return foundation::call_id_t{lifecycle_generation, correlation};
}

} // namespace zlink::framework::runtime::mesh
