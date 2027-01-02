/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/protocol/record_envelope.hpp"
#include "../utils/available_processor_count.hpp"

#include "runtime/channels/channel_host_service.hpp"
#include "runtime/channels/channel_host_service_test_access.hpp"
#include "runtime/configuration/service_scope.hpp"

#include "runtime/backend/raw_binding_adapter.hpp"
#include "runtime/channels/channel_packet_dispatcher.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/channels/channel_runtime_manager.hpp"
#include "runtime/channels/channel_socket_options.hpp"
#include "runtime/channels/socket_monitor_event.hpp"
#include "runtime/client_server/server_owner_registry.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/fanout/fanout_subscription.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/messaging/request_receipt.hpp"

#include <zlink/Contracts/Core/context.hpp>
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Eventing/events.hpp>
#include <zlink/Contracts/Eventing/monitor.hpp>
#include <zlink/Contracts/Eventing/poll_event.hpp>
#include <zlink/Contracts/Eventing/poller.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/Contracts/Messaging/operation_contracts.hpp>
#include <zlink/Contracts/Messaging/received.hpp>
#include <zlink/Contracts/Messaging/topic_message.hpp>
#include <zlink/Contracts/Sockets/message_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/pubsub_socket_contracts.hpp>
#include <zlink/Contracts/Sockets/results.hpp>
#include <zlink/Contracts/Sockets/routed_socket_contracts.hpp>

#include <algorithm>
#include <chrono>
#include <exception>
#include <limits>
#include <optional>
#include <set>
#include <utility>

namespace zlink::framework::runtime
{

namespace
{
constexpr std::size_t channel_handler_worker_limit = 8;
constexpr std::chrono::milliseconds channel_poll_interval{50};
std::size_t channel_handler_workers (zlink::context_t *context = nullptr)
{
    auto io_threads = ::zlink::framework::runtime::default_core_io_thread_count ();
    if (context) {
        try {
            const auto configured = context->options ().io_threads ().value ();
            if (configured > 0)
                io_threads = static_cast<std::size_t> (configured);
        }
        catch (...) {
        }
    }
    return ::zlink::framework::runtime::default_channel_handler_worker_count (
      ::zlink::framework::runtime::available_processor_count (), io_threads);
}
void report_dispatch_failure (const detail::channel_runtime_t &runtime,
                              const std::string &channel_name,
                              const messaging::message_parts_t &parts,
                              std::exception_ptr failure)
{
    detail::dispatch_error_reporter_t (runtime.dispatch_options_ref ()).report_lazy ([&] {
        auto decoded = messaging::envelope_codec_t{}.decode_header (
          parts, detail::message_flow_tracer_t (runtime.dispatch_options_ref ()).flow_tracing ());
        message_dispatch_error_event_t event{
          dispatch_error_surface_t::channel,
          decoded && decoded.value ().kind == messaging::message_kind_t::request
            ? dispatch_message_kind_t::request
            : dispatch_message_kind_t::send,
          dispatch_error_reason_t::handler_exception,
          dispatch_error_action_t::drop,
          decoded ? std::optional<std::string> (decoded.value ().message_name) : std::nullopt,
          channel_name,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          std::nullopt,
          decoded ? std::optional<std::string> (decoded.value ().correlation_id) : std::nullopt,
          failure};
        if (decoded) {
            event.flow_id = decoded.value ().flow_id;
            event.flow_origin = decoded.value ().flow_origin;
        }
        return event;
    });
}

} // namespace

class channel_host_service_t::server_loop_t
{
  public:
    friend struct manual_channel_server_test_access_t;

    static std::unique_ptr<offload_executor_t>
    make_handler_executor (zlink::context_t *core_context = nullptr)
    {
        const auto workers = std::min<std::size_t> (channel_handler_workers (core_context),
                                                    channel_handler_worker_limit);
        return std::make_unique<offload_executor_t> (
          // Include the former standalone receiver in this executor's budget.
          1, 1 + workers, ::zlink::framework::runtime::default_worker_idle_timeout,
          "zlink-channel-server", workers,
          ::zlink::framework::runtime::default_application_worker_budget ());
    }

    server_loop_t (message_bus_t bus,
                   const channel_snapshot_t &channel,
                   service_provider_t &services,
                   serializer_registry_t &serializers,
                   const handler_registry_t &handlers,
                   std::atomic_bool &stop,
                   std::shared_ptr<application_job_queue_t> application_jobs,
                   std::shared_ptr<client_server::server_owner_registry_t> server_owners,
                   std::unique_ptr<offload_executor_t> handler_executor) :
        _runtime (detail::channel_runtime_t::from (bus)),
        _dispatcher (_runtime),
        _channel_name (channel.name),
        _services (&services),
        _serializers (&serializers),
        _handlers (&handlers),
        _stop (&stop),
        _application_jobs (std::move (application_jobs)),
        _server_owners (std::move (server_owners)),
        _handler_executor (std::move (handler_executor))
    {
        try {
            client_server::raw_client_server_server_options_t options;
            options.reply_jobs = _application_jobs;
            _source =
              _server_owners->start (channel, std::move (options), &_runtime.state_executor ());
            bind_application_dispatch ();
            _server_owners->publish_started (*_source);
        }
        catch (...) {
            if (_source && !_runtime.runtime_failures ()->capture ([&] { this->stop (); }))
                retain_failed_stop ();
            throw;
        }
    }

    void bind_application_dispatch ()
    {
        _source->mailbox ().bind_application_dispatch ({}, [this] (const std::string &owner) {
            try {
                if (_handler_executor->try_submit_internal ([this, owner] { drain_owner (owner); }))
                    return;
            }
            catch (...) {
                _runtime.runtime_failures ()->report (std::current_exception ());
            }
            // A rejected work item accepted no invocation. The mailbox remains the
            // sole claim/settlement owner; each queued permit dies with its record.
            auto &mailbox = _source->mailbox ();
            if (!mailbox.begin_application_drain (owner))
                return;
            try {
                for (;;) {
                    std::unique_ptr<mesh::service_mailbox_record_node_t> node;
                    auto claim =
                      mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, owner,
                                               dispatch_limits::receive_batch_messages,
                                               dispatch_limits::receive_batch_bytes, {}, &node);
                    if (!claim)
                        break;
                    try {
                        report_dispatch_rejection (node->value);
                    }
                    catch (...) {
                        mailbox.release (*claim);
                        throw;
                    }
                    mailbox.release (*claim);
                }
            }
            catch (...) {
                _runtime.runtime_failures ()->report (std::current_exception ());
            }
            mailbox.end_application_drain (owner);
        });
    }

    ~server_loop_t ()
    {
        auto failures = _runtime.runtime_failures ();
        if (!failures->capture ([&] { stop (); }))
            retain_failed_stop ();
    }

    void signal_activity () noexcept { _source->signal_activity (); }

    class receive_role_t final : public offload_executor_t::role_t
    {
      public:
        explicit receive_role_t (server_loop_t &loop) : _loop (loop) {}
        bool run () override { return _loop.receive (); }
        bool publish () override
        {
            _loop._source->mailbox ().end_application_receive_turn ();
            _loop._receive_turn.reset ();
            return true;
        }

      private:
        server_loop_t &_loop;
    };

    void start ()
    {
        if (!_handler_executor->start_role (std::make_shared<receive_role_t> (*this)))
            throw framework_exception_t (framework_error_kind_t::shutting_down,
                                         "channel receive executor is stopped");
    }

    bool receive ()
    {
        bool supplied = true;
        while (!_stop->load (std::memory_order_acquire)) {
            apply_runtime_options ();
            drain_monitor_events ();
            try {
                // Without supply only a wake or management input ends the wait.
                const auto readiness =
                  _source->poll (send_waiting_replies (), std::exchange (supplied, true));
                if (!readiness || *readiness == zlink::poll_event_flag_t::none)
                    continue;
            }
            catch (...) {
                _runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
                break;
            }
            if (_stop->load (std::memory_order_acquire))
                break;
            drain_monitor_events ();
            auto permit = _supply.take_batch (
              *_application_jobs, std::chrono::milliseconds::zero (),
              [this] { _source->signal_activity (); }, application_job_queue_t::origin_t::remote,
              static_cast<std::uint32_t> (dispatch_limits::receive_batch_messages),
              application_job_queue_t::source_kind_t::pausable);
            if (!permit) {
                supplied = false;
                continue;
            }
            if (!*permit)
                break;
            auto &mailbox = _source->mailbox ();
            // Count publication of this batch alongside its queued and suspended handlers.
            _receive_turn = _handler_executor->retain_internal_work ();
            mailbox.begin_application_receive_turn ();
            const auto receipt = messaging::request_receipt_t::now ();
            std::exception_ptr receive_failure;
            try {
                if (_receive_batch_bytes.capacity () < dispatch_limits::receive_batch_messages) {
                    _receive_batch_bytes.reserve (dispatch_limits::receive_batch_messages);
                }
                receive_batch_budget_t budget;
                auto next_permit = (**permit).take ();
                while (next_permit && budget.can_receive ()
                       && !_stop->load (std::memory_order_acquire)) {
                    auto node = _spare_node
                                  ? std::move (_spare_node)
                                  : std::make_unique<mesh::service_mailbox_record_node_t> ();
                    auto &incoming = node->value;
                    auto &received = incoming.receive_target ();
                    const int rc =
                      _source->router ().recv (received, zlink::recv_flags_t::dontwait);
                    if (rc != static_cast<int> (zlink::recv_result_t::ok)) {
                        // Reuse the untouched node only on EAGAIN with nothing populated.
                        if (rc == static_cast<int> (zlink::recv_result_t::no_data)
                            && !incoming.has_received_parts ())
                            _spare_node = std::move (node);
                        break;
                    }
                    // A single-part wire record stays one Core message until the handler thread
                    // splits it, so this thread allocates no slice holders or part vectors.
                    const auto bytes = received.is_single_part ()
                                         ? received.first_part ().size ()
                                         : sum_part_bytes (received.parts ());
                    budget.account (bytes);
                    if (_source->accept_manual_inbound (received, &_runtime.dispatch_options_ref (),
                                                        &incoming.envelope_header)) {
                        incoming.receipt = receipt;
                        prepare_application (incoming, std::move (next_permit));
                        _receive_batch_bytes.push_back (bytes);
                        _receive_batch.push_back (std::move (node));
                    } else {
                        received.close ();
                    }
                    next_permit = (**permit).take ();
                }
            }
            catch (...) {
                receive_failure = std::current_exception ();
            }
            try {
                enqueue_application_batch ();
            }
            catch (...) {
                reject_pending_receive_batch ();
                if (!receive_failure) {
                    receive_failure = std::current_exception ();
                } else {
                    _runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
                }
            }
            if (receive_failure) {
                mailbox.end_application_receive_turn ();
                _receive_turn.reset ();
                _runtime.runtime_failures ()->report_diagnostic (receive_failure);
                continue;
            }
            return true;
        }
        _source->mailbox ().close ();
        return false;
    }

    void seal_application_dispatch () { _source->mailbox ().close (); }
    void expire_application () { _handler_executor->expire_application (); }

    void finish_replies ()
    {
        if (_source)
            _source->finish_replies ();
    }

    void publish_draining () { _source->publish_draining (); }

    bool wait_for_accepted_callbacks_until (std::chrono::steady_clock::time_point deadline)
    {
        _shutdown_deadline = deadline;
        if (_handler_executor->wait_for_application_until (deadline))
            return _source->wait_for_replies_until (deadline);
        return false;
    }

    std::string running_application ()
    {
        return _handler_executor->running_application ("channel");
    }

    void wait_for_application_return ()
    {
        _shutdown_deadline = std::chrono::steady_clock::now ();
        _handler_executor->wait_for_application_until (
          std::chrono::steady_clock::time_point::max ());
    }

    void stop ()
    {
        if (!_source)
            return;
        finish_replies ();
        seal_application_dispatch ();
        _handler_executor->drain ();
        _source->mailbox ().bind_application_dispatch ({}, {});
        drain_monitor_events ();
        _server_owners->finish_stop (_channel_name, _shutdown_deadline);
        _source.reset ();
    }

  private:
    // Gives the time to poll: until the next attempt while a reply waits, else without a limit.
    std::chrono::milliseconds send_waiting_replies ()
    {
        const auto next = _source->send_waiting_replies ();
        if (!next)
            return std::chrono::milliseconds (-1);
        return std::max (
          std::chrono::milliseconds::zero (),
          std::chrono::ceil<std::chrono::milliseconds> (*next - std::chrono::steady_clock::now ()));
    }

    void retain_failed_stop ()
    {
        _runtime.runtime_failures ()->retain (
          [registry = _server_owners, name = _channel_name] { registry->finish_stop (name); });
    }

    void prepare_application (mesh::service_mailbox_record_t &record,
                              application_job_queue_t::permit_t permit)
    {
        record.domain = mesh::service_mailbox_domain_t::application;
        // The permit travels inside the record: no shared control block or std::function is
        // allocated here and freed by the draining thread.
        record.application_permit.emplace (std::move (permit));
        detail::message_flow_tracer_t flow (_runtime.dispatch_options_ref ());
        if (flow.enabled_for (message_flow_outcome_t::received)) {
            auto &header = record.envelope_header;
            if (header.kind != messaging::message_kind_t::publish) {
                auto flow_scope =
                  flow_context_t::enter (header.flow_id, header.flow_origin, flow.mode (),
                                         flow_origin_t::inbound, std::nullopt);
                if (!header.flow_id && flow_context_t::current ()) {
                    header.flow_id = flow_context_t::current ()->flow_id;
                    header.flow_origin = flow_context_t::current ()->origin;
                }
                if (flow.enabled_for (message_flow_outcome_t::received)) {
                    flow.trace (message_flow_outcome_t::received,
                                header.flow_id ? std::string_view (*header.flow_id)
                                               : std::string_view{},
                                [&] {
                                    message_flow_event_t event{
                                      message_flow_outcome_t::received,
                                      dispatch_error_surface_t::channel,
                                      header.kind == messaging::message_kind_t::request
                                        ? dispatch_message_kind_t::request
                                        : dispatch_message_kind_t::send,
                                      header.message_name,
                                      _channel_name,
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
                if (flow.enabled_for (message_flow_outcome_t::admitted)) {
                    flow.trace (message_flow_outcome_t::admitted,
                                header.flow_id ? std::string_view (*header.flow_id)
                                               : std::string_view{},
                                [&] {
                                    message_flow_event_t event{
                                      message_flow_outcome_t::admitted,
                                      dispatch_error_surface_t::channel,
                                      header.kind == messaging::message_kind_t::request
                                        ? dispatch_message_kind_t::request
                                        : dispatch_message_kind_t::send,
                                      header.message_name,
                                      _channel_name,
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
    }

    void reject_pending_receive_batch () noexcept
    {
        for (auto &record : _receive_batch) {
            if (record.application_permit || record.has_received_parts ()) {
                try {
                    report_dispatch_rejection (record, true);
                }
                catch (...) {
                    _runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
                }
            }
            record.application_permit.reset ();
        }
        _receive_batch.clear ();
        _receive_batch_bytes.clear ();
    }

    void enqueue_application_batch ()
    {
        if (_receive_batch.empty ())
            return;
        const bool enqueued = _source->mailbox ().try_enqueue_batch_for_owner (
          _channel_name, _receive_batch,
          [this] (mesh::service_mailbox_record_t &record, std::size_t index) {
              record.application_permit->mark_queued (_receive_batch_bytes[index]);
          });
        if (!enqueued) {
            reject_pending_receive_batch ();
            return;
        }
        _receive_batch.clear ();
        _receive_batch_bytes.clear ();
        if (_application_jobs)
            _application_jobs->publish_pressure ();
    }

    void drain_owner (const std::string &owner)
    {
        auto &mailbox = _source->mailbox ();
        if (!mailbox.begin_application_drain (owner))
            return;
        const auto deadline =
          std::chrono::steady_clock::now () + dispatch_limits::owner_time_budget;
        std::shared_ptr<mesh::service_mailbox_claim_t> claim;
        try {
            do {
                std::unique_ptr<mesh::service_mailbox_record_node_t> node;
                claim = mailbox.try_claim_owner (mesh::service_mailbox_domain_t::application, owner,
                                                 dispatch_limits::receive_batch_messages,
                                                 dispatch_limits::receive_batch_bytes, {}, &node);
                if (!claim)
                    break;
                {
                    // An ordinary Channel claim reserves FIFO entry, not terminal lifetime.
                    // Preserve the drain ambient while a suspended pipeline keeps its own.
                    flow_context_t::scope_t flow_scope (flow_context_t::current ());
                    if (_handler_executor->application_expired ())
                        report_dispatch_rejection (node->value, true);
                    else
                        dispatch_application (node->value);
                }
                mailbox.release (*claim);
                claim.reset ();
            } while (std::chrono::steady_clock::now () < deadline);
        }
        catch (...) {
            if (claim)
                mailbox.release (*claim);
            _runtime.runtime_failures ()->report (std::current_exception ());
        }
        mailbox.end_application_drain (owner);
    }

    void dispatch_application (mesh::service_mailbox_record_t &record)
    {
        std::optional<client_server::reply_connection_t> connection;
        if (record.routing_id ())
            connection = {*record.routing_id (), record.route_generation ()};
        auto reply_token = record.reply_token ();
        auto parts_items = record.take_parts ();
        const auto wire = protocol::decode_record (parts_items, protocol::record_kind_t::channel);
        protocol::retain_record_fields (parts_items, wire, true);
        auto parts = messaging::message_parts_t (std::move (parts_items));
        std::function<void ()> before_handler = std::move (record.before_application_handler);
        if (record.application_permit) {
            before_handler = [job = std::make_shared<application_job_queue_t::permit_t> (
                                std::move (*record.application_permit))] {
                job->release_for_handler_entry ();
            };
        }
        try {
            auto scope = detail::service_scope_t::create (
              *_services, detail::service_scope_kind_t::handler_invocation);
            auto finish = [this, connection = std::move (connection), reply_token,
                           receipt =
                             record.receipt] (const result_t<messaging::message_parts_t> &result,
                                              const messaging::message_parts_t &parts) {
                std::exception_ptr failure;
                try {
                    if (result) {
                        if (result.value ().size () != 0 && connection && reply_token)
                            (void) _source->issue_reply (
                              *connection, *reply_token, zlink::message_t (result.value ()[0]),
                              [this, &parts] { return request_header (parts); }, receipt);
                    } else {
                        failure = result.exception ();
                    }
                }
                catch (...) {
                    failure = std::current_exception ();
                }
                if (!result || failure)
                    report_dispatch_failure (_runtime, _channel_name, parts, failure);
            };
            auto pending = _dispatcher.dispatch_server_message_in_handler (
              _channel_name, std::move (parts), *_services, *_serializers, *_handlers,
              std::move (before_handler), std::move (scope), _handler_executor.get (),
              std::move (finish), record.application_received_at (),
              std::move (record.envelope_header));
        }
        catch (...) {
            report_dispatch_failure (_runtime, _channel_name, parts, std::current_exception ());
        }
    }

    void report_dispatch_rejection (mesh::service_mailbox_record_t &record,
                                    bool reply_to_rejected_request = false)
    {
        std::optional<messaging::envelope_header_t> decoded_header;
        if (!record.envelope_header.channel_name.empty ()) {
            decoded_header.emplace (std::move (record.envelope_header));
        } else {
            auto parts_items = record.take_parts ();
            const auto wire =
              protocol::decode_record (parts_items, protocol::record_kind_t::channel);
            protocol::retain_record_fields (parts_items, wire, true);
            auto parts = messaging::message_parts_t (std::move (parts_items));
            auto decoded = messaging::envelope_codec_t{}.decode_header (
              parts,
              detail::message_flow_tracer_t (_runtime.dispatch_options_ref ()).flow_tracing ());
            if (decoded)
                decoded_header.emplace (std::move (decoded.value ()));
        }
        const auto token = record.reply_token ();
        const bool can_reply = reply_to_rejected_request && token && record.routing_id ()
                               && decoded_header
                               && decoded_header->kind == messaging::message_kind_t::request;
        if (can_reply) {
            detail::channel_reply_writer_t writer;
            framework_exception_t error (
              framework_error_kind_t::shutting_down,
              "ClientServer is shutting down and rejects application work");
            auto parts = writer.reply_error_record (_channel_name, *decoded_header, error);
            (void) _source->issue_reply (
              {record.source_rid (), record.route_generation ()}, *token,
              std::move (std::move (parts).take_items ().front ()),
              [&decoded_header] { return *decoded_header; }, record.receipt);
        }
        detail::dispatch_error_reporter_t (_runtime.dispatch_options_ref ()).report_lazy ([&] {
            message_dispatch_error_event_t event{
              dispatch_error_surface_t::channel,
              decoded_header && decoded_header->kind == messaging::message_kind_t::request
                ? dispatch_message_kind_t::request
                : dispatch_message_kind_t::send,
              dispatch_error_reason_t::shutdown,
              can_reply ? dispatch_error_action_t::reply_error : dispatch_error_action_t::drop,
              decoded_header ? std::optional<std::string> (decoded_header->message_name)
                             : std::nullopt,
              _channel_name,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              std::nullopt,
              decoded_header ? std::optional<std::string> (decoded_header->correlation_id)
                             : std::nullopt};
            if (decoded_header) {
                event.flow_id = decoded_header->flow_id;
                event.flow_origin = decoded_header->flow_origin;
            }
            return event;
        });
    }

    // Only for a reply that does not go out at once.
    messaging::envelope_header_t request_header (const messaging::message_parts_t &parts) const
    {
        const auto decoded = messaging::envelope_codec_t{}.decode_header (
          parts, detail::message_flow_tracer_t (_runtime.dispatch_options_ref ()).flow_tracing ());
        return decoded.value ();
    }

    void apply_runtime_options ()
    {
        const auto peer_weight = _runtime.server_peer_weight_override (_channel_name);
        if (!peer_weight || (_applied_peer_weight && *_applied_peer_weight == *peer_weight))
            return;
        _source->set_descriptor_weight (static_cast<std::uint32_t> (*peer_weight));
        _applied_peer_weight = *peer_weight;
    }

    void drain_monitor_events ()
    {
        if (!_source->monitor ().valid ()) {
            return;
        }
        for (;;) {
            std::optional<zlink::monitor_event_t> event;
            try {
                event = _source->monitor ().recv (zlink::recv_flags_t::dontwait);
            }
            catch (...) {
                return;
            }
            if (!event) {
                return;
            }
            try {
                _source->observe_monitor_event (*event);
                const auto kind = detail::map_socket_monitor_event (event->event);
                if (!kind) {
                    continue;
                }
                _runtime.publish_socket_event (_channel_name, *kind, event->local_addr,
                                               event->remote_addr);
            }
            catch (...) {
                _runtime.runtime_failures ()->report_diagnostic (std::current_exception ());
            }
        }
    }

    detail::channel_runtime_t _runtime;
    detail::channel_packet_dispatcher_t _dispatcher;
    std::string _channel_name;
    service_provider_t *_services;
    serializer_registry_t *_serializers;
    const handler_registry_t *_handlers;
    std::atomic_bool *_stop;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    application_job_queue_t::supply_request_t _supply;
    std::shared_ptr<client_server::server_owner_registry_t> _server_owners;
    std::shared_ptr<client_server::raw_client_server_server_t> _source;
    std::optional<int> _applied_peer_weight;
    std::optional<std::chrono::steady_clock::time_point> _shutdown_deadline;
    std::unique_ptr<offload_executor_t> _handler_executor;
    offload_executor_t::retained_work_t _receive_turn;
    mesh::service_mailbox_record_list_t _receive_batch;
    std::unique_ptr<mesh::service_mailbox_record_node_t> _spare_node;
    std::vector<std::size_t> _receive_batch_bytes;
};

manual_channel_server_test_access_t::manual_channel_server_test_access_t (
  message_bus_t bus,
  channel_snapshot_t channel,
  service_provider_t &services,
  serializer_registry_t &serializers,
  const handler_registry_t &handlers,
  std::atomic_bool &stop,
  std::shared_ptr<application_job_queue_t> jobs,
  std::shared_ptr<listener_status_registry_t> listeners,
  std::unique_ptr<offload_executor_t> executor) :
    _loop (std::make_unique<channel_host_service_t::server_loop_t> (
      bus,
      channel,
      services,
      serializers,
      handlers,
      stop,
      std::move (jobs),
      std::make_shared<client_server::server_owner_registry_t> (
        bus, false, std::map<std::string, std::string>{}, std::move (listeners)),
      std::move (executor)))
{
}

manual_channel_server_test_access_t::~manual_channel_server_test_access_t () = default;
void manual_channel_server_test_access_t::run ()
{
    channel_host_service_t::server_loop_t::receive_role_t role (*_loop);
    while (role.run ())
        role.publish ();
    _loop->_handler_executor->drain ();
}
bool manual_channel_server_test_access_t::run_turn ()
{
    channel_host_service_t::server_loop_t::receive_role_t role (*_loop);
    if (!role.run ())
        return false;
    role.publish ();
    return true;
}
void manual_channel_server_test_access_t::stop ()
{
    _loop->stop ();
}
void manual_channel_server_test_access_t::signal_activity ()
{
    _loop->signal_activity ();
}
std::size_t manual_channel_server_test_access_t::pending_messages () const
{
    return _loop->_source->mailbox ().pending_messages (
      mesh::service_mailbox_domain_t::application);
}

std::size_t manual_channel_server_test_access_t::peer_count () const
{
    return _loop->_source->router ().routes_snapshot ().size ();
}

bool manual_channel_server_test_access_t::wait_for_receive_exit (
  const channel_host_service_t &service, std::chrono::steady_clock::time_point deadline)
{
    for (const auto &loop : service._loops) {
        if (!loop->_handler_executor->wait_for_idle_until (deadline))
            return false;
        if (!loop->_source || !loop->_source->mailbox ().is_closed ())
            return false;
    }
    return !service._loops.empty ();
}

class channel_host_service_t::subscriber_loop_t
{
  public:
    subscriber_loop_t (message_bus_t bus,
                       std::string channel_name,
                       detail::channel_runtime_bundle_t &bundle,
                       channel_capability_snapshot_t capability,
                       service_provider_t &services,
                       serializer_registry_t &serializers,
                       const handler_registry_t &handlers,
                       std::atomic_bool &stop,
                       std::shared_ptr<zlink::context_t> core_context,
                       std::shared_ptr<application_job_queue_t> application_jobs) :
        _runtime (detail::channel_runtime_t::from (bus)),
        _dispatcher (_runtime),
        _channel_name (std::move (channel_name)),
        _bundle (&bundle),
        _capability (std::move (capability)),
        _services (&services),
        _serializers (&serializers),
        _handlers (&handlers),
        _stop (&stop),
        _application_jobs (std::move (application_jobs)),
        _context (std::move (core_context)),
        _subscriber (std::make_unique<zlink::sub_socket_t> (*_context))
    {
        detail::apply_common_channel_socket_options (*_subscriber, _capability);
        fanout::apply_fanout_subscriptions (*_subscriber, _capability.subscription_topics);
        apply_runtime_connections ();
        const auto hardware_workers = channel_handler_workers (_context.get ());
        const auto max_handler_workers = std::max<std::size_t> (
          1, std::min<std::size_t> (hardware_workers, channel_handler_worker_limit));
        _handler_executor = std::make_unique<offload_executor_t> (
          0, max_handler_workers, ::zlink::framework::runtime::default_worker_idle_timeout,
          "zlink-channel-subscriber", max_handler_workers,
          ::zlink::framework::runtime::default_application_worker_budget ());
        _poller.add (*_subscriber, zlink::poll_event_flag_t::pollin, 1);
    }

    ~subscriber_loop_t () { stop (); }
    void expire_application () { _handler_executor->expire_application (); }
    std::string running_application ()
    {
        return _handler_executor->running_application ("subscriber");
    }
    void wait_for_application_return ()
    {
        _handler_executor->wait_for_application_until (
          std::chrono::steady_clock::time_point::max ());
    }

    void run ()
    {
        while (!_stop->load (std::memory_order_acquire)) {
            apply_runtime_connections ();
            zlink::poll_event_t readiness;
            std::size_t ready_count = 0;
            try {
                ready_count = _poller.wait (&readiness, 1, channel_poll_interval);
            }
            catch (...) {
                break;
            }
            if (_stop->load (std::memory_order_acquire) || ready_count != 1 || readiness.slot != 1
                || (static_cast<short> (readiness.revents)
                    & static_cast<short> (zlink::poll_event_flag_t::pollin))
                     == 0) {
                continue;
            }
            // Permit before receive (Application job queue §3); runtime connection
            // changes keep applying while the supply is pending (hot path I1).
            auto permit = _supply.take (
              *_application_jobs, channel_poll_interval, {},
              zlink::framework::runtime::application_job_queue_t::origin_t::remote,
              zlink::framework::runtime::application_job_queue_t::source_kind_t::unpausable);
            if (!permit)
                continue;
            if (!*permit)
                break;
            const int rc =
              _subscriber->subscribe (_received_message, zlink::recv_flags_t::dontwait);
            if (rc == static_cast<int> (zlink::recv_result_t::no_data)) {
                continue;
            }
            if (rc != static_cast<int> (zlink::recv_result_t::ok)) {
                continue;
            }
            dispatch_async (std::move (_received_message), std::move (**permit));
        }
    }

    void stop ()
    {
        runtime_failure_collector_t failures;
        if (_handler_executor)
            failures.capture ([&] { _handler_executor->drain (); });
        failures.capture ([&] { _poller.close (); });
        if (_subscriber)
            failures.capture ([&] {
                _subscriber->close ();
                _subscriber.reset ();
            });
        failures.rethrow_if_failed ();
    }

  private:
    void dispatch_async (zlink::topic_message_t message, application_job_queue_t::permit_t permit)
    {
        const auto received_at = std::chrono::system_clock::now ();
        auto application_job =
          std::make_shared<application_job_queue_t::permit_t> (std::move (permit));
        application_job->mark_queued (sum_part_bytes (message.parts ()));
        if (_application_jobs)
            _application_jobs->publish_pressure ();
        auto parts = zlink::framework::runtime::messaging::message_parts_t (
          detail::backend::copy_binding_messages (message.parts ()));
        auto shared_parts =
          std::make_shared<zlink::framework::runtime::messaging::message_parts_t> (
            std::move (parts));
        auto work = [this, shared_parts, application_job = std::move (application_job),
                     received_at] () mutable {
            if (_handler_executor->application_expired ())
                return;
            _runtime.runtime_failures ()->capture ([&] {
                auto scope = detail::service_scope_t::create (
                  *_services, detail::service_scope_kind_t::handler_invocation);
                auto pending = _dispatcher.dispatch_server_message_in_handler (
                  _channel_name, std::move (*shared_parts), *_services, *_serializers, *_handlers,
                  [job = std::move (application_job)] { job->release_for_handler_entry (); },
                  std::move (scope), _handler_executor.get (),
                  [this] (const result_t<messaging::message_parts_t> &result,
                          const messaging::message_parts_t &parts) {
                      if (!result)
                          report_dispatch_failure (_runtime, _channel_name, parts,
                                                   result.exception ());
                  },
                  received_at);
            });
        };
        (void) _handler_executor->try_submit_internal (std::move (work));
    }

    void apply_runtime_connections ()
    {
        if (_bundle == nullptr || _subscriber == nullptr) {
            return;
        }
        std::set<std::string> desired;
        for (const auto &endpoint : _bundle->list_manual_connections ()) {
            desired.insert (endpoint);
            if (_connected.insert (endpoint).second) {
                _subscriber->connect (endpoint);
            }
        }
        for (auto it = _connected.begin (); it != _connected.end ();) {
            if (desired.find (*it) != desired.end ()) {
                ++it;
                continue;
            }
            try {
                _subscriber->disconnect (*it);
            }
            catch (...) {
            }
            it = _connected.erase (it);
        }
    }

    detail::channel_runtime_t _runtime;
    detail::channel_packet_dispatcher_t _dispatcher;
    std::string _channel_name;
    detail::channel_runtime_bundle_t *_bundle;
    channel_capability_snapshot_t _capability;
    service_provider_t *_services;
    serializer_registry_t *_serializers;
    const handler_registry_t *_handlers;
    std::atomic_bool *_stop;
    std::shared_ptr<application_job_queue_t> _application_jobs;
    application_job_queue_t::supply_request_t _supply;
    std::shared_ptr<zlink::context_t> _context;
    std::unique_ptr<zlink::sub_socket_t> _subscriber;
    zlink::topic_message_t _received_message;
    zlink::poller_t _poller;
    std::set<std::string> _connected;
    std::unique_ptr<offload_executor_t> _handler_executor;
};

channel_host_service_t::channel_host_service_t (
  std::shared_ptr<runtime_failure_collector_t> failures,
  message_bus_t bus,
  std::vector<channel_snapshot_t> channels,
  handler_registry_t &handlers,
  serializer_registry_t &serializers,
  std::map<std::string, std::string> advertise_hosts,
  std::shared_ptr<application_job_queue_t> application_jobs,
  std::shared_ptr<listener_status_registry_t> listener_statuses,
  std::shared_ptr<client_server::server_owner_registry_t> server_owners) :
    hosted_service_lifecycle_t (std::move (failures)),
    _bus (std::move (bus)),
    _channels (std::move (channels)),
    _handlers (&handlers),
    _serializers (&serializers),
    _core_context (detail::channel_runtime_t::from (_bus).core_context ()),
    _application_jobs (
      application_jobs
        ? std::move (application_jobs)
        : std::make_shared<application_job_queue_t> (application_job_queue_configuration_t{
            application_job_queue_profile_t::balanced, std::nullopt, 1,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ())})),
    _server_owners (server_owners
                      ? std::move (server_owners)
                      : std::make_shared<client_server::server_owner_registry_t> (
                          _bus, false, std::move (advertise_hosts), std::move (listener_statuses)))
{
}

channel_host_service_t::~channel_host_service_t () = default;

task_t<void> channel_host_service_t::start (service_provider_t &services)
{
    _services = &services;
    auto manager = detail::channel_runtime_manager_t::from (_bus);
    _stop.store (false, std::memory_order_release);
    try {
        for (const auto &channel : _channels) {
            if (_server_owners->path_for (channel)
                != client_server::server_owner_registry_t::path_t::manual)
                continue;
            auto loop = std::make_unique<server_loop_t> (
              _bus, channel, services, *_serializers, *_handlers, _stop, _application_jobs,
              _server_owners, server_loop_t::make_handler_executor (_core_context.get ()));
            auto *raw = loop.get ();
            _loops.push_back (std::move (loop));
            raw->start ();
        }
        for (const auto &channel : _channels) {
            if (!channel.subscriber.enabled || channel.subscriber.discovery
                || (!channel.subscriber.discovery
                    && channel.subscriber.connect_endpoints.empty ())) {
                continue;
            }
            auto &bundle = manager.get_or_create_subscriber_bundle (channel.name);
            auto loop = std::make_unique<subscriber_loop_t> (
              _bus, channel.name, bundle, channel.subscriber, services, *_serializers, *_handlers,
              _stop, _core_context, _application_jobs);
            auto *raw = loop.get ();
            _subscriber_loops.push_back (std::move (loop));
            _threads.emplace_back ([raw] { raw->run (); });
        }
    }
    catch (...) {
        // A partial start leaves joinable loop threads; stop joins them before the
        // failure leaves this service.
        stop ();
        throw;
    }
    detail::channel_runtime_t::from (_bus).bind_server_options_changed ([this] {
        for (const auto &loop : _loops)
            loop->signal_activity ();
    });
    return task_t<void> (result_t<void>::success ());
}

void channel_host_service_t::seal_application_dispatch () noexcept
{
    for (const auto &loop : _loops)
        _runtime_failures->capture ([&] { loop->seal_application_dispatch (); });
}

bool channel_host_service_t::publish_descriptor_state (framework_runtime_state_t state) noexcept
{
    if (state != framework_runtime_state_t::draining)
        return true;
    bool published = true;
    for (const auto &loop : _loops)
        published = _runtime_failures->capture ([&] { loop->publish_draining (); }) && published;
    return published;
}

bool channel_host_service_t::wait_for_accepted_callbacks_until (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    return std::all_of (_loops.begin (), _loops.end (), [&] (const auto &loop) {
        bool settled = false;
        return _runtime_failures->capture ([&] {
            settled = loop->wait_for_accepted_callbacks_until (deadline);
        }) && settled;
    });
}

void channel_host_service_t::cancel_execution_waits () noexcept
{
    for (auto &loop : _loops)
        loop->expire_application ();
    for (auto &loop : _subscriber_loops)
        loop->expire_application ();
}

std::string channel_host_service_t::running_application ()
{
    std::string record;
    for (auto &loop : _loops)
        record += loop->running_application ();
    for (auto &loop : _subscriber_loops)
        record += loop->running_application ();
    return record;
}

void channel_host_service_t::wait_for_application_return () noexcept
{
    for (const auto &loop : _loops)
        _runtime_failures->capture ([&] { loop->wait_for_application_return (); });
    for (const auto &loop : _subscriber_loops)
        _runtime_failures->capture ([&] { loop->wait_for_application_return (); });
}

void channel_host_service_t::request_stop () noexcept
{
    _stop.store (true, std::memory_order_release);
    for (const auto &loop : _loops) {
        _runtime_failures->capture ([&] { loop->finish_replies (); });
        loop->signal_activity ();
    }
    if (_application_jobs)
        _application_jobs->stop ();
}

void channel_host_service_t::stop () noexcept
{
    request_stop ();
    _runtime_failures->capture (
      [&] { detail::channel_runtime_t::from (_bus).bind_server_options_changed ({}); });
    for (auto &thread : _threads)
        if (thread.joinable ())
            _runtime_failures->capture ([&] { thread.join (); });
    std::erase_if (_threads, [] (auto &thread) { return !thread.joinable (); });
    std::erase_if (
      _loops, [&] (auto &loop) { return _runtime_failures->capture ([&] { loop->stop (); }); });
    std::erase_if (_subscriber_loops, [&] (auto &loop) {
        return _runtime_failures->capture ([&] { loop->stop (); });
    });
    _services = nullptr;
}

} // namespace zlink::framework::runtime
