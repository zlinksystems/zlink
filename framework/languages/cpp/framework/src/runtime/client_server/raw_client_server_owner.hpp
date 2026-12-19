/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/messaging/wire_body.hpp"

#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/framework/contracts/errors/error.hpp>
#include <zlink/framework/contracts/channels/channel.hpp>
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/mesh/service_liveness_registry.hpp"
#include "runtime/mesh/service_mailbox.hpp"
#include "runtime/protocol/service_wire_codec.hpp"

#include <chrono>
#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace zlink::framework::runtime::messaging
{
struct envelope_header_t;
}

namespace zlink
{
class context_t;
class dealer_socket_t;
class poller_t;
class router_socket_t;
class socket_monitor_t;
struct monitor_event_t;
}

namespace zlink::framework::runtime::client_server
{

inline void observe_control_submission (detail::backend::raw_send_submission_t submission,
                                        std::shared_ptr<runtime_failure_collector_t> failures)
{
    const auto report = [failures] (const result_t<zlink::submit_result_t> &terminal) {
        if (!terminal) {
            failures->report (terminal.error () ? std::make_exception_ptr (*terminal.error ())
                                                : std::make_exception_ptr (std::runtime_error (
                                                    "ClientServer control submit failed")));
        } else if (terminal.value () != zlink::submit_result_t::ok) {
            failures->report (std::make_exception_ptr (messaging::map_submit_result_exception (
              terminal.value (), "ClientServer control submit failed")));
        }
    };
    if (submission.state == detail::backend::raw_send_submission_state_t::immediate) {
        report (*submission.immediate_result);
        return;
    }
    auto pending = std::move (submission.pending_completion);
    detail::observe_task_terminal (*pending,
                                   [pending, report] (const auto &terminal) { report (terminal); });
}

std::uint64_t make_lifecycle_generation ();

/* ClientServer application records ride the cross-language JSON channel
 * envelope ([JSON header, payload]); a completed request either carries the
 * response body or the error envelope's code/message pair. */
struct client_server_request_completion_t
{
    foundation::operation_terminal_t terminal = foundation::operation_terminal_t::transport_failed;
    std::optional<std::string> error_code;
    std::optional<std::string> error_message;
    std::string content_type;
    zlink::message_t payload;
};

enum class client_server_pump_result_t
{
    no_data,
    infrastructure,
    application,
    backpressured,
    protocol_error
};

// A received application record and its permit. The permit becomes a queued job only
// when the owner mailbox admits the record (under the mailbox lock, before any claim),
// so admission is the one acceptance point.
struct received_application_record_t
{
    mesh::service_mailbox_record_t record;
    std::shared_ptr<application_job_queue_t::permit_t> permit;
    mesh::service_liveness_registry_t::clock_t::time_point received_at;
    std::uint64_t route_generation = 0;
};

struct received_application_activity_t
{
    zlink::routing_id_t routing_id;
    mesh::service_liveness_registry_t::clock_t::time_point received_at;
    std::uint64_t route_generation;
};

struct raw_client_server_server_options_t
{
    protocol::client_server_server_admission_t descriptor;
    std::optional<std::string> advertise_host;
    zlink::poller_t *transport_poller = nullptr;
    std::uintptr_t transport_poller_slot = 0;
    // The socket monitor's own source slot on transport_poller.
    std::uintptr_t transport_monitor_slot = 0;
    std::shared_ptr<application_job_queue_t> application_jobs;
    std::shared_ptr<runtime_failure_collector_t> runtime_failures;
    std::function<void (const protocol::client_server_server_admission_t &)> publish_descriptor;
};

class raw_client_server_server_t
{
  public:
    explicit raw_client_server_server_t (
      raw_client_server_server_options_t options,
      std::shared_ptr<zlink::context_t> context = {},
      runtime::offload_executor_t *infrastructure_executor = nullptr);
    ~raw_client_server_server_t () noexcept;

    void start (const channel_capability_snapshot_t *manual_options = nullptr);
    zlink::router_socket_t &router () const noexcept { return *_router; }
    zlink::socket_monitor_t &monitor () const noexcept { return *_monitor; }
    std::optional<zlink::poll_event_flag_t> poll (std::chrono::milliseconds timeout,
                                                  bool accept_application_receive = true);
    void signal_activity () noexcept;
    std::optional<client_server_pump_result_t> consume_control (zlink::received_t &received);
    void record_application_activity (const std::vector<received_application_activity_t> &records);
    void observe_monitor_event (const zlink::monitor_event_t &event);
    std::optional<mesh::service_liveness_registry_t::clock_t::time_point>
    advance_liveness (mesh::service_liveness_registry_t::clock_t::time_point now);
    std::optional<mesh::service_liveness_registry_t::clock_t::time_point> next_liveness_activity ();
    void set_descriptor_weight (std::uint32_t weight);
    void publish_draining ();
    task_t<protocol::client_server_server_admission_t>
    revise_descriptor_task (mesh::service_node_state_t state, std::uint32_t weight);
    void close ();
    std::string endpoint () const;
    protocol::client_server_server_admission_t descriptor () const;
    mesh::service_mailbox_t &mailbox () noexcept;

    std::size_t drain_monitor_events (mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<std::size_t>
    drain_monitor_events_task (mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<client_server_pump_result_t>
    pump_one (mesh::service_liveness_registry_t::clock_t::time_point now,
              std::shared_ptr<application_job_queue_t::permit_t> application_permit = {},
              receive_batch_budget_t *budget = nullptr,
              std::vector<received_application_record_t> *application_records = nullptr,
              const dispatch_options_t *dispatch_options = nullptr);
    task_t<client_server_pump_result_t>
    enqueue_application_records (std::vector<received_application_record_t> &records,
                                 const dispatch_options_t *dispatch_options = nullptr);
    task_t<mesh::service_liveness_tick_t>
    tick_liveness (mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<std::optional<mesh::service_liveness_registry_t::clock_t::time_point>>
    next_liveness_activity_task () const;
    task_t<bool> reply (const mesh::service_mailbox_record_t &request,
                        const protocol::application_payload_t &payload);
    task_t<bool> reply (const mesh::service_mailbox_record_t &request,
                        zlink::message_t body,
                        std::string content_type);
    task_t<bool> reply (const mesh::service_mailbox_record_t &request,
                        const framework_exception_t &error);

  private:
    protocol::client_server_server_admission_t
    revise_descriptor_owned (std::optional<mesh::service_node_state_t> state,
                             std::optional<std::uint32_t> weight);
    void send_descriptor_update_owned ();
    void observe_monitor_event_owned (const zlink::monitor_event_t &event);
    mesh::service_liveness_tick_t
    tick_liveness_owned (mesh::service_liveness_registry_t::clock_t::time_point now);
    std::optional<mesh::service_liveness_registry_t::clock_t::time_point>
    next_liveness_activity_owned () const;
    std::size_t
    drain_monitor_events_owned (mesh::service_liveness_registry_t::clock_t::time_point now);
    bool record_application_activity_in_owner (
      std::span<const std::uint8_t> routing_id,
      mesh::service_liveness_registry_t::clock_t::time_point received_at,
      std::uint64_t route_generation);
    client_server_pump_result_t
    process_control_received (const detail::backend::raw_received_t &received,
                              mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<client_server_pump_result_t> enqueue_application_record (
      detail::backend::raw_received_t received,
      messaging::envelope_header_t envelope,
      std::shared_ptr<application_job_queue_t::permit_t> application_permit,
      std::vector<received_application_record_t> *application_records,
      mesh::service_liveness_registry_t::clock_t::time_point received_at,
      const dispatch_options_t *dispatch_options);

    struct byte_vector_less_t
    {
        using is_transparent = void;
        bool operator() (std::span<const std::uint8_t> left,
                         std::span<const std::uint8_t> right) const noexcept;
    };

    raw_client_server_server_options_t _options;

    mutable runtime::state_lane_t _lane;
    std::shared_ptr<std::mutex> _socket_mutex = std::make_shared<std::mutex> ();
    std::shared_ptr<zlink::context_t> _context;
    std::unique_ptr<zlink::router_socket_t> _router;
    application_job_queue_t::receive_flow_registration_t _receive_flow_registration;
    std::unique_ptr<zlink::socket_monitor_t> _monitor;
    zlink::poller_t *_monitor_poller = nullptr;
    //  start() sets _port on the lane before any record is received, and close()
    //  keeps it: the port decides whether it is closed. A reply reads it off the
    //  lane because its record passed through the mailbox mutex after start().
    std::shared_ptr<detail::backend::raw_route_port_t> _port;
    mesh::service_mailbox_t _mailbox;
    mesh::service_liveness_registry_t _liveness;
    // The route id is the stable identity available from the public monitor
    // surface; monitor event values are ready counts or disconnect reasons.
    std::map<std::vector<std::uint8_t>,
             mesh::service_liveness_registry_t::connection_t,
             byte_vector_less_t>
      _connections;
    bool _closed = false;
    bool _descriptor_update_pending = false;
};

struct raw_client_server_client_options_t
{
    std::vector<std::uint8_t> client_routing_id;
    protocol::client_server_client_admission_t admission;
    protocol::client_server_server_admission_t expected_server;
    zlink::poller_t *transport_poller = nullptr;
    std::uintptr_t transport_poller_slot = 0;
    // The socket monitor's own source slot on transport_poller.
    std::uintptr_t transport_monitor_slot = 0;
    std::shared_ptr<runtime_failure_collector_t> runtime_failures;
    // Called after a control reply (admission or liveness probe) is parked. The reply
    // completes outside a pump turn, so the turn owner needs this signal to apply it.
    std::function<void ()> control_reply_parked;
    std::shared_ptr<std::atomic_size_t> outbound_pending;
};

class raw_client_server_client_t
{
  public:
    using transport_turn_t = std::function<task_t<void> (std::function<void ()>)>;
    explicit raw_client_server_client_t (raw_client_server_client_options_t options,
                                         std::shared_ptr<zlink::context_t> context = {});
    ~raw_client_server_client_t () noexcept;

    void start ();
    task_t<void> start_task (transport_turn_t transport_turn = {});
    void close ();
    task_t<void> close_task (transport_turn_t transport_turn = {});
    bool ready () const;
    task_t<bool> ready_task () const;
    struct route_t
    {
        std::optional<mesh::service_node_state_t> admitted_state;
        std::shared_ptr<detail::backend::raw_dealer_port_t> port;
        mesh::service_liveness_registry_t::connection_t admission;

        friend bool operator== (const route_t &, const route_t &) = default;
    };
    struct pump_status_t
    {
        route_t route;
        std::optional<mesh::service_liveness_registry_t::clock_t::time_point> next_activity;
    };
    task_t<pump_status_t> pump_status_task () const;
    struct snapshot_status_t
    {
        bool ready = false;
        bool connecting = false;
        std::optional<zlink::routing_id_t> server_rid;
        mesh::service_node_state_t server_state = mesh::service_node_state_t::preparing;
    };
    task_t<snapshot_status_t> snapshot_status_task () const;
    task_t<std::size_t>
    drain_monitor_events (mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<client_server_pump_result_t>
    pump_one (mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<std::size_t> last_pump_bytes_task () const;
    task_t<mesh::service_liveness_tick_t>
    tick_liveness (mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<zlink::submit_result_t> send (const protocol::application_payload_t &payload,
                                         std::map<std::string, std::string> metadata = {});
    request_task_t<client_server_request_completion_t>
    request (const protocol::application_payload_t &payload,
             std::chrono::milliseconds timeout,
             std::map<std::string, std::string> metadata = {});
    task_t<zlink::submit_result_t> send (const route_t &route,
                                         std::string packet_name,
                                         std::string content_type,
                                         zlink::message_t body,
                                         std::map<std::string, std::string> metadata = {});
    task_t<void> send_mapped (const route_t &route,
                              std::string_view packet_name,
                              std::string_view content_type,
                              detail::wire_body_t body,
                              const std::map<std::string, std::string> &metadata);
    request_task_t<client_server_request_completion_t>
    request (const route_t &route,
             std::string packet_name,
             std::string content_type,
             zlink::message_t body,
             std::chrono::steady_clock::time_point deadline,
             std::map<std::string, std::string> metadata = {});
    void request_with_receiver (const route_t &route,
                                std::string_view packet_name,
                                std::string_view content_type,
                                detail::wire_body_t body,
                                std::chrono::steady_clock::time_point deadline,
                                const std::map<std::string, std::string> &metadata,
                                detail::request_receiver_t<encoded_payload_t> receiver);

  private:
    struct control_reply_state_t;

    task_t<void>
    begin_admission_request (const std::shared_ptr<detail::backend::raw_dealer_port_t> &port);
    task_t<void>
    begin_probe_request (const std::shared_ptr<detail::backend::raw_dealer_port_t> &port,
                         std::uint64_t probe_id);
    task_t<bool>
    apply_pending_control_replies (mesh::service_liveness_registry_t::clock_t::time_point now);
    task_t<client_server_pump_result_t>
    accept_server_admission (protocol::client_server_server_admission_t server,
                             bool update,
                             mesh::service_liveness_registry_t::clock_t::time_point now);

    raw_client_server_client_options_t _options;

    mutable runtime::state_lane_t _lane;
    std::shared_ptr<std::mutex> _socket_mutex = std::make_shared<std::mutex> ();
    std::shared_ptr<zlink::context_t> _context;
    std::shared_ptr<zlink::dealer_socket_t> _dealer;
    std::unique_ptr<zlink::socket_monitor_t> _monitor;
    zlink::poller_t *_monitor_poller = nullptr;
    std::shared_ptr<detail::backend::raw_dealer_port_t> _port;
    std::shared_ptr<control_reply_state_t> _control_replies;
    mesh::service_liveness_registry_t _liveness;
    std::vector<std::uint8_t> _connection_id;
    mesh::service_liveness_registry_t::connection_t _liveness_connection;
    /* Bumped on every physical connection ready/terminate; fences parked
     * control-reply completions from a previous physical pair. */
    std::uint64_t _connection_generation = 0;
    std::size_t _last_pump_bytes = 0;
    bool _ready = false;
    bool _closed = false;
};

} // namespace zlink::framework::runtime::client_server
