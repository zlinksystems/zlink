/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/messaging/wire_body.hpp"

#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/backend/raw_dealer_port.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/client_server/client_server_reply_queue.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/messaging/envelope_codec.hpp"

#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/framework/contracts/configuration/logging.hpp>
#include <zlink/framework/contracts/errors/error.hpp>
#include <zlink/framework/contracts/channels/channel.hpp>
#include "runtime/foundation/operation_registry.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/receive_batch_budget.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/mesh/service_mailbox.hpp"
#include "runtime/protocol/record_envelope.hpp"
#include "runtime/protocol/service_wire_codec.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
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

std::uint64_t make_lifecycle_generation ();

// Core 31723f7418이 배포되면 지운다.
std::string resolve_connected_monitor_endpoint (const std::set<std::string> &connected_endpoints,
                                                const std::string &normalized_endpoint);

/* ClientServer application records ride the cross-language channel envelope
 * (kind=0x02); a completed request either carries the response body or the
 * error envelope's code/message pair. */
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
    std::unique_ptr<mesh::service_mailbox_record_node_t> node;
    std::shared_ptr<application_job_queue_t::permit_t> permit;
    std::size_t payload_bytes = 0;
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
    std::optional<logger_t<>> diagnostics_logger;
    // Counts the memory of waiting replies. Without it application_jobs does, which also registers
    // the receive flow.
    std::shared_ptr<application_job_queue_t> reply_jobs;
    // Records dropped and replaced replies. It outlives the Server.
    const dispatch_options_t *dispatch_options = nullptr;
    // Wakes the thread that polls transport_poller; by default the timer of the port does.
    std::function<void ()> wake_receiver;
    // Exact local inbound cap for the Server ROUTER socket; unset or 0 leaves Core unlimited.
    // Kept separate from the 32-bit wire descriptor field so values above UINT32_MAX do not wrap.
    std::optional<std::int64_t> max_message_bytes;
    // Start the Server socket fenced (peer weight 0) until Location execution opens.
    bool initial_fenced = false;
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
    bool receive_pollin_differs (bool enabled);
    void set_receive_pollin_enabled (bool enabled);
    void signal_activity () noexcept;
    void observe_monitor_event (const zlink::monitor_event_t &event);
    void set_descriptor_weight (std::uint32_t weight);
    void publish_draining ();
    void set_fenced (bool fenced);
    task_t<void> set_fenced_task (bool fenced);
    task_t<protocol::client_server_server_admission_t>
    revise_descriptor_task (mesh::service_node_state_t state, std::uint32_t weight);
    void close (std::optional<std::chrono::steady_clock::time_point> deadline = std::nullopt);
    std::string endpoint () const;
    std::string bound_endpoint () const;
    protocol::client_server_server_admission_t descriptor () const;
    mesh::service_mailbox_t &mailbox () noexcept;

    std::size_t drain_monitor_events ();
    task_t<std::size_t> drain_monitor_events_task ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    void fail_next_monitor_drain_for_tests ();
#endif
    task_t<client_server_pump_result_t>
    pump_one (std::shared_ptr<application_job_queue_t::permit_t> application_permit = {},
              receive_batch_budget_t *budget = nullptr,
              std::vector<received_application_record_t> *application_records = nullptr,
              const dispatch_options_t *dispatch_options = nullptr);
    task_t<client_server_pump_result_t>
    enqueue_application_records (std::vector<received_application_record_t> &records,
                                 const dispatch_options_t *dispatch_options = nullptr);
    // Shared inbound gate for Manual server_loop_t: enforces kind=0x02,
    // header syntax + reply-route-remains, and wrong-channel drop + per-message error log.
    // Optionally moves the validated ChannelHeader into decoded_header_out so the
    // dispatcher does not parse it a second time.
    bool accept_manual_inbound (zlink::received_t &received,
                                const dispatch_options_t *dispatch_options = nullptr,
                                messaging::envelope_header_t *decoded_header_out = nullptr);
    task_t<bool> reply (const mesh::service_mailbox_record_t &request,
                        const protocol::application_payload_t &payload);
    task_t<bool> reply (const mesh::service_mailbox_record_t &request,
                        zlink::message_t body,
                        std::string content_type);
    task_t<bool> reply (const mesh::service_mailbox_record_t &request,
                        const framework_exception_t &error);
    // Every reply of this Server goes out here, in the order of the calls for one connection. It
    // never waits for room. False when the reply was dropped; the drop is already recorded.
    bool issue_reply (const reply_connection_t &connection,
                      const zlink::reply_token_t &token,
                      zlink::message_t message,
                      const request_header_t &request,
                      const request_receipt_t &receipt);
    // Sends waiting replies again and gives the time of the next call. Nothing when no reply
    // waits. The receiving thread calls it before it polls.
    std::optional<std::chrono::steady_clock::time_point> send_waiting_replies () noexcept;
    // True when every reply went out before the deadline. Drops the rest.
    bool wait_for_replies_until (std::chrono::steady_clock::time_point deadline);
    // Drops the waiting replies and every later one.
    void finish_replies ();

    friend struct client_server_location_runtime_test_access_t;

  private:
    struct validated_inbound_t
    {
        bool accepted = false;
        protocol::record_view_t wire{};
        std::optional<messaging::envelope_header_t> header;
        std::optional<messaging::envelope_header_t> reply_context;
        std::optional<framework_exception_t> error_reply;
    };

    protocol::client_server_server_admission_t
    revise_descriptor_owned (std::optional<mesh::service_node_state_t> state,
                             std::optional<std::uint32_t> weight);
    void apply_effective_router_weight_owned ();
    std::size_t drain_monitor_events_owned ();
    client_server_reply_queue_t::hooks_t reply_hooks ();
    reply_submit_t submit_reply (const reply_connection_t &connection,
                                 const zlink::reply_token_t &token,
                                 zlink::message_t &message,
                                 std::exception_ptr &error);
    bool disconnect_stalled_client (const reply_connection_t &connection) noexcept;
    void report_reply (const messaging::envelope_header_t &request,
                       reply_event_t event,
                       const std::exception_ptr &error) const noexcept;
    std::string
    lookup_peer_remote_addr (const std::optional<zlink::routing_id_t> &sender_rid) const;
    void log_wrong_channel_message (std::string_view message_channel,
                                    const std::optional<zlink::routing_id_t> &sender_rid) noexcept;
    void report_protocol_error (const dispatch_options_t *dispatch_options,
                                bool is_request,
                                bool replied,
                                const std::optional<messaging::envelope_header_t> &context,
                                std::exception_ptr failure) const noexcept;
    void report_rejected_send_drop (const dispatch_options_t *dispatch_options,
                                    const messaging::envelope_header_t &context,
                                    const framework_exception_t &failure) const noexcept;
    validated_inbound_t validate_inbound_record (zlink::received_t &received,
                                                 bool capture_flow,
                                                 const dispatch_options_t *dispatch_options);
    task_t<client_server_pump_result_t> enqueue_application_record (
      detail::backend::raw_received_t received,
      messaging::envelope_header_t envelope,
      std::size_t payload_bytes,
      std::shared_ptr<application_job_queue_t::permit_t> application_permit,
      std::vector<received_application_record_t> *application_records,
      const dispatch_options_t *dispatch_options);

    struct byte_vector_less_t
    {
        using is_transparent = void;
        bool operator() (std::span<const std::uint8_t> left,
                         std::span<const std::uint8_t> right) const noexcept;
    };

    raw_client_server_server_options_t _options;
    std::string _bound_endpoint;

    mutable runtime::state_lane_t _lane;
    std::shared_ptr<std::mutex> _socket_mutex = std::make_shared<std::mutex> ();
    std::shared_ptr<zlink::context_t> _context;
    std::unique_ptr<zlink::router_socket_t> _router;
    application_job_queue_t::receive_flow_registration_t _receive_flow_registration;
    std::unique_ptr<zlink::socket_monitor_t> _monitor;
    zlink::poller_t *_monitor_poller = nullptr;
    // start() sets _port on the lane before any record is received, and close()
    // keeps it: the port decides whether it is closed. A reply reads it off the
    // lane because its record passed through the mailbox mutex after start().
    std::shared_ptr<detail::backend::raw_route_port_t> _port;
    client_server_reply_queue_t _replies;
    // Belongs to the receiving thread. The port arms POLLOUT at construction.
    bool _watching_pollout = true;
    mesh::service_mailbox_t _mailbox;
    struct peer_addr_entry_t
    {
        std::uint64_t connection_id = 0;
        std::string remote_addr;
    };

    // Diagnostic-only peer remote address cache for wrong-channel error logs.
    // Protected by a dedicated short mutex so monitor observation never blocks on _lane.
    mutable std::mutex _peer_addrs_mutex;
    std::map<std::vector<std::uint8_t>, peer_addr_entry_t, byte_vector_less_t> _peer_remote_addrs;
    std::atomic_bool _fenced{false};
    std::atomic_bool _draining{false};
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    std::atomic_bool _fail_next_monitor_drain{false};
#endif
    bool _closed = false;
};

struct raw_client_server_client_options_t
{
    std::string channel_name;
    std::optional<std::vector<std::uint8_t>> client_routing_id;
    std::optional<std::uint64_t> max_message_bytes;
    zlink::poller_t *transport_poller = nullptr;
    std::uintptr_t transport_poller_slot = 0;
    // The socket monitor's own source slot on transport_poller.
    std::uintptr_t transport_monitor_slot = 0;
    std::shared_ptr<runtime_failure_collector_t> runtime_failures;
    std::shared_ptr<std::atomic_size_t> outbound_pending;
};

// One per ClientServer ChannelName (spec 03-client-server-channel.ko.md §3).
// Owns a single Core DEALER socket connected to all deduplicated server endpoints.
// Target selection, waiting, backpressure bypass, weight routing, and reply matching
// belong to Core.
class raw_client_server_client_t
{
  public:
    using transport_turn_t = std::function<task_t<void> (std::function<void ()>)>;
    struct target_observation_t
    {
        std::string endpoint;
        bool ready = false;
        bool connecting = false;
        std::optional<zlink::routing_id_t> server_rid;
        std::optional<int> weight;
    };

    explicit raw_client_server_client_t (raw_client_server_client_options_t options,
                                         std::shared_ptr<zlink::context_t> context = {});
    ~raw_client_server_client_t () noexcept;

    void start ();
    task_t<void> start_task (transport_turn_t transport_turn = {});
    void close ();
    task_t<void> close_task (transport_turn_t transport_turn = {});
    zlink::dealer_socket_t &dealer () const noexcept { return *_dealer; }

    bool connect_endpoint (std::string endpoint);
    task_t<bool> connect_endpoint_task (std::string endpoint);
    bool disconnect_endpoint (std::string endpoint);
    task_t<bool> disconnect_endpoint_task (std::string endpoint, bool automatic_removal = false);
    task_t<std::set<std::string>> connected_endpoints_task () const;

    // Monitoring-only projection from Core monitor events + connection attempts.
    // Never used for send/request routing or submission decisions.
    task_t<std::vector<target_observation_t>> snapshot_targets_task ();
    task_t<std::size_t> drain_monitor_events ();
#ifdef ZLINK_FRAMEWORK_TEST_CREATION_PROBE
    void drop_monitor_events_for_tests ();
#endif
    task_t<client_server_pump_result_t>
    pump_one (const dispatch_options_t *dispatch_options = nullptr);
    task_t<std::size_t> last_pump_bytes_task () const;

    task_t<zlink::submit_result_t> send (const protocol::application_payload_t &payload,
                                         std::map<std::string, std::string> metadata = {});
    task_t<void> send_mapped (std::string_view packet_name,
                              std::string_view content_type,
                              detail::wire_body_t body,
                              const std::map<std::string, std::string> &metadata);
    request_task_t<client_server_request_completion_t>
    request (const protocol::application_payload_t &payload,
             std::chrono::milliseconds timeout,
             std::map<std::string, std::string> metadata = {});
    void request_with_receiver (std::string_view packet_name,
                                std::string_view content_type,
                                detail::wire_body_t body,
                                std::chrono::steady_clock::time_point deadline,
                                const std::map<std::string, std::string> &metadata,
                                detail::request_receiver_t<encoded_payload_t> receiver);

  private:
    struct peer_observation_t
    {
        std::uint64_t connection_id = 0;
        std::uint64_t closed_connection_id = 0;
        std::optional<zlink::routing_id_t> server_rid;
        std::optional<int> weight;
    };

    std::size_t drain_monitor_events_owned ();

    raw_client_server_client_options_t _options;

    mutable runtime::state_lane_t _lane;
    std::shared_ptr<std::mutex> _socket_mutex = std::make_shared<std::mutex> ();
    std::shared_ptr<zlink::context_t> _context;
    std::shared_ptr<zlink::dealer_socket_t> _dealer;
    std::unique_ptr<zlink::socket_monitor_t> _monitor;
    zlink::poller_t *_monitor_poller = nullptr;
    std::shared_ptr<detail::backend::raw_dealer_port_t> _port;
    std::set<std::string> _connected_endpoints;
    std::map<std::string, peer_observation_t> _peer_observations;
    std::size_t _last_pump_bytes = 0;
    bool _closed = false;
};

} // namespace zlink::framework::runtime::client_server
