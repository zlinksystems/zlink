/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/configuration/request_defaults.hpp"
#include "runtime/diagnostics/flow_context.hpp"

#include <nlohmann/json_fwd.hpp>

#include <zlink/framework/contracts/dispatch/execution.hpp>
#include <zlink/framework/contracts/streams/stream.hpp>

#include <atomic>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

namespace zlink::framework
{
enum class message_flow_reason_t;
}

namespace zlink::framework::runtime
{
class offload_executor_t;
}

namespace zlink::framework::detail
{
class stream_allocation_test_access_t;
}

namespace zlink::framework::runtime
{
class session_serial_executor_t;
namespace stateful
{
class stream_session_registry_t;
struct stream_push_diagnostics_t;
}
}

namespace zlink::framework::detail
{
inline constexpr char heartbeat_ping_name[] = "$zlink.heartbeat.ping";
inline constexpr char heartbeat_pong_name[] = "$zlink.heartbeat.pong";


const char *stream_error_code (framework_error_kind_t kind);
zlink::message_t stream_error_payload (std::string code, std::string message);
zlink::message_t stream_error_payload (const result_t<void> &error);

std::string_view stream_content_type (stream_codec_t codec) noexcept;
stream_codec_t stream_codec_from_content_type (std::string_view content_type) noexcept;

class stream_builder_state_t
{
  public:
    explicit stream_builder_state_t (std::string name) : snapshot{.name = std::move (name)} {}

    stream_snapshot_t snapshot;
    std::optional<std::string> advertise_host;
};

class connect_token_verification_t;
class session_connect_tokens_t;
enum class bound_session_stop_reason_t;

class stream_state_t
{
  public:
    using transport_writer_t =
      std::function<task_t<void> (const stream_header_t &,
                                  const zlink::message_t &,
                                  const std::shared_ptr<stream_reply_submission_t> &,
                                  runtime::stateful::stream_push_diagnostics_t *)>;

    std::string session_id;
    std::optional<zlink::routing_id_t> routing_id;
    std::optional<std::string> local_address;
    std::optional<std::string> remote_address;
    std::stop_source closed;
    std::atomic<boundary_error_t> close_reason{boundary_error_t::none};
    void request_close (boundary_error_t reason = boundary_error_t::disconnected) noexcept;
    std::shared_ptr<session_connect_tokens_t> connect_tokens;
    bool udp = false;
    std::function<void ()> count_stale_unreliable;
    task_completion_source_t<void> connection_closed;
    std::stop_token shutdown_cancellation;
    std::atomic<stream_codec_t> application_codec{stream_codec_t::raw};
    std::vector<stream_header_t> written_headers;

    stream_state_t () { connection_closed.complete (result_t<void>::success ()); }
    std::vector<zlink::message_t> written_payloads;
    mutable std::mutex state_mutex;
    mutable std::mutex dispatch_mutex;
    std::shared_ptr<zlink::framework::runtime::session_serial_executor_t> session_serial_executor;
    std::weak_ptr<runtime::stateful::stream_session_registry_t> session_registry;
    std::mutex transport_writer_mutex;
    std::shared_ptr<transport_writer_t> transport_writer;
    serializer_registry_t *serializers = nullptr;
    std::atomic<session_actor_manager_t *> actors{nullptr};
    std::shared_ptr<const stream_compression_codec_t> compression_codec;
};

class stream_reply_submission_t : public std::enable_shared_from_this<stream_reply_submission_t>
{
  public:
    using reply_reservation_t = std::function<std::shared_ptr<void> (std::function<void ()>)>;

    class relay_guard_t
    {
      public:
        relay_guard_t () = default;
        explicit relay_guard_t (std::shared_ptr<stream_reply_submission_t> owner) :
            _owner (std::move (owner))
        {
        }
        relay_guard_t (relay_guard_t &&other) noexcept = default;
        relay_guard_t &operator= (relay_guard_t &&other) noexcept;
        relay_guard_t (const relay_guard_t &) = delete;
        relay_guard_t &operator= (const relay_guard_t &) = delete;
        explicit operator bool () const noexcept { return _owner != nullptr; }
        ~relay_guard_t ();

      private:
        std::shared_ptr<stream_reply_submission_t> _owner;
    };

    stream_reply_submission_t () = default;
    stream_reply_submission_t (std::shared_ptr<void> admission_lease, std::stop_token closed);

    bool try_claim () noexcept { return _submission.try_claim (); }
    bool claimed () const noexcept { return _submission.claimed (); }
    task_t<void> terminal () const { return _terminal.task (); }
    void complete ();
    void reply_reservation (reply_reservation_t reservation);
    relay_guard_t begin_relay ();
    bool reserve_reply (std::function<void ()> on_admission);
    bool admission_limited () const noexcept { return _cancel.has_value (); }
    void complete_at_dispatch_end ()
    {
        if (admission_limited () || !claimed ())
            complete ();
    }

  private:
    void end_relay () noexcept;
    struct cancel_t
    {
        stream_reply_submission_t *owner;
        void operator() () const { owner->complete (); }
    };

    submit_once_t _submission;
    task_completion_source_t<void> _terminal;
    std::optional<std::stop_callback<cancel_t>> _cancel;
    std::mutex _relay_mutex;
    std::size_t _in_flight_relays = 0;
    bool _terminal_completed = false;
    const std::atomic_int *_pending_reply = nullptr;
    std::shared_ptr<void> _reply_slot;
    std::shared_ptr<std::atomic_int> _reply_admission_state;
    std::shared_ptr<std::function<void ()>> _reply_admission_deliver;
    reply_reservation_t _reply_reservation;
};

class stream_runtime_state_t
{
  public:
    std::map<std::string, std::shared_ptr<stream_builder_state_t>> streams;
    std::atomic_uint64_t next_session_id{1};
    dispatch_options_t dispatch;
    serializer_registry_t *serializers = nullptr;
    std::shared_ptr<const stream_compression_codec_t> compression_codec =
      lz4_stream_compression_codec ();
};

class stream_runtime_t
{
  public:
    explicit stream_runtime_t (std::shared_ptr<stream_runtime_state_t> state);

    static stream_runtime_t from (const zlink_builder_t &builder);
    std::vector<stream_snapshot_t> snapshots () const;
    std::map<std::string, std::optional<std::string>> advertise_hosts () const;

    result_t<std::vector<std::uint8_t>> encode_header (const stream_header_t &header,
                                                       bool byte_stream_unreliable = false) const;
    result_t<stream_header_t> decode_header (const std::vector<std::uint8_t> &bytes,
                                             bool *forbidden_datagram_kind = nullptr) const;
    static result_t<stream_header_t> decode_header (std::span<const std::uint8_t> bytes,
                                                    bool capture_flow,
                                                    bool *forbidden_datagram_kind = nullptr);
    std::pair<stream_header_t, zlink::message_t>
    decode_frame (const std::vector<zlink::message_t> &parts) const;
    static std::pair<stream_header_t, zlink::message_t>
    decode_frame (const std::vector<zlink::message_t> &parts, bool capture_flow);
    static result_t<void> validate_frame_representation (std::size_t header_size,
                                                         std::uint64_t payload_size);
    /* The frame prefix is u16 header length and u32 payload length in network order. Only the
     * codec reads or writes it; a caller that needs the split asks for the header length. */
    static constexpr std::size_t frame_prefix_size = 6;
    static std::uint16_t frame_header_length (std::span<const std::uint8_t> frame) noexcept;
    result_t<std::vector<std::uint8_t>> encode_frame (const stream_header_t &header,
                                                      const zlink::message_t &payload,
                                                      bool byte_stream_unreliable = false) const;
    static result_t<zlink::message_t> encode_frame_message (const stream_header_t &header,
                                                            const zlink::message_t &payload);
    static std::pair<stream_header_t, zlink::message_t>
    decode_frame (std::span<const std::uint8_t> bytes, bool capture_flow);
    static std::pair<stream_header_t, std::span<const std::uint8_t>>
    decode_frame_view (std::span<const std::uint8_t> bytes, bool capture_flow);
    static std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)>
    stream_submitter (std::shared_ptr<stream_state_t> state,
                      std::shared_ptr<stream_reply_submission_t> admission_reply = {});
    static task_t<void>
    submit_stream_write (const stream_t &stream,
                         const stream_header_t &header,
                         const zlink::message_t &payload,
                         const std::shared_ptr<stream_reply_submission_t> &admission_reply,
                         runtime::stateful::stream_push_diagnostics_t *push_diagnostics);
    // The awaiting caller owns the optional outcome until the writer settles.
    static task_t<void>
    submit_bound_session_push (const stream_t &stream,
                               stream_header_t header,
                               const zlink::message_t &payload,
                               runtime::stateful::stream_push_diagnostics_t *push_diagnostics);
    static stream_header_t make_terminal_header (stream_message_kind_t kind,
                                                 const stream_header_t &request_header,
                                                 stream_metadata_t admission_metadata = {});
    /* Encodes the versioned session-closing control payload
     * (graceful-drain-handoff §7.1): u8 version=1, u8 reason, u16 diagnostic
     * length (network order, <=512), UTF-8 diagnostic bytes. */
    static std::vector<std::uint8_t> encode_session_closing_payload (stream_close_reason_t reason,
                                                                     std::string_view diagnostic);
    static std::vector<std::uint8_t> encode_actor_bound_payload (std::uint16_t actor_slot,
                                                                 std::string_view actor_id);
    static std::vector<std::uint8_t> encode_actor_unbound_payload (std::uint16_t actor_slot);
    static std::vector<std::uint8_t> encode_actor_generation_payload (std::uint16_t actor_slot,
                                                                      std::uint16_t generation);
    task_t<void> write_admission_packet (stream_t stream,
                                         const char *packet_name,
                                         const nlohmann::json &payload,
                                         const stream_header_t *request = nullptr) const;
    std::stop_token session_closed (const stream_t &stream) const noexcept;
    task_t<void> connection_closed (const stream_t &stream) const;
    void mark_connection_open (stream_t &stream) const;
    void mark_connection_closed (stream_t &stream) const;

    static void propagate_flow (stream_header_t &header);
    static result_t<void> validate_header (const stream_header_t &header);
    static result_t<message_t> decode_compressed_packet (const zlink::message_t &payload,
                                                         const stream_state_t &state,
                                                         stream_codec_t codec);

    stream_t open_session (std::string stream_name,
                           std::stop_token shutdown_cancellation = {},
                           std::shared_ptr<connect_token_verification_t> verification = {}) const;
    void set_session_identity (stream_t &stream,
                               std::optional<zlink::routing_id_t> routing_id,
                               std::optional<std::string> local_address = std::nullopt,
                               std::optional<std::string> remote_address = std::nullopt) const;
    void set_session_addresses (stream_t &stream,
                                std::optional<std::string> local_address,
                                std::optional<std::string> remote_address) const;

    void set_session_codec (stream_t &stream, stream_codec_t codec) const;
    result_t<void> dispatch_connected (packet_stream_session_t &session, stream_t &stream) const;
    result_t<void> dispatch_packet (packet_stream_session_t &session,
                                    stream_t &stream,
                                    const stream_header_t &header,
                                    const zlink::message_t &payload) const;
    result_t<void> dispatch_disconnected (packet_stream_session_t &session, stream_t &stream) const;
    void mark_disconnected (stream_t &stream) const;
    void mark_disconnected (stream_t &stream, bound_session_stop_reason_t reason) const;
    result_t<void> dispatch_error (packet_stream_session_t &session,
                                   stream_t &stream,
                                   const stream_error_t &error) const;
    using async_dispatch_completion_t = std::function<void (const result_t<void> &)>;
    using async_dispatch_started_t = std::function<void ()>;
    using async_dispatch_cancel_t = std::function<bool ()>;
    using actor_binding_replaced_dispatch_t = std::function<task_t<void> (stream_t &, std::string)>;
    result_t<void> dispatch_error_async (packet_stream_session_t &session,
                                         stream_t &stream,
                                         const stream_error_t &error,
                                         async_dispatch_completion_t completion = {}) const;
    result_t<void> dispatch_connected_async (packet_stream_session_t &session,
                                             stream_t &stream,
                                             async_dispatch_completion_t completion = {}) const;
    runtime::flow_context_t::scope_t
    receive_packet (const stream_header_t &header,
                    const std::optional<zlink::routing_id_t> &rid) const;
    // The Core reader has already validated and observed this packet.
    result_t<void> dispatch_packet_async (std::optional<runtime::flow_value_t> flow,
                                          packet_stream_session_t &session,
                                          stream_t &stream,
                                          const stream_header_t &header,
                                          const zlink::message_t &payload,
                                          async_dispatch_completion_t completion,
                                          async_dispatch_started_t started,
                                          async_dispatch_cancel_t cancelled,
                                          std::shared_ptr<void> admission_lease,
                                          std::shared_ptr<void> global_permit,
                                          async_dispatch_started_t ticket_used,
                                          bool authentication) const;
    // Direct dispatch callers supply a constructed header instead of using the Core reader.
    result_t<void> dispatch_packet_async (packet_stream_session_t &session,
                                          stream_t &stream,
                                          const stream_header_t &header,
                                          const zlink::message_t &payload,
                                          async_dispatch_completion_t completion = {},
                                          async_dispatch_started_t started = {},
                                          async_dispatch_cancel_t cancelled = {},
                                          std::shared_ptr<void> admission_lease = {},
                                          std::shared_ptr<void> global_permit = {},
                                          async_dispatch_started_t ticket_used = {},
                                          bool authentication = false) const;
    result_t<void> dispatch_disconnected_async (packet_stream_session_t &session,
                                                stream_t &stream,
                                                async_dispatch_completion_t completion = {}) const;
    result_t<void>
    dispatch_actor_binding_replaced_async (stream_t &stream,
                                           std::string actor_id,
                                           actor_binding_replaced_dispatch_t dispatch,
                                           async_dispatch_completion_t completion = {}) const;
    void drain_async_dispatch (stream_t &stream) const;
    std::string running_application (stream_t &stream) const;
    // Runs a host-owned job in the session lane: the lane starts the next job only after this
    // callback's task settles, so a job that awaits (e.g. the Core route) holds later packets.
    result_t<void> dispatch_infrastructure_async (stream_t &stream,
                                                  std::function<task_t<void> ()> callback,
                                                  async_dispatch_completion_t completion) const;
    void attach_unreliable_receive (stream_t &stream, std::function<void ()> count_stale) const;
    void attach_transport_writer (
      stream_t &stream,
      std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)> writer) const;
    void attach_transport_writer (stream_t &stream,
                                  stream_state_t::transport_writer_t writer) const;

    std::vector<stream_header_t> written_headers (const stream_t &stream) const;
    std::vector<zlink::message_t> written_payloads (const stream_t &stream) const;

  private:
    friend class detail::stream_allocation_test_access_t;
    void send_control_frame (stream_t &stream,
                             const char *name,
                             std::optional<stream_close_reason_t> close_reason = std::nullopt,
                             std::string_view diagnostic = {},
                             std::function<void ()> completed = {}) const noexcept;
    result_t<void> dispatch_application (stream_t &stream,
                                         std::function<task_t<void> ()> callback) const;
    result_t<void> dispatch_application_async (stream_t &stream,
                                               std::function<task_t<void> ()> callback,
                                               async_dispatch_completion_t completion,
                                               async_dispatch_started_t started = {},
                                               async_dispatch_cancel_t cancelled = {}) const;
    result_t<void> dispatch_control_async (stream_t &stream,
                                           std::function<task_t<void> ()> callback,
                                           async_dispatch_completion_t completion) const;
    result_t<void> dispatch_infrastructure (stream_t &stream,
                                            std::function<task_t<void> ()> callback) const;
    result_t<void> dispatch_final (stream_t &stream, std::function<task_t<void> ()> callback) const;
    result_t<void> dispatch_final_async (stream_t &stream,
                                         std::function<task_t<void> ()> callback,
                                         async_dispatch_completion_t completion) const;

  public:
    std::chrono::milliseconds default_request_timeout () const noexcept
    {
        return _default_request_timeout;
    }
    std::chrono::milliseconds disconnect_timeout () const noexcept
    {
        return _default_request_timeout;
    }
    const dispatch_options_t &dispatch_options_ref () const noexcept { return _state->dispatch; }

    /* Sends the versioned session-closing control on an active session
     * (graceful-drain-handoff §7): best effort, bounded by the transport
     * writer; the caller closes the connection afterwards. */
    void send_session_closing (stream_t &stream,
                               stream_close_reason_t reason,
                               std::string_view diagnostic,
                               std::function<void ()> completed = {}) const noexcept;

    /* Server liveness ping (graceful-drain-handoff §7.2): empty control frame
     * on the session's transport writer; the sweep loop owns the cadence. */
    void send_heartbeat_ping (stream_t &stream) const noexcept;
    void send_heartbeat_pong (stream_t &stream) const noexcept;
    void dispatch_control_frame (stream_t &stream,
                                 const stream_header_t &header,
                                 const zlink::message_t &payload) const;

  private:
    std::chrono::milliseconds _default_request_timeout{
      runtime::configuration::default_request_timeout};
    std::shared_ptr<stream_runtime_state_t> _state;
};

// Only hosts own the executor. Standalone tests can configure it repeatedly.
void acquire_stream_dispatch_executor ();
void release_stream_dispatch_executor () noexcept;
void configure_stream_dispatch_executor ();
std::shared_ptr<runtime::offload_executor_t> stream_dispatch_executor_for_batch ();
void shutdown_stream_dispatch_executor () noexcept;

} // namespace zlink::framework::detail
