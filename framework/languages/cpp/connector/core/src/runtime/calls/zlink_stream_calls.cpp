/* SPDX-License-Identifier: Apache-2.0 */

#include "runtime/connector_runtime.hpp"

#include <zlink/framework/detail/binary_text_codec.hpp>

#include "runtime/protocol/admission_queue_codec.hpp"
#include "runtime/protocol/compression/lz4_compression_codec.hpp"
#include "runtime/protocol/framing.hpp"
#include "runtime/protocol/framing/frame_codec.hpp"
#include "runtime/protocol/header_codec.hpp"
#include "runtime/protocol/metadata_codec.hpp"
#include "runtime/transport/stream_connection.hpp"
#ifdef ZLINK_STREAM_CONNECTOR_WITH_QUIC
#include "runtime/transport/quic_connection.hpp"
#endif

#include <nlohmann/json.hpp>
#include <zlink/detail/stream_packet_name.hpp>
#include <zlink/detail/stream_unreliable_header.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <future>
#include <iostream>
#include <charconv>
#include <limits>
#include <mutex>
#include <optional>
#include <random>
#include <sstream>
#include <string_view>
#include <unordered_set>
#include <variant>

namespace zlink::stream_connector::detail
{

namespace
{

using zlink::detail::stream_wire::unreliable_fields_t;

// Process-wide monotonic correlation id for outbound stream packets, mirroring
// the framework channel codec. The sending client generates it; the server only
// echoes it back, so a request and its reply share one id end to end.
constexpr std::size_t transport_read_chunk_size = 8192;

std::string next_correlation_id ()
{
    static std::atomic_uint64_t next{1};
    std::uint64_t value = next.fetch_add (1, std::memory_order_relaxed);
    // Cheap uint->hex (no ostringstream): this runs per outbound packet, so it
    // must stay light even when tracing is off.
    char buffer[sizeof (std::uint64_t) * 2 + 1];
    int index = static_cast<int> (sizeof (buffer));
    buffer[--index] = '\0';
    do {
        buffer[--index] = zlink::framework::detail::lowercase_hex_digits[value & 0xfu];
        value >>= 4u;
    } while (value != 0);
    return std::string (buffer + index);
}

const char *message_kind_name (message_kind_t kind)
{
    switch (kind) {
        case message_kind_t::send:
            return "send";
        case message_kind_t::request:
            return "request";
        case message_kind_t::response:
            return "response";
        case message_kind_t::error:
            return "error";
        case message_kind_t::control:
            return "control";
    }
    return "unknown";
}

/* Trace details are producers so that a disabled trace builds no string. */
template <typename Detail>
void trace_request (const char *stage,
                    std::optional<std::uint64_t> seq,
                    const std::string &name,
                    Detail &&make_detail)
{
    if (!stream_trace_enabled ()) {
        return;
    }
    const std::string detail = std::forward<Detail> (make_detail) ();
    static std::mutex trace_mutex;
    std::lock_guard<std::mutex> lock (trace_mutex);
    std::cerr << "zlink-cpp-stream-trace stage=" << stage << " seq=";
    if (seq) {
        std::cerr << *seq;
    } else {
        std::cerr << "-";
    }
    if (!name.empty ()) {
        std::cerr << " name=" << name;
    }
    if (!detail.empty ()) {
        std::cerr << " " << detail;
    }
    std::cerr << '\n';
}

/* Debug-only stderr trace, opt-in via ZLINK_CPP_STREAM_TRACE. */
template <typename Detail>
void trace_connector_write (const connector_state_t &state, const char *stage, Detail &&make_detail)
{
    if (!stream_trace_enabled ()) {
        return;
    }
    const std::string detail = std::forward<Detail> (make_detail) ();
    static std::mutex trace_mutex;
    std::lock_guard<std::mutex> lock (trace_mutex);
    std::cerr << "zlink-cpp-stream-trace side=client connector=" << state.connector_id
              << " stage=" << stage;
    if (!detail.empty ()) {
        std::cerr << " " << detail;
    }
    std::cerr << '\n';
}

result_t<void> validate_packet_limits (const connector_state_t &state, const packet_t &packet)
{
    if (metadata_codec_t::encoded_size (packet.metadata) > max_metadata_size) {
        return result_t<void>::failure (error_code_t::validation_failed,
                                        "stream connector metadata is too large");
    }
    if (packet.compressed) {
        if (!state.compression_codec) {
            return result_t<void>::failure (error_code_t::compression_failed,
                                            "stream connector compression codec is not configured");
        }
        if (state.options.compression == compression_t::lz4 && !state.lz4_enabled) {
            return result_t<void>::failure (error_code_t::compression_failed,
                                            "LZ4 compression is not enabled");
        }
    }
    return result_t<void>::success ();
}

struct remote_error_t
{
    std::string code;
    std::string message;
};

result_t<remote_error_t> decode_remote_error (const packet_t &packet)
{
    try {
        constexpr char code_field[] = "code";
        constexpr char message_field[] = "message";
        const auto payload = nlohmann::json::parse (packet.payload.begin (), packet.payload.end ());
        if (!payload.is_object () || !payload.contains (code_field)
            || !payload[code_field].is_string () || !payload.contains (message_field)
            || !payload[message_field].is_string ()) {
            return result_t<remote_error_t>::failure (
              error_code_t::frame_decode_failed,
              "Remote error payload must contain string code and message fields.");
        }
        return result_t<remote_error_t>::success (
          {payload[code_field].get<std::string> (), payload[message_field].get<std::string> ()});
    }
    catch (const nlohmann::json::exception &) {
        return result_t<remote_error_t>::failure (error_code_t::frame_decode_failed,
                                                  "Remote error payload must be a JSON object.");
    }
}

constexpr char retry_after_key[] = "$zlink.admission.retryAfterMs";

std::optional<std::chrono::milliseconds> parse_retry_after (std::string_view value)
{
    if (value.empty () || value.front () < '0' || value.front () > '9'
        || (value.front () == '0' && value.size () > 1)) {
        return std::nullopt;
    }
    std::int32_t delay = 0;
    const auto end = value.data () + value.size ();
    const auto parsed = std::from_chars (value.data (), end, delay);
    if (parsed.ptr != end || parsed.ec != std::errc{}) {
        return std::nullopt;
    }
    return std::chrono::milliseconds (delay);
}

using admission_rejection_t = std::variant<std::chrono::milliseconds, queued_admission_t>;

std::variant<error_t, admission_rejection_t> classify_request_error (const packet_t &packet)
{
    auto remote = decode_remote_error (packet);
    if (!remote) {
        return *remote.error ();
    }
    if (remote.value ().code == "unavailable") {
        const auto retry = packet.metadata.values.find (retry_after_key);
        const auto queue = packet.metadata.values.find (admission_required_key);
        if (queue != packet.metadata.values.end ()) {
            if (queue->second == "1" && retry == packet.metadata.values.end ()) {
                return admission_rejection_t{queued_admission_t{}};
            }
            return error_t{error_code_t::frame_decode_failed,
                           "Invalid authentication admission queue metadata."};
        }
        if (retry != packet.metadata.values.end ()) {
            if (const auto delay = parse_retry_after (retry->second)) {
                return admission_rejection_t{*delay};
            }
            return error_t{error_code_t::frame_decode_failed,
                           "Invalid authentication admission retry delay."};
        }
    }
    return error_t{error_code_t::remote_error, std::move (remote.value ().message)};
}

bool has_flag (header_flags_t flags, header_flags_t flag) noexcept
{
    return (static_cast<std::uint8_t> (flags) & static_cast<std::uint8_t> (flag)) != 0;
}

using steady_clock_t = std::chrono::steady_clock;

struct inbound_frame_t
{
    stream_header_t header;
    std::vector<std::uint8_t> payload;
};

result_t<std::optional<dispatch_envelope_t>>
decode_packet (connector_state_t &state,
               const stream_header_t &header,
               std::vector<std::uint8_t> payload_bytes,
               const std::shared_ptr<stream_connection_t> &observed_connection,
               std::optional<std::uint16_t> datagram_generation = std::nullopt)
{
    using decoded_packet_t = result_t<std::optional<dispatch_envelope_t>>;
    auto payload = std::move (payload_bytes);
    std::function<void ()> actor_event;
    const bool compressed = has_flag (header.flags, header_flags_t::payload_compressed);
    if (compressed) {
        if (!state.compression_codec) {
            return decoded_packet_t::failure (
              error_code_t::decompression_failed,
              "stream connector compression codec is not configured");
        }
        if (state.options.compression == compression_t::lz4 && !state.lz4_enabled) {
            return decoded_packet_t::failure (error_code_t::decompression_failed,
                                              "LZ4 compression is not enabled");
        }
        try {
            payload = state.compression_codec->decompress (payload);
        }
        catch (const std::exception &ex) {
            return decoded_packet_t::failure (error_code_t::decompression_failed, ex.what ());
        }
    }
    // Only state application holds the transport lock. The codec above can
    // call the connector surface; close/reconnect may end its observed connection.
    std::lock_guard<std::mutex> lock (state.transport_mutex);
    if (observed_connection
        && (state.connection != observed_connection || state.close_requested.load ()
            || !is_transport_connected (state))) {
        return decoded_packet_t::failure (error_code_t::disconnected,
                                          "stream connection ended during payload decode");
    }
    if (header.kind == message_kind_t::control && header.name == heartbeat_ping_name) {
        /* Server liveness ping (graceful-drain-handoff §7.2): answer with a
     * pong on the next pump pass. Control packets stay out of the
     * application inbound surface. */
        state.heartbeat_pong_due = true;
    } else if (header.kind == message_kind_t::control
               && header.name == session_closing_codec_t::control_name) {
        /* graceful-drain-handoff §7.1: store the close reason before the
     * server closes the connection; malformed controls close as a
     * protocol error. */
        auto closing = session_closing_codec_t::decode (payload);
        if (!closing) {
            return decoded_packet_t::failure (
              closing.error_code ().value_or (error_code_t::frame_decode_failed),
              closing.error ()->message);
        }
        state.pending_close_reason = closing.value ().reason;
    } else if (header.kind == message_kind_t::control
               && header.name == actor_binding_control_codec_t::bound_name) {
        auto bound = actor_binding_control_codec_t::decode_bound (payload);
        if (!bound)
            return decoded_packet_t::failure (bound.error ()->code, bound.error ()->message);
        std::shared_ptr<actor_t> actor;
        std::vector<std::uint64_t> handler_ids;
        {
            std::lock_guard<std::mutex> lock (state.lifecycle_mutex);
            if (std::any_of (
                  state.actors_by_slot.begin (), state.actors_by_slot.end (),
                  [&] (const auto &entry) { return entry.slot == bound.value ().actor_slot; })
                || state.actors_by_id.contains (bound.value ().actor_id)) {
                return decoded_packet_t::failure (error_code_t::frame_decode_failed,
                                                  "Actor bound control is duplicated.");
            }
            actor = actor_access_t::create (state.shared_from_this (), bound.value ().actor_id,
                                            bound.value ().actor_slot);
            state.actors_by_slot.push_back ({bound.value ().actor_slot, actor});
            state.actors_by_id.emplace (bound.value ().actor_id, actor);
            handler_ids = registered_handler_ids_locked (state.actor_bound_handlers);
        }
        actor_event = [connector_state = state.shared_from_this (),
                       handler_ids = std::move (handler_ids), actor] () mutable {
            schedule_actor_delivery (connector_state, &connector_state_t::actor_bound_handlers,
                                     std::move (handler_ids), std::move (actor));
        };
    } else if (header.kind == message_kind_t::control
               && header.name == actor_binding_control_codec_t::unbound_name) {
        auto slot = actor_binding_control_codec_t::decode_unbound (payload);
        if (!slot)
            return decoded_packet_t::failure (slot.error ()->code, slot.error ()->message);
        std::shared_ptr<actor_t> actor;
        std::vector<std::uint64_t> handler_ids;
        {
            std::lock_guard<std::mutex> lock (state.lifecycle_mutex);
            const auto found =
              std::find_if (state.actors_by_slot.begin (), state.actors_by_slot.end (),
                            [&] (const auto &entry) { return entry.slot == slot.value (); });
            if (found == state.actors_by_slot.end ()) {
                return decoded_packet_t::failure (error_code_t::frame_decode_failed,
                                                  "Actor unbound slot is not registered.");
            }
            actor = found->actor;
            actor_access_t::close (actor);
            state.actors_by_id.erase (actor->actor_id ());
            state.actors_by_slot.erase (found);
            handler_ids = registered_handler_ids_locked (state.actor_unbound_handlers);
        }
        actor_event = [connector_state = state.shared_from_this (),
                       handler_ids = std::move (handler_ids), actor] () mutable {
            schedule_actor_delivery (connector_state, &connector_state_t::actor_unbound_handlers,
                                     std::move (handler_ids), std::move (actor));
        };
    } else if (header.kind == message_kind_t::control
               && header.name == actor_binding_control_codec_t::generation_name) {
        auto generation = actor_binding_control_codec_t::decode_generation (payload);
        if (!generation)
            return decoded_packet_t::failure (generation.error ()->code,
                                              generation.error ()->message);
        const auto [slot, value] = generation.value ();
        std::lock_guard<std::mutex> lock (state.lifecycle_mutex);
        const auto found = std::find_if (state.actors_by_slot.begin (), state.actors_by_slot.end (),
                                         [slot] (const auto &entry) { return entry.slot == slot; });
        if (found == state.actors_by_slot.end ())
            return decoded_packet_t::failure (error_code_t::frame_decode_failed,
                                              "Actor generation slot is not registered.");
        found->binding_generation = value;
        return decoded_packet_t::success (std::nullopt);
    } else if (header.kind == message_kind_t::control
               && !header.name.starts_with (
                 zlink::detail::stream_wire::reserved_packet_name_prefix)) {
        return decoded_packet_t::failure (error_code_t::frame_decode_failed,
                                          "Unknown stream control packet.");
    }
    auto received_generation = datagram_generation;
    if (header.unreliable) {
        received_generation = header.unreliable->binding_generation;
    }
    std::optional<std::string> actor_id;
    if (header.actor_slot || received_generation) {
        std::lock_guard<std::mutex> lock (state.lifecycle_mutex);
        const auto end = state.actors_by_slot.end ();
        const auto actor =
          header.actor_slot
            ? std::find_if (state.actors_by_slot.begin (), end,
                            [&] (const auto &entry) { return entry.slot == *header.actor_slot; })
            : end;
        if (received_generation) {
            const bool current = header.actor_slot
                                   ? *received_generation != 0 && actor != end
                                       && actor->binding_generation == *received_generation
                                   : *received_generation == 0;
            if (!current) {
                ++state.stale_unreliable_drops;
                if (datagram_generation) {
                    trace_connector_write (state, "datagram-drop", [] {
                        return std::string ("reason=binding-generation");
                    });
                }
                return decoded_packet_t::success (std::nullopt);
            }
        }
        if (header.actor_slot && actor == end) {
            return decoded_packet_t::failure (error_code_t::frame_decode_failed,
                                              "Packet Actor slot is not registered.");
        }
        if (actor != end)
            actor_id = actor->actor->actor_id ();
    }
    packet_t packet{header.name, header.metadata, header.codec, compressed, std::move (payload)};
    packet.actor_id = std::move (actor_id);
    dispatch_envelope_t envelope{std::move (packet), header.actor_slot};
    envelope.actor_event = std::move (actor_event);
    return decoded_packet_t::success (std::move (envelope));
}

result_t<std::vector<std::uint8_t>>
encode_packet_header (message_kind_t kind,
                      const packet_t &packet,
                      std::optional<std::uint64_t> request_seq,
                      const std::optional<actor_binding_ref_t> &actor_binding,
                      std::string_view correlation_id,
                      std::optional<unreliable_fields_t> unreliable = std::nullopt)
{
    header_flags_t flags = header_flags_t::none;
    if (packet.compressed) {
        flags = flags | header_flags_t::payload_compressed;
    }
    header_codec_t header_codec;
    stream_header_t header_data{kind,        packet.codec, flags,
                                request_seq, packet.name,  packet.metadata};
    if (actor_binding) {
        if (!actor_binding->bound || !actor_binding->bound->load (std::memory_order_acquire)) {
            return result_t<std::vector<std::uint8_t>>::failure (error_code_t::validation_failed,
                                                                 "Actor handle is not bound.");
        }
        header_data.actor_slot = actor_binding->slot;
    }
    header_data.unreliable = unreliable;
    if (kind == message_kind_t::request) {
        /* correlation_id links a request to its terminal reply. */
        header_data.correlation_id = correlation_id;
    }
    header_data.unreliable = unreliable;
    return header_codec.encode (header_data);
}

result_t<std::vector<std::uint8_t>> encode_packet_payload (connector_state_t &state,
                                                           const std::vector<std::uint8_t> &header,
                                                           const std::vector<std::uint8_t> &payload,
                                                           bool compressed)
{
    const std::vector<std::uint8_t> *payload_message = &payload;
    std::optional<std::vector<std::uint8_t>> compressed_payload;
    if (compressed) {
        if (!state.compression_codec) {
            return result_t<std::vector<std::uint8_t>>::failure (
              error_code_t::compression_failed,
              "stream connector compression codec is not configured");
        }
        try {
            compressed_payload = state.compression_codec->compress (payload);
            payload_message = &*compressed_payload;
        }
        catch (const std::exception &ex) {
            return result_t<std::vector<std::uint8_t>>::failure (error_code_t::compression_failed,
                                                                 ex.what ());
        }
    }
    return frame_codec_t::encode (header, *payload_message);
}

/* Builds one outbound frame. Callers must run this with transport_mutex
 * released: LZ4 compression of a large payload takes as long as the payload is
 * big, and the read pump needs that same lock to make progress. It is safe to
 * run unlocked because it reads only state that is fixed at construction
 * (compression_codec), and mutates nothing in connector_state_t. The packet
 * it is handed must be owned by the
 * caller, not borrowed from a container the lock protects. */
result_t<std::vector<std::uint8_t>>
encode_packet_frame (connector_state_t &state,
                     message_kind_t kind,
                     const packet_t &packet,
                     std::optional<std::uint64_t> request_seq,
                     const std::optional<actor_binding_ref_t> &actor_binding = std::nullopt,
                     std::string_view correlation_id = {})
{
    auto header = encode_packet_header (kind, packet, request_seq, actor_binding, correlation_id);
    if (!header) {
        return header;
    }
    return encode_packet_payload (state, header.value (), packet.payload, packet.compressed);
}

/* Name matching only. The predicate half is deliberately absent: it is user
 * code and must not run under transport_mutex. */
bool wait_name_matches (const pending_wait_t &wait, const packet_t &packet)
{
    return wait.packet_name.empty () || wait.packet_name == packet.name;
}

bool is_control_packet (const packet_t &packet)
{
    return packet.name.starts_with (zlink::detail::stream_wire::reserved_packet_name_prefix);
}

void cancel_timer (const std::shared_ptr<boost::asio::steady_timer> &timer)
{
    if (!timer) {
        return;
    }
    try {
        (void) timer->cancel ();
    }
    catch (const boost::system::system_error &) {
    }
}

// Unregistered waits (§7) use a separate runner so blocked callbacks cannot stop transport reads.
void deliver_wait_result (const std::shared_ptr<connector_state_t> &state,
                          pending_wait_t wait,
                          result_t<packet_t> result)
{
    auto callback = std::move (wait.callback);
    if (!callback) {
        return;
    }
    if (wait.deliver_direct) {
        callback (std::move (result));
        return;
    }
    post_wait_callback (
      state, [state, callback = std::move (callback), result = std::move (result)] () mutable {
          callback_scope_t scope (*state);
          invoke_user_callback (*state, "wait callback failed",
                                [&] { callback (std::move (result)); });
      });
}

/* Removes a registered wait under the lock and hands it to the caller. */
std::optional<pending_wait_t> claim_wait (connector_state_t &state, std::uint64_t wait_id)
{
    auto found = state.pending_waits.find (wait_id);
    if (found == state.pending_waits.end ()) {
        return std::nullopt;
    }
    auto wait = std::move (found->second);
    cancel_timer (wait.timeout_timer);
    state.pending_waits.erase (found);
    ++state.pending_waits_version;
    return wait;
}

/* Finds the registered wait that claims this packet and removes it.
 *
 * `lock` must own state.transport_mutex on entry and owns it again on return.
 * A wait predicate is user code: it can call back into the connector surface
 * (send, request, pending_dispatch_count, ...), and every one of those takes
 * transport_mutex. std::mutex is not recursive, so running the predicate under
 * the lock is undefined behaviour and in practice a deadlock. The predicates
 * of the name-matching candidates are therefore copied out, the lock is
 * released for the evaluation, and the decision is revalidated against
 * pending_waits_version afterwards - the shape ZLinkStreamDispatchQueue
 * .addMessage already uses on the Java side. */
std::optional<pending_wait_t> take_matching_wait (connector_state_t &state,
                                                  std::unique_lock<std::mutex> &lock,
                                                  const packet_t &packet)
{
    struct candidate_t
    {
        std::uint64_t wait_id = 0;
        std::function<bool (const packet_t &)> predicate;
    };
    for (;;) {
        const auto observed_version = state.pending_waits_version;
        std::vector<candidate_t> candidates;
        for (const auto &[wait_id, wait] : state.pending_waits) {
            if (!wait_name_matches (wait, packet)) {
                continue;
            }
            if (!wait.predicate) {
                /* Matches without running user code, and it precedes every
         * candidate still unevaluated, so take it under the lock. */
                if (candidates.empty ()) {
                    return claim_wait (state, wait_id);
                }
                candidates.push_back (candidate_t{wait_id, {}});
                continue;
            }
            candidates.push_back (candidate_t{wait_id, wait.predicate});
        }
        if (candidates.empty ()) {
            return std::nullopt;
        }

        lock.unlock ();
        std::optional<std::uint64_t> matched;
        for (const auto &candidate : candidates) {
            if (!candidate.predicate) {
                matched = candidate.wait_id;
                break;
            }
            callback_scope_t scope (state);
            if (candidate.predicate (packet)) {
                matched = candidate.wait_id;
                break;
            }
        }
        lock.lock ();

        if (matched) {
            if (auto wait = claim_wait (state, *matched)) {
                return wait;
            }
            /* The wait was completed or cancelled while the lock was down.
       * Re-read the set and decide again. */
            continue;
        }
        if (state.pending_waits_version != observed_version) {
            continue;
        }
        return std::nullopt;
    }
}

/* Takes the first queued packet a wait accepts, without running the predicate
 * under transport_mutex.
 *
 * `lock` must own state.transport_mutex on entry and owns it again on return.
 * dispatch_queue is moved out wholesale for the evaluation and the packets
 * that were not taken are pushed back to the front, so the queue keeps FIFO
 * order against anything that arrived while the lock was down. */
std::optional<packet_t>
take_matching_queued_packet (connector_state_t &state,
                             std::unique_lock<std::mutex> &lock,
                             const std::string &packet_name,
                             const std::function<bool (const packet_t &)> &predicate)
{
    const auto name_matches = [&packet_name] (const dispatch_envelope_t &envelope) {
        return packet_name.empty () || envelope.packet.name == packet_name;
    };
    if (!predicate) {
        for (auto iter = state.dispatch_queue.begin (); iter != state.dispatch_queue.end ();
             ++iter) {
            if (name_matches (*iter)) {
                auto packet = std::move (*iter);
                state.dispatch_queue.erase (iter);
                return std::move (packet.packet);
            }
        }
        return std::nullopt;
    }
    if (state.dispatch_queue.empty ()) {
        return std::nullopt;
    }

    const auto observed_generation = state.dispatch_queue_generation;
    std::optional<packet_t> matched;
    std::deque<dispatch_envelope_t> untaken;
    /* The queue reads empty to anyone who looks while the predicate runs, the
   * same way it does while dispatch() delivers a batch. A packet the read pump
   * queues in that window is evaluated in the next round, so the caller
   * registers its wait only when no queued packet is left unevaluated. */
    do {
        std::deque<dispatch_envelope_t> candidates;
        candidates.swap (state.dispatch_queue);
        lock.unlock ();
        for (auto &candidate : candidates) {
            if (!matched && name_matches (candidate)) {
                callback_scope_t scope (state);
                if (predicate (candidate.packet)) {
                    matched = std::move (candidate.packet);
                    continue;
                }
            }
            untaken.push_back (std::move (candidate));
        }
        lock.lock ();

        if (state.dispatch_queue_generation != observed_generation) {
            /* A new connection or a close dropped the queue while the predicate
         * ran. These packets belong to the connection that ended, so they are
         * dropped too (stream-connector §10). */
            return std::nullopt;
        }
    } while (!matched && !state.dispatch_queue.empty ());
    while (!untaken.empty ()) {
        state.dispatch_queue.push_front (std::move (untaken.back ()));
        untaken.pop_back ();
    }
    state.state_changed.notify_all ();
    return matched;
}

std::optional<result_t<inbound_frame_t>> try_take_inbound_frame (
  connector_state_t &state, const std::vector<std::uint8_t> &buffer, std::size_t &consumed)
{
    if (buffer.size () - consumed < frame_codec_t::prefix_size) {
        return std::nullopt;
    }
    const auto header_size =
      static_cast<std::size_t> ((buffer[consumed] << 8) | buffer[consumed + 1]);
    const auto payload_size = (static_cast<std::size_t> (buffer[consumed + 2]) << 24)
                              | (static_cast<std::size_t> (buffer[consumed + 3]) << 16)
                              | (static_cast<std::size_t> (buffer[consumed + 4]) << 8)
                              | static_cast<std::size_t> (buffer[consumed + 5]);
    const auto payload_offset = frame_codec_t::prefix_size + header_size;
    const auto available = buffer.size () - consumed;
    if (available < payload_offset || available - payload_offset < payload_size) {
        return std::nullopt;
    }
    const auto frame_size = payload_offset + payload_size;

    const auto frame_begin = buffer.begin () + static_cast<std::ptrdiff_t> (consumed);
    std::vector<std::uint8_t> header_bytes (frame_begin + frame_codec_t::prefix_size,
                                            frame_begin + frame_codec_t::prefix_size
                                              + static_cast<std::ptrdiff_t> (header_size));
    std::vector<std::uint8_t> payload_bytes (
      frame_begin + static_cast<std::ptrdiff_t> (payload_offset),
      frame_begin + static_cast<std::ptrdiff_t> (frame_size));
    consumed += frame_size;

    header_codec_t header_codec;
    auto decoded = header_codec.decode (header_bytes);
    if (!decoded) {
        return result_t<inbound_frame_t>::failure (decoded.error ()->code,
                                                   decoded.error ()->message);
    }
    state.last_inbound_received = steady_clock_t::now ();
    return result_t<inbound_frame_t>::success (
      inbound_frame_t{std::move (decoded.value ()), std::move (payload_bytes)});
}

void kick_async_write (std::shared_ptr<connector_state_t> state, const char *reason);

request_clock_t::time_point request_now (const connector_state_t &state)
{
    return state.request_timing ? state.request_timing->now () : request_clock_t::now ();
}

request_clock_t::time_point request_time_after (request_clock_t::time_point now,
                                                std::chrono::milliseconds delay)
{
    if (delay <= std::chrono::milliseconds::zero ()) {
        return now;
    }
    const auto maximum = request_clock_t::time_point::max ();
    if (delay > std::chrono::duration_cast<std::chrono::milliseconds> (
          request_clock_t::duration::max ())) {
        return maximum;
    }
    const auto delta = std::chrono::duration_cast<request_clock_t::duration> (delay);
    return now > maximum - delta ? maximum : now + delta;
}

result_t<request_reply_t> request_timeout ()
{
    return result_t<request_reply_t>::failure (error_code_t::request_timeout,
                                               "stream connector request timed out");
}

void cancel_request_alarm (const request_alarm_t &alarm)
{
    if (const auto timer = std::get_if<std::shared_ptr<boost::asio::steady_timer>> (&alarm)) {
        cancel_timer (*timer);
    } else if (const auto cancel = std::get_if<std::function<void ()>> (&alarm);
               cancel && *cancel) {
        (*cancel) ();
    }
}

template <typename Execute>
request_alarm_t schedule_request_alarm_locked (const std::shared_ptr<connector_state_t> &state,
                                               request_clock_t::time_point when,
                                               Execute execute)
{
    auto operation = [weak = std::weak_ptr<connector_state_t> (state),
                      execute = std::move (execute)] {
        if (auto locked = weak.lock ()) {
            execute (locked);
        }
    };
    if (state->request_timing) {
        return state->request_timing->schedule (when, std::move (operation));
    }
    return post_runtime_operation_at (state, when, std::move (operation));
}

bool waiting_in_admission_queue (const pending_request_t &request)
{
    return std::holds_alternative<queued_admission_t> (request.admission_wait);
}

bool is_connection_admission_waiter_locked (const connector_state_t &state,
                                            const pending_request_t &request)
{
    return waiting_in_admission_queue (request) && request.connection.lock () == state.connection;
}

std::uint64_t first_admission_waiter_locked (const connector_state_t &state,
                                             request_clock_t::time_point now)
{
    for (const auto &[id, request] : state.pending_requests) {
        if (is_connection_admission_waiter_locked (state, request) && now < request.deadline) {
            return id;
        }
    }
    return 0;
}

bool matches_admission_registration_locked (const connector_state_t &state, std::uint64_t seq)
{
    return seq != 0 && state.admission_queue && seq == state.admission_queue->registration_seq;
}

void clear_admission_queue_locked (connector_state_t &state)
{
    if (state.admission_queue) {
        cancel_request_alarm (state.admission_queue->silence_alarm);
        state.admission_queue.reset ();
    }
}

void clear_empty_admission_queue_locked (connector_state_t &state)
{
    if (state.admission_queue && first_admission_waiter_locked (state, request_now (state)) == 0) {
        clear_admission_queue_locked (state);
    }
}

void unindex_retry_attempt_locked (connector_state_t &state,
                                   std::uint64_t request_id,
                                   std::uint64_t attempt)
{
    if (attempt != 0 && attempt != request_id) {
        state.request_attempts.erase (attempt);
    }
}

// Caller cancellation takes ownership of the same terminal without delivering a reply.
void complete_pending_request (std::shared_ptr<connector_state_t> state,
                               std::uint64_t request_id,
                               std::optional<result_t<request_reply_t>> result,
                               std::optional<std::uint64_t> expected_attempt = {})
{
    std::function<void (result_t<request_reply_t>)> callback;
    std::shared_ptr<std::vector<std::uint64_t>> reply_hook_ids;
    std::string packet_name;
    bool deliver_direct = false;
    bool succeeded = false;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        auto found = state->pending_requests.find (request_id);
        if (found == state->pending_requests.end ()
            || (expected_attempt && found->second.attempt_seq != *expected_attempt)) {
            trace_request ("pending-complete-missing", request_id, {},
                           [] { return std::string (); });
            return;
        }
        auto &request = found->second;
        if (expected_attempt && request.first_rejection
            && request_now (*state) >= request.deadline) {
            result = request_timeout ();
        }
        succeeded = result && static_cast<bool> (*result);
        request.complete_fallback_authentication (succeeded, expected_attempt);
        packet_name = std::move (request.packet.name);
        callback = std::move (request.callback);
        reply_hook_ids = std::move (request.reply_hook_ids);
        deliver_direct = request.deliver_direct;
        const auto write_id = request.write_id;
        const bool was_queued = waiting_in_admission_queue (request);
        cancel_request_alarm (request.timeout_alarm);
        unindex_retry_attempt_locked (*state, request_id, request.attempt_seq);
        state->pending_requests.erase (found);
        if (was_queued) {
            clear_empty_admission_queue_locked (*state);
        }
        if (!succeeded) {
            std::erase_if (state->write_queue, [write_id] (const pending_write_t &write) {
                return write.write_id == write_id;
            });
            state->state_changed.notify_all ();
        }
    }
    if (!succeeded) {
        kick_async_write (state, "request-terminal");
    }
    if (!result) {
        return;
    }
    const auto error_code = succeeded ? error_code_t{} : result->error ()->code;
    trace_request ("pending-complete", request_id, packet_name, [&] {
        return std::string (succeeded ? "result=success"
                                      : "result=failure error="
                                          + std::to_string (static_cast<int> (error_code)));
    });
    if (reply_hook_ids) {
        *reply_hook_ids = capture_reply_hook_ids (state);
    }
    if (deliver_direct) {
        if (callback) {
            callback (std::move (*result));
        }
        return;
    }
    schedule_delivery (state,
                       [callback = std::move (callback), result = std::move (*result)] () mutable {
                           if (callback) {
                               callback (std::move (result));
                           }
                       });
}

void on_request_timer (const std::shared_ptr<connector_state_t> &state, std::uint64_t request_id);

void arm_request_timer_locked (const std::shared_ptr<connector_state_t> &state,
                               std::uint64_t request_id,
                               pending_request_t &request)
{
    cancel_request_alarm (request.timeout_alarm);
    const auto retry = std::get_if<request_clock_t::time_point> (&request.admission_wait);
    const auto next = retry ? std::min (request.deadline, *retry) : request.deadline;
    request.timeout_alarm = schedule_request_alarm_locked (
      state, next, [request_id] (const auto &locked) { on_request_timer (locked, request_id); });
}

std::chrono::milliseconds admission_jitter (connector_state_t &state)
{
    if (state.request_timing) {
        return state.request_timing->admission_jitter ();
    }
    thread_local std::mt19937 generator (std::random_device{}());
    return std::chrono::milliseconds (std::uniform_int_distribution<int> (0, 50) (generator));
}

template <typename Handler, typename Invoke>
void schedule_admission_event_locked (
  const std::shared_ptr<connector_state_t> &state,
  std::vector<handler_entry_t<Handler>> connector_state_t::*registry,
  Invoke invoke)
{
    std::vector<std::uint64_t> ids;
    {
        std::lock_guard lock (state->lifecycle_mutex);
        ids = registered_handler_ids_locked (state.get ()->*registry);
    }
    if (!ids.empty ()) {
        schedule_handler_deliveries (state, registry, ids, std::move (invoke));
    }
}

std::uint64_t accept_write_locked (connector_state_t &state, pending_write_t write);

void arm_admission_silence_locked (const std::shared_ptr<connector_state_t> &state,
                                   request_clock_t::time_point now);

std::optional<error_t> enqueue_admission_locked (const std::shared_ptr<connector_state_t> &state,
                                                 std::uint64_t initiator,
                                                 request_clock_t::time_point now)
{
    if (state->next_request_seq == 0) {
        return error_t{error_code_t::send_failed, "stream connector request sequence exhausted"};
    }
    stream_header_t header;
    header.kind = message_kind_t::request;
    header.codec = codec_t::json;
    header.name = admission_enqueue_name;
    header.request_seq = state->next_request_seq;
    header.correlation_id = next_correlation_id ();
    const auto encoded = header_codec_t{}.encode (header, true);
    if (!encoded) {
        return *encoded.error ();
    }
    auto frame = frame_codec_t::encode (encoded.value (), {'{', '}'});
    if (!frame) {
        return *frame.error ();
    }

    auto &queue =
      state->admission_queue ? *state->admission_queue : state->admission_queue.emplace ();
    queue.registration_seq = state->next_request_seq++;
    queue.initiator = initiator;
    pending_write_t write{std::move (frame.value ())};
    write.admission_enqueue_seq = queue.registration_seq;
    (void) accept_write_locked (*state, std::move (write));
    arm_admission_silence_locked (state, now);
    return std::nullopt;
}

void arm_admission_silence_locked (const std::shared_ptr<connector_state_t> &state,
                                   request_clock_t::time_point now)
{
    auto &queue = *state->admission_queue;
    cancel_request_alarm (queue.silence_alarm);
    constexpr auto reregistration_silence = std::chrono::seconds (15);
    const auto due = request_time_after (now, reregistration_silence);
    queue.silence_at = due;
    queue.silence_alarm = schedule_request_alarm_locked (
      state, due, [due, connection = std::weak_ptr (state->connection)] (const auto &locked) {
          std::unique_lock lock (locked->transport_mutex);
          if (locked->connection != connection.lock () || locked->close_requested.load ()
              || locked->read_state == read_state_t::ending || !locked->admission_queue
              || locked->admission_queue->silence_at != due) {
              return;
          }
          const auto now = request_now (*locked);
          const auto initiator = first_admission_waiter_locked (*locked, now);
          if (initiator == 0) {
              clear_admission_queue_locked (*locked);
              return;
          }
          const auto failure = enqueue_admission_locked (locked, initiator, now);
          if (failure) {
              locked->pending_requests.at (initiator).admission_wait = std::monostate{};
              clear_empty_admission_queue_locked (*locked);
          }
          lock.unlock ();
          if (failure) {
              complete_pending_request (
                locked, initiator,
                result_t<request_reply_t>::failure (failure->code, failure->message), 0);
          } else {
              kick_async_write (locked, "admission-reregister");
          }
      });
}

std::optional<error_t> begin_admission_wait_locked (const std::shared_ptr<connector_state_t> &state,
                                                    std::uint64_t request_id,
                                                    pending_request_t &request,
                                                    request_clock_t::time_point received_at,
                                                    const admission_rejection_t &rejection,
                                                    bool &write_accepted)
{
    unindex_retry_attempt_locked (*state, request_id, request.attempt_seq);
    request.attempt_seq = 0;
    if (!request.first_rejection) {
        request.first_rejection = received_at;
        request.deadline =
          std::min (request.deadline, request_time_after (received_at, request.max_admission_wait));
    }
    if (const auto delay = std::get_if<std::chrono::milliseconds> (&rejection)) {
        request.admission_wait =
          request_time_after (received_at, *delay + admission_jitter (*state));
        admission_waiting_context_t context{
          request.packet.name,
          request.actor_binding ? std::optional (request.actor_binding->actor_id) : std::nullopt,
          *delay};
        schedule_admission_event_locked (
          state, &connector_state_t::admission_waiting_handlers,
          [context = std::move (context)] (const auto &handler) { handler (context); });
        return std::nullopt;
    }
    request.packet.metadata.values.erase (admission_ticket_name);
    request.admission_wait = queued_admission_t{};
    if (state->admission_queue) {
        return std::nullopt;
    }
    auto failure = enqueue_admission_locked (state, request_id, received_at);
    if (!failure) {
        write_accepted = true;
        schedule_admission_event_locked (state, &connector_state_t::admission_queued_handlers,
                                         [] (const auto &handler) { handler (); });
    }
    return failure;
}

void apply_admission_update_locked (const std::shared_ptr<connector_state_t> &state,
                                    const admission_update_t &update,
                                    bool pushed,
                                    request_clock_t::time_point received_at,
                                    std::vector<std::uint64_t> &waiting_requests)
{
    if (const auto position = std::get_if<admission_position_t> (&update)) {
        if (pushed) {
            arm_admission_silence_locked (state, received_at);
        }
        schedule_admission_event_locked (state, &connector_state_t::admission_position_handlers,
                                         [position = *position] (const auto &handler) {
                                             handler (position.position, position.estimated_wait);
                                         });
        return;
    }
    clear_admission_queue_locked (*state);
    const auto &ticket = std::get<std::string> (update);
    for (auto &[id, request] : state->pending_requests) {
        if (is_connection_admission_waiter_locked (*state, request)) {
            request.packet.metadata.values.insert_or_assign (admission_ticket_name, ticket);
            request.admission_wait = received_at;
            waiting_requests.push_back (id);
        }
    }
}

void schedule_request_pump (std::shared_ptr<connector_state_t> state);

/* Selects the handlers and consumes one packet in the same dispatch step.
 * A packet with no recipient remains available to a later handler or wait. */
std::optional<selected_packet_t> take_dispatchable_locked (connector_state_t &state,
                                                           std::uint64_t through_arrival,
                                                           std::uint64_t after_arrival = 0)
{
    for (auto it = state.dispatch_queue.begin (); it != state.dispatch_queue.end (); ++it) {
        if (it->arrival <= after_arrival) {
            continue;
        }
        if (it->arrival > through_arrival) {
            break;
        }
        auto handlers = select_packet_handlers (state, *it);
        if (handlers.empty ()) {
            continue;
        }
        selected_packet_t selected{std::move (*it), std::move (handlers)};
        state.dispatch_queue.erase (it);
        return selected;
    }
    return std::nullopt;
}

/* stream-connector §7·§10: the read pump decides where a received packet goes,
 * in arrival order and in both dispatch modes. A registered wait that accepts
 * it takes it first; its result is delivered by deliver_wait_result. Otherwise
 * the handlers registered for its name decide, each time a dispatch step looks
 * at it: on arrival in Immediate, at each pump in Manual, and in Immediate
 * again when a handler for its name is registered. With a handler the packet
 * goes to it; without one it stays in the receive queue until a handler or a
 * wait surface takes it. */
void route_inbound_packet (std::shared_ptr<connector_state_t> state, dispatch_envelope_t envelope)
{
    if (is_control_packet (envelope.packet)) {
        return;
    }
    std::optional<pending_wait_t> wait;
    {
        std::unique_lock<std::mutex> lock (state->transport_mutex);
        wait = take_matching_wait (*state, lock, envelope.packet);
        /* stream-connector §10: counted in the step that hands the packet to
     * its consumer, so a count never runs ahead of an observable packet. */
        count_received_locked (*state, envelope.packet);
        if (!wait) {
            enqueue_received_message (*state, std::move (envelope));
        }
    }
    if (wait) {
        deliver_wait_result (state, std::move (*wait),
                             result_t<packet_t>::success (std::move (envelope.packet)));
        return;
    }
    deliver_queued_to_handlers (state);
}

void enqueue_async_write (std::shared_ptr<connector_state_t> state,
                          std::vector<std::uint8_t> frame);

std::chrono::milliseconds heartbeat_maintenance_delay (const heartbeat_options_t &options)
{
    const auto interval = std::max (options.interval, std::chrono::milliseconds (1));
    const auto timeout = std::max (options.timeout, std::chrono::milliseconds (1));
    return std::min (interval, timeout);
}

void schedule_heartbeat_maintenance (const std::shared_ptr<connector_state_t> &state,
                                     std::uint64_t generation);

void run_heartbeat_maintenance (std::shared_ptr<connector_state_t> state, std::uint64_t generation)
{
    std::vector<std::uint8_t> heartbeat_frame;
    std::optional<error_t> timeout_error;
    std::shared_ptr<stream_connection_t> timed_out_connection;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (generation != state->heartbeat_generation || state->close_requested.load ()
            || !is_transport_connected (*state)) {
            return;
        }
        const auto now = steady_clock_t::now ();
        const auto heartbeat_timed_out =
          now - state->last_inbound_received >= state->options.heartbeat.timeout;
        if (heartbeat_timed_out) {
            timed_out_connection = state->connection;
            timeout_error =
              error_t{error_code_t::disconnected, "stream connector heartbeat timed out"};
        } else if (now - state->last_heartbeat_sent >= state->options.heartbeat.interval) {
            packet_t heartbeat;
            heartbeat.name = heartbeat_ping_name;
            heartbeat.codec = codec_t::raw;
            heartbeat.payload.clear ();
            auto encoded =
              encode_packet_frame (*state, message_kind_t::control, heartbeat, std::nullopt);
            if (encoded) {
                heartbeat_frame = std::move (encoded.value ());
                state->last_heartbeat_sent = now;
            }
        }
    }
    if (timed_out_connection) {
        if (connection_ended (state, *timeout_error, timed_out_connection)) {
            schedule_reconnect (state);
        }
        return;
    }
    if (!heartbeat_frame.empty ()) {
        enqueue_async_write (state, std::move (heartbeat_frame));
    }
    schedule_heartbeat_maintenance (state, generation);
}

void schedule_heartbeat_maintenance (const std::shared_ptr<connector_state_t> &state,
                                     std::uint64_t generation)
{
    auto timer = post_runtime_operation_after (
      state, heartbeat_maintenance_delay (state->options.heartbeat),
      [state, generation] { run_heartbeat_maintenance (state, generation); });
    std::lock_guard<std::mutex> lock (state->transport_mutex);
    if (generation != state->heartbeat_generation || state->close_requested.load ()
        || !is_transport_connected (*state)) {
        cancel_timer (timer);
        return;
    }
    state->heartbeat_timer = std::move (timer);
}

/* 수신 콜백(io 스레드) 문맥에서 due pong을 write pump에 싣는다. 이 문맥에서는
 * 동기 write를 쓰면 안 된다. in-flight async_write와 같은 소켓에서 바이트가
 * 섞이고, 상대가 읽지 않으면 io 스레드 자체가 blocking write에 갇힌다. */
void queue_due_pong (const std::shared_ptr<connector_state_t> &state)
{
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (!state->heartbeat_pong_due || !is_transport_connected (*state)) {
            return;
        }
        /* Claimed here so a second pass does not encode the same pong twice;
     * restored below if the encode fails, so the next pass retries. */
        state->heartbeat_pong_due = false;
    }
    packet_t pong;
    pong.name = heartbeat_pong_name;
    pong.codec = codec_t::raw;
    pong.payload.clear ();
    auto encoded = encode_packet_frame (*state, message_kind_t::control, pong, std::nullopt);
    if (!encoded) {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        state->heartbeat_pong_due = true;
        return;
    }
    enqueue_async_write (state, std::move (encoded.value ()));
}

void process_inbound_buffer (std::shared_ptr<connector_state_t> state,
                             boost::system::error_code read_error,
                             std::vector<std::uint8_t> bytes,
                             const std::shared_ptr<stream_connection_t> &observed_connection,
                             std::optional<std::uint16_t> datagram_generation)
{
    const auto received_at = request_now (*state);
    std::optional<error_t> transport_error;
    std::optional<close_reason_t> transport_close_reason;
    struct matched_completion_t
    {
        std::uint64_t request_id;
        std::uint64_t attempt;
        result_t<request_reply_t> result;
    };
    std::vector<matched_completion_t> completed_requests;
    std::vector<std::uint64_t> waiting_requests;
    std::vector<dispatch_envelope_t> pushed_packets;
    std::vector<error_t> stream_errors;
    std::unordered_set<std::uint64_t> claimed_replies;
    deferred_delivery_scope_t admission_deliveries (*state);
    bool reschedule = false;
    bool admission_write_accepted = false;
    bool malformed_admission_push = false;
    {
        std::unique_lock<std::mutex> lock (state->transport_mutex);
        // A close can leave the previous connection's completion queued
        // while a reconnect installs a new connection. That stale completion
        // does not touch the new connection's read state or buffer.
        if (state->connection != observed_connection) {
            return;
        }
        // A DATAGRAM is already a complete PACKET and uses its own buffer.
        if (!datagram_generation) {
            state->inbound_buffer.insert (state->inbound_buffer.end (), bytes.begin (),
                                          bytes.end ());
        }
        auto &inbound = datagram_generation ? bytes : state->inbound_buffer;
        state->state_changed.notify_all ();
        if (state->close_requested.load () || !is_transport_connected (*state)) {
            return;
        }
        if (read_error) {
            transport_error = error_t{error_code_t::disconnected, read_error.message ()};
#ifdef ZLINK_STREAM_CONNECTOR_WITH_QUIC
            if (const auto failure = quic_failure (read_error)) {
                transport_close_reason = failure->connected_close_reason;
                transport_error->code = failure->connected_error ();
            }
#endif
            state->read_state = read_state_t::ending;
        }

        // A stream read can report both bytes and EOF. Decode the bytes that
        // arrived before applying the terminal transport error.
        std::size_t consumed = 0;
        while (true) {
            auto frame = try_take_inbound_frame (*state, inbound, consumed);
            if (!frame) {
                break;
            }
            if (!*frame) {
                if (datagram_generation)
                    continue;
                transport_error = error_t{frame->error ()->code,
                                          frame->error () ? frame->error ()->message
                                                          : "stream connector frame decode failed"};
                state->read_state = read_state_t::ending;
                break;
            }
            auto &value = frame->value ();
            const auto &header = value.header;
            if (datagram_generation
                && (header.kind != message_kind_t::send
                    || has_flag (header.flags, header_flags_t::payload_compressed)
                    || header.name.starts_with (
                      zlink::detail::stream_wire::reserved_packet_name_prefix))) {
                continue;
            }
            const auto attempt = header.request_seq.value_or (0);
            const auto push =
              header.kind == message_kind_t::send && !datagram_generation && !header.unreliable
                ? admission_push_kind (header.name)
                : std::nullopt;
            const bool reply =
              header.kind == message_kind_t::response || header.kind == message_kind_t::error;
            const bool enqueue_reply =
              reply && matches_admission_registration_locked (*state, attempt);
            if (push && !state->admission_queue) {
                continue;
            }
            std::uint64_t request_id = 0;
            if (reply && !enqueue_reply) {
                if (const auto first = state->pending_requests.find (attempt);
                    first != state->pending_requests.end ()) {
                    if (first->second.attempt_seq == attempt) {
                        request_id = attempt;
                    }
                } else if (const auto retry = state->request_attempts.find (attempt);
                           retry != state->request_attempts.end ()) {
                    request_id = retry->second;
                }
                if (request_id != 0 && !claimed_replies.insert (attempt).second) {
                    request_id = 0;
                }
            }
            const bool reply_to_pending = request_id != 0;
            if (header.kind == message_kind_t::response && !reply_to_pending && !enqueue_reply) {
                continue;
            }
            // Keep the existing read claim until this batch has been consumed.
            // Request submission cannot start another reader while the codec runs.
            const auto payload_bytes = value.payload.size ();
            lock.unlock ();
            auto packet = decode_packet (*state, header, std::move (value.payload),
                                         observed_connection, datagram_generation);
            std::optional<admission_update_t> admission_update;
            if (packet && packet.value ()
                && (push || (enqueue_reply && header.kind == message_kind_t::response))) {
                admission_update = decode_admission_update (
                  packet.value ()->packet.payload, push.value_or (admission_update_kind_t::either));
            }
            lock.lock ();
            if (state->connection != observed_connection || state->close_requested.load ()
                || !is_transport_connected (*state)) {
                return;
            }
            // §9: only DecompressionFailed is packet-local. All other decode
            // failures end the connection, including a decompressed size violation.
            if (!packet && packet.error ()->code != error_code_t::decompression_failed) {
                transport_error = *packet.error ();
                state->read_state = read_state_t::ending;
                break;
            }
            if (packet && !packet.value ())
                continue;
            trace_connector_write (*state, "read-dispatch", [&] {
                return std::string (
                  "seq="
                  + (header.request_seq ? std::to_string (*header.request_seq) : std::string ("-"))
                  + " name=" + header.name + " kind=" + message_kind_name (header.kind)
                  + " payloadBytes=" + std::to_string (payload_bytes));
            });
            if (push || enqueue_reply) {
                if (!state->admission_queue
                    || (enqueue_reply && !matches_admission_registration_locked (*state, attempt))
                    || first_admission_waiter_locked (*state, received_at) == 0) {
                    continue;
                }
                std::uint64_t initiator = 0;
                if (enqueue_reply) {
                    initiator = state->admission_queue->initiator;
                    state->admission_queue->registration_seq = 0;
                }
                if (admission_update) {
                    apply_admission_update_locked (state, *admission_update, push.has_value (),
                                                   received_at, waiting_requests);
                } else {
                    error_t failure{error_code_t::frame_decode_failed,
                                    "Invalid authentication admission update."};
                    if (push) {
                        transport_error = std::move (failure);
                        state->read_state = read_state_t::ending;
                        malformed_admission_push = true;
                        break;
                    }
                    if (packet && header.kind == message_kind_t::error) {
                        auto remote = decode_remote_error (packet.value ()->packet);
                        if (remote) {
                            failure = {error_code_t::remote_error,
                                       std::move (remote.value ().message)};
                        }
                    }
                    if (auto request = state->pending_requests.find (initiator);
                        request != state->pending_requests.end ()
                        && waiting_in_admission_queue (request->second)) {
                        request->second.admission_wait = std::monostate{};
                        clear_empty_admission_queue_locked (*state);
                        completed_requests.emplace_back (
                          initiator, 0,
                          result_t<request_reply_t>::failure (failure.code,
                                                              std::move (failure.message)));
                    }
                }
                continue;
            }
            /* §5.2: pending request 매칭은 request_seq가 정본이다. packet name은 대조
       * 조건이 아니므로 이름이 달라도 응답을 버리지 않는다. */
            if (!packet) {
                /* §9 DecompressionFailed: only this packet fails - the pending
         * request it answers, or the error handler for any other packet
         * (a Response that answers nothing is dropped, §5.2). */
                if (reply_to_pending) {
                    completed_requests.emplace_back (
                      request_id, attempt,
                      result_t<request_reply_t>::failure (packet.error ()->code,
                                                          packet.error ()->message));
                } else if (header.kind != message_kind_t::response) {
                    stream_errors.push_back (*packet.error ());
                }
            } else if (reply_to_pending) {
                if (header.kind == message_kind_t::response) {
                    completed_requests.emplace_back (
                      request_id, attempt,
                      result_t<request_reply_t>::success (
                        request_reply_t{std::move (packet.value ()->packet)}));
                } else {
                    auto decision = classify_request_error (packet.value ()->packet);
                    if (auto *error = std::get_if<error_t> (&decision)) {
                        completed_requests.emplace_back (
                          request_id, attempt,
                          result_t<request_reply_t>::failure (error->code,
                                                              std::move (error->message)));
                    } else {
                        const auto found = state->pending_requests.find (request_id);
                        if (found != state->pending_requests.end ()
                            && found->second.attempt_seq == attempt) {
                            if (received_at >= found->second.deadline) {
                                completed_requests.emplace_back (request_id, attempt,
                                                                 request_timeout ());
                            } else {
                                auto failure = begin_admission_wait_locked (
                                  state, request_id, found->second, received_at,
                                  std::get<admission_rejection_t> (decision),
                                  admission_write_accepted);
                                if (failure) {
                                    completed_requests.emplace_back (
                                      request_id, 0,
                                      result_t<request_reply_t>::failure (
                                        failure->code, std::move (failure->message)));
                                } else {
                                    waiting_requests.push_back (request_id);
                                }
                            }
                        }
                    }
                }
            } else if (header.kind == message_kind_t::error) {
                auto remote_error = decode_remote_error (packet.value ()->packet);
                stream_errors.push_back (
                  remote_error
                    ? error_t{error_code_t::remote_error, std::move (remote_error.value ().message)}
                    : *remote_error.error ());
            } else if (header.kind != message_kind_t::response) {
                pushed_packets.push_back (std::move (*packet.value ()));
            }
        }
        if (!datagram_generation) {
            inbound.erase (inbound.begin (),
                           inbound.begin () + static_cast<std::ptrdiff_t> (consumed));
        }
        reschedule =
          is_transport_connected (*state) && !state->close_requested.load () && !transport_error;
        if (!reschedule) {
            trace_connector_write (*state, "read-pump-stop", [&] {
                return std::string (
                  std::string ("connected=") + (is_transport_connected (*state) ? "true" : "false")
                  + " close=" + (state->close_requested.load () ? "true" : "false")
                  + " transport_error=" + (transport_error ? "true" : "false"));
            });
        }
    }

    /* graceful-drain-handoff §7.2: server liveness ping의 pong을 application이
   * dispatch()를 부를 때까지 미룰 수 없다. 동기 request가 응답을 기다리는
   * 동안에는 dispatch()가 돌지 않으므로, pong을 그 경로에만 두면 응답이
   * heartbeat timeout보다 오래 걸리는 정상 요청에서도 서버가 세션을 heartbeat
   * timeout으로 끊는다. 수신 프레임을 처리한 직후 바로 답한다. */
    queue_due_pong (state);
    admission_deliveries.deliver ();
    if (reschedule && !waiting_requests.empty ()) {
        std::lock_guard lock (state->transport_mutex);
        if (state->connection == observed_connection && !state->close_requested.load ()) {
            for (const auto request_id : waiting_requests) {
                if (auto found = state->pending_requests.find (request_id);
                    found != state->pending_requests.end ()) {
                    arm_request_timer_locked (state, request_id, found->second);
                }
            }
        }
    }
    if (reschedule && admission_write_accepted) {
        kick_async_write (state, "admission-enqueue");
    }

    for (auto &error : stream_errors) {
        publish_error (*state, std::move (error));
    }
    for (auto &packet : pushed_packets) {
        if (packet.actor_event) {
            packet.actor_event ();
            continue;
        }
        route_inbound_packet (state, std::move (packet));
    }
    for (auto &[request_id, attempt, result] : completed_requests) {
        complete_pending_request (state, request_id, std::move (result), attempt);
    }
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (state->connection != observed_connection) {
            return;
        }
        if (!transport_error) {
            state->read_state = read_state_t::idle;
        }
    }
    if (transport_error) {
        // The state transition must precede socket cancellation. The
        // cancellation completion can otherwise overwrite the original
        // protocol or transport error with Operation canceled.
        if (connection_ended (state, *transport_error, observed_connection,
                              malformed_admission_push, transport_close_reason)) {
            schedule_reconnect (state);
        }
    } else if (reschedule) {
        schedule_request_pump (state);
    }
}

void schedule_request_pump (std::shared_ptr<connector_state_t> state)
{
    std::shared_ptr<stream_connection_t> connection;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (state->read_state != read_state_t::idle || state->close_requested.load ()
            || !is_transport_connected (*state)) {
            trace_connector_write (*state, "read-start-skip", [&] {
                return std::string (
                  std::string ("in_progress=")
                  + (state->read_state != read_state_t::idle ? "true" : "false")
                  + " close=" + (state->close_requested.load () ? "true" : "false")
                  + " connected=" + (is_transport_connected (*state) ? "true" : "false"));
            });
            return;
        }
        state->read_state = read_state_t::receiving;
        connection = state->connection;
    }
    trace_connector_write (*state, "read-start", [] { return std::string (); });
    auto complete = [state, connection] (boost::system::error_code error,
                                         std::vector<std::uint8_t> bytes,
                                         std::optional<std::uint16_t> generation) {
        trace_connector_write (*state, "read-completion", [&] {
            return std::string (error ? "result=failure error=" + error.message ()
                                      : "result=success bytes=" + std::to_string (bytes.size ()));
        });
        callback_scope_t scope (*state, callback_scope_t::kind_t::receive);
        process_inbound_buffer (state, error, std::move (bytes), connection, generation);
    };
    connection->async_read_packet (transport_read_chunk_size, std::move (complete));
}

void start_next_async_write (std::shared_ptr<connector_state_t> state);
void kick_async_write (std::shared_ptr<connector_state_t> state, const char *reason);

/* §5.2: an accepted operation takes the next place in the connection's write
 * order. The frames are written one at a time in that order, so an operation
 * beyond the first 4,096 waits behind the ones accepted before it without a
 * second queue: which place counts as "in the queue" and which as "waiting for
 * a place" changes nothing a caller can observe. */
std::uint64_t accept_write_locked (connector_state_t &state, pending_write_t write)
{
    write.write_id = state.next_write_id++;
    const auto write_id = write.write_id;
    state.write_queue.push_back (std::move (write));
    return write_id;
}

std::uint64_t reserve_write_locked (connector_state_t &state,
                                    std::function<void (result_t<void>)> callback,
                                    std::uint64_t retry_request_id = 0,
                                    std::uint64_t fallback_request_id = 0)
{
    return accept_write_locked (
      state, pending_write_t{
               {}, std::move (callback), 0, false, retry_request_id, 0, fallback_request_id});
}

void finish_reserved_write (std::shared_ptr<connector_state_t> state,
                            std::uint64_t write_id,
                            result_t<std::vector<std::uint8_t>> encoded)
{
    std::function<void (result_t<void>)> callback;
    std::optional<error_t> failure;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        auto &queue = state->write_queue;
        const auto write =
          std::find_if (queue.begin (), queue.end (), [write_id] (const pending_write_t &entry) {
              return entry.write_id == write_id;
          });
        found = write != queue.end ();
        if (found && encoded) {
            write->frame = std::move (encoded.value ());
            write->ready = true;
        } else if (found) {
            callback = std::move (write->callback);
            failure = *encoded.error ();
            queue.erase (write);
            state->state_changed.notify_all ();
        }
    }
    if (callback) {
        callback (result_t<void>::failure (failure->code, failure->message));
    }
    if (found) {
        kick_async_write (std::move (state), "reserved");
    }
}

void kick_async_write (std::shared_ptr<connector_state_t> state, const char *reason)
{
    trace_connector_write (*state, "write-kick", [&] { return std::string ("reason=") + reason; });
    auto executor = state->write_strand;
    auto work_state = std::move (state);
    boost::asio::post (executor, [state = std::move (work_state), reason] () mutable {
        trace_connector_write (*state, "write-kick-dispatch",
                               [&] { return std::string ("reason=") + reason; });
        start_next_async_write (std::move (state));
    });
}

void enqueue_async_write (std::shared_ptr<connector_state_t> state, std::vector<std::uint8_t> frame)
{
    const auto frame_size = frame.size ();
    std::size_t queued = 0;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        /* A control frame is accepted like Send and Request: only on a
     * connected transport. connection_ended fails every write accepted on
     * the connection it ends, so no write outlives its connection. */
        if (!is_transport_connected (*state)) {
            trace_connector_write (*state, "write-dropped", [&] {
                return std::string ("bytes=" + std::to_string (frame_size) + " connected=false");
            });
            return;
        }
        (void) accept_write_locked (*state, pending_write_t{std::move (frame)});
        queued = state->write_queue.size ();
    }
    trace_connector_write (*state, "write-queued", [&] {
        return std::string ("bytes=" + std::to_string (frame_size)
                            + " write_queue=" + std::to_string (queued));
    });
    kick_async_write (std::move (state), "queued");
}

void finish_async_write (std::shared_ptr<connector_state_t> state,
                         std::uint64_t write_id,
                         std::shared_ptr<stream_connection_t> expected_connection,
                         result_t<void> result)
{
    std::function<void (result_t<void>)> callback;
    std::optional<error_t> write_failure;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (!state->active_write || state->active_write->write_id != write_id) {
            // close(), a transport error, or heartbeat timeout already
            // completed this write. A late Asio completion is intentionally
            // ignored and cannot consume the next queued write.
            return;
        }
        if (expected_connection && state->connection != expected_connection) {
            result = result_t<void>::failure (error_code_t::disconnected,
                                              "stream connector connection was replaced");
        }
        if (!result && result.error ()->code == error_code_t::send_failed) {
            write_failure = *result.error ();
        }
        callback = std::move (state->active_write->callback);
        state->active_write.reset ();
        state->state_changed.notify_all ();
    }
    if (callback) {
        callback (std::move (result));
    }
    /* The failed write has its own SendFailed result. Ending the connection
   * next fails every other operation as Disconnected (spec 32 §9). */
    if (write_failure && expected_connection
        && connection_ended (state, *write_failure, expected_connection)) {
        schedule_reconnect (state);
    }
    kick_async_write (std::move (state), "completion");
}

void start_next_async_write (std::shared_ptr<connector_state_t> state)
{
    std::shared_ptr<stream_connection_t> connection;
    std::vector<std::uint8_t> frame;
    std::uint64_t write_id = 0;
    std::optional<result_t<void>> immediate_failure;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        /* stream-connector §7: once close is requested no write starts; the close
     * work fails the writes still queued without writing them. */
        const bool reliable_ready =
          !state->write_queue.empty () && state->write_queue.front ().ready;
        const bool unreliable_ready = !state->unreliable_writes.empty ();
        if (state->active_write || (!reliable_ready && !unreliable_ready)
            || state->read_state == read_state_t::ending
            || state->close_requested.load (std::memory_order_acquire)) {
            trace_connector_write (*state, "write-start-skip", [&] {
                return std::string (
                  "in_progress=" + std::string (state->active_write ? "true" : "false")
                  + " write_queue=" + std::to_string (state->write_queue.size ()));
            });
            return;
        }
        // Both queues share one active write. Give the other queue the next turn.
        const bool take_unreliable =
          unreliable_ready && (state->prefer_unreliable_write || !reliable_ready);
        if (take_unreliable) {
            auto &queue = state->unreliable_writes;
            auto next = queue.lower_bound (state->next_unreliable_channel);
            if (next == queue.end ())
                next = queue.begin ();
            state->next_unreliable_channel = static_cast<std::uint8_t> (next->first + 1);
            state->active_write =
              pending_write_t{std::move (next->second), {}, state->next_write_id++};
            queue.erase (next);
        } else {
            state->active_write = std::move (state->write_queue.front ());
            state->write_queue.pop_front ();
        }
        state->prefer_unreliable_write = !take_unreliable;
        write_id = state->active_write->write_id;
        if (!is_transport_connected (*state)) {
            immediate_failure = result_t<void>::failure (error_code_t::disconnected,
                                                         "stream connector is not connected");
        } else {
            const auto retry_request_id = state->active_write->retry_request_id;
            if (retry_request_id != 0) {
                const auto request = state->pending_requests.find (retry_request_id);
                if (request == state->pending_requests.end ()
                    || request->second.write_id != write_id
                    || request_now (*state) >= request->second.deadline) {
                    immediate_failure = result_t<void>::failure (
                      error_code_t::request_timeout, "stream connector request timed out");
                }
            }
            const auto registration = state->active_write->admission_enqueue_seq;
            if (registration != 0
                && (!matches_admission_registration_locked (*state, registration)
                    || first_admission_waiter_locked (*state, request_now (*state)) == 0)) {
                immediate_failure = result_t<void>::failure (
                  error_code_t::request_timeout, "stream connector admission registration ended");
            }
            if (!immediate_failure) {
                connection = state->connection;
                if (connection->fallback_authenticated) {
                    const auto request_id = state->active_write->fallback_request_id;
                    if (request_id != 0) {
                        const auto request = state->pending_requests.find (request_id);
                        if (request != state->pending_requests.end ()
                            && request->second.write_id == write_id) {
                            request->second.claim_fallback_authentication (*connection);
                        }
                    }
                }
                frame = std::move (state->active_write->frame);
            }
        }
    }

    if (immediate_failure) {
        trace_connector_write (*state, "write-start", [&] {
            return std::string (
              "result=skipped error="
              + std::to_string (static_cast<int> (immediate_failure->error ()->code)));
        });
        finish_async_write (state, write_id, {}, std::move (*immediate_failure));
        return;
    }

    try {
        const auto frame_size = frame.size ();
        trace_connector_write (*state, "write-start", [&] {
            return std::string ("bytes=" + std::to_string (frame_size));
        });
        connection->async_write (std::move (frame), [state, connection, write_id, frame_size] (
                                                      boost::system::error_code error) mutable {
            auto complete = [state, connection, write_id, frame_size, error] () mutable {
                trace_connector_write (*state, "write-completion", [&] {
                    return std::string (error
                                          ? "result=failure bytes=" + std::to_string (frame_size)
                                              + " error=" + error.message ()
                                          : "result=success bytes=" + std::to_string (frame_size));
                });
                if (error) {
                    // QUIC may reject a write while its terminal receive event
                    // is queued. The read pump owns the native close reason.
                    const auto ended = state->close_requested.load ()
                                       || error
                                            == boost::system::errc::make_error_code (
                                              boost::system::errc::not_connected);
                    finish_async_write (state, write_id, connection,
                                        result_t<void>::failure (ended ? error_code_t::disconnected
                                                                       : error_code_t::send_failed,
                                                                 state->close_requested.load ()
                                                                   ? "stream connector is closed"
                                                                   : error.message ()));
                    return;
                }
                finish_async_write (state, write_id, connection, result_t<void>::success ());
            };
            try {
                boost::asio::post (state->write_strand, std::move (complete));
            }
            catch (const std::exception &exception) {
                finish_async_write (
                  state, write_id, connection,
                  result_t<void>::failure (error_code_t::send_failed, exception.what ()));
            }
        });
    }
    catch (const std::exception &ex) {
        finish_async_write (state, write_id, connection,
                            result_t<void>::failure (error_code_t::send_failed, ex.what ()));
    }
}

} // namespace

/* Immediate invokes queued handlers directly on receipt or late registration. */
void deliver_queued_to_handlers (const std::shared_ptr<connector_state_t> &state)
{
    if (state->options.dispatch_mode != dispatch_mode_t::immediate) {
        return;
    }
    callback_scope_t scope (*state);
    for (;;) {
        std::optional<selected_packet_t> packet;
        {
            std::lock_guard<std::mutex> lock (state->transport_mutex);
            packet = take_dispatchable_locked (*state, std::numeric_limits<std::uint64_t>::max ());
        }
        if (!packet) {
            return;
        }
        dispatch_packet (*state, packet->envelope, packet->handlers);
    }
}

/* An injected packet takes the same route as one the read pump received. */
void deliver_received_packet (connector_state_t &state, packet_t packet)
{
    route_inbound_packet (state.shared_from_this (),
                          dispatch_envelope_t{std::move (packet), std::nullopt});
}

result_t<std::optional<dispatch_envelope_t>>
decode_inbound_packet (connector_state_t &state,
                       const stream_header_t &header,
                       std::vector<std::uint8_t> payload,
                       const std::shared_ptr<stream_connection_t> &observed_connection)
{
    return decode_packet (state, header, std::move (payload), observed_connection);
}

std::vector<pending_wait_t> take_pending_waits_locked (connector_state_t &state)
{
    std::vector<pending_wait_t> waits;
    if (state.pending_waits.empty ()) {
        return waits;
    }
    waits.reserve (state.pending_waits.size ());
    for (auto &[_, wait] : state.pending_waits) {
        cancel_timer (wait.timeout_timer);
        waits.push_back (std::move (wait));
    }
    state.pending_waits.clear ();
    ++state.pending_waits_version;
    return waits;
}

/* stream-connector §10.1.1: the connection a wait observed has ended, so the
 * wait ends now, as disconnected. The release belongs to the ending, not to
 * the next connection: released here, a wait does not hang until its own
 * timeout when no next connection comes (reconnect off, attempts spent) and
 * does not rebind to the next one when it does. The dispatch queue and the
 * receive counts stay; the next established connection rebaselines them
 * (§10). */
connection_operations_t take_connection_operations_locked (connector_state_t &state,
                                                           bool malformed_admission_push)
{
    connection_operations_t operations;
    operations.waits = take_pending_waits_locked (state);
    clear_admission_queue_locked (state);
    for (const auto &[request_seq, request] : state.pending_requests) {
        operations.requests.emplace_back (
          request_seq,
          malformed_admission_push && is_connection_admission_waiter_locked (state, request)
            ? error_code_t::frame_decode_failed
            : error_code_t::disconnected);
    }
    if (state.active_write) {
        if (state.active_write->callback) {
            operations.writes.push_back (std::move (state.active_write->callback));
        }
        state.active_write.reset ();
    }
    for (auto &write : state.write_queue) {
        if (write.callback) {
            operations.writes.push_back (std::move (write.callback));
        }
    }
    state.write_queue.clear ();
    state.unreliable_writes.clear ();
    state.next_unreliable_channel = 0;
    state.prefer_unreliable_write = false;
    state.state_changed.notify_all ();
    return operations;
}

/* stream-connector §9: an operation that fails because its connection ended
 * fails as Disconnected whatever ended the connection; the cause stays in the
 * close reason and reaches the error handler. (The one exception, a write whose
 * own failure ended the connection, is completed as SendFailed by
 * finish_async_write before the connection ends.) */
void fail_connection_operations (const std::shared_ptr<connector_state_t> &state,
                                 connection_operations_t operations,
                                 const std::string &message)
{
    for (auto &callback : operations.writes) {
        callback (result_t<void>::failure (error_code_t::disconnected, message));
    }
    for (const auto &[request_seq, code] : operations.requests) {
        complete_pending_request (state, request_seq,
                                  result_t<request_reply_t>::failure (code, message));
    }
    for (auto &wait : operations.waits) {
        deliver_wait_result (state, std::move (wait),
                             result_t<packet_t>::failure (error_code_t::disconnected, message));
    }
}

bool connection_ended (const std::shared_ptr<connector_state_t> &state,
                       const error_t &error,
                       const std::shared_ptr<stream_connection_t> &observed_connection,
                       bool malformed_admission_push,
                       std::optional<close_reason_t> transport_close_reason)
{
    connection_operations_t operations;
    std::shared_ptr<boost::asio::steady_timer> heartbeat_timer;
    /* The ending is recorded under transport_mutex. The handlers it schedules
     * are user code that can call back into the connector surface, so Immediate
     * runs them after the lock is released, on a connector that is already
     * disconnected (stream-connector §7, §9). */
    deferred_delivery_scope_t deliveries (*state);
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (state->connection != observed_connection) {
            return false;
        }
        operations = take_connection_operations_locked (*state, malformed_admission_push);
        state->connection.reset ();
        close_bound_actors (state);
        publish_error (*state, error);
        change_state (state, connection_state_t::disconnected, error, nullptr,
                      transport_close_reason);
        ++state->heartbeat_generation;
        heartbeat_timer = std::move (state->heartbeat_timer);
    }
    deliveries.deliver ();
    cancel_timer (heartbeat_timer);
    fail_connection_operations (state, std::move (operations), error.message);
    observed_connection->shutdown_and_close_async ([state] (boost::system::error_code close_error) {
        publish_close_error (*state, close_error);
    });
    return true;
}

void start_read_loop (std::shared_ptr<connector_state_t> state)
{
    schedule_request_pump (std::move (state));
}

void start_heartbeat_monitor (std::shared_ptr<connector_state_t> state)
{
    if (!state->options.heartbeat.enabled) {
        return;
    }
    std::uint64_t generation;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (state->heartbeat_timer) {
            cancel_timer (state->heartbeat_timer);
        }
        generation = ++state->heartbeat_generation;
    }
    schedule_heartbeat_maintenance (state, generation);
}

void stop_heartbeat_monitor (std::shared_ptr<connector_state_t> state)
{
    std::shared_ptr<boost::asio::steady_timer> timer;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        ++state->heartbeat_generation;
        timer = std::move (state->heartbeat_timer);
    }
    cancel_timer (timer);
}

void submit_request_async (std::shared_ptr<void> state_handle,
                           packet_t packet,
                           std::chrono::milliseconds timeout,
                           std::function<void (result_t<request_reply_t>)> callback,
                           bool deliver_direct,
                           std::optional<actor_binding_ref_t> actor_binding,
                           std::shared_ptr<std::vector<std::uint64_t>> reply_hook_ids);
namespace
{

result_t<void> send_unreliable (const std::shared_ptr<connector_state_t> &state,
                                const packet_t &packet,
                                std::uint8_t channel,
                                const std::optional<actor_binding_ref_t> &binding)
{
    if (packet.compressed) {
        return result_t<void>::failure (error_code_t::validation_failed,
                                        "Unreliable packet must not be compressed.");
    }
    std::shared_ptr<stream_connection_t> connection;
    std::uint16_t generation = 0;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (state->close_requested.load () || !is_transport_connected (*state)) {
            return result_t<void>::failure (error_code_t::disconnected,
                                            "stream connector is not connected");
        }
        if (auto validation = validate_packet_limits (*state, packet); !validation)
            return validation;
        connection = state->connection;
        if (binding) {
            std::lock_guard<std::mutex> lifecycle (state->lifecycle_mutex);
            const auto actor =
              std::find_if (state->actors_by_slot.begin (), state->actors_by_slot.end (),
                            [&] (const auto &entry) { return entry.slot == binding->slot; });
            if (actor == state->actors_by_slot.end () || actor->binding_generation == 0) {
                return result_t<void>::failure (error_code_t::validation_failed,
                                                "Actor binding generation is not available.");
            }
            generation = actor->binding_generation;
        }
    }
    const auto stream_fields = connection->has_unreliable_datagram_path ()
                                 ? std::nullopt
                                 : std::optional<unreliable_fields_t>{{channel, generation}};
    auto header =
      encode_packet_header (message_kind_t::send, packet, std::nullopt, binding, {}, stream_fields);
    if (!header)
        return result_t<void>::failure (header.error ()->code, header.error ()->message);
    if (stream_fields) {
        constexpr auto max_body = zlink::detail::stream_wire::max_unreliable_body_bytes;
        if (header.value ().size () > max_body
            || packet.payload.size () > max_body - header.value ().size ()) {
            return result_t<void>::failure (error_code_t::validation_failed,
                                            "Unreliable packet exceeds the STREAM body limit.");
        }
        auto frame = frame_codec_t::encode (header.value (), packet.payload);
        if (!frame)
            return result_t<void>::failure (frame.error ()->code, frame.error ()->message);
        bool wake_writer;
        {
            const std::lock_guard lock (state->transport_mutex);
            if (state->connection != connection || state->close_requested.load ()) {
                return result_t<void>::failure (error_code_t::disconnected,
                                                "stream connector connection ended");
            }
            // A write completion already wakes the scheduler while a write is active.
            wake_writer = state->unreliable_writes.empty () && !state->active_write;
            state->unreliable_writes.insert_or_assign (channel, std::move (frame.value ()));
        }
        if (wake_writer)
            kick_async_write (state, "unreliable");
        return result_t<void>::success ();
    }
    auto &body = header.value ();
    const auto header_size = static_cast<std::uint16_t> (body.size ());
    body.insert (body.end (), packet.payload.begin (), packet.payload.end ());
    const auto error = connection->send_unreliable (channel, generation, header_size, body);
    if (!error)
        return result_t<void>::success ();
    if (error == boost::system::errc::message_size
        || error == boost::system::errc::invalid_argument)
        return result_t<void>::failure (error_code_t::validation_failed, error.message ());
    if (error == boost::system::errc::not_connected)
        return result_t<void>::failure (error_code_t::disconnected, error.message ());
    return result_t<void>::failure (error_code_t::send_failed, error.message ());
}

/* The one Send path (stream-connector §5.2, §9): acceptance, validation,
 * encoding and the write each end the operation with one result, handed to
 * `complete` where it is decided. The two public forms differ only in what
 * `complete` does with it. */
void submit_send_with (std::shared_ptr<connector_state_t> state,
                       packet_t packet,
                       std::function<void (result_t<void>)> complete,
                       std::optional<actor_binding_ref_t> actor_binding,
                       std::optional<std::uint8_t> unreliable_channel = std::nullopt)
{
    if (unreliable_channel) {
        complete (send_unreliable (state, packet, *unreliable_channel, actor_binding));
        return;
    }
    auto outbound = std::make_shared<packet_t> (std::move (packet));
    std::optional<result_t<void>> immediate_result;
    std::uint64_t write_id = 0;
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        if (state->close_requested.load ()) {
            immediate_result =
              result_t<void>::failure (error_code_t::disconnected, "stream connector is closed");
        } else if (!is_transport_connected (*state)) {
            immediate_result = result_t<void>::failure (error_code_t::disconnected,
                                                        "stream connector is not connected");
        } else if (auto validation = validate_packet_limits (*state, *outbound); !validation) {
            immediate_result = validation;
        } else {
            write_id = reserve_write_locked (
              *state, [state, outbound, complete] (result_t<void> result) mutable {
                  trace_request ("send-write-completion", std::nullopt, outbound->name, [&] {
                      return std::string (
                        result ? "result=success"
                               : "result=failure error="
                                   + std::to_string (static_cast<int> (result.error ()->code)));
                  });
                  complete (std::move (result));
              });
        }
    }
    if (immediate_result) {
        complete (std::move (*immediate_result));
        return;
    }
    auto encoded =
      encode_packet_frame (*state, message_kind_t::send, *outbound, std::nullopt, actor_binding);
    trace_request ("send-submit", std::nullopt, outbound->name,
                   [&] { return std::string ("kind=send"); });
    finish_reserved_write (std::move (state), write_id, std::move (encoded));
}

} // namespace

/* cpp stream-connector: the Send without a callback reports its failures as
 * error events. */
void submit_send (std::shared_ptr<connector_state_t> state,
                  packet_t packet,
                  std::optional<actor_binding_ref_t> actor_binding,
                  std::optional<std::uint8_t> unreliable_channel)
{
    auto error_target = state;
    submit_send_with (
      std::move (state), std::move (packet),
      [state = std::move (error_target)] (result_t<void> result) {
          if (!result) {
              publish_error (*state, *result.error ());
          }
      },
      std::move (actor_binding), unreliable_channel);
}

/* The Send with a callback delivers its result like every other callback. */
void submit_send_async (std::shared_ptr<connector_state_t> state,
                        packet_t packet,
                        std::function<void (result_t<void>)> callback,
                        std::optional<actor_binding_ref_t> actor_binding)
{
    auto delivery_target = state;
    submit_send_with (
      std::move (state), std::move (packet),
      [state = std::move (delivery_target),
       callback = std::move (callback)] (result_t<void> result) mutable {
          schedule_delivery (state, [callback, result = std::move (result)] () mutable {
              if (callback) {
                  callback (std::move (result));
              }
          });
      },
      std::move (actor_binding));
}

result_t<request_reply_t> submit_request (std::shared_ptr<void> state_handle,
                                          packet_t packet,
                                          std::chrono::milliseconds timeout)
{
    return submit_request (std::move (state_handle), std::move (packet), timeout, std::nullopt);
}

result_t<request_reply_t> submit_request (std::shared_ptr<void> state_handle,
                                          packet_t packet,
                                          std::chrono::milliseconds timeout,
                                          std::optional<actor_binding_ref_t> actor_binding)
{
    if (state_handle) {
        if (auto validation = callback_scope_t::validate_blocking_request (); !validation) {
            return result_t<request_reply_t>::failure (validation.error ()->code,
                                                       validation.error ()->message);
        }
        request_sending_context_t sending{
          packet.name,
          actor_binding ? std::optional<std::string> (actor_binding->actor_id) : std::nullopt,
          packet.metadata};
        run_request_sending (state_handle, sending);
    }
    auto promise = std::make_shared<std::promise<result_t<request_reply_t>>> ();
    auto future = promise->get_future ();
    submit_request_async (std::move (state_handle), std::move (packet), timeout,
                          [promise] (result_t<request_reply_t> result) mutable {
                              promise->set_value (std::move (result));
                          },
                          /*deliver_direct=*/true, actor_binding, {});
    return future.get ();
}

void submit_request_async (std::shared_ptr<void> state_handle,
                           packet_t packet,
                           std::chrono::milliseconds timeout,
                           std::function<void (result_t<request_reply_t>)> callback,
                           bool deliver_direct,
                           std::optional<actor_binding_ref_t> actor_binding,
                           std::shared_ptr<std::vector<std::uint64_t>> reply_hook_ids)
{
    submit_request_async (std::move (state_handle), std::move (packet), timeout,
                          std::move (callback), deliver_direct, std::move (actor_binding),
                          std::move (reply_hook_ids), nullptr);
}

namespace
{
struct request_submission_t
{
    std::uint64_t seq;
    std::uint64_t write_id;
};

request_submission_t
reserve_request_attempt_locked (const std::shared_ptr<connector_state_t> &state,
                                std::uint64_t request_id,
                                pending_request_t &request)
{
    const auto seq = state->next_request_seq++;
    request.attempt_seq = seq;
    const bool retry = seq != request_id;
    if (retry) {
        state->request_attempts.emplace (seq, request_id);
    }
    request.write_id = reserve_write_locked (
      *state,
      [state, request_id, seq] (result_t<void> written) {
          trace_request ("request-write-completion", seq, {}, [&] {
              return std::string (
                written ? "result=success"
                        : "result=failure error="
                            + std::to_string (static_cast<int> (written.error ()->code)));
          });
          if (!written) {
              complete_pending_request (state, request_id,
                                        result_t<request_reply_t>::failure (
                                          written.error ()->code, written.error ()->message),
                                        seq);
              return;
          }
          schedule_request_pump (state);
      },
      retry ? request_id : 0, request_id);
    return {seq, request.write_id};
}

void on_request_timer (const std::shared_ptr<connector_state_t> &state, std::uint64_t request_id)
{
    std::unique_lock lock (state->transport_mutex);
    const auto found = state->pending_requests.find (request_id);
    if (found == state->pending_requests.end () || state->close_requested.load ()
        || state->read_state == read_state_t::ending || !is_transport_connected (*state)
        || state->connection != found->second.connection.lock ()) {
        return;
    }

    auto &request = found->second;
    const auto now = request_now (*state);
    if (now >= request.deadline) {
        lock.unlock ();
        complete_pending_request (state, request_id, request_timeout ());
        return;
    }
    const auto retry = std::get_if<request_clock_t::time_point> (&request.admission_wait);
    if (!retry || now < *retry) {
        return;
    }
    if (state->next_request_seq == 0) {
        lock.unlock ();
        complete_pending_request (
          state, request_id,
          result_t<request_reply_t>::failure (error_code_t::send_failed,
                                              "stream connector request sequence exhausted"));
        return;
    }

    request.admission_wait = std::monostate{};
    const auto submission = reserve_request_attempt_locked (state, request_id, request);
    arm_request_timer_locked (state, request_id, request);
    trace_request ("submit", submission.seq, request.packet.name,
                   [] { return std::string ("mode=async"); });
    auto header = encode_packet_header (message_kind_t::request, request.packet, submission.seq,
                                        request.actor_binding, request.correlation_id);
    const auto encode_retry = [&] () -> result_t<std::vector<std::uint8_t>> {
        if (!header) {
            return std::move (header);
        }
        if (!request.packet.compressed) {
            return encode_packet_payload (*state, header.value (), request.packet.payload, false);
        }
        // Custom compression runs outside transport_mutex. The request may complete
        // during compression, so keep only the codec input in this scope.
        auto payload = request.packet.payload;
        lock.unlock ();
        schedule_request_pump (state);
        return encode_packet_payload (*state, header.value (), payload, true);
    };
    auto frame = encode_retry ();
    if (lock.owns_lock ()) {
        lock.unlock ();
        schedule_request_pump (state);
    }
    finish_reserved_write (state, submission.write_id, std::move (frame));
}
} // namespace

void submit_request_async (std::shared_ptr<void> state_handle,
                           packet_t packet,
                           std::chrono::milliseconds timeout,
                           std::function<void (result_t<request_reply_t>)> callback,
                           bool deliver_direct,
                           std::optional<actor_binding_ref_t> actor_binding,
                           std::shared_ptr<std::vector<std::uint64_t>> reply_hook_ids,
                           std::function<void ()> *cancel_operation)
{
    if (!state_handle) {
        if (callback) {
            callback (result_t<request_reply_t>::failure (error_code_t::configuration_error,
                                                          "request call has no connector"));
        }
        return;
    }

    auto state = std::static_pointer_cast<connector_state_t> (std::move (state_handle));
    std::uint64_t request_id = 0;
    std::optional<request_submission_t> submission;
    std::optional<result_t<request_reply_t>> immediate_result;
    std::string correlation_id;
    {
        std::unique_lock<std::mutex> lock (state->transport_mutex);
        if (state->close_requested.load ()) {
            immediate_result = result_t<request_reply_t>::failure (error_code_t::disconnected,
                                                                   "stream connector is closed");
        } else if (!is_transport_connected (*state)) {
            immediate_result = result_t<request_reply_t>::failure (
              error_code_t::disconnected, "stream connector is not connected");
        } else if (auto validation = validate_packet_limits (*state, packet); !validation) {
            immediate_result = result_t<request_reply_t>::failure (validation.error ()->code,
                                                                   validation.error ()->message);
        } else if (state->next_request_seq == 0) {
            immediate_result = result_t<request_reply_t>::failure (
              error_code_t::send_failed, "stream connector request sequence exhausted");
        } else {
            request_id = state->next_request_seq;
            auto &request = state->pending_requests.try_emplace (request_id).first->second;
            request.packet = packet;
            request.callback = std::move (callback);
            request.deliver_direct = deliver_direct;
            request.reply_hook_ids = reply_hook_ids;
            if (actor_binding) {
                request.actor_binding.emplace (actor_binding_ref_t{
                  actor_binding->slot, actor_binding->bound, std::move (actor_binding->actor_id)});
            }
            request.connection = state->connection;
            correlation_id = next_correlation_id ();
            request.correlation_id = correlation_id;
            request.deadline = request_time_after (request_now (*state), timeout);
            request.max_admission_wait = state->options.max_admission_wait.value_or (timeout);
            submission = reserve_request_attempt_locked (state, request_id, request);
            arm_request_timer_locked (state, request_id, request);
        }
    }

    if (immediate_result) {
        if (reply_hook_ids) {
            *reply_hook_ids = capture_reply_hook_ids (state);
        }
        if (deliver_direct) {
            if (callback) {
                callback (std::move (*immediate_result));
            }
            return;
        }
        schedule_delivery (state, [callback = std::move (callback),
                                   result = std::move (*immediate_result)] () mutable {
            if (callback) {
                callback (std::move (result));
            }
        });
        return;
    }

    trace_request ("submit", submission->seq, packet.name,
                   [] { return std::string ("mode=async"); });
    schedule_request_pump (state);
    auto encoded = encode_packet_frame (*state, message_kind_t::request, packet, submission->seq,
                                        actor_binding, correlation_id);
    finish_reserved_write (state, submission->write_id, std::move (encoded));
    if (cancel_operation) {
        *cancel_operation = [weak = std::weak_ptr<connector_state_t> (state), request_id] {
            if (auto locked = weak.lock ()) {
                complete_pending_request (std::move (locked), request_id, std::nullopt);
            }
        };
    }
}

result_t<void> dispatch_pending (std::shared_ptr<connector_state_t> state)
{
    const auto through_arrival = state->next_arrival.load () - 1;
    /* The read pump is the only socket reader (stream-connector §5.2): it
     * classifies inbound frames and queues pushes for the Manual pump. */
    callback_scope_t scope (*state);
    for (;;) {
        std::optional<delivery_t> delivery;
        std::optional<selected_packet_t> completed_packet;
        std::function<void (const dispatch_envelope_t &)> handler;
        const dispatch_envelope_t *envelope = nullptr;
        {
            std::lock_guard<std::mutex> transport_lock (state->transport_mutex);
            std::lock_guard<std::mutex> delivery_lock (state->delivery_mutex);
            // Finish the selected packet before comparing the two arrival queues.
            if (!state->dispatch_cursor) {
                const auto limit =
                  state->delivery_queue.empty ()
                    ? through_arrival
                    : std::min (through_arrival, state->delivery_queue.front ().arrival - 1);
                state->dispatch_cursor = take_dispatchable_locked (*state, limit);
            }
            if (state->dispatch_cursor) {
                auto &cursor = *state->dispatch_cursor;
                std::lock_guard<std::mutex> lifecycle_lock (state->lifecycle_mutex);
                const auto found = state->packet_handlers.find (cursor.envelope.packet.name);
                while (cursor.next_handler < cursor.handlers.size ()) {
                    auto &entry = cursor.handlers[cursor.next_handler++];
                    if (found != state->packet_handlers.end ()
                        && std::any_of (
                          found->second.begin (), found->second.end (),
                          [&] (const auto &registered) { return registered.id == entry.id; })) {
                        handler = std::move (entry.handler);
                        ++cursor.active_callbacks;
                        envelope = &cursor.envelope;
                        break;
                    }
                }
                if (cursor.next_handler == cursor.handlers.size ()
                    && cursor.active_callbacks == 0) {
                    completed_packet = std::move (state->dispatch_cursor);
                    state->dispatch_cursor.reset ();
                } else if (!handler) {
                    // Another pump still uses this packet. Return without waiting.
                    break;
                }
            } else if (!state->delivery_queue.empty ()
                       && state->delivery_queue.front ().arrival <= through_arrival) {
                // A lifecycle delivery cannot overtake an earlier dispatchable packet.
                delivery = std::move (state->delivery_queue.front ());
                state->delivery_queue.pop_front ();
            } else {
                break;
            }
        }
        if (handler) {
            // Keep the packet stable when another pump selects its last handler.
            struct cursor_callback_scope_t
            {
                connector_state_t &state;
                ~cursor_callback_scope_t ()
                {
                    std::optional<selected_packet_t> completed;
                    {
                        std::lock_guard<std::mutex> transport_lock (state.transport_mutex);
                        std::lock_guard<std::mutex> delivery_lock (state.delivery_mutex);
                        auto &cursor = *state.dispatch_cursor;
                        if (--cursor.active_callbacks == 0
                            && cursor.next_handler == cursor.handlers.size ()) {
                            completed = std::move (state.dispatch_cursor);
                            state.dispatch_cursor.reset ();
                        }
                    }
                }
            } release{*state};
            invoke_user_callback (*state, "packet callback failed", [&] { handler (*envelope); });
            break;
        }
        if (!delivery || (delivery->callbacks && delivery->callbacks () == 0)) {
            continue;
        }
        if (delivery->run) {
            invoke_user_callback (*state, "connector callback failed", delivery->run);
            break;
        }
    }
    return result_t<void>::success ();
}

namespace
{

/* A connection was established and has ended: an ending leaves its close
 * reason, which is never cleared (stream-connector §6.2). Caller holds
 * transport_mutex; lifecycle_mutex nests under it. */
bool connection_has_ended (connector_state_t &state)
{
    std::lock_guard<std::mutex> lock (state.lifecycle_mutex);
    return state.last_close_reason.has_value ();
}

/* The one wait path (stream-connector §10.1.1). A queued packet the wait
 * accepts completes it at once. After a connection has ended and before the
 * next is established there is no place left to observe, so the wait ends as
 * Disconnected instead of running into its timeout. A wait started before the
 * first connection observes that connection. Otherwise the wait is registered:
 * the read pump completes it with the first packet it accepts, the timeout
 * completes it as timed out, and the end of the connection releases it as
 * Disconnected. */
void start_wait (const std::shared_ptr<connector_state_t> &state,
                 std::string packet_name,
                 std::function<bool (const packet_t &)> predicate,
                 std::chrono::milliseconds timeout,
                 std::function<void (result_t<packet_t>)> callback,
                 bool deliver_direct)
{
    pending_wait_t wait{0,  std::move (packet_name), std::move (predicate), std::move (callback),
                        {}, deliver_direct};
    std::optional<result_t<packet_t>> immediate_result;
    std::uint64_t wait_id = 0;
    {
        std::unique_lock<std::mutex> lock (state->transport_mutex);
        /* The predicate is the caller's own code and runs with transport_mutex
     * released; it may call back into the connector surface. */
        if (zlink::detail::stream_wire::validate_packet_name (wait.packet_name)
            != zlink::detail::stream_wire::packet_name_error_t::none) {
            immediate_result = result_t<packet_t>::failure (error_code_t::validation_failed,
                                                            "Packet name is invalid.");
        } else if (auto matched =
                     take_matching_queued_packet (*state, lock, wait.packet_name, wait.predicate)) {
            immediate_result = result_t<packet_t>::success (std::move (*matched));
        } else if (state->close_requested.load ()) {
            immediate_result = result_t<packet_t>::failure (error_code_t::disconnected,
                                                            "stream connector is closed");
        } else if (!is_transport_connected (*state) && connection_has_ended (*state)) {
            immediate_result = result_t<packet_t>::failure (
              error_code_t::disconnected, state->last_disconnect_error
                                            ? state->last_disconnect_error->message
                                            : "stream connector is not connected");
        } else {
            wait_id = state->next_wait_id++;
            wait.wait_id = wait_id;
            state->pending_waits.emplace (wait_id, std::move (wait));
            ++state->pending_waits_version;
        }
    }

    if (immediate_result) {
        deliver_wait_result (state, std::move (wait), std::move (*immediate_result));
        return;
    }
    start_read_loop (state);

    auto timeout_timer = post_runtime_operation_after (state, timeout, [state, wait_id] {
        std::optional<pending_wait_t> expired;
        {
            std::lock_guard<std::mutex> lock (state->transport_mutex);
            expired = claim_wait (*state, wait_id);
        }
        if (expired) {
            deliver_wait_result (state, std::move (*expired),
                                 result_t<packet_t>::failure (error_code_t::request_timeout,
                                                              "stream connector wait timed out"));
        }
    });
    {
        std::lock_guard<std::mutex> lock (state->transport_mutex);
        auto found = state->pending_waits.find (wait_id);
        if (found != state->pending_waits.end ()) {
            found->second.timeout_timer = timeout_timer;
        } else if (timeout_timer) {
            cancel_timer (timeout_timer);
        }
    }
}

} // namespace

/* The synchronous wait is the asynchronous one with a callback that resolves
 * the promise its caller blocks on - the shape of submit_request. */
result_t<packet_t> wait_for_packet (std::shared_ptr<connector_state_t> state,
                                    std::string packet_name,
                                    std::function<bool (const packet_t &)> predicate,
                                    std::chrono::milliseconds timeout)
{
    auto promise = std::make_shared<std::promise<result_t<packet_t>>> ();
    auto future = promise->get_future ();
    start_wait (
      state, std::move (packet_name), std::move (predicate), timeout,
      [promise] (result_t<packet_t> result) { promise->set_value (std::move (result)); },
      /*deliver_direct=*/true);
    return future.get ();
}

result_t<packet_t> submit_wait (std::shared_ptr<void> state,
                                std::string packet_name,
                                std::function<bool (const packet_t &)> predicate,
                                std::chrono::milliseconds timeout)
{
    if (!state) {
        return result_t<packet_t>::failure (error_code_t::configuration_error,
                                            "wait call has no connector");
    }
    return wait_for_packet (std::static_pointer_cast<connector_state_t> (std::move (state)),
                            std::move (packet_name), std::move (predicate), timeout);
}

void submit_wait_async (std::shared_ptr<void> state_handle,
                        std::string packet_name,
                        std::function<bool (const packet_t &)> predicate,
                        std::chrono::milliseconds timeout,
                        std::function<void (result_t<packet_t>)> callback)
{
    if (!state_handle) {
        if (callback) {
            callback (result_t<packet_t>::failure (error_code_t::configuration_error,
                                                   "wait call has no connector"));
        }
        return;
    }
    start_wait (std::static_pointer_cast<connector_state_t> (state_handle), std::move (packet_name),
                std::move (predicate), timeout, std::move (callback), /*deliver_direct=*/false);
}

} // namespace zlink::stream_connector::detail
