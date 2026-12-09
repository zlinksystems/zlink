/* SPDX-License-Identifier: LicenseRef-zlink-License-1.0 */
#pragma once
#include "../common/bench_common.hpp"
#include <zlink/codecs/protobuf.hpp>
#include "ablation_ladder.hpp"
#include "runtime/backend/raw_route_port.hpp"
#include "runtime/dispatch/application_job_queue_capacity.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/channels/channel_reply_writer.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include "runtime/mesh/raw_mesh_node_owner.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include <zlink.hpp>
#include <array>
#include <cstring>

namespace zlink_cpp_bench::ladder
{
struct typed_payload_t
{
    std::vector<std::byte> body;
};
}

template <> struct zlink::json::dto_traits<zlink_cpp_bench::ladder::typed_payload_t>
{
    using payload_t = zlink_cpp_bench::ladder::typed_payload_t;
    static constexpr auto fields = std::tuple{zlink::json::field ("body", &payload_t::body)};
};

namespace zlink_cpp_bench::ladder
{
namespace fw = zlink::framework;
namespace protocol = fw::runtime::protocol;
namespace messaging = fw::runtime::messaging;
using payload_t = zlink::framework::bench::withgrpc::BenchPayload;

inline std::string encode_bench_payload (const payload_t &payload)
{
    std::string encoded;
    if (!payload.SerializeToString (&encoded))
        throw std::runtime_error ("cannot serialize BenchPayload");
    return encoded;
}

inline zlink::message_t message (std::span<const std::uint8_t> bytes)
{
    return zlink::message_t::from (std::as_bytes (bytes));
}
inline zlink::message_t message (std::string_view bytes)
{
    return zlink::message_t::from (std::as_bytes (std::span (bytes)));
}
inline auto protobuf_serializer ()
{
    // This is the exact serializer selected by the Framework protobuf extension.
    return fw::detail::extension_serializer_traits_t<payload_t>::make_serializer ();
}
inline const fw::serializer_t<typed_payload_t> &typed_serializer ()
{
    static const auto codec = fw::serializer_registry_t{}.get<typed_payload_t> ();
    return codec;
}
inline typed_payload_t decode_typed (const messaging::envelope_header_t &header,
                                     std::span<const std::byte> body)
{
    const auto &codec = typed_serializer ();
    if (header.message_name != "BenchTypedPayload" || header.content_type != codec.content_type ())
        throw std::runtime_error ("invalid typed JSON envelope");
    return codec.deserialize (fw::detail::encoded_payload_from_raw (body));
}
inline fw::runtime::mesh::service_node_descriptor_t descriptor (
  const zlink::routing_id_t &rid, std::string endpoint)
{
    return {"bench", rid.to_bytes (), 1, 1, std::move (endpoint), {{"bench", 100}},
            fw::runtime::mesh::service_node_state_t::serving};
}
inline void control (zlink::router_socket_t &socket, const zlink::routing_id_t &rid,
                     const std::vector<std::uint8_t> &bytes)
{
    auto part = message (bytes);
    socket.send (rid).message (part).submit ();
}

// Service wire headers (L3 and the canonical peers) start with the "ZM" magic.
// L0/L1 carry the legacy JSON header and L2 a protobuf envelope header.
inline bool has_service_wire_magic (const zlink::message_t &part)
{
    const auto *magic = reinterpret_cast<const char *> (part.data ());
    return part.size () >= 2 && magic[0] == 'Z' && magic[1] == 'M';
}

// A binding-only peer speaks the real admission/liveness protocol outside the
// measured data path. No mesh owner/operation/handler is constructed here.
inline bool handle_control (zlink::router_socket_t &socket, zlink::received_t &received,
                            const fw::runtime::mesh::service_node_descriptor_t &local,
                            std::atomic<bool> *admitted = nullptr)
{
    if (received.parts ().empty () || !has_service_wire_magic (received.parts ()[0]))
        return false;
    const auto kind = protocol::decode_header (protocol::message_bytes (received.parts ()[0])).kind;
    if (kind == protocol::command::hello || kind == protocol::command::admit) {
        (void) protocol::decode_route_mesh_admission (
          protocol::message_bytes (received.parts ()[0]), kind, received.routing_id ()->to_bytes ());
        if (kind == protocol::command::hello)
            control (socket, *received.routing_id (),
                     protocol::encode_route_mesh_admission (protocol::command::admit, local));
        if (admitted)
            *admitted = true;
        return true;
    }
    if (kind == protocol::command::update || kind == protocol::command::livenessAck)
        return true;
    if (kind == protocol::command::livenessProbe) {
        const auto probe = protocol::decode_liveness (protocol::message_bytes (received.parts ()[0]));
        control (socket, *received.routing_id (),
                 protocol::encode_liveness (protocol::command::livenessAck, probe.probe_id));
        return true;
    }
    if (kind == protocol::command::reject)
        throw std::runtime_error ("raw mesh peer admission rejected");
    return false;
}


inline fw::runtime::mesh::raw_mesh_node_options_t owner_options (
  const zlink::routing_id_t &rid, std::string endpoint)
{
    fw::runtime::mesh::raw_mesh_node_options_t options;
    options.descriptor = descriptor (rid, std::move (endpoint));
    options.descriptor.state = fw::runtime::mesh::service_node_state_t::preparing;
    options.runtime_failures = std::make_shared<fw::runtime::runtime_failure_collector_t> ();
    return options;
}

// L0 uses the existing raw bench's protobuf bytes and envelope. Only the
// measurement stamp changes. L2/L3/L4 have independent real-code entry points.
class encoder_t
{
  public:
    explicit encoder_t (int level) : _level (level) {}
    std::array<zlink::message_t, 2> encode (size_t size, uint32_t run, phase_t phase,
                                       uint64_t seq, bool command = true, uint64_t reply_route = 0)
    {
        if (_level >= 4) {
            typed_payload_t value{std::vector<std::byte> (size, std::byte{0xab})};
            stamp_payload (value.body.data (), size, run, phase, seq);
            const auto &codec = typed_serializer ();
            auto header = messaging::client_call_codec_t{}.create_envelope (
              command ? messaging::message_kind_t::command : messaging::message_kind_t::request,
              "bench", "BenchTypedPayload");
            auto envelope = messaging::client_call_codec_t{}.encode_payload_parts (
              header, codec.serialize (value), codec.content_type ());
            return {command ? protocol::encode_node_send_header_message ()
                            : protocol::encode_node_request_header_message (
                                reply_route == 0 ? seq + 1 : reply_route),
                    protocol::encode_application_payload_message (
                      std::move (envelope).take_application_payload ())};
        }
        payload_t value;
        value.mutable_body ()->assign (size, '\xab');
        stamp_payload (value.mutable_body ()->data (), size, run, phase, seq);
        auto body = message (encode_bench_payload (value));
        if (_level >= 0 && _level < 2)
            return {message (request_envelope ()), std::move (body)};
        auto header = messaging::client_call_codec_t{}.create_envelope (
          command ? messaging::message_kind_t::command : messaging::message_kind_t::request,
          "bench", "BenchPayload", std::chrono::milliseconds (0), {}, {},
          "application/x-protobuf");
        auto envelope = messaging::envelope_codec_t{}.encode_raw_body_parts (header, std::move (body));
        if (_level >= 3 || _level < 0) {
            auto application = std::move (envelope).take_application_payload ();
            return {command ? protocol::encode_node_send_header_message ()
                            : protocol::encode_node_request_header_message (seq + 1),
                    protocol::encode_application_payload_message (application)};
        }
        auto items = std::move (envelope).take_items ();
        return {std::move (items[0]), std::move (items[1])};
    }
  private:
    int _level;
};

inline std::vector<std::span<const std::byte>> application_views (
  std::span<const zlink::message_t> parts)
{
    if (parts.size () != 2)
        throw std::runtime_error ("ladder requires two wire parts");
    if (parts[0].size () && *reinterpret_cast<const char *> (parts[0].data ()) == '{')
        return {parts[0].bytes (), parts[1].bytes ()};
    // L2 keeps the raw two-part shape with a protobuf envelope header.
    if (!has_service_wire_magic (parts[0]))
        return {parts[0].bytes (), parts[1].bytes ()};
    return protocol::decode_application_part_views (protocol::message_bytes (parts[1]), false);
}

inline std::span<const std::byte> fixed_body (std::span<const std::byte> bytes,
                                              std::uint32_t body_size)
{
    using google::protobuf::internal::WireFormatLite;
    using google::protobuf::io::CodedOutputStream;
    std::uint8_t prefix[1 + 5];
    prefix[0] = WireFormatLite::MakeTag (payload_t::kBodyFieldNumber,
                                        WireFormatLite::WIRETYPE_LENGTH_DELIMITED);
    const auto prefix_size = static_cast<std::size_t> (
      CodedOutputStream::WriteVarint32ToArray (body_size, prefix + 1) - prefix);
    if (bytes.size () != prefix_size + body_size
        || std::memcmp (bytes.data (), prefix, prefix_size) != 0)
        throw std::runtime_error ("unexpected fixed protobuf body");
    return bytes.subspan (prefix_size);
}

inline void verify_wire ()
{
    const auto validate_envelope = [] (int level, std::span<const std::byte> bytes) {
        if (level == 0 || level == 1) {
            // L0/L1 deliberately retain the binding benchmark's legacy header.
            const std::string_view actual (reinterpret_cast<const char *> (bytes.data ()), bytes.size ());
            if (actual != request_envelope ())
                throw std::runtime_error ("raw bench request envelope differs from binding");
        } else {
            messaging::envelope_codec_t{}.decode_header (bytes, false).value ();
        }
    };
    for (int level : {-1, 0, 1, 2, 3, 4, 5, 6, 7}) {
        for (size_t size : {1024, 4096}) {
            for (bool command : {true, false}) {
                encoder_t encoder (level);
                auto parts = encoder.encode (size, 123, phase_active, 456, command);
                auto views = application_views (parts);
                validate_envelope (level, views[0]);
                const auto verify_payload = [&] (const auto &body) {
                    decoded_header_t header;
                    if (body.size () != size
                        || !decode_payload (body.data (), size, &header)
                        || header.run_id != 123 || header.phase != phase_active || header.seq != 456)
                        throw std::runtime_error ("ladder wire roundtrip failed");
                };
                if (level >= 4) {
                    const auto envelope = messaging::envelope_codec_t{}.decode_header (views[0], false).value ();
                    verify_payload (decode_typed (envelope, views[1]).body);
                } else {
                    verify_payload (protobuf_serializer ().deserialize (
                      fw::detail::encoded_payload_from_raw (views[1])).body ());
                }
                if (level >= 3 || level < 0) {
                    auto broken = parts[1].copy ();
                    broken.data ()[0] = std::byte{0xff};
                    bool rejected = false;
                    try { (void) protocol::decode_application_part_views (protocol::message_bytes (broken), false); }
                    catch (const protocol::service_wire_error_t &) { rejected = true; }
                    if (!rejected)
                        throw std::runtime_error ("corrupted service framing was accepted");
                }
            }
        }
        std::printf ("wire L%d: 1K/4K send/request roundtrip valid\n", level);
    }
    const auto invalid = message ("{broken");
    for (int level : {0, 2}) {
        bool rejected = false;
        try { validate_envelope (level, invalid.bytes ()); }
        catch (const std::exception &) { rejected = true; }
        if (!rejected)
            throw std::runtime_error ("malformed raw/framework envelope was accepted");
    }
    bool rejected = false;
    try { (void) fixed_body (invalid.bytes (), 5); }
    catch (const std::runtime_error &) { rejected = true; }
    if (!rejected)
        throw std::runtime_error ("invalid fixed protobuf view was accepted");
    std::puts ("negative checks: malformed envelope, corrupt framing, invalid protobuf view rejected");
}

template <typename Metrics> struct fixed_handler_t
{
    Metrics &metrics;
    int level;
    payload_t decode (zlink::received_t &received,
                      std::optional<messaging::envelope_header_t> &header)
    {
        const auto &parts = received.parts ();
        if (parts.size () != 2 || parts[0].size () == 0)
            throw std::runtime_error ("invalid ladder wire part shape");
        std::array<std::span<const std::byte>, 2> legacy{parts.at (0).bytes (), parts.at (1).bytes ()};
        std::vector<std::span<const std::byte>> packed;
        std::span<const std::span<const std::byte>> views = legacy;
        if (*reinterpret_cast<const char *> (parts[0].data ()) != '{') {
            packed = application_views (parts);
            views = packed;
        }
        if (views.size () != 2)
            throw std::runtime_error ("ladder application must have two parts");
        if (level >= 2)
            header.emplace (messaging::envelope_codec_t{}.decode_header (views[0], false).value ());
        payload_t payload;
        if (!payload.ParseFromArray (views[1].data (), static_cast<int> (views[1].size ()))) {
            throw std::runtime_error ("invalid raw protobuf payload");
        }
        return payload;
    }

    void handle (const payload_t &payload)
    {
        metrics.record (payload.body ().data (), payload.body ().size ());
    }
};

// Raw cross peer: only its admission/liveness and canonical wire adaptation are
// imitated. It deliberately constructs no Framework owner or handler runtime.
inline void raw_reply (zlink::received_t &received, const payload_t &payload,
                       std::optional<messaging::envelope_header_t> &request)
{
    // #4350 correction 2026-11-12 09:00 UTC: same fresh response work as
    // zlink/bench_zlink_cpp_server.cpp request_loop; never echo request parts.
    const char *envelope = response_envelope ();
    zlink::message_t header = zlink::message_t::from (std::as_bytes (
      std::span<const char> (envelope, std::strlen (envelope))));
    payload_t reply;
    reply.set_body (payload.body ());
    const std::string encoded = encode_bench_payload (reply);
    zlink::message_t echo = zlink::message_t::from (
      std::as_bytes (std::span<const char> (encoded.data (), encoded.size ())));
    // Only canonical service-wire peers get the service reply; L0/L1/L2 clients
    // read the raw two-part reply and do not inspect its header.
    if (!has_service_wire_magic (received.parts ()[0])) {
        received.reply ().message (header).message (echo).submit ();
        return;
    }
    // Canonical peers retain their existing wire contract. This compatibility
    // adapter is outside the primary L0 raw wire.
    const auto correlation = protocol::decode_node_request_header (
      protocol::message_bytes (received.parts ()[0]));
    if (!request) {
        const auto views = application_views (received.parts ());
        request.emplace (messaging::envelope_codec_t{}.decode_header (views[0], false).value ());
    }
    fw::detail::channel_reply_writer_t writer;
    auto response = writer.reply_raw_envelope (
      writer.create_reply_header (messaging::message_kind_t::response, "bench", *request),
      std::move (echo));
    auto service_header = protocol::encode_reply_header_message (correlation, 0, 0);
    auto service_body = protocol::encode_application_payload_message (
      std::move (response).take_application_payload ());
    received.reply ().message (service_header).message (service_body).submit ();
}

template <typename Metrics> struct typed_handler_t
{
    explicit typed_handler_t (Metrics &metrics) : metrics (metrics) {}

    void handle (const typed_payload_t &payload)
    {
        metrics.record (payload.body.data (), payload.body.size ());
    }

    Metrics &metrics;
};

template <typename Metrics, typename Reply, typename Enter>
void dispatch_typed (std::span<const zlink::message_t> parts, bool is_request,
                     Metrics &metrics, Reply reply, Enter enter,
                     fw::service_provider_t *services = nullptr)
{
    const auto views = application_views (parts);
    if (views.size () != 2)
        throw std::runtime_error ("ladder application must have two parts");
    const auto request = messaging::envelope_codec_t{}.decode_header (views[0], false).value ();
    std::optional<fw::detail::service_scope_t> scope;
    typed_handler_t<Metrics> *handler = nullptr;
    if (services) {
        scope.emplace (fw::detail::service_scope_t::create (*services));
        handler = &fw::detail::create_dispatch_instance<typed_handler_t<Metrics>> (
          scope->provider ());
    }
    const auto payload = decode_typed (request, views[1]);
    enter ();
    if (handler)
        handler->handle (payload);
    else
        metrics.record (payload.body.data (), payload.body.size ());
    if (!is_request)
        return;

    const auto correlation = protocol::decode_node_request_header (
      protocol::message_bytes (parts[0]));
    fw::detail::channel_reply_writer_t writer;
    auto header = writer.create_reply_header (messaging::message_kind_t::response, "bench", request);
    const auto &codec = typed_serializer ();
    auto envelope = messaging::client_call_codec_t{}.encode_payload_parts (
      header, codec.serialize (payload), codec.content_type ());
    auto service_header = protocol::encode_reply_header_message (correlation, 0, 0);
    auto service_body = protocol::encode_application_payload_message (
      std::move (envelope).take_application_payload ());
    reply (service_header, service_body);
}

template <typename Dispatch>
void receive_with_permit (fw::runtime::mesh::raw_mesh_node_owner_t &owner,
                          std::shared_ptr<fw::runtime::application_job_queue_t> queue,
                          const std::atomic<bool> &stop, Dispatch dispatch)
{
    fw::runtime::application_supply_slot_t supply (std::move (queue), [&owner] {
        owner.wake_activity_waiter ();
    });
    constexpr auto stop_check = std::chrono::milliseconds (50);
    zlink::received_t received;
    while (!stop.load ()) {
        const auto ready = owner.ablation_wait (stop_check, true);
        if (!ready || (static_cast<short> (*ready)
                       & static_cast<short> (zlink::poll_event_flag_t::pollin))
                        == 0)
            continue;

        supply.ensure_waiter ();
        auto permit = supply.take ();
        while (!permit && !stop.load ()) {
            // The transport masks ordinary receive and still services binding completion.
            if (owner.ablation_wait (stop_check, false))
                permit = supply.take ();
        }
        if (permit && !stop.load ()
            && owner.ablation_socket ().recv (received, zlink::recv_flags_t::dontwait) == 0) {
            dispatch (received, [&] {
                permit->mark_queued ();
                permit->release_for_handler_entry ();
            });
        }
    }
}

template <typename Metrics>
void receive_with_dispatch (fw::runtime::mesh::raw_mesh_node_owner_t &owner,
                            Metrics &metrics, const std::atomic<bool> &stop,
                            fw::service_provider_t *services)
{
    namespace mesh = fw::runtime::mesh;
    namespace limits = fw::runtime::dispatch_limits;
    using mesh::service_mailbox_domain_t;
    auto &mailbox = owner.mailbox ();
    auto &socket = owner.ablation_socket ();
    const auto owner_key = mesh::service_mailbox_t::application_owner (fw::runtime::host::owner_kind_t::node);
    auto queue = std::make_shared<fw::runtime::application_job_queue_t> (
      fw::runtime::resolve_application_job_queue_configuration (
        fw::application_job_queue_profile_t::balanced, std::nullopt,
        fw::runtime::detect_application_job_queue_processor_limits ()));
    fw::runtime::application_supply_slot_t supply (std::move (queue), [&owner] {
        owner.wake_activity_waiter ();
    });
    fw::runtime::offload_executor_t workers (
      2, 1 + std::max<std::size_t> (2, fw::runtime::available_processor_count ()),
      std::chrono::milliseconds (100), "ladder-app");
    mailbox.bind_application_dispatch ({}, [&] (const std::string &key) {
        if (!workers.try_submit_internal ([&, key] {
            if (!mailbox.begin_application_drain (key))
                return;
            const auto deadline = std::chrono::steady_clock::now () + limits::owner_time_budget;
            do {
                std::optional<mesh::service_mailbox_record_t> record;
                // Match Channel's owner drain (channel_host_service.cpp:430–432).
                // Independent node and channel owners each transfer one original per claim.
                auto claim = mailbox.try_claim_owner (
                  service_mailbox_domain_t::application, key,
                  limits::receive_batch_messages, limits::receive_batch_bytes,
                  [&] (const auto &claimed) {
                      record.emplace (std::move (*claimed->records.front ()));
                  });
                if (!claim)
                    break;
                try {
                    dispatch_typed (record->parts (), record->reply_token ().has_value (), metrics,
                      [&] (auto &header, auto &body) {
                          socket.reply (*record->routing_id (), *record->reply_token ())
                            .message (header).message (body).submit ();
                      },
                      [&] { record->application_permit->release_for_handler_entry (); }, services);
                } catch (const std::exception &error) {
                    std::fprintf (stderr, "ladder application worker: %s\n", error.what ());
                    metrics.record_error ();
                }
                mailbox.release (*claim);
            } while (std::chrono::steady_clock::now () < deadline);
            mailbox.end_application_drain (key);
        }))
            throw std::runtime_error ("ladder application worker admission closed");
    });

    struct receive_role_t final : fw::runtime::offload_executor_t::role_t
    {
        receive_role_t (mesh::raw_mesh_node_owner_t &owner,
                         fw::runtime::application_supply_slot_t &supply,
                         const std::string &owner_key, const std::atomic<bool> &stop) :
            owner (owner), supply (supply), owner_key (owner_key), stop (stop)
        {
        }

        bool run () override
        {
            if (stop.load ()) {
                supply.close ();
                finished.set_value ();
                return false;
            }

            auto &mailbox = owner.mailbox ();
            try {
                supply.ensure_waiter (limits::receive_batch_messages);
                auto budget = supply.take_budget ();
                const auto ready = owner.ablation_wait (std::chrono::milliseconds (50), budget.has_value ());
                if (!budget || !ready || (static_cast<short> (*ready)
                                          & static_cast<short> (zlink::poll_event_flag_t::pollin)) == 0)
                    return true;

                // The full host role also runs management and handler activation.
                // Reuse its transport receive turn and keep the ladder's fixed dispatch.
                const auto turn = owner.begin_receive_turn (ready);
                if (!turn.port)
                    return true;
                mailbox.begin_application_receive_turn ();
                auto &socket = owner.ablation_socket ();
                const auto deadline = std::chrono::steady_clock::now () + limits::receive_batch_time;
                std::size_t bytes = 0;
                while (*budget && !stop.load ()) {
                    zlink::received_t received;
                    if (!turn.port->receive_if_ready (received, *ready))
                        break;
                    auto permit = budget->take ();
                    if (handle_control (socket, received, owner.startup_descriptor ()))
                        continue;
                    for (const auto &part : received.parts ())
                        bytes += part.size ();
                    auto record = mesh::service_mailbox_record_t::from_received (
                      owner_key, service_mailbox_domain_t::application, std::move (received));
                    if (!record.application_kind ())
                        throw std::runtime_error ("invalid ladder application record kind");
                    record.application_permit.emplace (std::move (permit));
                    auto &admission = *record.application_permit;
                    if (!mailbox.try_enqueue (std::move (record), [&] { admission.mark_queued (); }))
                        throw std::runtime_error ("ladder application mailbox closed");
                    if (bytes >= limits::receive_batch_bytes || std::chrono::steady_clock::now () >= deadline)
                        break;
                }
                ready_batch = mailbox.take_application_receive_turn ();
                return true;
            } catch (...) {
                mailbox.end_application_receive_turn ();
                finished.set_exception (std::current_exception ());
                return false;
            }
        }

        bool publish () override
        {
            auto ready = std::move (ready_batch);
            ready_batch.reset ();
            const bool published = ready && !ready->first.empty ();
            mesh::service_mailbox_t::notify_application_ready (ready);
            return published;
        }

        mesh::raw_mesh_node_owner_t &owner;
        fw::runtime::application_supply_slot_t &supply;
        const std::string &owner_key;
        const std::atomic<bool> &stop;
        mesh::service_mailbox_t::application_ready_batch_t ready_batch;
        std::promise<void> finished;
    };

    auto role = std::make_shared<receive_role_t> (owner, supply, owner_key, stop);
    auto finished = role->finished.get_future ();
    if (!workers.start_role (std::move (role)))
        throw std::runtime_error ("ladder receive role could not start");
    finished.wait ();
    workers.drain ();
    mailbox.bind_application_dispatch ({}, {});
    finished.get ();
}

template <typename Metrics>
int direct_server (const std::string &endpoint, Metrics &metrics, std::atomic<bool> &stop,
                   int level, bool raw_mesh)
{
    if (raw_mesh) {
        zlink::context_t context;
        zlink::router_socket_t socket (context);
        const auto rid = zlink::routing_id_t::from ("bench-server");
        socket.set_routing_id (rid);
        socket.bind (endpoint);
        const auto local = descriptor (rid, endpoint);
        zlink::poller_t poller;
        poller.add (socket, zlink::poll_event_flag_t::pollin | zlink::poll_event_flag_t::pollcompletion, 1);
        fixed_handler_t<Metrics> handler{metrics, -1};
        zlink::received_t received;
        while (!stop) {
            zlink::poll_event_t event{};
            if (!poller.wait (&event, 1, std::chrono::milliseconds (50)))
                continue;
            while (socket.recv (received, zlink::recv_flags_t::dontwait) == 0) {
                if (handle_control (socket, received, local))
                    continue;
                std::optional<messaging::envelope_header_t> request;
                auto payload = handler.decode (received, request);
                handler.handle (payload);
                if (received.reply_token ())
                    raw_reply (received, payload, request);
            }
        }
        return 0;
    }
    fw::runtime::mesh::raw_mesh_node_owner_t owner (
      owner_options (zlink::routing_id_t::from ("bench-server"), endpoint));
    const bool restore_permit = level >= 1;
    owner.ablation_start (restore_permit);
    if (level >= 5) {
        if (level >= 6) {
            fw::service_collection_t registrations;
            registrations.add_factory<Metrics> (
              [&metrics] (fw::service_provider_t &) {
                  return std::shared_ptr<Metrics> (&metrics, [] (auto *) {});
              },
              fw::service_lifetime_t::singleton);
            auto services = registrations.build_provider ();
            receive_with_dispatch (owner, metrics, stop, &services);
        } else {
            receive_with_dispatch (owner, metrics, stop, nullptr);
        }
        return 0;
    }
    std::fprintf (stderr, "#4350 target L%d: real raw_mesh_node_owner_t; fixed handler\n", level);
    fixed_handler_t<Metrics> handler{metrics, level};
    auto dispatch = [&] (zlink::received_t &received, auto before_handler) {
        if (handle_control (owner.ablation_socket (), received, owner.startup_descriptor ()))
            return;
        if (level >= 4) {
            dispatch_typed (received.parts (), received.reply_token ().has_value (), metrics,
              [&] (auto &header, auto &body) {
                  received.reply ().message (header).message (body).submit ();
              }, before_handler);
            return;
        }
        std::optional<messaging::envelope_header_t> request;
        auto payload = handler.decode (received, request);
        before_handler ();
        handler.handle (payload);
        if (received.reply_token ())
            raw_reply (received, payload, request);
    };
    if (restore_permit) {
        auto queue = std::make_shared<fw::runtime::application_job_queue_t> (
          fw::runtime::resolve_application_job_queue_configuration (
            fw::application_job_queue_profile_t::balanced, std::nullopt,
            fw::runtime::detect_application_job_queue_processor_limits ()));
        receive_with_permit (owner, std::move (queue), stop, dispatch);
    } else {
        owner.ablation_receive (stop, [] (void *opaque, zlink::received_t &received) {
            (*static_cast<decltype (dispatch) *> (opaque)) (received, [] {});
        }, &dispatch);
    }
    return 0;
}
}
