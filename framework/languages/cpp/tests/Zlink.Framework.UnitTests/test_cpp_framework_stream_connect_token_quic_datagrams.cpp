/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"

#include "host_lifecycle_wait.hpp"
#include "loopback_tcp_endpoint.hpp"
#include "metric_test_reader.hpp"
#include "runtime_failure_fixture.hpp"
#include <zlink_quic_client.h>

namespace zlink::framework::test::stream_connect_tokens
{
namespace
{

using detail::stream_header_flags_t;
using detail::stream_header_t;
using detail::stream_message_kind_t;
using detail::stream_runtime_t;

constexpr char oversize_packet[] = "Oversize";
constexpr char bound_oversize_packet[] = "BoundOversize";
constexpr char compression_packet[] = "Compress";
constexpr char invalid_kind_packet[] = "InvalidKind";
constexpr char stale_binding_packet[] = "StaleBinding";
constexpr char early_packet[] = "Early";

struct destroy_quic_t
{
    void operator() (zlink_quic_client *client) const { zlink_quic_client_destroy (&client); }
};

stream_header_t request_header (const char *name, std::uint64_t seq)
{
    return {stream_message_kind_t::request, stream_codec_t::json,
            stream_header_flags_t::has_request_seq, seq, name};
}

stream_header_t send_header (const char *name)
{
    return {stream_message_kind_t::send, stream_codec_t::json, stream_header_flags_t::none,
            std::nullopt, name};
}

class quic_wire_peer_t
{
  public:
    explicit quic_wire_peer_t (host_fixture_t &fixture) : _runtime (fixture.runtime)
    {
        const auto endpoint = fixture.endpoint ();
        require (endpoint.starts_with ("udp://"), "host resolved its Core QUIC listener");
        const zlink_quic_client_config config{sizeof config, "127.0.0.1",
                                              tests::endpoint_port (endpoint), "localhost",
                                              ZLINK_FRAMEWORK_STREAM_TEST_CERT};
        _client.reset (zlink_quic_client_create (&config));
        require (_client && zlink_quic_client_connect (_client.get ()) == 0,
                 "start native QUIC handshake");
        wait_for (ZLINK_QUIC_CONNECTED, "establish native QUIC transport");
    }

    void request (const char *name, std::uint64_t seq, const nlohmann::json &body)
    {
        const auto frame =
          _runtime.encode_frame (request_header (name, seq), zlink::message_t::from (body.dump ()))
            .value ();
        require (zlink_quic_client_send (_client.get (), frame.data (), frame.size ()) == 0,
                 "submit reliable QUIC Request");
        visit_events (
          [&] (const zlink_quic_packet_event &packet) {
              const auto &event = packet.event;
              require (event.type != ZLINK_QUIC_DISCONNECTED,
                       "QUIC closed before the Request Reply");
              if (event.type != ZLINK_QUIC_MESSAGE)
                  return false;
              const auto [header, payload] =
                stream_runtime_t::decode_frame_view ({event.data, event.len}, false);
              if (header.kind () == stream_message_kind_t::control)
                  return false;
              require (!packet.info.unreliable && header.kind () == stream_message_kind_t::response
                         && header.request_seq () == seq
                         && std::string_view (reinterpret_cast<const char *> (payload.data ()),
                                              payload.size ())
                              == "\"ok\"",
                       std::string ("QUIC Request succeeded: ") + name);
              return true;
          },
          "receive reliable QUIC Reply");
    }

    // The client drops a datagram that its pacing or congestion window holds back at the moment of
    // submission: the last handshake packet or the previous datagram is enough. The Reply to a
    // reliable Request shows that the server session is up and that this pacing time has passed.
    void datagram (const stream_header_t &header, std::uint8_t channel, std::uint16_t generation)
    {
        request (other_packet, ++_probe_seq, nullptr);
        const auto frame =
          _runtime.encode_frame (header, zlink::message_t::from ("{}"), true).value ();
        const auto contents = std::span (frame).subspan (stream_runtime_t::frame_prefix_size);
        require (zlink_quic_client_send_unreliable (_client.get (), channel, generation,
                                                    stream_runtime_t::frame_header_length (frame),
                                                    contents.data (), contents.size ())
                   == ZLINK_QUIC_SUBMIT_OK,
                 "submit QUIC DATAGRAM probe");
        ++_datagrams;
        require (host_lifecycle::wait_until (
                   [&] {
                       zlink_quic_client_stats stats{};
                       stats.size = sizeof stats;
                       require (zlink_quic_client_get_stats (_client.get (), &stats) == 0,
                                "read native QUIC statistics");
                       require (stats.unreliable_dropped == 0,
                                "QUIC client dropped the DATAGRAM before the UDP socket");
                       return stats.udp_sent == _datagrams;
                   },
                   3s),
                 "QUIC client handed the DATAGRAM to the UDP socket");
    }

    void byte_stream_kind (const stream_header_t &header)
    {
        const auto frame =
          _runtime.encode_frame (header, zlink::message_t::from ("{}"), true).value ();
        require (zlink_quic_client_send (_client.get (), frame.data (), frame.size ()) == 0,
                 "submit kind-6 probe on reliable QUIC stream");
    }

    void expect_protocol_close ()
    {
        visit_events (
          [] (const zlink_quic_packet_event &packet) {
              if (packet.event.type != ZLINK_QUIC_DISCONNECTED)
                  return false;
              require (packet.event.reason == ZLINK_QUIC_CLOSED_BY_PEER
                         || packet.event.reason == ZLINK_QUIC_PROTOCOL_ERROR,
                       "QUIC peer closed the transport after kind 6");
              return true;
          },
          "server disconnected QUIC peer after kind 6");
    }

  private:
    void wait_for (zlink_quic_event_type type, const char *description)
    {
        visit_events (
          [&] (const auto &packet) {
              require (packet.event.type != ZLINK_QUIC_DISCONNECTED, description);
              return packet.event.type == type;
          },
          description);
    }

    template <typename Visit> void visit_events (Visit visit, const char *description)
    {
        const auto deadline = std::chrono::steady_clock::now () + 3s;
        for (;;) {
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds> (
              deadline - std::chrono::steady_clock::now ());
            if (remaining <= 0ms)
                break;
            require (zlink_quic_client_wait (_client.get (),
                                             static_cast<std::uint32_t> (remaining.count ()))
                       >= 0,
                     "wait for native QUIC events");
            zlink_quic_packet_event packet{};
            const auto count = zlink_quic_client_poll_packet (_client.get (), &packet, 1);
            require (count <= 1, "poll native QUIC events");
            if (count == 1) {
                const std::unique_ptr<zlink_quic_event, decltype (&zlink_quic_event_release)>
                  release (&packet.event, &zlink_quic_event_release);
                if (visit (packet))
                    return;
            }
        }
        throw std::runtime_error (description);
    }

    const stream_runtime_t &_runtime;
    std::unique_ptr<zlink_quic_client, destroy_quic_t> _client;
    std::uint64_t _probe_seq = 100;
    std::uint64_t _datagrams = 0;
};

task_t<void> reject_oversize (task_t<void> submission)
{
    try {
        co_await submission;
    }
    catch (const framework_exception_t &error) {
        require (error.kind () == framework_error_kind_t::invalid_operation
                   && error.code () == std::errc::message_size,
                 "Framework surfaced the oversized QUIC submission as message_size");
        try {
            std::rethrow_if_nested (error);
        }
        catch (const zlink::submit_error_t &cause) {
            require (cause.result () == zlink::submit_result_t::invalid_argument
                       && cause.internal_errno () == EMSGSIZE,
                     "Framework preserved Core's EMSGSIZE cause");
            co_return;
        }
        throw std::runtime_error ("oversized QUIC submission had no Core cause");
    }
    throw std::runtime_error ("oversized QUIC submission was accepted");
}

task_t<void> handle_datagram_contract (stream_t &active,
                                       const session_message_context_t &context,
                                       const message_t &message)
{
    const auto &name = context.packet_name;
    if (name == auth_packet) {
        co_await authenticate_and_bind (active, message.decode<std::vector<std::uint8_t>> ());
        co_return;
    }
    if (name == early_packet)
        co_await active.write_packet (message_t::from (std::string ("early")))
          .packet_name ("MustNotArrive")
          .unreliable (1)
          .async ();
    if (name == compression_packet) {
        bool rejected = false;
        try {
            co_await active.write_packet (message_t::from (std::string ("compressed")))
              .packet_name ("MustNotArrive")
              .compress ()
              .unreliable (2)
              .async ();
        }
        catch (const framework_exception_t &error) {
            rejected = error.kind () == framework_error_kind_t::invalid_operation;
        }
        require (rejected, "Framework rejected compression for QUIC unreliable send");
    }
    if (name == oversize_packet || name == bound_oversize_packet) {
        const auto payload = message_t::from (std::string (2048, 'x'));
        if (name == bound_oversize_packet)
            co_await reject_oversize (active.actors ()
                                        .find (fallback_actor_id)
                                        .value ()
                                        .bound_session ()
                                        .send (payload)
                                        .unreliable (3)
                                        .async ());
        else
            co_await reject_oversize (
              active.write_packet (payload).packet_name ("OversizePush").unreliable (3).async ());
    }
    require (name != invalid_kind_packet && name != stale_binding_packet,
             "invalid QUIC DATAGRAM reached application");
    co_await active.reply_packet (message_t::from (std::string ("ok"))).async ();
}

} // namespace

void quic_kind6 (bool datagram)
{
    dispatch_executor_t executor;
    host_fixture_t fixture (options (), true, true, "udp://127.0.0.1:0", "tls://127.0.0.1:0");
    fixture.session.handle = handle_datagram_contract;
    fixture.start ();
    quic_wire_peer_t peer (fixture);
    peer.request (auth_packet, 1, issue ());
    auto header = send_header ("ForbiddenKind6");
    header.unreliable = detail::stream_unreliable_t{7, 0};
    if (datagram)
        peer.datagram (header, 7, 0);
    else
        peer.byte_stream_kind (header);
    peer.expect_protocol_close ();
}

void quic_datagram_contract ()
{
    dispatch_executor_t executor;
    metric_test::provider_t metrics;
    host_fixture_t fixture (options (), true, true, "udp://127.0.0.1:0", "tls://127.0.0.1:0");
    fixture.host.bind_monitoring (runtime_failure_monitoring ());
    fixture.session.handle = handle_datagram_contract;
    fixture.start ();
    quic_wire_peer_t peer (fixture);

    std::map<std::string, int> counts;
    const auto wait_for_drops = [&] (const std::map<std::string, int> &expected,
                                     std::string_view description) {
        require (host_lifecycle::wait_until (
                   [&] {
                       counts.clear ();
                       for (const auto &point :
                            metrics.collect_fields ("zlink.stream.unreliable.dropped"))
                           counts[point.at ("reason")] += std::stoi (point.at ("value"));
                       return counts == expected;
                   },
                   3s),
                 description);
    };
    // The reliable request after each step fails if the handler saw the datagram or the
    // client received the push.
    peer.datagram (send_header (stale_binding_packet), 1, 0);
    wait_for_drops ({{"stale_binding", 1}}, "QUIC dropped a datagram received before bind");
    peer.request (early_packet, 7, nullptr);
    wait_for_drops ({{"stale_binding", 2}}, "QUIC dropped a push sent before bind");

    peer.request (auth_packet, 1, issue ());
    peer.request (compression_packet, 2, nullptr);
    peer.request (oversize_packet, 3, nullptr);
    peer.request (bound_oversize_packet, 4, nullptr);

    peer.datagram (request_header (invalid_kind_packet, 5), 4, 0);
    auto stale = send_header (stale_binding_packet);
    stale.with_actor_slot (1);
    peer.datagram (stale, 5, 2);
    peer.datagram (send_header (auth_packet), 6, 0);

    wait_for_drops ({{"invalid_kind", 2}, {"stale_binding", 3}},
                    "QUIC counted two invalid kinds and one stale Actor binding");
    peer.request (other_packet, 6, nullptr);
}

} // namespace zlink::framework::test::stream_connect_tokens
