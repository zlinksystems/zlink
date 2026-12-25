/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime_failure_fixture.hpp"
#include "runtime_metric_contract.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/streams/stream_host_service.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>
#include <zlink_udp_client.h>
#include <zlink_udp_issuer.h>

#include <boost/asio/ip/udp.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/asio/write.hpp>

#include <array>
#include <cctype>
#include <cerrno>
#include <atomic>
#include <chrono>
#include <ctime>
#include <iostream>
#include <map>
#include <stdexcept>
#include <thread>

namespace
{
using namespace zlink::framework;
using namespace zlink::framework::detail;
using namespace std::chrono_literals;
namespace connector = zlink::stream_connector;
using boost::asio::ip::udp;

constexpr std::uint64_t protocol_id = 0x6533;
constexpr std::uint64_t client_id = 99;
constexpr char auth_packet[] = "Authenticate";

bool core_cause_is_emsgsize (const framework_exception_t &error);
using token_t = std::array<std::uint8_t, ZLINK_UDP_CONNECT_TOKEN_BYTES>;

void require (bool condition, const char *description)
{
    if (!condition)
        throw std::runtime_error (description);
}

// The token names a public endpoint while listener status reports the Core bind.
// Keep the public socket bound and forward datagrams to the actual listener.
class udp_relay_t
{
  public:
    udp_relay_t () : _socket (_io, {boost::asio::ip::address_v4::loopback (), 0})
    {
        _socket.non_blocking (true);
    }

    std::string address () const
    {
        return "127.0.0.1:" + std::to_string (_socket.local_endpoint ().port ());
    }

    void start (const udp::endpoint &server)
    {
        _worker = std::jthread ([this, server] (std::stop_token stop) {
            std::array<std::uint8_t, 65536> bytes{};
            udp::endpoint client;
            while (!stop.stop_requested ()) {
                udp::endpoint sender;
                boost::system::error_code error;
                const auto received =
                  _socket.receive_from (boost::asio::buffer (bytes), sender, 0, error);
                if (error == boost::asio::error::would_block
                    || error == boost::asio::error::try_again) {
                    std::this_thread::sleep_for (1ms);
                    continue;
                }
                if (error)
                    return;
                if (sender != server)
                    client = sender;
                _socket.send_to (boost::asio::buffer (bytes.data (), received),
                                 sender == server ? client : server, 0, error);
                if (error)
                    return;
            }
        });
    }

  private:
    boost::asio::io_context _io;
    udp::socket _socket;
    std::jthread _worker;
};

class session_t final : public packet_stream_session_t
{
  public:
    std::atomic_bool rejected_compression{false};
    std::atomic_bool session_size_error{false};
    std::atomic_bool bound_session_size_error{false};

    task_t<void> on_connected (stream_t &) override { co_return; }
    task_t<void> on_disconnected (stream_t &) override { co_return; }
    task_t<void> on_error (stream_t &, const stream_error_t &) override { co_return; }

    task_t<void> on_packet (stream_t &stream,
                            const session_message_context_t &context,
                            const message_t &message) override
    {
        if (context.packet_name == auth_packet) {
            const auto token = message.decode<std::vector<std::uint8_t>> ();
            if (!stream.connect_tokens ().try_verify (token, client_id))
                throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                             "Authentication failed.");
            const auto actor = actor_ref_access_t::make (node_rid_t::from_string ("node"), "player",
                                                         "token-actor", 1);
            co_await stream.actors ().bind (actor).async ();
        }
        if (context.packet_name == "UnreliableContract") {
            try {
                co_await stream.write_packet (message_t::from (std::string ("compressed")))
                  .packet_name ("MustNotArrive")
                  .compress ()
                  .unreliable (2)
                  .async ();
            }
            catch (const framework_exception_t &error) {
                rejected_compression = error.kind () == framework_error_kind_t::invalid_operation;
            }
            co_await stream.write_packet (message_t::from (std::string ("push")))
              .packet_name ("UnreliablePush")
              .unreliable (7)
              .async ();
        }
        const bool bound = context.packet_name == "BoundOversize";
        if (context.packet_name == "Oversize" || bound) {
            const auto payload = message_t::from (std::string (2048, 'x'));
            auto submission = bound ? stream.actors ()
                                        .find ("token-actor")
                                        .value ()
                                        .bound_session ()
                                        .send (payload)
                                        .unreliable (3)
                                        .async ()
                                    : stream.write_packet (payload)
                                        .packet_name ("OversizePush")
                                        .unreliable (3)
                                        .async ();
            try {
                co_await submission;
            }
            catch (const framework_exception_t &error) {
                const auto result = std::move (submission).result ();
                const bool valid =
                  !result && result.error_kind () == framework_error_kind_t::invalid_operation
                  && error.code () == std::errc::message_size && core_cause_is_emsgsize (error);
                (bound ? bound_session_size_error : session_size_error) = valid;
                if (!valid)
                    std::cerr << context.packet_name
                              << " must report invalid_operation with message_size, got kind "
                              << static_cast<int> (error.kind ()) << " and cause " << error.code ()
                              << '\n';
            }
        }
        co_await stream.reply_packet (message_t::from (std::string ("ok"))).async ();
    }
};

token_t issue (const connect_token_verification_options_t &options)
{
    token_t token{};
    std::array<std::uint8_t, 10> user_data{};
    const auto now = static_cast<std::uint64_t> (std::time (nullptr));
    for (std::size_t i = 0; i < 8; ++i)
        user_data[i] = static_cast<std::uint8_t> (now >> (i * 8));
    const auto *spot = options.spot_address.c_str ();
    std::size_t size = 0;
    require (zlink_udp_issue_connect_token (
               protocol_id, client_id, &spot, 1, user_data.data (), user_data.size (), 30,
               options.key.data (), options.key.size (), token.data (), token.size (), &size)
                 == 0
               && size == token.size (),
             "issue connect token");
    return token;
}

template <typename Visit>
void receive_udp (zlink_udp_client &client, Visit visit, const char *description)
{
    const auto deadline = std::chrono::steady_clock::now () + 3s;
    while (std::chrono::steady_clock::now () < deadline) {
        require (zlink_udp_client_update_now (&client) == 0, "drive UDP transport");
        zlink_udp_event event{};
        while (zlink_udp_client_poll (&client, &event, 1)) {
            const std::unique_ptr<zlink_udp_event, decltype (&zlink_udp_event_release)> release (
              &event, &zlink_udp_event_release);
            if (visit (event))
                return;
            require (event.type != ZLINK_UDP_DISCONNECTED, "UDP transport disconnected");
        }
        std::this_thread::sleep_for (1ms);
    }
    throw std::runtime_error (description);
}

stream_message_kind_t udp_request (zlink_udp_client &client,
                                   const stream_runtime_t &runtime,
                                   const char *name,
                                   std::uint64_t seq,
                                   const std::string &json)
{
    const stream_header_t request (stream_message_kind_t::request, stream_codec_t::json,
                                   stream_header_flags_t::has_request_seq, seq, name);
    const auto frame = runtime.encode_frame (request, zlink::message_t::from (json)).value ();
    require (zlink_udp_client_send (&client, frame.data (), frame.size ()) == 0,
             "submit UDP request");
    stream_message_kind_t kind{};
    receive_udp (
      client,
      [&] (const zlink_udp_event &event) {
          if (event.type != ZLINK_UDP_MESSAGE)
              return false;
          constexpr auto prefix = stream_runtime_t::frame_prefix_size;
          require (event.len >= prefix, "received STREAM prefix");
          const auto header_size = static_cast<std::size_t> (
            stream_runtime_t::frame_header_length ({event.data, event.len}));
          require (header_size <= event.len - prefix, "received complete STREAM header");
          const auto header =
            runtime.decode_header ({event.data + prefix, event.data + prefix + header_size});
          require (static_cast<bool> (header), "decode STREAM reply");
          if (header.value ().request_seq () != seq)
              return false;
          kind = header.value ().kind ();
          return true;
      },
      "receive UDP request terminal");
    return kind;
}

// Endpoint schemes are case-insensitive; the host must treat "UDP://" and "WSS://" like the
// lowercase forms.
std::string upper_scheme (std::string endpoint)
{
    const auto end = endpoint.find ("://");
    for (std::size_t index = 0; index < end; ++index)
        endpoint[index] =
          static_cast<char> (std::toupper (static_cast<unsigned char> (endpoint[index])));
    return endpoint;
}

// The Core submit result stays attached as the cause of an oversize failure.
bool core_cause_is_emsgsize (const framework_exception_t &error)
{
    try {
        std::rethrow_if_nested (error);
    }
    catch (const zlink::submit_error_t &cause) {
        return cause.result () == zlink::submit_result_t::invalid_argument
               && cause.internal_errno () == EMSGSIZE;
    }
    catch (...) {
    }
    return false;
}

auto reliable_request (connector::connector_t &client, const char *name, const std::string &json)
{
    connector::packet_t packet;
    packet.name = name;
    packet.codec = connector::codec_t::json;
    packet.payload.assign (json.begin (), json.end ());
    return client.request (std::move (packet)).timeout (2s).submit<std::string> ();
}

void verify_udp_drops (zlink_udp_client &client,
                       const stream_runtime_t &runtime,
                       metric_test::provider_t &metrics)
{
    const auto submit = [&] (const stream_header_t &header, std::uint8_t channel,
                             std::uint16_t generation) {
        const auto frame = runtime.encode_frame (header, zlink::message_t::from ("{}")).value ();
        constexpr auto prefix = stream_runtime_t::frame_prefix_size;
        require (zlink_udp_client_send_unreliable (&client, channel, generation,
                                                   stream_runtime_t::frame_header_length (frame),
                                                   frame.data () + prefix, frame.size () - prefix)
                   == ZLINK_UDP_SUBMIT_OK,
                 "submit UDP drop probe");
    };
    submit (stream_header_t (stream_message_kind_t::request, stream_codec_t::json,
                             stream_header_flags_t::has_request_seq, 4, "InvalidKind"),
            4, 0);
    stream_header_t stale (stream_message_kind_t::send, stream_codec_t::json,
                           stream_header_flags_t::none, std::nullopt, "StaleBinding");
    stale.with_actor_slot (1);
    submit (stale, 5, 2);
    // The host consumes these names itself, so an untrusted unreliable Send must not reach them.
    submit (stream_header_t (stream_message_kind_t::send, stream_codec_t::json,
                             stream_header_flags_t::none, std::nullopt, auth_packet),
            6, 0);

    const auto deadline = std::chrono::steady_clock::now () + 3s;
    while (std::chrono::steady_clock::now () < deadline) {
        require (zlink_udp_client_update_now (&client) == 0, "drive UDP drop probes");
        std::map<std::string, double> reasons;
        const auto data = metrics.collect ();
        for (const auto &metric : data) {
            if (metric.instrument_descriptor.name_ != "zlink.stream.unreliable.dropped")
                continue;
            metric_test::validate_metric_contract ({metric});
            for (const auto &point : metric.point_data_attr_) {
                const auto &sum =
                  opentelemetry::nostd::get<metric_test::sdk::SumPointData> (point.point_data);
                reasons[opentelemetry::nostd::get<std::string> (point.attributes.at ("reason"))] =
                  opentelemetry::nostd::get<double> (sum.value_);
            }
        }
        require (reasons["invalid_kind"] <= 2 && reasons["stale_binding"] <= 1,
                 "each UDP drop must be counted once");
        if (reasons == std::map<std::string, double>{{"invalid_kind", 2}, {"stale_binding", 1}})
            return;
        std::this_thread::sleep_for (1ms);
    }
    throw std::runtime_error ("UDP drop counter must count a request and a reserved-name Send as "
                              "invalid_kind and a stale Actor slot as stale_binding");
}
} // namespace

int main (int argc, char **argv)
try {
    require (argc == 5, "expected fallback URI, certificate, key and scenario");
    const std::string_view scenario (argv[4]);
    const bool udp_first = scenario == "udp-replay" || scenario == "udp-after-close";
    const bool close_loser = scenario == "udp-after-close" || scenario == "reliable-after-close";
    const auto udp_kind = scenario == "udp-kind6" || scenario == "udp-kind6-prefix";
    const auto udp_compress = scenario == "udp-compress";
    const auto tls_contract = scenario == "tls-contract";
    require (udp_first || close_loser || scenario == "reliable-replay" || udp_kind || udp_compress
               || tls_contract,
             "unknown scenario");

    const completion_owner_t completion_owner;
    metric_test::provider_t metrics;
    udp_relay_t relay;

    service_collection_t services;
    handler_registry_t handlers;
    serializer_registry_t serializers;
    auto builder = zlink::framework::test::runtime_failure_builder ();
    zlink_framework_options_t framework (services, handlers, serializers, builder);
    connect_token_verification_options_t verification;
    verification.enabled = true;
    verification.key.resize (32, 1);
    verification.protocol_id = protocol_id;
    verification.spot_address = relay.address ();
    framework.add_stream_node ("game")
      .bind ("UDP://127.0.0.1:0")
      .set_fallback_endpoint (upper_scheme (argv[1]))
      .set_tls_server (argv[2], argv[3], false)
      .set_authentication_packet_name (auth_packet)
      .set_connect_token_verification (verification)
      .register_session ("game");
    framework.configure_stream_compression ().use_default ();
    framework.apply ();
    bind_stream_serializers (builder, serializers);
    services.add_singleton<actor_gateway_runtime_t> ();
    services.add_factory<session_actor_manager_t> (
      [] (service_provider_t &provider) {
          return std::make_unique<session_actor_manager_t> (
            provider.get_required<actor_gateway_runtime_t> ().manager ());
      },
      service_lifetime_t::scoped);
    auto provider = services.build_provider ();
    provider.get_required<actor_gateway_runtime_t> ().bind_serializers (serializers);
    auto runtime = stream_runtime_t::from (builder);
    session_t session;
    configure_stream_dispatch_executor ();
    struct executor_guard_t
    {
        ~executor_guard_t () { shutdown_stream_dispatch_executor (); }
    } guard;
    auto statuses = std::make_shared<zlink::framework::runtime::listener_status_registry_t> ();
    zlink::framework::runtime::stream_host_service_t host (
      std::make_shared<zlink::framework::runtime::runtime_failure_collector_t> (), runtime,
      runtime.snapshots (),
      {{"game", [&] (service_provider_t &) -> packet_stream_session_t & { return session; }}}, 1s,
      nullptr, {}, statuses);
    host.bind_monitoring (zlink::framework::test::runtime_failure_monitoring ());
    host.start (provider).result ().value ();
    const auto actual = statuses->find (listener_kind_t::stream, "game").value ().endpoint;
    constexpr std::string_view loopback_udp = "udp://127.0.0.1:";
    require (actual.starts_with (loopback_udp) && actual != "udp://" + verification.spot_address,
             "listener status must report the actual UDP bind rather than the public endpoint");
    const auto port = std::stoi (actual.substr (loopback_udp.size ()));
    require (port > 0 && port <= 65535, "UDP listener reported an assigned port");
    relay.start ({boost::asio::ip::address_v4::loopback (), static_cast<std::uint16_t> (port)});

    const auto token = issue (verification);
    const auto json = nlohmann::json (token).dump ();
    std::unique_ptr<zlink_udp_client, decltype (&zlink_udp_client_destroy)> udp (
      zlink_udp_client_create (protocol_id, client_id), &zlink_udp_client_destroy);
    require (udp && zlink_udp_client_connect (udp.get (), token.data (), token.size ()) == 0,
             "submit UDP connect");
    receive_udp (
      *udp, [] (const auto &event) { return event.type == ZLINK_UDP_CONNECTED; },
      "establish UDP transport");

    const auto fallback_endpoint =
      zlink::framework::runtime::stream_host_service_test_access_t::fallback_endpoint (host);
    if (udp_kind || udp_compress) {
        require (udp_request (*udp, runtime, auth_packet, 1, json)
                   == stream_message_kind_t::response,
                 "authenticate UDP connection");
        if (udp_compress) {
            require (udp_request (*udp, runtime, "UnreliableContract", 2, "{}")
                       == stream_message_kind_t::response,
                     "receive UDP contract response");
            std::cout << "UDP compression rejected: " << session.rejected_compression << '\n';
            require (session.rejected_compression, "UDP unreliable submission rejects compression");
        } else {
            const std::array<std::uint8_t, 9> header{0xf2, 6, 0, 0, 7, 0, 0, 1, 'x'};
            if (scenario == "udp-kind6-prefix") {
                require (zlink_udp_client_send_unreliable (&*udp, 7, 0, header.size (),
                                                           header.data (), header.size ())
                           == ZLINK_UDP_SUBMIT_OK,
                         "submit prefixed UDP kind 6");
            } else {
                std::vector<std::uint8_t> frame{0, header.size (), 0, 0, 0, 0};
                frame.insert (frame.end (), header.begin (), header.end ());
                require (zlink_udp_client_send (&*udp, frame.data (), frame.size ()) == 0,
                         "submit UDP kind 6");
            }
            receive_udp (
              *udp, [] (const auto &event) { return event.type == ZLINK_UDP_DISCONNECTED; },
              "UDP kind 6 must close the connection");
        }
        udp.reset ();
        host.stop ();
        return 0;
    }
    if (tls_contract) {
        using boost::asio::ip::tcp;
        namespace ssl = boost::asio::ssl;
        boost::asio::io_context io;
        ssl::context tls (ssl::context::tls_client);
        ssl::stream<tcp::socket> socket (io, tls);
        socket.set_verify_mode (ssl::verify_none);
        auto port = std::stoul (fallback_endpoint.substr (fallback_endpoint.rfind (':') + 1));
        socket.next_layer ().connect (
          {boost::asio::ip::address_v4::loopback (), static_cast<std::uint16_t> (port)});
        socket.handshake (ssl::stream_base::client);
        const auto request = [&] (const char *name, std::uint64_t seq, const std::string &body) {
            const auto frame =
              runtime
                .encode_frame (stream_header_t (stream_message_kind_t::request,
                                                stream_codec_t::json,
                                                stream_header_flags_t::has_request_seq, seq, name),
                               zlink::message_t::from (body))
                .value ();
            boost::asio::write (socket, boost::asio::buffer (frame));
        };
        const auto read_header = [&] {
            std::array<std::uint8_t, 6> prefix{};
            boost::asio::read (socket, boost::asio::buffer (prefix));
            const auto header_size = (std::size_t (prefix[0]) << 8) | prefix[1];
            const auto body_size = (std::size_t (prefix[2]) << 24) | (std::size_t (prefix[3]) << 16)
                                   | (prefix[4] << 8) | prefix[5];
            std::vector<std::uint8_t> bytes (header_size + body_size);
            boost::asio::read (socket, boost::asio::buffer (bytes));
            require (header_size >= 5, "complete TLS STREAM header");
            bytes.resize (header_size);
            return bytes;
        };
        request (auth_packet, 1, json);
        while (read_header ()[1] == 5) {
        }
        request ("UnreliableContract", 2, "{}");
        auto header = read_header ();
        if (header[1] == 3)
            header = read_header ();
        std::cout << "UDP host TLS push kind: " << unsigned (header[1]) << '\n';
        require (header.size () >= 8 && header[1] == 6 && header[4] == 7 && header[5] == 0
                   && header[6] == 0,
                 "TLS alternative uses kind 6");
        udp.reset ();
        host.stop ();
        return 0;
    }

    connector::connector_options_t options;
    options.endpoint = fallback_endpoint;
    options.reconnect.enabled = false;
    options.skip_server_certificate_validation = true;
    auto reliable = connector::connector_factory_t::create (options);
    const auto connected = reliable.connect ();
    if (!connected)
        throw std::runtime_error (connected.error ()->message);
    std::cout << "PASS both transports connected before authentication\n";

    if (udp_first) {
        if (close_loser)
            reliable.close ();
        require (udp_request (*udp, runtime, auth_packet, 1, json)
                   == stream_message_kind_t::response,
                 "UDP authentication must accept an unspent token");
        require (udp_request (*udp, runtime, "Oversize", 3, "{}")
                   == stream_message_kind_t::response,
                 "oversize UDP session submission must leave the session open");
        require (udp_request (*udp, runtime, "BoundOversize", 5, "{}")
                   == stream_message_kind_t::response,
                 "oversize UDP bound session submission must leave the session open");
        require (session.session_size_error && session.bound_session_size_error,
                 "both UDP submissions must report invalid_operation with message_size");
        verify_udp_drops (*udp, runtime, metrics);
        if (!close_loser) {
            require (udp_request (*udp, runtime, "Barrier", 2, "{}")
                       == stream_message_kind_t::response,
                     "UDP authentication handler completed");
            const auto replay = reliable_request (reliable, auth_packet, json);
            require (!replay && replay.error ()->code == connector::error_code_t::remote_error
                       && replay.error ()->message.find ("Authentication failed.")
                            != std::string::npos,
                     "reliable authentication must reject the token committed by UDP");
        }
    } else {
        if (close_loser)
            udp.reset ();
        const auto accepted = reliable_request (reliable, auth_packet, json);
        require (accepted && accepted.value () == "ok",
                 "reliable authentication must accept an unspent token");
        if (!close_loser) {
            require (static_cast<bool> (reliable_request (reliable, "Barrier", "{}")),
                     "reliable authentication handler completed");
            require (
              udp_request (*udp, runtime, auth_packet, 1, json) == stream_message_kind_t::error,
              "UDP authentication must reject the token committed by the reliable transport");
        }
    }
    reliable.close ();
    udp.reset ();
    host.stop ();
    std::cout << "PASS " << scenario << '\n';
}
catch (const std::exception &error) {
    std::cerr << error.what () << '\n';
    return 1;
}
