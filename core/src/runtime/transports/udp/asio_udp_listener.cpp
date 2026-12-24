/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "transports/udp/asio_udp_listener.hpp"
#include "transports/udp/udp_stream_peer.hpp"
#include "sockets/stream/unreliable_channel_queue.hpp"
#include "transports/asio/asio_socket_lifecycle.hpp"

#include "core/io_thread.hpp"
#include "core/msg.hpp"
#include "core/session_base.hpp"
#include "sockets/common/socket_base.hpp"
#include "utils/ip_resolver.hpp"
#include "utils/debug_log.hpp"
#include "protocol/wire.hpp"
#include "issuer/include/zlink_udp_issuer.h"
#include "yojimbo_channel.h"

#include <boost/asio/ip/v6_only.hpp>
#include <chrono>
#include <cinttypes>

namespace
{
using boost::asio::ip::udp;
constexpr std::chrono::milliseconds tick_interval (16);
constexpr size_t receive_batch = 64;
// Eight per second preserves a sample of failed handshakes while bounding
// monitor traffic from unauthenticated datagrams independently of receive load.
constexpr size_t auth_events_per_window = 8;
constexpr std::chrono::seconds auth_window (1);

struct yojimbo_runtime_t
{
    const bool ready = InitializeYojimbo ();
    ~yojimbo_runtime_t () { if (ready) ShutdownYojimbo (); }
};

yojimbo::Address to_yojimbo (const udp::endpoint &endpoint_)
{
    const auto address = endpoint_.address ();
    if (address.is_v4 ()) {
        const auto bytes = address.to_v4 ().to_bytes ();
        return yojimbo::Address (bytes.data (), endpoint_.port ());
    }
    const auto bytes = address.to_v6 ().to_bytes ();
    uint16_t words[8];
    for (size_t i = 0; i < 8; ++i)
        words[i] = zlink::get_uint16 (bytes.data () + 2 * i);
    return yojimbo::Address (words, endpoint_.port ());
}

udp::endpoint to_asio (const yojimbo::Address &address_)
{
    using namespace boost::asio::ip;
    if (address_.GetType () == yojimbo::ADDRESS_IPV4) {
        address_v4::bytes_type bytes;
        std::copy_n (address_.GetAddress4 (), bytes.size (), bytes.begin ());
        return udp::endpoint (address_v4 (bytes), address_.GetPort ());
    }
    address_v6::bytes_type bytes;
    const uint16_t *words = address_.GetAddress6 ();
    for (size_t i = 0; i < 8; ++i)
        zlink::put_uint16 (bytes.data () + 2 * i, words[i]);
    return udp::endpoint (address_v6 (bytes), address_.GetPort ());
}

std::string uri (const yojimbo::Address &address_)
{
    char text[yojimbo::MaxAddressLength];
    return std::string ("udp://") + address_.ToString (text, sizeof text);
}

int set_socket_error (const boost::system::error_code &error_)
{
#if defined ZLINK_HAVE_WINDOWS
    errno = zlink::wsa_error_to_errno (error_.value ());
#else
    errno = error_.value ();
#endif
    return -1;
}
}

namespace zlink
{
class udp_stream_engine_t final : public i_engine
{
  public:
    udp_stream_engine_t (asio_udp_listener_t &listener_, int index_,
                         const endpoint_uri_pair_t &endpoint_) :
        _listener (listener_), _index (index_), _endpoint (endpoint_),
        _peer (std::make_shared<udp_stream_peer_t> ())
    {
        _pending_in.init ();
        _pending_out.init ();
    }

    ~udp_stream_engine_t () override
    {
        _pending_in.close ();
        _pending_out.close ();
    }

    bool has_handshake_stage () override { return true; }

    void plug (io_thread_t *, session_base_t *session_) override
    {
        _session = session_;
        if (_listener._peers[_index] != this) {
            _session->engine_error (false, connection_error);
            delete this;
            return;
        }
        _session->set_peer_max_message_bytes (zlink::unreliable::MaxPayloadBytes);
        try {
            _session->engine_ready ();
        } catch (const std::bad_alloc &) {
            fail_peer ();
        }
    }

    void terminate () override
    {
        _peer->close ();
        if (_listener._peers[_index] == this) {
            if (_session) {
                _session->flush ();
                _session->clear_transport_connection_id ();
            }
            emit_disconnected (ZLINK_DISCONNECT_UNKNOWN);
            _listener._peers[_index] = nullptr;
            _listener._server->DisconnectClient (_index);
        }
        delete this;
    }

    void disconnected (bool timed_out_)
    {
        _peer->close ();
        if (_session) {
            _session->flush ();
            _session->clear_transport_connection_id ();
        }
        emit_disconnected (timed_out_ ? ZLINK_DISCONNECT_TRANSPORT_ERROR
                                     : ZLINK_DISCONNECT_UNKNOWN);
        if (_session) {
            _session->engine_error (true, timed_out_ ? timeout_error
                                                     : connection_error);
            delete this;
        }
    }

    bool has_pending_output () const override
    {
        return _pending_out.size () != 0 || !_listener._budget[_index].Empty ();
    }
    bool restart_input () override { return true; }
    void restart_output () override {}
    const endpoint_uri_pair_t &get_endpoint () const override { return _endpoint; }
    std::shared_ptr<stream_unreliable_outbox_t> unreliable_outbox () const override
    {
        return _peer;
    }

    void service ()
    {
        try {
            pump ();
            send_packets ();
        } catch (const std::bad_alloc &) {
            fail_peer ();
            return;
        }
        // The session can destroy the engine when its output has drained.
        if (_session && _pipe_drained && !has_pending_output ()
            && _session->is_termination_drain_pending ())
            _session->finish_termination (false, _pipe_drained);
    }

  private:
    void fail_peer ()
    {
        _listener._server->DisconnectClient (_index);
    }

    void pump ()
    {
        if (!_session)
            return;
        receive_reliable ();
        receive_unreliable ();
        _session->flush ();
        send_reliable ();
    }

    void send_packets ()
    {
        auto &server = *_listener._server;
        // Reserve one of the two packets for channel 1 when a snapshot is queued.
        // Channel 0 keeps its full fragment budget in the other packet.
        bool sent_packet = false;
        _peer->send_from_pending ([&] (auto next_) {
            bool allocation_failed = false;
            std::vector<uint8_t> wire;
            yojimbo::UnreliablePacketSource source{1, [&] () -> yojimbo::Message * {
                if (!server.CanSendMessage (_index, 1))
                    return nullptr;
                try {
                    if (!next_ (wire))
                        return nullptr;
                    if (auto *message = zlink_udp::CreatePayload (
                          server, _index, 1, wire.data (), wire.size ()))
                        return message;
                } catch (const std::bad_alloc &) {
                    // Finish packing the messages whose ownership already transferred.
                }
                allocation_failed = true;
                return nullptr;
            }};
            sent_packet = server.SendPacket (_index, &source);
            if (allocation_failed)
                throw std::bad_alloc ();
            return static_cast<size_t> (source.serializedMessages);
        });
        zlink_udp::SendPacketsForTick ([&] { server.SendPacket (_index); }, sent_packet);
    }

    void emit_disconnected (uint64_t reason_)
    {
        blob_t rid;
        if (_session) {
            if (!_session->try_claim_transport_disconnected_event (_endpoint.connection_id))
                return;
            _session->snapshot_peer_routing_id (&rid);
        }
        _listener._socket->event_disconnected (
          _endpoint, reason_, rid.data (), rid.size ());
    }

    void receive_reliable ()
    {
        auto &server = *_listener._server;
        for (;;) {
            if (_pending_in.size () != 0 && _session->push_msg (&_pending_in) != 0)
                return;
            auto *message = server.ReceiveMessage (_index, 0);
            if (!message)
                return;
            if (zlink_udp::IsPayloadMessage (message)) {
                const auto bytes = zlink_udp::PayloadBytes (message);
                if (_pending_in.init_buffer (bytes.first, bytes.second) != 0) {
                    // init_buffer leaves the output invalid on allocation failure.
                    _pending_in.init ();
                    server.ReleaseMessage (_index, message);
                    throw std::bad_alloc ();
                }
            }
            server.ReleaseMessage (_index, message);
        }
    }

    void receive_unreliable ()
    {
        auto &server = *_listener._server;
        while (auto *message = server.ReceiveMessage (_index, 1)) {
            zlink::unreliable::UnreliableFrame frame;
            bool valid = false;
            if (zlink_udp::IsPayloadMessage (message)) {
                const auto bytes = zlink_udp::PayloadBytes (message);
                try {
                    valid = bytes.second <= zlink::unreliable::InlinePayloadBytes
                            && _incoming.ReceiveUnreliable (
                              bytes.first, bytes.second, frame);
                } catch (const std::bad_alloc &) {
                    server.ReleaseMessage (_index, message);
                    throw;
                }
            }
            server.ReleaseMessage (_index, message);
            const int64_t limit = _listener.options.maxmsgsize;
            if (!valid || (limit > 0 && frame.body.size () > static_cast<uint64_t> (limit)))
                continue;

            msg_t packet;
#ifdef ZLINK_BUILD_TESTS
            const bool fail_allocation =
              std::exchange (_listener._test_fail_inbound_allocation, false);
#else
            constexpr bool fail_allocation = false;
#endif
            if (fail_allocation || packet.init_size (6 + frame.body.size ()) != 0)
                throw std::bad_alloc ();
            auto *data = static_cast<unsigned char *> (packet.data ());
            put_uint16 (data, frame.header_length);
            put_uint32 (data + 2, static_cast<uint32_t> (frame.body.size () - frame.header_length));
            if (!frame.body.empty ())
                memcpy (data + 6, frame.body.data (), frame.body.size ());
            const zlink_stream_udp_message_info_t info = {
              0, frame.sequence, frame.binding_generation, frame.channel, 1};
            packet.set_stream_udp_message_info (info);
            // Reliable input remains pending on HWM. An unreliable input may be dropped.
            if (_pending_in.size () == 0)
                (void) _session->push_msg (&packet);
            packet.close ();
        }
    }

    void send_reliable ()
    {
        auto &server = *_listener._server;
        while (server.CanSendMessage (_index, 0)) {
            if (_pending_out.size () == 0 && _session->pull_msg (&_pending_out) != 0) {
                // A failed pull can leave the pipe delimiter in the output slot.
                _pending_out.init ();
                _pipe_drained = true;
                return;
            }
            _pipe_drained = false;
            const auto result = _listener._budget[_index].Submit (
              _pending_out.size (),
              [&] {
                  return zlink_udp::CreatePayload (
                    server, _index, 0,
                    static_cast<const uint8_t *> (_pending_out.data ()),
                    _pending_out.size ());
              },
              [&] (auto *message_) { server.SendMessage (_index, 0, message_); });
            if (result == zlink_udp::ReliableSendBudget::Result::Error)
                throw std::bad_alloc ();
            if (result == zlink_udp::ReliableSendBudget::Result::Busy)
                return;
            _pending_out.close ();
            _pending_out.init ();
        }
    }

    asio_udp_listener_t &_listener;
    const int _index;
    const endpoint_uri_pair_t _endpoint;
    const std::shared_ptr<udp_stream_peer_t> _peer;
    session_base_t *_session = nullptr;
    msg_t _pending_in;
    msg_t _pending_out;
    bool _pipe_drained = false;
    zlink::unreliable::ChannelLayer _incoming{zlink::unreliable::ChannelClockMilliseconds};
};

asio_udp_listener_t::asio_udp_listener_t (io_thread_t *io_thread_,
                                          socket_base_t *socket_,
                                          const options_t &options_) :
    own_t (io_thread_, options_),
    _io_thread (io_thread_), _socket (socket_),
    _datagrams (io_thread_->get_io_context ()),
    _timer (io_thread_->get_io_context ()),
    _adapter (
      [this] (const yojimbo::Address &to_, const uint8_t *data_, int size_) {
          send_datagram (to_, data_, size_);
      },
      [this] (int index_) { disconnected (index_); },
      [this] (int index_) { connected (index_); },
      [this] (const yojimbo::Address &from_) { token_rejected (from_); })
{
}

asio_udp_listener_t::~asio_udp_listener_t () = default;

int asio_udp_listener_t::set_local_address (const char *address_)
{
    const auto &config = options.stream_udp;
    if (!config.has_private_key || !config.has_protocol_id) {
        errno = EINVAL;
        return -1;
    }
    static const yojimbo_runtime_t runtime;
    if (!runtime.ready) {
        errno = EIO;
        return -1;
    }

    ip_resolver_options_t resolve_options;
    resolve_options.bindable (true).allow_dns (true).allow_nic_name (true)
      .ipv6 (options.ipv6).expect_port (true);
    ip_addr_t resolved = {};
    ip_resolver_t resolver (resolve_options);
    if (resolver.resolve (&resolved, address_) != 0)
        return -1;

    udp::endpoint bind_address;
    if (resolved.family () == AF_INET) {
        const auto *ipv4 = &resolved.ipv4;
        bind_address = udp::endpoint (
          boost::asio::ip::address_v4 (ntohl (ipv4->sin_addr.s_addr)),
          ntohs (ipv4->sin_port));
    } else {
        const auto *ipv6 = &resolved.ipv6;
        boost::asio::ip::address_v6::bytes_type bytes;
        memcpy (bytes.data (), &ipv6->sin6_addr, bytes.size ());
        bind_address = udp::endpoint (
          boost::asio::ip::address_v6 (bytes, ipv6->sin6_scope_id),
          ntohs (ipv6->sin6_port));
    }
    if (bind_address.address ().is_unspecified () && config.public_address.empty ()) {
        errno = EINVAL;
        return -1;
    }

    boost::system::error_code error;
    open_asio_socket (_datagrams, bind_address.protocol (), error);
    if (error)
        return set_socket_error (error);
    if (bind_address.protocol () == udp::v6 ()) {
        _datagrams.set_option (boost::asio::ip::v6_only (true), error);
        if (error)
            return set_socket_error (error);
    }
    _datagrams.bind (bind_address, error);
    if (error)
        return set_socket_error (error);
    _datagrams.non_blocking (true, error);
    if (error)
        return set_socket_error (error);
    if (options.rcvbuf > 0) {
        _datagrams.set_option (boost::asio::socket_base::receive_buffer_size (
                                 options.rcvbuf), error);
        if (error)
            return set_socket_error (error);
    }
    if (options.sndbuf > 0) {
        _datagrams.set_option (boost::asio::socket_base::send_buffer_size (
                                 options.sndbuf), error);
        if (error)
            return set_socket_error (error);
    }
    bind_address = _datagrams.local_endpoint (error);
    if (error)
        return set_socket_error (error);

    const auto local = to_yojimbo (bind_address);
    const auto advertised = config.public_address.empty ()
                              ? local : yojimbo::Address (config.public_address.c_str ());
    if (!advertised.IsValid () || advertised.GetPort () == 0
        || to_asio (advertised).address ().is_unspecified ()
        || to_asio (advertised).protocol () != bind_address.protocol ()) {
        errno = EINVAL;
        return -1;
    }

    _endpoint = uri (local);
    auto transport_config = zlink_udp::Config (config.protocol_id);
    // The issuer owns the fixed maximum; netcode adds the one-second issuer/netcode clock
    // difference, so 61 s is accepted and 62 s rejected (docs 02-udp-transport.md:112).
    transport_config.maxConnectTokenLifetime = ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS;
    _server.reset (new zlink_udp::FastTickServer (
      _allocator, config.private_key, advertised, transport_config, _adapter,
      zlink_udp::Now ()));
    if (!_server->StartWithTokenValidation (
          yojimbo::MaxClients, config.has_previous_private_key
                                ? config.previous_private_key : nullptr)) {
        _server.reset ();
        errno = EIO;
        return -1;
    }
#ifdef ZLINK_BUILD_TESTS
    _test_fail_inbound_allocation = debug_env_enabled ("ZLINK_TEST_UDP_FAIL_INBOUND_ALLOCATION");
    _test_disconnect_before_attach =
      debug_env_enabled ("ZLINK_TEST_UDP_DISCONNECT_BEFORE_ATTACH");
#endif
    _socket->event_listening (make_unconnected_bind_endpoint_pair (_endpoint),
                              _datagrams.native_handle ());
    return 0;
}

void asio_udp_listener_t::process_plug ()
{
    if (!_stopped) {
        register_term_acks (2);
        wait_for_datagrams ();
        _next_base_tick = clock_t::now () + tick_interval;
        schedule_tick (_next_base_tick);
    }
}

void asio_udp_listener_t::process_release_endpoint ()
{
    if (_stopped)
        return;
    _stopped = true;
    report_suppressed_token_rejections ();
    _server->Stop ();
    _server.reset ();
    boost::system::error_code error;
    _timer.cancel ();
    const fd_t fd = _datagrams.native_handle ();
    _datagrams.close (error);
    const auto endpoint = make_unconnected_bind_endpoint_pair (_endpoint);
    if (error)
        _socket->event_close_failed (endpoint, error.value ());
    else
        _socket->event_closed (endpoint, fd);
}

void asio_udp_listener_t::process_term (int linger_)
{
    process_release_endpoint ();
    own_t::process_term (linger_);
}

void asio_udp_listener_t::schedule_tick (clock_t::time_point deadline_)
{
    _timer.expires_at (deadline_);
    _timer.async_wait ([this] (const boost::system::error_code &error_) {
        if (_stopped || error_) {
            unregister_term_ack ();
            return;
        }
        tick (clock_t::now ());
    });
}

void asio_udp_listener_t::wait_for_datagrams ()
{
    _datagrams.async_wait (udp::socket::wait_read, [this] (const boost::system::error_code &error_) {
        if (_stopped || error_) {
            unregister_term_ack ();
            return;
        }
        receive_datagrams ();
        wait_for_datagrams ();
    });
}

void asio_udp_listener_t::receive_datagrams ()
{
    std::array<uint8_t, zlink_udp::Adapter::MaxDatagramBytes> buffer;
    for (size_t i = 0; i < receive_batch; ++i) {
        boost::system::error_code error;
        udp::endpoint from;
        const size_t bytes = _datagrams.receive_from (
          boost::asio::buffer (buffer), from, 0, error);
        if (error)
            break;
        const auto address = to_yojimbo (from);
        _fast_tick.ObserveDatagram (*_server, address, buffer.data (), bytes);
        _adapter.Push (address, buffer.data (), bytes);
    }
}

void asio_udp_listener_t::tick (clock_t::time_point started_)
{
    schedule_tick (zlink_udp::FastTickPolicy::RunScheduledTick (
      started_, _next_base_tick, tick_interval, [this, started_] (bool base_tick) {
        if (base_tick && _auth_events != 0 && started_ >= _auth_window_end)
            report_suppressed_token_rejections ();

        const double now = zlink_udp::Now ();
        _server->AdvanceTime (now);
        _server->ReceivePackets ();

        bool recent_upload = false;
        for (std::size_t index = 0; index < _peers.size (); ++index) {
            auto *peer = _peers[index];
            if (!peer)
                continue;
            const int slot = static_cast<int> (index);
            recent_upload |= _fast_tick.ObserveReceiveProgress (*_server, slot, now);
            if (base_tick) {
                _fast_tick.NoteSent (*_server, slot);
                peer->service ();
            } else {
                _fast_tick.SendFast (*_server, slot, now);
            }
        }
        return recent_upload;
      }));
}

void asio_udp_listener_t::send_datagram (const yojimbo::Address &to_,
                                         const uint8_t *data_, int size_)
{
    boost::system::error_code error;
    _datagrams.send_to (boost::asio::buffer (data_, size_), to_asio (to_), 0, error);
}

void asio_udp_listener_t::connected (int index_)
{
    std::unique_ptr<udp_stream_engine_t> engine;
    session_base_t *session;
    try {
        char address[NETCODE_MAX_ADDRESS_STRING_LENGTH];
        const yojimbo::Address peer_address (netcode_address_to_string (
          _server->GetClientAddress (index_), address));
        const endpoint_uri_pair_t endpoint (_endpoint, uri (peer_address), endpoint_type_bind);
        engine = std::make_unique<udp_stream_engine_t> (*this, index_, endpoint);
        session = session_base_t::create (_io_thread, false, _socket, options, nullptr);
    } catch (const std::bad_alloc &) {
        _server->DisconnectClient (index_);
        return;
    }
    _peers[index_] = engine.get ();
    session->inc_seqnum ();
    launch_child (session);
    send_attach (session, engine.release (), false);
    _socket->event_accepted (_peers[index_]->get_endpoint (), _datagrams.native_handle ());
#ifdef ZLINK_BUILD_TESTS
    if (std::exchange (_test_disconnect_before_attach, false))
        _server->DisconnectClient (index_);
#endif
}

void asio_udp_listener_t::disconnected (int index_)
{
    _fast_tick.Reset (index_);
    auto *peer = std::exchange (_peers[index_], nullptr);
    if (peer) {
        const bool timed_out = _server->GetClientDisconnectReason (index_)
                               == yojimbo::YOJIMBO_SERVER_CLIENT_DISCONNECT_REASON_TIMED_OUT;
        peer->disconnected (timed_out);
    }
}

void asio_udp_listener_t::token_rejected (const yojimbo::Address &from_)
{
    if (_auth_events == 0)
        _auth_window_end = std::chrono::steady_clock::now () + auth_window;
    if (_auth_events == auth_events_per_window) {
        ++_auth_events_suppressed;
        return;
    }
    ++_auth_events;
    _socket->event_handshake_failed_auth (
      endpoint_uri_pair_t (_endpoint, uri (from_), endpoint_type_bind), EACCES);
}

void asio_udp_listener_t::report_suppressed_token_rejections ()
{
    if (_auth_events_suppressed != 0) {
        debug_fprintf ("ZLINK_DEBUG_UDP_AUTH", nullptr,
                       "udp_auth_events_suppressed endpoint=%s count=%" PRIu64,
                       _endpoint.c_str (), _auth_events_suppressed);
    }
    _auth_events_suppressed = 0;
    _auth_events = 0;
}
}
