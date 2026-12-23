/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "transports/udp/quic_listener.hpp"
#include "transports/udp/quic_datagram_limit.hpp"
#include "transports/udp/quic_listener_test_hook.hpp"
#include "transports/udp/quic_send_buffers.hpp"

#include "core/session_base.hpp"
#include "sockets/common/socket_base.hpp"
#include "sockets/stream/stream_unreliable_outbox.hpp"
#include "utils/err.hpp"
#include "utils/ip.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <iterator>
#include <list>
#include <memory>
#include <mutex>
#include <new>
#include <utility>
#include <vector>

namespace
{
const char stream_alpn[] = "zlink-stream/1";
// Keep credit for two maximum-size reliable frames.
constexpr uint32_t receive_window = 128 * 1024;
constexpr int linger_timer_id = 1;
constexpr int handshake_timer_id = 1;

QUIC_STATUS configure_server_defaults (const QUIC_API_TABLE &api_)
{
    // msquic/src/core/binding.c:1225 checks the version and queues VN
    // before listener selection at binding.c:530. Listener configuration
    // version settings are unavailable at that point.

    const uint32_t v1 = 1;
    const QUIC_VERSION_SETTINGS versions = {&v1, &v1, &v1, 1, 1, 1};
    const QUIC_STATUS status =
      api_.SetParam (nullptr, QUIC_PARAM_GLOBAL_VERSION_SETTINGS, sizeof versions, &versions);
    if (QUIC_FAILED (status))
        return status;

    // New server connections inherit the global window before listener selection.
    QUIC_SETTINGS settings = {};
    settings.IsSet.ConnFlowControlWindow = TRUE;
    settings.ConnFlowControlWindow = receive_window;
    return api_.SetParam (nullptr, QUIC_PARAM_GLOBAL_SETTINGS, sizeof settings, &settings);
}

std::mutex server_api_mutex;
const QUIC_API_TABLE *server_api = nullptr;
size_t server_api_refs = 0;

QUIC_STATUS acquire_server_api (const QUIC_API_TABLE *&api_)
{
    const std::lock_guard<std::mutex> lock (server_api_mutex);
    if (server_api_refs == 0) {
        const QUIC_API_TABLE *api = nullptr;
        QUIC_STATUS status = MsQuicOpen2 (&api);
        if (QUIC_FAILED (status))
            return status;

        // The last API close clears the settings (library.c:740,868).
        status = configure_server_defaults (*api);
        if (QUIC_FAILED (status)) {
            MsQuicClose (api);
            return status;
        }
        server_api = api;
    }

    ++server_api_refs;
    api_ = server_api;
    return QUIC_STATUS_SUCCESS;
}

void release_server_api ()
{
    const std::lock_guard<std::mutex> lock (server_api_mutex);
    zlink_assert (server_api_refs > 0);
    if (--server_api_refs == 0) {
        MsQuicClose (server_api);
        server_api = nullptr;
    }
}

std::string udp_uri (const QUIC_ADDR &address_)
{
    const bool ipv4 = QuicAddrGetFamily (&address_) == AF_INET;
    const auto *sa = ipv4 ? reinterpret_cast<const sockaddr *> (&address_.Ipv4)
                          : reinterpret_cast<const sockaddr *> (&address_.Ipv6);
    const zlink::zlink_socklen_t length = ipv4 ? sizeof address_.Ipv4 : sizeof address_.Ipv6;
    std::string uri;
    const zlink::tcp_address_t address (sa, length);
    if (address.to_string (uri) == 0)
        uri.replace (0, 3, "udp");
    return uri;
}

int validate_local_address (QUIC_ADDR address_, zlink::zlink_socklen_t length_)
{
    if (QuicAddrIsWildCard (&address_))
        return 0;

    // MsQuic binds a wildcard socket and filters this address in software.
    // Check that the address can be bound without claiming the requested port.
    const auto family = QuicAddrGetFamily (&address_);
    const auto socket = zlink::open_socket (family, SOCK_DGRAM, IPPROTO_UDP);
    if (socket == zlink::retired_fd)
        return -1;
    if (family == AF_INET6)
        zlink::enable_ipv4_mapping (socket);
    QuicAddrSetPort (&address_, 0);
    const int rc =
      zlink::bind_socket (socket, reinterpret_cast<const sockaddr *> (&address_), length_);
    if (rc == 0)
        return zlink::close_socket (socket);

    const int error = errno;
    zlink::close_socket (socket);
    errno = error;
    return rc;
}

int bind_error (QUIC_STATUS status_)
{
    switch (status_) {
#if !defined ZLINK_HAVE_WINDOWS
        case QUIC_STATUS_ADDRESS_IN_USE:
#endif
        case QUIC_STATUS_ALPN_IN_USE:
            return EADDRINUSE;
        case QUIC_STATUS_OUT_OF_MEMORY:
            return ENOMEM;
#if !defined ZLINK_HAVE_WINDOWS
        case QUIC_STATUS_ADDRESS_NOT_AVAILABLE:
            return EADDRNOTAVAIL;
#endif
        default:
            break;
    }
#if defined ZLINK_HAVE_WINDOWS
    if (HRESULT_FACILITY (status_) == FACILITY_WIN32) {
        const int error = HRESULT_CODE (status_);
        if (error == WSAEADDRINUSE || error == WSAEADDRNOTAVAIL)
            return zlink::wsa_error_to_errno (error);
    }
#endif
    return EINVAL;
}
}

namespace zlink
{
#ifdef ZLINK_BUILD_TESTS
static std::atomic<quic_receive_blocked_test_hook_fn>
  quic_receive_blocked_test_hook{nullptr};

void set_quic_receive_blocked_test_hook (quic_receive_blocked_test_hook_fn hook_)
{
    quic_receive_blocked_test_hook.store (hook_, std::memory_order_release);
}
#endif

struct quic_listener_t::connection_t final : i_engine, io_object_t
{
    struct receive_t
    {
        receive_t (const QUIC_BUFFER *buffers_, uint32_t count_, uint64_t size_) :
            buffers (buffers_, buffers_ + count_), size (size_)
        {
        }

        std::vector<QUIC_BUFFER> buffers;
        uint64_t size;
        size_t index = 0;
    };

    struct send_t
    {
        send_t ()
        {
            const int rc = message.init ();
            errno_assert (rc == 0);
        }

        ~send_t ()
        {
            credit.complete (&message);
            const int rc = message.close ();
            errno_assert (rc == 0);
        }

        msg_t message;
        pipe_t::transport_read_t credit;
        QUIC_BUFFER buffer;
        std::unique_ptr<QUIC_BUFFER[]> extra_buffers;
        size_t remaining = 0;
        std::list<send_t>::iterator position;
    };

    struct datagram_input_t
    {
        explicit datagram_input_t (const QUIC_BUFFER &buffer_) : size (buffer_.Length)
        {
            memcpy (wire.data (), buffer_.Buffer, size);
        }

        size_t size;
        std::array<uint8_t, unreliable::InlinePayloadBytes> wire;
    };

    struct datagram_send_t
    {
        explicit datagram_send_t (std::vector<uint8_t> &wire_) : wire (std::move (wire_))
        {
            buffer = {static_cast<uint32_t> (wire.size ()), wire.data ()};
        }

        std::vector<uint8_t> wire;
        QUIC_BUFFER buffer;
    };

    connection_t (quic_listener_t &owner_, HQUIC handle_, const QUIC_ADDR &remote_) :
        io_object_t (owner_._io_thread),
        owner (owner_),
        handle (handle_),
        remote (remote_)
    {
        outbox->set_datagram_limit (0);
    }

    bool has_handshake_stage () override { return true; }

    void plug (io_thread_t *, session_base_t *session_) override
    {
        session = session_;
        session->engine_ready ();
        restart_output ();
    }

    void terminate () override
    {
        session = nullptr;
        shutdown (owner._termination_linger == 0
                    ? QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT
                    : QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
    }

    bool has_pending_output () const override { return !sends.empty (); }

    std::shared_ptr<stream_unreliable_outbox_t> unreliable_outbox () const override
    {
        return outbox;
    }

    bool restart_input () override
    {
        if (!receive || !session || closing)
            return true;

        msg_t chunk;
        const int init_rc = chunk.init ();
        errno_assert (init_rc == 0);
        while (receive->index != receive->buffers.size ()) {
            auto &buffer = receive->buffers[receive->index];
            uint32_t size = buffer.Length;
            // The STREAM parser checks the reassembled PACKET separately.
            if (owner.options.maxmsgsize > 0)
                size = std::min<uint64_t> (size, owner.options.maxmsgsize);

            void *reservation = nullptr;
            if (session_base_t::reserve_decoder_frame (
                  session, size, 0, &reservation) != 0) {
#ifdef ZLINK_BUILD_TESTS
                if (const auto hook = quic_receive_blocked_test_hook.load (
                      std::memory_order_acquire); hook && errno == EAGAIN)
                    hook (chunk.size ());
#endif
                session->flush ();
                return true;
            }

            // The pipe message must outlive StreamReceiveComplete.
            if (chunk.init_buffer (buffer.Buffer, size) != 0) {
                session_base_t::release_decoder_frame (session, reservation);
                fail_stream ();
                return false;
            }
            if (session->push_msg_with_decoder_reservation (
                  &chunk, &reservation) != 0) {
                session_base_t::release_decoder_frame (session, reservation);
                const int rc = chunk.close ();
                errno_assert (rc == 0);
                session->flush ();
                return true;
            }
            buffer.Buffer += size;
            buffer.Length -= size;
            if (buffer.Length == 0)
                ++receive->index;
        }

        session->flush ();
        const auto size = receive->size;
        receive.reset ();
        owner._api->StreamReceiveComplete (stream, size);
        return true;
    }

    void restart_output () override
    {
        std::vector<uint8_t> datagram_wire;
        try {
            while (session && !closing) {
                if (prefer_datagram && send_datagram (datagram_wire)) {
                    prefer_datagram = false;
                } else if (send_reliable ()) {
                    prefer_datagram = true;
                } else if (!prefer_datagram && send_datagram (datagram_wire)) {
                    prefer_datagram = false;
                } else {
                    break;
                }
            }
        } catch (const std::bad_alloc &) {
            fail_stream ();
        }

        if (stream && session && !closing && session->is_termination_drain_pending ()
            && !has_pending_output ())
            session->finish_termination ();
    }

    bool send_reliable ()
    {
        if (!stream)
            return false;

        send_t input;
        if (session->pull_msg_for_transport (&input.message, input.credit) != 0)
            return false;

        sends.emplace_back ();
        const auto pending = std::prev (sends.end ());
        const int rc = pending->message.move (input.message);
        errno_assert (rc == 0);
        pending->credit = std::exchange (input.credit, pipe_t::transport_read_t ());
        pending->position = pending;
        const size_t size = pending->message.size ();
        const size_t count = quic::send_buffer_count (size);
        QUIC_BUFFER *buffers = &pending->buffer;
        if (count > 1) {
            pending->extra_buffers.reset (new (std::nothrow) QUIC_BUFFER[count]);
            buffers = pending->extra_buffers.get ();
        }
        if (buffers) {
            quic::make_send_buffers (
              static_cast<uint8_t *> (pending->message.data ()), size, buffers);
            // MsQuic caps each request at UINT32_MAX (api.c:1199-1211).
            // It assigns consecutive stream offsets in submission order
            // (api.c:1249-1263, stream_send.c:608-634,552-553).
            pending->remaining = quic::submit_send_buffers (
              buffers, count, [this, &pending] (QUIC_BUFFER *buffer_) {
                  return QUIC_SUCCEEDED (owner._api->StreamSend (
                    stream, buffer_, 1, QUIC_SEND_FLAG_NONE, &*pending));
              });
        }
        if (pending->remaining != count) {
            fail_stream ();
            release_completed_send (*pending);
        }
        return true;
    }

    bool send_datagram (std::vector<uint8_t> &wire_)
    {
        wire_.clear ();
        if (!outbox->take_datagram (wire_))
            return false;
        if (wire_.empty ())
            return true;

        // Bound MsQuic's borrowed buffers by the size of one complete
        // outbox drain: at most one frame per channel.
        if (datagrams_in_flight < unreliable::ChannelLayer::ChannelCount) {
            std::unique_ptr<datagram_send_t> send (
              new (std::nothrow) datagram_send_t (wire_));
            if (send && QUIC_SUCCEEDED (owner._api->DatagramSend (
                          handle, &send->buffer, 1, QUIC_SEND_FLAG_CANCEL_ON_BLOCKED,
                          send.get ()))) {
                ++datagrams_in_flight;
                (void) send.release ();
                return true;
            }
        }
        complete_datagram (nullptr, QUIC_DATAGRAM_SEND_CANCELED);
        return true;
    }

    void receive_datagram (const datagram_input_t &input_)
    {
        if (!session || closing)
            return;

        try {
            unreliable::UnreliableFrame frame;
            if (!incoming_datagrams.ReceiveUnreliable (input_.wire.data (), input_.size, frame))
                return;
            const auto limit = owner.options.maxmsgsize;
            if (limit > 0 && frame.body.size () > static_cast<uint64_t> (limit))
                return;

            msg_t packet;
            if (stream_unreliable_outbox_t::init_unreliable_packet (&packet, frame) != 0)
                return;
            if (session->push_msg (&packet) == 0)
                session->flush ();
            packet.close ();
        } catch (const std::bad_alloc &) {
            // An unreliable receive can be discarded when memory is exhausted.
        }
    }

    void complete_datagram (datagram_send_t *send_, QUIC_DATAGRAM_SEND_STATE state_)
    {
        if (send_) {
            zlink_assert (datagrams_in_flight != 0);
            --datagrams_in_flight;
            delete send_;
        }
        if (state_ == QUIC_DATAGRAM_SEND_CANCELED)
            outbox->record_discard ();
    }

    void fail_stream ()
    {
        disconnect_reason = ZLINK_DISCONNECT_TRANSPORT_ERROR;
        shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
    }

    bool release_completed_send (send_t &send_)
    {
        if (send_.remaining != 0)
            return false;
        sends.erase (send_.position);
        return true;
    }

    void complete_send (send_t &send_, bool canceled_)
    {
        if (canceled_ && !closing)
            fail_stream ();
        zlink_assert (send_.remaining > 0);
        --send_.remaining;
        if (release_completed_send (send_))
            restart_output ();
    }

    const endpoint_uri_pair_t &get_endpoint () const override { return endpoint; }

    void start_handshake_timer (int interval_)
    {
        if (interval_ > 0) {
            add_timer (interval_, handshake_timer_id);
            handshake_timer = true;
        }
    }

    void stop_handshake_timer ()
    {
        if (handshake_timer) {
            cancel_timer (handshake_timer_id);
            handshake_timer = false;
        }
    }

    void mark_closing ()
    {
        if (closing)
            return;
        closing = true;
        outbox->close ();
        receive.reset ();
        stop_handshake_timer ();
        // Block submissions and RID publication on this route. The socket
        // owner resets its packet parser when it detaches the pipe.
        if (route)
            route->close_stream_route ();
    }

    void shutdown (QUIC_CONNECTION_SHUTDOWN_FLAGS flags_)
    {
        if (!closing || flags_ == QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT) {
            mark_closing ();
            owner._api->ConnectionShutdown (handle, flags_, 0);
        }
    }

    void timer_event (int id_) override
    {
        zlink_assert (id_ == handshake_timer_id);
        handshake_timer = false;
        owner.handshake_failed (endpoint, QUIC_STATUS_CONNECTION_TIMEOUT);
        shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
    }

    quic_listener_t &owner;
    const HQUIC handle;
    const QUIC_ADDR remote;
    endpoint_uri_pair_t endpoint;
    session_base_t *session = nullptr;
    HQUIC stream = nullptr;
    std::unique_ptr<receive_t> receive;
    std::list<send_t> sends;
    const std::shared_ptr<stream_unreliable_outbox_t> outbox =
      std::make_shared<stream_unreliable_outbox_t> ();
    unreliable::ChannelLayer incoming_datagrams;
    size_t datagrams_in_flight = 0;
    bool prefer_datagram = false;
    // Both pipe ends share the socket-assigned RID. Hold the pipe through
    // QUIC shutdown so the ordered disconnect command can use that same RID.
    pipe_t *route = nullptr;
    bool closing = false;
    bool handshake_timer = false;
    uint64_t disconnect_reason = ZLINK_DISCONNECT_UNKNOWN;
};

quic_listener_t::quic_listener_t (io_thread_t *io_thread_,
                                 socket_base_t *socket_,
                                 const options_t &options_) :
    own_t (io_thread_, options_),
    io_object_t (io_thread_),
    _io_thread (io_thread_),
    _socket (socket_)
{
}

quic_listener_t::~quic_listener_t ()
{
    zlink_assert (_connections.empty () && _slots.load () == 0);
    if (_listener)
        _api->ListenerClose (_listener);
    if (_configuration)
        _api->ConfigurationClose (_configuration);
    if (_registration)
        _api->RegistrationClose (_registration);
    if (_api)
        release_server_api ();
}

int quic_listener_t::set_local_address (const char *address_)
{
    if (options.tls_cert.empty () || options.tls_key.empty ()
        || (options.tls_require_client_cert && options.tls_ca.empty ()
            && !options.tls_trust_system)) {
        errno = EINVAL;
        return -1;
    }

    tcp_address_t address;
    if (address.resolve (address_, true, options.ipv6) != 0)
        return -1;
    QUIC_ADDR local = {};
    if (address.family () == AF_INET)
        memcpy (&local.Ipv4, address.addr (), sizeof local.Ipv4);
    else
        memcpy (&local.Ipv6, address.addr (), sizeof local.Ipv6);
    if (validate_local_address (local, address.addrlen ()) != 0)
        return -1;

    const QUIC_REGISTRATION_CONFIG registration = {
      "zlink", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    QUIC_BUFFER alpn = {
      sizeof stream_alpn - 1,
      reinterpret_cast<uint8_t *> (const_cast<char *> (stream_alpn))};
    QUIC_SETTINGS settings = {};
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = TRUE;
    settings.IsSet.ServerResumptionLevel = TRUE;
    settings.ServerResumptionLevel = QUIC_SERVER_NO_RESUME;
    settings.IsSet.PeerBidiStreamCount = TRUE;
    settings.PeerBidiStreamCount = 1;
    settings.IsSet.PeerUnidiStreamCount = TRUE;
    settings.PeerUnidiStreamCount = 0;
    // Keep pipe credit charged until msquic no longer needs the send buffer.
    settings.IsSet.SendBufferingEnabled = TRUE;
    settings.SendBufferingEnabled = FALSE;
    settings.IsSet.StreamRecvWindowDefault = TRUE;
    settings.StreamRecvWindowDefault = receive_window;
    settings.IsSet.ConnFlowControlWindow = TRUE;
    settings.ConnFlowControlWindow = receive_window;
    // Core applies the absolute HANDSHAKE_IVL deadline on its I/O thread.
    settings.IsSet.HandshakeIdleTimeoutMs = TRUE;
    settings.HandshakeIdleTimeoutMs = 0;

    QUIC_CERTIFICATE_FILE certificate = {
      options.tls_key.c_str (), options.tls_cert.c_str ()};
    QUIC_CERTIFICATE_FILE_PROTECTED protected_certificate = {
      options.tls_key.c_str (), options.tls_cert.c_str (), options.tls_password.c_str ()};
    QUIC_CREDENTIAL_CONFIG credentials = {};
    if (options.tls_password.empty ()) {
        credentials.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE;
        credentials.CertificateFile = &certificate;
    } else {
        credentials.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE_PROTECTED;
        credentials.CertificateFileProtected = &protected_certificate;
    }
    if (options.tls_require_client_cert) {
        credentials.Flags |= QUIC_CREDENTIAL_FLAG_REQUIRE_CLIENT_AUTHENTICATION;
        if (!options.tls_ca.empty ()) {
            credentials.Flags |= QUIC_CREDENTIAL_FLAG_SET_CA_CERTIFICATE_FILE;
            credentials.CaCertificateFile = options.tls_ca.c_str ();
        }
    }

    QUIC_STATUS status = acquire_server_api (_api);
    if (QUIC_SUCCEEDED (status))
        status = _api->RegistrationOpen (&registration, &_registration);
    if (QUIC_SUCCEEDED (status))
        status = _api->ConfigurationOpen (_registration, &alpn, 1, &settings,
                                          sizeof settings, nullptr, &_configuration);
    if (QUIC_SUCCEEDED (status))
        status = _api->ConfigurationLoadCredential (_configuration, &credentials);
    if (QUIC_SUCCEEDED (status))
        status = _api->ListenerOpen (_registration, on_listener, this, &_listener);
    if (QUIC_SUCCEEDED (status))
        status = _api->ListenerStart (_listener, &alpn, 1, &local);
    if (QUIC_FAILED (status)) {
        errno = bind_error (status);
        return -1;
    }

    uint32_t address_size = sizeof local;
    status = _api->GetParam (_listener, QUIC_PARAM_LISTENER_LOCAL_ADDRESS, &address_size, &local);
    zlink_assert (QUIC_SUCCEEDED (status));
    _endpoint = udp_uri (local);
    _socket->event_listening (make_unconnected_bind_endpoint_pair (_endpoint), retired_fd);
    _accepting.store (true, std::memory_order_release);
    return 0;
}

bool quic_listener_t::reserve_slot ()
{
    if (!_accepting.load (std::memory_order_acquire))
        return false;
    int count = _slots.load (std::memory_order_relaxed);
    while (count < options.stream_udp_max_connections) {
        if (_slots.compare_exchange_weak (count, count + 1, std::memory_order_relaxed))
            return true;
    }
    return false;
}

void quic_listener_t::post (callback_event event_, void *subject_, QUIC_STATUS status_,
                            void *data_, uint16_t max_datagram_wire_size_)
{
    command_t command;
    command.destination = this;
    command.type = command_t::quic_callback;
    command.args.quic_callback = {subject_, data_, static_cast<uint32_t> (status_),
                                  max_datagram_wire_size_,
                                  static_cast<unsigned char> (event_)};
    // ListenerClose.md and ConnectionClose.md make Close the final call on
    // the handle. Once Close returns its callbacks can no longer post here.
    inc_seqnum ();
    send_prepared_command (command);
}

QUIC_STATUS QUIC_API quic_listener_t::on_listener (
  HQUIC, void *context_, QUIC_LISTENER_EVENT *event_)
{
    auto &self = *static_cast<quic_listener_t *> (context_);
    switch (event_->Type) {
        case QUIC_LISTENER_EVENT_NEW_CONNECTION: {
            // Returning failure leaves the handle with msquic (ConnectionClose.md).
            if (!self.reserve_slot ())
                return QUIC_STATUS_CONNECTION_REFUSED;
            const auto &incoming = event_->NEW_CONNECTION;
            connection_t *connection;
            try {
                connection = new connection_t (
                  self, incoming.Connection, *incoming.Info->RemoteAddress);
            } catch (const std::bad_alloc &) {
                self._slots.fetch_sub (1, std::memory_order_relaxed);
                return QUIC_STATUS_OUT_OF_MEMORY;
            }
            self._api->SetCallbackHandler (incoming.Connection,
                                           reinterpret_cast<void *> (on_connection), connection);
            self.post (callback_event::opened, connection);
            break;
        }
        case QUIC_LISTENER_EVENT_STOP_COMPLETE:
            self.post (callback_event::listener_stopped);
            break;
        default:
            break;
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API quic_listener_t::on_connection (
  HQUIC handle_, void *context_, QUIC_CONNECTION_EVENT *event_)
{
    auto &connection = *static_cast<connection_t *> (context_);
    auto &owner = connection.owner;
    switch (event_->Type) {
        case QUIC_CONNECTION_EVENT_CONNECTED: {
            BOOLEAN datagrams = FALSE;
            uint32_t size = sizeof datagrams;
            const auto status = owner._api->GetParam (
              handle_, QUIC_PARAM_CONN_DATAGRAM_SEND_ENABLED, &size, &datagrams);
            if (QUIC_SUCCEEDED (status) && datagrams)
                owner.post (callback_event::datagram_limit, &connection,
                            QUIC_STATUS_SUCCESS, nullptr,
                            quic::initial_datagram_limit (*owner._api, handle_));
            owner.post (callback_event::connected, &connection,
                        QUIC_SUCCEEDED (status) && datagrams ? QUIC_STATUS_SUCCESS
                                                           : QUIC_STATUS_PROTOCOL_ERROR);
            break;
        }
        case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_TRANSPORT:
            owner.post (callback_event::transport_shutdown, &connection,
                        event_->SHUTDOWN_INITIATED_BY_TRANSPORT.Status);
            break;
        case QUIC_CONNECTION_EVENT_SHUTDOWN_INITIATED_BY_PEER:
            owner.post (callback_event::peer_shutdown, &connection);
            break;
        case QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE:
            owner.post (callback_event::connection_complete, &connection);
            break;
        case QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED: {
            auto &started = event_->PEER_STREAM_STARTED;
            // Keep the sole peer stream credit until the connection closes.
            started.Flags |= QUIC_STREAM_OPEN_FLAG_DELAY_ID_FC_UPDATES;
            owner._api->SetCallbackHandler (
              started.Stream, reinterpret_cast<void *> (on_stream), &connection);
            owner.post (callback_event::stream_opened, &connection,
                        QUIC_STATUS_SUCCESS, started.Stream);
            break;
        }
        case QUIC_CONNECTION_EVENT_DATAGRAM_STATE_CHANGED: {
            const auto &state = event_->DATAGRAM_STATE_CHANGED;
            owner.post (callback_event::datagram_limit, &connection,
                        QUIC_STATUS_SUCCESS, nullptr,
                        state.SendEnabled ? state.MaxSendLength : 0);
            break;
        }
        case QUIC_CONNECTION_EVENT_DATAGRAM_RECEIVED: {
            const auto &buffer = *event_->DATAGRAM_RECEIVED.Buffer;
            if (buffer.Length >= unreliable::ChannelLayer::PrefixBytes
                && buffer.Length <= unreliable::InlinePayloadBytes) {
                auto *input = new (std::nothrow) connection_t::datagram_input_t (buffer);
                if (input)
                    owner.post (callback_event::datagram_received, &connection,
                                QUIC_STATUS_SUCCESS, input);
            }
            break;
        }
        case QUIC_CONNECTION_EVENT_DATAGRAM_SEND_STATE_CHANGED: {
            auto &send = event_->DATAGRAM_SEND_STATE_CHANGED;
            // MsQuic returns the buffer at SENT or CANCELED (datagram.c:115-138).
            // It keeps the updated context for any later ACK or loss report.
            if (send.ClientContext && (send.State == QUIC_DATAGRAM_SEND_SENT
                                       || send.State == QUIC_DATAGRAM_SEND_CANCELED)) {
                owner.post (callback_event::datagram_released, &connection, send.State,
                            std::exchange (send.ClientContext, nullptr));
            }
            break;
        }
        default:
            break;
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API quic_listener_t::on_stream (
  HQUIC, void *context_, QUIC_STREAM_EVENT *event_)
{
    auto &connection = *static_cast<connection_t *> (context_);
    auto &owner = connection.owner;
    switch (event_->Type) {
        case QUIC_STREAM_EVENT_RECEIVE: {
            const auto &receive = event_->RECEIVE;
            if (receive.BufferCount == 0)
                break;
            try {
                auto *handoff = new connection_t::receive_t (
                  receive.Buffers, receive.BufferCount, receive.TotalBufferLength);
                owner.post (callback_event::stream_received, &connection,
                            QUIC_STATUS_SUCCESS, handoff);
                return QUIC_STATUS_PENDING;
            } catch (const std::bad_alloc &) {
                owner.post (callback_event::stream_peer_closed, &connection,
                            QUIC_STATUS_OUT_OF_MEMORY);
            }
            break;
        }
        case QUIC_STREAM_EVENT_SEND_COMPLETE:
            owner.post (callback_event::stream_sent, &connection,
                        event_->SEND_COMPLETE.Canceled ? QUIC_STATUS_ABORTED
                                                        : QUIC_STATUS_SUCCESS,
                        event_->SEND_COMPLETE.ClientContext);
            break;
        case QUIC_STREAM_EVENT_PEER_SEND_SHUTDOWN:
            owner.post (callback_event::stream_peer_closed, &connection);
            break;
        case QUIC_STREAM_EVENT_PEER_SEND_ABORTED:
        case QUIC_STREAM_EVENT_PEER_RECEIVE_ABORTED:
            owner.post (callback_event::stream_peer_closed, &connection, QUIC_STATUS_ABORTED);
            break;
        case QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE:
            owner.post (callback_event::stream_complete, &connection);
            break;
        default:
            break;
    }
    return QUIC_STATUS_SUCCESS;
}

void quic_listener_t::handshake_failed (const endpoint_uri_pair_t &endpoint_,
                                       QUIC_STATUS status_)
{
    switch (status_) {
        case QUIC_STATUS_BAD_CERTIFICATE:
        case QUIC_STATUS_UNSUPPORTED_CERTIFICATE:
        case QUIC_STATUS_REVOKED_CERTIFICATE:
        case QUIC_STATUS_EXPIRED_CERTIFICATE:
        case QUIC_STATUS_UNKNOWN_CERTIFICATE:
        case QUIC_STATUS_REQUIRED_CERTIFICATE:
        case QUIC_STATUS_TLS_ALERT (QUIC_TLS_ALERT_CODE_UNKNOWN_CA):
        case QUIC_STATUS_TLS_ALERT (QUIC_TLS_ALERT_CODE_ACCESS_DENIED):
        case QUIC_STATUS_CERT_EXPIRED:
        case QUIC_STATUS_CERT_UNTRUSTED_ROOT:
        case QUIC_STATUS_CERT_NO_CERT:
            _socket->event_handshake_failed_auth (endpoint_, EACCES);
            break;
        case QUIC_STATUS_CONNECTION_TIMEOUT:
            _socket->event_handshake_failed_no_detail (endpoint_, ETIMEDOUT);
            break;
        default:
            _socket->event_handshake_failed_no_detail (endpoint_, EPROTO);
            break;
    }
}

void quic_listener_t::admit (connection_t &connection_)
{
    connection_.stop_handshake_timer ();
    auto *session = session_base_t::create (_io_thread, false, _socket, options, nullptr);
    launch_child (session);
    _socket->event_accepted (connection_.endpoint, retired_fd);
    // This listener and the passive session share the I/O thread. Attach
    // before the next callback command can tear down the connection.
    if (auto *route = session->process_attach (&connection_)) {
        const bool retained = route->retain_lifetime_ref ();
        zlink_assert (retained);
        connection_.route = route;
    }
}

void quic_listener_t::finish (connection_t &connection_)
{
    connection_.mark_closing ();
    // MsQuic cancels outstanding datagrams before SHUTDOWN_COMPLETE.
    zlink_assert (connection_.datagrams_in_flight == 0);
    if (connection_.route) {
        // BIND precedes this command. Only a route admitted before shutdown
        // has a socket-assigned RID to report.
        command_t command;
        command.destination = _socket;
        command.type = command_t::quic_disconnected;
        command.args.quic_disconnected = {connection_.route, connection_.disconnect_reason};
        _socket->inc_seqnum ();
        send_prepared_command (command);
    }
    if (connection_.session)
        connection_.session->engine_error (true, i_engine::connection_error);
    if (connection_.stream)
        _api->StreamClose (connection_.stream);
    _api->ConnectionClose (connection_.handle);
    _connections.erase (&connection_);
    delete &connection_;
    _slots.fetch_sub (1, std::memory_order_relaxed);
    finish_term_if_drained ();
}

void quic_listener_t::process_quic_callback (unsigned char event_, void *subject_,
                                            void *data_, uint32_t status_bits_,
                                            uint16_t max_datagram_wire_size_)
{
    const auto status = static_cast<QUIC_STATUS> (status_bits_);
    const auto event = static_cast<callback_event> (event_);
    switch (event) {
        case callback_event::listener_stopped:
            _api->ListenerClose (_listener);
            _listener = nullptr;
            finish_term_if_drained ();
            return;
        default:
            break;
    }

    auto &connection = *static_cast<connection_t *> (subject_);
    switch (event) {
        case callback_event::opened: {
            _connections.insert (&connection);
            connection.endpoint =
              endpoint_uri_pair_t (_endpoint, udp_uri (connection.remote), endpoint_type_bind);
            if (_termination_linger) {
                connection.shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT);
                break;
            }
            connection.start_handshake_timer (options.handshake_ivl);
            const auto result = _api->ConnectionSetConfiguration (connection.handle, _configuration);
            if (QUIC_FAILED (result)) {
                handshake_failed (connection.endpoint, result);
                connection.shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
            }
            break;
        }
        case callback_event::connected:
            if (connection.closing)
                break;
            if (QUIC_FAILED (status)) {
                handshake_failed (connection.endpoint, status);
                connection.shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
            } else {
                admit (connection);
            }
            break;
        case callback_event::datagram_limit:
            connection.outbox->set_datagram_limit (max_datagram_wire_size_);
            break;
        case callback_event::datagram_received: {
            const std::unique_ptr<connection_t::datagram_input_t> input (
              static_cast<connection_t::datagram_input_t *> (data_));
            connection.receive_datagram (*input);
            break;
        }
        case callback_event::datagram_released:
            connection.complete_datagram (static_cast<connection_t::datagram_send_t *> (data_),
                                          static_cast<QUIC_DATAGRAM_SEND_STATE> (status_bits_));
            break;
        case callback_event::stream_opened:
            zlink_assert (!connection.stream);
            connection.stream = static_cast<HQUIC> (data_);
            connection.restart_output ();
            break;
        case callback_event::stream_received: {
            std::unique_ptr<connection_t::receive_t> receive (
              static_cast<connection_t::receive_t *> (data_));
            if (!connection.closing) {
                zlink_assert (!connection.receive);
                connection.receive = std::move (receive);
                connection.restart_input ();
            }
            break;
        }
        case callback_event::stream_sent:
            connection.complete_send (*static_cast<connection_t::send_t *> (data_),
                                      QUIC_FAILED (status));
            break;
        case callback_event::stream_peer_closed:
            if (QUIC_FAILED (status))
                connection.fail_stream ();
            else
                connection.shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
            break;
        case callback_event::stream_complete:
            connection.shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
            break;
        case callback_event::transport_shutdown:
            if (!connection.closing && !connection.route)
                handshake_failed (connection.endpoint, status);
            connection.disconnect_reason = ZLINK_DISCONNECT_TRANSPORT_ERROR;
            connection.mark_closing ();
            break;
        case callback_event::peer_shutdown:
            connection.mark_closing ();
            break;
        case callback_event::connection_complete:
            finish (connection);
            break;
        default:
            zlink_assert (false);
    }
}

void quic_listener_t::process_release_endpoint ()
{
    if (_accepting.exchange (false, std::memory_order_acq_rel))
        _api->ListenerStop (_listener);
}

void quic_listener_t::process_term (int linger_)
{
    _termination_linger = linger_;
    process_release_endpoint ();
    for (auto *connection : _connections) {
        connection->outbox->close ();
        if (!connection->session)
            connection->shutdown (linger_ == 0 ? QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT
                                               : QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
    }
    if (linger_ > 0 && !_connections.empty ()) {
        add_timer (linger_, linger_timer_id);
        _linger_timer = true;
    }
    // Use the session drain path with one deadline. The listener timer
    // forces shutdown at the deadline and engine_error ends the child drain.
    // Hold the listener through STOP_COMPLETE and the final handle close.
    register_term_acks (1);
    own_t::process_term (linger_ == 0 ? 0 : -1);
    finish_term_if_drained ();
}

void quic_listener_t::timer_event (int id_)
{
    zlink_assert (id_ == linger_timer_id);
    _linger_timer = false;
    for (auto *connection : _connections)
        connection->shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT);
}

void quic_listener_t::finish_term_if_drained ()
{
    // STOP_COMPLETE follows all listener callbacks. Their admitted records
    // keep the slot count nonzero until their connection handles are closed.
    if (!_termination_linger || _listener || _slots.load (std::memory_order_relaxed) != 0)
        return;
    if (_linger_timer) {
        cancel_timer (linger_timer_id);
        _linger_timer = false;
    }
    unregister_term_ack ();
}
}
