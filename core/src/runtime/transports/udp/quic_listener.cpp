/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "transports/udp/quic_listener.hpp"

#include "core/session_base.hpp"
#include "sockets/common/socket_base.hpp"

#include <cstring>
#include <mutex>
#include <new>

namespace
{
const char stream_alpn[] = "zlink-stream/1";
// Keep credit for two maximum-size reliable frames.
constexpr uint32_t receive_window = 128 * 1024;
constexpr int linger_timer_id = 1;
constexpr int handshake_timer_id = 1;

QUIC_STATUS configure_server_version (const QUIC_API_TABLE &api_)
{
    // msquic/src/core/binding.c:1225 checks the version and queues VN
    // before listener selection at binding.c:530. Listener configuration
    // version settings are unavailable at that point.

    const uint32_t v1 = 1;
    const QUIC_VERSION_SETTINGS versions = {&v1, &v1, &v1, 1, 1, 1};
    return api_.SetParam (
      nullptr, QUIC_PARAM_GLOBAL_VERSION_SETTINGS, sizeof versions, &versions);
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
        status = configure_server_version (*api);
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
    const socklen_t length = QuicAddrGetFamily (&address_) == AF_INET
                               ? sizeof address_.Ipv4
                               : sizeof address_.Ipv6;
    std::string uri;
    const zlink::tcp_address_t address (&address_.Ip, length);
    if (address.to_string (uri) == 0)
        uri.replace (0, 3, "udp");
    return uri;
}

int bind_error (QUIC_STATUS status_)
{
    switch (status_) {
        case QUIC_STATUS_ADDRESS_IN_USE:
        case QUIC_STATUS_ALPN_IN_USE:
            return EADDRINUSE;
        case QUIC_STATUS_OUT_OF_MEMORY:
            return ENOMEM;
        case QUIC_STATUS_ADDRESS_NOT_AVAILABLE:
            return EADDRNOTAVAIL;
        default:
            return EINVAL;
    }
}
}

namespace zlink
{
struct quic_listener_t::connection_t final : i_engine, io_object_t
{
    connection_t (quic_listener_t &owner_, HQUIC handle_, const QUIC_ADDR &remote_) :
        io_object_t (owner_._io_thread),
        owner (owner_),
        handle (handle_),
        remote (remote_)
    {
    }

    bool has_handshake_stage () override { return true; }

    void plug (io_thread_t *, session_base_t *session_) override
    {
        session = session_;
        session->engine_ready ();
    }

    void terminate () override
    {
        session = nullptr;
        shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
    }

    bool has_pending_output () const override { return false; }
    bool restart_input () override { return true; }

    // The reliable send path is introduced in stage 3.
    void restart_output () override {}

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
    memcpy (&local.Ip, address.addr (), address.addrlen ());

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

void quic_listener_t::post (callback_event event_, void *subject_, QUIC_STATUS status_)
{
    command_t command;
    command.destination = this;
    command.type = command_t::quic_callback;
    command.args.quic_callback = {subject_, status_, static_cast<unsigned char> (event_)};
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
            auto *connection = new (std::nothrow) connection_t (
              self, incoming.Connection, *incoming.Info->RemoteAddress);
            if (!connection) {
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
        case QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED:
            owner._api->SetCallbackHandler (event_->PEER_STREAM_STARTED.Stream,
                                            reinterpret_cast<void *> (on_stream), &owner);
            break;
        case QUIC_CONNECTION_EVENT_DATAGRAM_RECEIVED:
            // The DATAGRAM receive path is introduced in stage 4.
            break;
        default:
            break;
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API quic_listener_t::on_stream (
  HQUIC stream_, void *context_, QUIC_STREAM_EVENT *event_)
{
    if (event_->Type == QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE) {
        auto &owner = *static_cast<quic_listener_t *> (context_);
        owner.post (callback_event::stream_complete, stream_);
    }
    // Stage 3 will deliver RECEIVE buffers to Core. SUCCESS consumes them now.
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
    session->process_attach (&connection_);
    // The synchronous attach on this thread creates the socket pipe, and no
    // other thread can retire it yet. Without the route the connection would
    // emit ACCEPTED with no matching DISCONNECTED.
    pipe_t *const route = session->_socket_pipe;
    const bool retained = route && route->retain_lifetime_ref ();
    zlink_assert (retained);
    connection_.route = route;
}

void quic_listener_t::finish (connection_t &connection_)
{
    connection_.mark_closing ();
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
    _api->ConnectionClose (connection_.handle);
    _connections.erase (&connection_);
    delete &connection_;
    _slots.fetch_sub (1, std::memory_order_relaxed);
    finish_term_if_drained ();
}

void quic_listener_t::process_quic_callback (unsigned char event_, void *subject_,
                                            uint32_t status_)
{
    const auto event = static_cast<callback_event> (event_);
    switch (event) {
        case callback_event::listener_stopped:
            _api->ListenerClose (_listener);
            _listener = nullptr;
            finish_term_if_drained ();
            return;
        case callback_event::stream_complete:
            _api->StreamClose (static_cast<HQUIC> (subject_));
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
            const auto status = _api->ConnectionSetConfiguration (connection.handle, _configuration);
            if (QUIC_FAILED (status)) {
                handshake_failed (connection.endpoint, status);
                connection.shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
            }
            break;
        }
        case callback_event::connected:
            if (connection.closing)
                break;
            if (QUIC_FAILED (status_)) {
                handshake_failed (connection.endpoint, status_);
                connection.shutdown (QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
            } else {
                admit (connection);
            }
            break;
        case callback_event::transport_shutdown:
            if (!connection.closing && !connection.route)
                handshake_failed (connection.endpoint, status_);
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
        connection->shutdown (linger_ == 0 ? QUIC_CONNECTION_SHUTDOWN_FLAG_SILENT
                                           : QUIC_CONNECTION_SHUTDOWN_FLAG_NONE);
    }
    if (linger_ > 0 && !_connections.empty ()) {
        add_timer (linger_, linger_timer_id);
        _linger_timer = true;
    }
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
    own_t::process_term (*_termination_linger);
}
}
