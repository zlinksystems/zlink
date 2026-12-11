/* SPDX-License-Identifier: MPL-2.0 */

// The connection's I/O thread: name resolution, UDP socket, TLS, ngtcp2. Nothing here is touched by
// application threads; they talk to this thread through Client's queues and the wake-up descriptor.

#include <arpa/inet.h>
#include <fcntl.h>
#include <netdb.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <string>
#include <vector>

#include <ngtcp2/ngtcp2.h>
#include <ngtcp2/ngtcp2_crypto.h>
#include <ngtcp2/ngtcp2_crypto_ossl.h>
#include <openssl/err.h>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <openssl/x509_vfy.h>

#include "client.hpp"
#include "datagram_limit.hpp"

namespace zlink_quic {

namespace {

// ALPN is fixed by the spec (08-stream 4.1): length byte, then "zlink-stream/1".
constexpr char kAlpn[] = "zlink-stream/1";
constexpr size_t kAlpnLength = sizeof kAlpn - 1;
// QUIC transport error carrying TLS alert no_application_protocol (120): RFC 9001 8.1.
constexpr uint64_t kAlpnMismatchCode = NGTCP2_CRYPTO_ERROR + 120;
constexpr uint8_t kTlsAlertNoApplicationProtocol = 120;

constexpr uint64_t kReceiveWindowBytes = 2 * kMaxFrameBytes;
constexpr uint64_t kMaxDatagramFrameSize = 65535;
constexpr size_t kTxBufferBytes = 1500;
constexpr size_t kRxBufferBytes = 65536;
constexpr size_t kMaxStreamVectors = 32;
constexpr ssize_t kMinQuicPacketBytes = 21;  // Fixed bit, four-byte packet number, and AEAD tag.
constexpr size_t kInitialDcidLength = 18;  // Initial client destination connection ID length.
constexpr size_t kInitialScidLength = 8;  // Initial client source connection ID length.
constexpr size_t kMaxStreamBytesPerPacket = 16 * 1024;
constexpr int kMaxPacketsPerRound = 64;
constexpr int kMaxReadsPerRound = 256;
constexpr ngtcp2_duration kHandshakeTimeout = 10 * NGTCP2_SECONDS;

uint64_t Now() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * NGTCP2_SECONDS + static_cast<uint64_t>(ts.tv_nsec);
}

// ngtcp2's crypto helper keeps process-wide cipher handles: initialize on first use, free on last.
std::mutex g_crypto_mutex;
int g_crypto_users = 0;

bool CryptoAcquire() {
    std::lock_guard<std::mutex> lock(g_crypto_mutex);
    if (g_crypto_users == 0 && ngtcp2_crypto_ossl_init() != 0) return false;
    ++g_crypto_users;
    return true;
}

void CryptoRelease() {
    std::lock_guard<std::mutex> lock(g_crypto_mutex);
    if (--g_crypto_users == 0) ngtcp2_crypto_ossl_free();
}

bool IsIpLiteral(const std::string &name) {
    in6_addr v6;
    in_addr v4;
    return inet_pton(AF_INET6, name.c_str(), &v6) == 1 || inet_pton(AF_INET, name.c_str(), &v4) == 1;
}

bool NetworkDown(int error) {
    return error == ECONNREFUSED || error == ENETUNREACH || error == EHOSTUNREACH || error == ENETDOWN ||
           error == EHOSTDOWN || error == ENONET;
}

}  // namespace

class Io {
public:
    explicit Io(Client &client) : c_(client), tx_(kTxBufferBytes), rx_(kRxBufferBytes) {}
    ~Io() { Teardown(); }

    void Run();

private:
    enum class Phase { kStart, kHandshake, kEstablished, kClosing };

    struct Fatal {
        bool set = false;
        zlink_quic_reason reason = ZLINK_QUIC_REASON_NONE;
        ngtcp2_ccerr error;
    };

    // Setup
    bool Setup();
    bool Resolve();
    bool CreateTls();
    bool CreateConnection();
    void Teardown();

    // Loop
    void Loop();
    void ReadPackets();
    void HandleTimers();
    void WritePackets();
    bool StreamTurn(uint64_t ts);
    bool DatagramTurn(uint64_t ts);
    void Wait();
    void DrainWake();
    void GrantCredit(uint64_t bytes);
    void UpdateDatagramLimit();

    // Ending
    void BeginLocalClose();
    void HandleReadError(int result);
    void AbortWith(zlink_quic_reason reason, const ngtcp2_ccerr &error);
    void AbortWithLibError(zlink_quic_reason reason, int liberr);
    void Finish(zlink_quic_reason reason);
    void SendCloseNow(const ngtcp2_ccerr &error);
    zlink_quic_reason ClassifyPeerClose() const;
    void RaiseFatal(zlink_quic_reason reason, const ngtcp2_ccerr &error);
    void RaiseFatalTransport(zlink_quic_reason reason, uint64_t code);
    void RaiseFatalApplication(zlink_quic_reason reason);

    // Socket
    void SendPacket(const uint8_t *data, size_t length);
    void NoteSocketError(int error);

    // ngtcp2 callbacks
    int OnHandshakeCompleted();
    int OnStreamData(uint32_t flags, int64_t stream_id, const uint8_t *data, size_t length);
    int OnDatagram(uint32_t flags, const uint8_t *data, size_t length);
    void ParseFrames();
    void SyncReceiveMetrics();

    static int CbHandshakeCompleted(ngtcp2_conn *, void *user_data);
    static int CbRecvStreamData(ngtcp2_conn *, uint32_t flags, int64_t stream_id, uint64_t offset,
                                const uint8_t *data, size_t length, void *user_data, void *stream_user_data);
    static int CbRecvDatagram(ngtcp2_conn *, uint32_t flags, const uint8_t *data, size_t length, void *user_data);
    static int CbAckedStreamData(ngtcp2_conn *, int64_t stream_id, uint64_t offset, uint64_t length,
                                 void *user_data, void *stream_user_data);
    static int CbStreamReset(ngtcp2_conn *, int64_t stream_id, uint64_t final_size, uint64_t app_error_code,
                             void *user_data, void *stream_user_data);
    static int CbStreamStopSending(ngtcp2_conn *, int64_t stream_id, uint64_t app_error_code, void *user_data,
                                   void *stream_user_data);
    static void CbRand(uint8_t *dest, size_t length, const ngtcp2_rand_ctx *);
    static int CbNewConnectionId(ngtcp2_conn *, ngtcp2_cid *cid, ngtcp2_stateless_reset_token *token,
                                 size_t cid_length, void *user_data);
    static ngtcp2_conn *CbGetConn(ngtcp2_crypto_conn_ref *reference);

    Client &c_;
    Phase phase_ = Phase::kStart;
    bool crypto_ = false;
    bool done_ = false;
    bool stopped_ = false;
    bool was_connected_ = false;
    bool handshake_ok_ = false;
    bool more_to_write_ = false;
    zlink_quic_reason result_ = ZLINK_QUIC_REASON_NONE;
    Fatal fatal_;
    zlink_quic_reason socket_failure_ = ZLINK_QUIC_REASON_NONE;
    uint64_t closing_deadline_ = 0;
    int64_t next_datagram_id_ = 0;

    int fd_ = -1;
    sockaddr_storage local_{};
    sockaddr_storage remote_{};
    ngtcp2_path path_{};

    SSL_CTX *ssl_ctx_ = nullptr;
    SSL *ssl_ = nullptr;
    ngtcp2_crypto_ossl_ctx *ossl_ctx_ = nullptr;
    ngtcp2_crypto_conn_ref conn_ref_{};
    ngtcp2_conn *conn_ = nullptr;
    int64_t stream_id_ = -1;

    std::vector<uint8_t> tx_;
    std::vector<uint8_t> rx_;
    std::vector<uint8_t> frame_buffer_;  // reliable stream bytes not yet a complete PACKET frame
    std::vector<uint8_t> datagram_wire_;
    zlink::unreliable::ChannelLayer rx_channels_;
};

// ---- Setup ----

bool Io::Resolve() {
    char port[8];
    std::snprintf(port, sizeof port, "%u", static_cast<unsigned>(c_.options_.port));
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_DGRAM;
    hints.ai_flags = AI_NUMERICSERV;
    addrinfo *list = nullptr;
    if (getaddrinfo(c_.options_.host.c_str(), port, &hints, &list) != 0 || !list) {
        Finish(ZLINK_QUIC_RESOLVE_FAILED);
        return false;
    }
    zlink_quic_reason failure = ZLINK_QUIC_SOCKET_ERROR;
    for (addrinfo *entry = list; entry && fd_ < 0; entry = entry->ai_next) {
        const int fd = socket(entry->ai_family, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
        if (fd < 0) continue;
        if (connect(fd, entry->ai_addr, entry->ai_addrlen) != 0) {
            if (NetworkDown(errno)) failure = ZLINK_QUIC_NETWORK_UNREACHABLE;
            close(fd);
            continue;
        }
        socklen_t local_length = sizeof local_;
        if (getsockname(fd, reinterpret_cast<sockaddr *>(&local_), &local_length) != 0) {
            close(fd);
            continue;
        }
        std::memcpy(&remote_, entry->ai_addr, entry->ai_addrlen);
        path_.local = ngtcp2_addr{reinterpret_cast<ngtcp2_sockaddr *>(&local_), local_length};
        path_.remote = ngtcp2_addr{reinterpret_cast<ngtcp2_sockaddr *>(&remote_),
                                   static_cast<ngtcp2_socklen>(entry->ai_addrlen)};
        // Probe-sized datagrams must not be fragmented: path MTU discovery needs the DF bit.
        if (entry->ai_family == AF_INET) {
            const int mode = IP_PMTUDISC_PROBE;
            setsockopt(fd, IPPROTO_IP, IP_MTU_DISCOVER, &mode, sizeof mode);
        } else if (entry->ai_family == AF_INET6) {
            const int mode = IPV6_PMTUDISC_PROBE;
            setsockopt(fd, IPPROTO_IPV6, IPV6_MTU_DISCOVER, &mode, sizeof mode);
        }
        fd_ = fd;
    }
    freeaddrinfo(list);
    if (fd_ < 0) {
        Finish(failure);
        return false;
    }
    return true;
}

bool Io::CreateTls() {
    ssl_ctx_ = SSL_CTX_new(TLS_client_method());
    if (!ssl_ctx_) return false;
    SSL_CTX_set_default_verify_paths(ssl_ctx_);
    if (ngtcp2_crypto_ossl_ctx_new(&ossl_ctx_, nullptr) != 0) return false;
    ssl_ = SSL_new(ssl_ctx_);
    if (!ssl_) return false;
    ngtcp2_crypto_ossl_ctx_set_ssl(ossl_ctx_, ssl_);
    if (ngtcp2_crypto_ossl_configure_client_session(ssl_) != 0) return false;
    conn_ref_.get_conn = &Io::CbGetConn;
    conn_ref_.user_data = this;
    SSL_set_app_data(ssl_, &conn_ref_);
    SSL_set_connect_state(ssl_);

    unsigned char alpn[1 + kAlpnLength];
    alpn[0] = static_cast<unsigned char>(kAlpnLength);
    std::memcpy(alpn + 1, kAlpn, kAlpnLength);
    if (SSL_set_alpn_protos(ssl_, alpn, sizeof alpn) != 0) return false;

    const std::string &name = c_.options_.server_name.empty() ? c_.options_.host : c_.options_.server_name;
    const bool literal = IsIpLiteral(name);
    if (!literal && SSL_set_tlsext_host_name(ssl_, name.c_str()) != 1) return false;
    if (!c_.options_.skip_server_certificate_validation) {
        SSL_set_verify(ssl_, SSL_VERIFY_PEER, nullptr);
        if (literal) {
            if (X509_VERIFY_PARAM_set1_ip_asc(SSL_get0_param(ssl_), name.c_str()) != 1) return false;
        } else if (SSL_set1_host(ssl_, name.c_str()) != 1) {
            return false;
        }
    }
    return true;
}

bool Io::CreateConnection() {
    ngtcp2_callbacks callbacks;
    std::memset(&callbacks, 0, sizeof callbacks);
    callbacks.client_initial = ngtcp2_crypto_client_initial_cb;
    callbacks.recv_crypto_data = ngtcp2_crypto_recv_crypto_data_cb;
    callbacks.handshake_completed = &Io::CbHandshakeCompleted;
    callbacks.encrypt = ngtcp2_crypto_encrypt_cb;
    callbacks.decrypt = ngtcp2_crypto_decrypt_cb;
    callbacks.hp_mask = ngtcp2_crypto_hp_mask_cb;
    callbacks.recv_stream_data = &Io::CbRecvStreamData;
    callbacks.acked_stream_data_offset = &Io::CbAckedStreamData;
    callbacks.recv_retry = ngtcp2_crypto_recv_retry_cb;
    callbacks.rand = &Io::CbRand;
    callbacks.update_key = ngtcp2_crypto_update_key_cb;
    callbacks.stream_reset = &Io::CbStreamReset;
    callbacks.stream_stop_sending = &Io::CbStreamStopSending;
    callbacks.delete_crypto_aead_ctx = ngtcp2_crypto_delete_crypto_aead_ctx_cb;
    callbacks.delete_crypto_cipher_ctx = ngtcp2_crypto_delete_crypto_cipher_ctx_cb;
    callbacks.version_negotiation = ngtcp2_crypto_version_negotiation_cb;
    callbacks.recv_datagram = &Io::CbRecvDatagram;
    callbacks.get_new_connection_id2 = &Io::CbNewConnectionId;
    callbacks.get_path_challenge_data2 = ngtcp2_crypto_get_path_challenge_data2_cb;

    ngtcp2_cid dcid;
    ngtcp2_cid scid;
    dcid.datalen = kInitialDcidLength;
    scid.datalen = kInitialScidLength;
    if (RAND_bytes(dcid.data, static_cast<int>(dcid.datalen)) != 1 ||
        RAND_bytes(scid.data, static_cast<int>(scid.datalen)) != 1)
        return false;

    ngtcp2_settings settings;
    ngtcp2_settings_default(&settings);
    settings.initial_ts = Now();
    settings.handshake_timeout = kHandshakeTimeout;
    settings.max_tx_udp_payload_size = NGTCP2_MAX_PMTUD_UDP_PAYLOAD_SIZE;

    // The server may open no stream; the client opens one bidirectional stream. The receive windows
    // are opened further only for bytes the application takes out with poll. ngtcp2 sends
    // MAX_STREAM_DATA and MAX_DATA only when window < 4 * increase (ngtcp2_conn.c:3298-3312).
    // After draining complete frames, the remaining 3/4 window must fit one maximum frame:
    // W >= 4F/3; 2F leaves room for the unsent 1/4 window plus one frame.
    ngtcp2_transport_params params;
    ngtcp2_transport_params_default(&params);
    params.initial_max_stream_data_bidi_local = kReceiveWindowBytes;
    params.initial_max_data = kReceiveWindowBytes;
    params.initial_max_stream_data_bidi_remote = 0;
    params.initial_max_stream_data_uni = 0;
    params.initial_max_streams_bidi = 0;
    params.initial_max_streams_uni = 0;
    params.max_idle_timeout = 0;
    params.max_datagram_frame_size = kMaxDatagramFrameSize;

    if (ngtcp2_conn_client_new(&conn_, &dcid, &scid, &path_, NGTCP2_PROTO_VER_V1, &callbacks, &settings, &params,
                               nullptr, this) != 0)
        return false;
    ngtcp2_conn_set_tls_native_handle(conn_, ossl_ctx_);
    return true;
}

bool Io::Setup() {
    if (!Resolve()) return false;
    if (!CreateTls() || !CreateConnection()) {
        Finish(ZLINK_QUIC_INTERNAL);
        return false;
    }
    phase_ = Phase::kHandshake;
    return true;
}

void Io::Teardown() {
    if (conn_) {
        ngtcp2_conn_del(conn_);
        conn_ = nullptr;
    }
    if (ssl_) {
        // ngtcp2's helper requires the app data to be cleared before SSL_free.
        SSL_set_app_data(ssl_, nullptr);
        SSL_free(ssl_);
        ssl_ = nullptr;
    }
    if (ossl_ctx_) {
        ngtcp2_crypto_ossl_ctx_del(ossl_ctx_);
        ossl_ctx_ = nullptr;
    }
    if (ssl_ctx_) {
        SSL_CTX_free(ssl_ctx_);
        ssl_ctx_ = nullptr;
    }
    if (fd_ >= 0) {
        close(fd_);
        fd_ = -1;
    }
    if (crypto_) {
        crypto_ = false;
        CryptoRelease();
    }
}

// ---- Thread body ----

void Io::Run() {
    crypto_ = CryptoAcquire();
    if (!crypto_) {
        Finish(ZLINK_QUIC_INTERNAL);
    } else if (Setup()) {
        Loop();
    }
    Teardown();
    if (stopped_) return;  // destroy: no event, the handle is already invalid
    // DISCONNECTED is the last event, queued exactly once, here.
    c_.SetState(Client::kClosed);
    Client::Event event{};
    event.packet.event.type = ZLINK_QUIC_DISCONNECTED;
    event.packet.event.reason = result_;
    const bool network_reason = result_ == ZLINK_QUIC_RESOLVE_FAILED || result_ == ZLINK_QUIC_NETWORK_UNREACHABLE ||
                                result_ == ZLINK_QUIC_SOCKET_ERROR || result_ == ZLINK_QUIC_HANDSHAKE_TIMEOUT;
    event.packet.event.fallback_allowed = (network_reason && !was_connected_) ? 1 : 0;
    c_.PushEvent(event);
}

void Io::Loop() {
    while (!done_) {
        const Client::Requests requests = c_.TakeRequests();
        if (requests.stop) {
            stopped_ = true;
            return;
        }
        if (requests.close) BeginLocalClose();
        if (done_) break;
        if (requests.credit) GrantCredit(requests.credit);

        if (phase_ == Phase::kClosing && Now() >= closing_deadline_) {
            Finish(ZLINK_QUIC_LOCAL_CLOSE);
            break;
        }
        ReadPackets();
        if (done_) break;
        if (phase_ != Phase::kClosing && socket_failure_ == ZLINK_QUIC_REASON_NONE) {
            HandleTimers();
            if (done_) break;
            WritePackets();
            if (done_) break;
            UpdateDatagramLimit();
        }
        if (socket_failure_ != ZLINK_QUIC_REASON_NONE) {
            // A dead socket ends the connection; during our own closing period it is the same close.
            Finish(phase_ == Phase::kClosing ? ZLINK_QUIC_LOCAL_CLOSE : socket_failure_);
            break;
        }
        Wait();
    }
}

void Io::Wait() {
    const uint64_t now = Now();
    uint64_t wait = UINT64_MAX;
    if (more_to_write_) {
        wait = 0;
    } else if (phase_ == Phase::kClosing) {
        wait = closing_deadline_ > now ? closing_deadline_ - now : 0;
    } else {
        const uint64_t expiry = ngtcp2_conn_get_expiry2(conn_);
        if (expiry != UINT64_MAX) wait = expiry > now ? expiry - now : 0;
    }
    int timeout_ms = -1;
    if (wait != UINT64_MAX) {
        const uint64_t ms = (wait + 999999) / 1000000;
        timeout_ms = ms > static_cast<uint64_t>(INT_MAX) ? INT_MAX : static_cast<int>(ms);
    }
    pollfd fds[2];
    fds[0] = pollfd{fd_, POLLIN, 0};
    fds[1] = pollfd{c_.wake_fd_, POLLIN, 0};
    const int ready = poll(fds, 2, timeout_ms);
    if (ready > 0 && (fds[1].revents & POLLIN)) DrainWake();
}

void Io::DrainWake() {
    uint64_t counter;
    const ssize_t ignored = read(c_.wake_fd_, &counter, sizeof counter);
    (void)ignored;
}

void Io::GrantCredit(uint64_t bytes) {
    if (stream_id_ < 0) return;
    ngtcp2_conn_extend_max_stream_offset(conn_, stream_id_, bytes);
    ngtcp2_conn_extend_max_offset(conn_, bytes);
}

void Io::UpdateDatagramLimit() {
    if (!handshake_ok_) return;
    const ngtcp2_transport_params *remote = ngtcp2_conn_get_remote_transport_params2(conn_);
    const ngtcp2_cid *dcid = ngtcp2_conn_get_dcid2(conn_);
    if (!remote || !dcid) return;
    c_.PublishDatagramLimit(DatagramBodyLimit(remote->max_datagram_frame_size,
                                              ngtcp2_conn_get_path_max_tx_udp_payload_size2(conn_), dcid->datalen));
}

// ---- Receive ----

void Io::ReadPackets() {
    for (int count = 0; count < kMaxReadsPerRound && !done_; ++count) {
        const ssize_t length = recv(fd_, rx_.data(), rx_.size(), 0);
        if (length < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            if (errno == EINTR) continue;
            NoteSocketError(errno);
            return;
        }
        // No valid QUIC packet is shorter than this.
        if (length < kMinQuicPacketBytes) continue;
        ngtcp2_pkt_info info;
        std::memset(&info, 0, sizeof info);
        const int result = ngtcp2_conn_read_pkt(conn_, &path_, &info, rx_.data(), static_cast<size_t>(length), Now());
        if (result != 0) {
            HandleReadError(result);
            return;
        }
        if (fatal_.set) {
            AbortWith(fatal_.reason, fatal_.error);
            return;
        }
    }
}

void Io::HandleReadError(int result) {
    switch (result) {
    case NGTCP2_ERR_CLOSING:
        return;  // our own closing period: late packets are dropped
    case NGTCP2_ERR_DRAINING:
        Finish(phase_ == Phase::kClosing ? ZLINK_QUIC_LOCAL_CLOSE : ClassifyPeerClose());
        return;
    case NGTCP2_ERR_CRYPTO: {
        ngtcp2_ccerr error;
        ngtcp2_ccerr_default(&error);
        ngtcp2_ccerr_set_tls_alert(&error, ngtcp2_conn_get_tls_alert2(conn_), nullptr, 0);
        const bool bad_certificate =
            !c_.options_.skip_server_certificate_validation && SSL_get_verify_result(ssl_) != X509_V_OK;
        AbortWith(bad_certificate ? ZLINK_QUIC_CERT_VERIFY_FAILED : ZLINK_QUIC_PROTOCOL_ERROR, error);
        return;
    }
    default:
        // A packet can carry the peer's CONNECTION_CLOSE followed by a frame ngtcp2 rejects (msquic
        // closing right after the handshake sends CONNECTION_CLOSE then HANDSHAKE_DONE). The close was
        // already applied: ngtcp2 entered draining (conn_recv_connection_close, ngtcp2_conn.c:6203).
        // rx.ccerr alone cannot tell: its zero value is a TRANSPORT NO_ERROR.
        if (ngtcp2_conn_in_draining_period2(conn_)) {
            Finish(ClassifyPeerClose());
            return;
        }
        AbortWithLibError(ngtcp2_err_is_fatal(result) ? ZLINK_QUIC_INTERNAL : ZLINK_QUIC_PROTOCOL_ERROR, result);
        return;
    }
}

zlink_quic_reason Io::ClassifyPeerClose() const {
    const ngtcp2_ccerr *error = ngtcp2_conn_get_ccerr2(conn_);
    if (!was_connected_) {
        if (error && error->type == NGTCP2_CCERR_TYPE_TRANSPORT && error->error_code == kAlpnMismatchCode)
            return ZLINK_QUIC_ALPN_MISMATCH;
        return ZLINK_QUIC_PEER_REFUSED;
    }
    return ZLINK_QUIC_PEER_CLOSED;
}

void Io::HandleTimers() {
    const uint64_t now = Now();
    const uint64_t expiry = ngtcp2_conn_get_expiry2(conn_);
    if (expiry == UINT64_MAX || expiry > now) return;
    const int result = ngtcp2_conn_handle_expiry(conn_, now);
    if (result == 0) return;
    if (result == NGTCP2_ERR_IDLE_CLOSE) {
        Finish(ZLINK_QUIC_IDLE_TIMEOUT);
    } else if (result == NGTCP2_ERR_HANDSHAKE_TIMEOUT) {
        AbortWithLibError(ZLINK_QUIC_HANDSHAKE_TIMEOUT, result);
    } else {
        AbortWithLibError(ZLINK_QUIC_INTERNAL, result);
    }
}

// ---- Send ----

void Io::WritePackets() {
    more_to_write_ = false;
    const uint64_t ts = Now();
    int budget = kMaxPacketsPerRound;
    int idle_turns = 0;
    bool stream_turn = true;
    // One reliable packet, then one unreliable slot, and so on, until neither has anything to write.
    while (idle_turns < 2 && !done_ && !fatal_.set) {
        if (budget == 0) {
            more_to_write_ = true;
            break;
        }
        const bool progress = stream_turn ? StreamTurn(ts) : DatagramTurn(ts);
        stream_turn = !stream_turn;
        if (progress) {
            --budget;
            idle_turns = 0;
        } else {
            ++idle_turns;
        }
    }
    // Once per write batch, even when nothing was written, so pacing keeps its schedule.
    ngtcp2_conn_update_pkt_tx_time(conn_, ts);
    if (fatal_.set && !done_) AbortWith(fatal_.reason, fatal_.error);
}

bool Io::StreamTurn(uint64_t ts) {
    uint8_t *bases[kMaxStreamVectors];
    size_t lengths[kMaxStreamVectors];
    ngtcp2_vec vectors[kMaxStreamVectors];
    size_t count = 0;
    int64_t stream_id = -1;
    if (handshake_ok_ && stream_id_ >= 0) {
        count = c_.FillSendVectors(bases, lengths, kMaxStreamVectors, kMaxStreamBytesPerPacket);
        for (size_t i = 0; i < count; ++i) vectors[i] = ngtcp2_vec{bases[i], lengths[i]};
        if (count) stream_id = stream_id_;
    }
    ngtcp2_pkt_info info;
    ngtcp2_ssize data_length = -1;
    ngtcp2_ssize written = ngtcp2_conn_writev_stream(conn_, &path_, &info, tx_.data(), tx_.size(), &data_length, 0,
                                                     stream_id, vectors, count, ts);
    if (written < 0 && stream_id >= 0 &&
        (written == NGTCP2_ERR_STREAM_DATA_BLOCKED || written == NGTCP2_ERR_STREAM_SHUT_WR ||
         written == NGTCP2_ERR_STREAM_NOT_FOUND)) {
        // The stream cannot take data now; still let ngtcp2 write ACKs and control frames.
        data_length = -1;
        written = ngtcp2_conn_writev_stream(conn_, &path_, &info, tx_.data(), tx_.size(), &data_length, 0, -1, nullptr,
                                            0, ts);
    }
    if (written < 0) {
        AbortWithLibError(ngtcp2_err_is_fatal(static_cast<int>(written)) ? ZLINK_QUIC_INTERNAL
                                                                          : ZLINK_QUIC_PROTOCOL_ERROR,
                          static_cast<int>(written));
        return false;
    }
    if (data_length > 0) c_.ConsumeSent(static_cast<size_t>(data_length));
    if (written == 0) return false;
    SendPacket(tx_.data(), static_cast<size_t>(written));
    return true;
}

bool Io::DatagramTurn(uint64_t ts) {
    if (!handshake_ok_) return false;
    if (!c_.TakeUnreliable(datagram_wire_)) return false;
    // The slot is already empty: the frame is offered to ngtcp2 once and never retried.
    ngtcp2_vec vector{datagram_wire_.data(), datagram_wire_.size()};
    ngtcp2_pkt_info info;
    int accepted = 0;
    const ngtcp2_ssize written =
        ngtcp2_conn_writev_datagram(conn_, &path_, &info, tx_.data(), tx_.size(), &accepted,
                                    NGTCP2_WRITE_DATAGRAM_FLAG_NONE, next_datagram_id_++, &vector, 1, ts);
    if (written < 0) {
        if (written == NGTCP2_ERR_INVALID_ARGUMENT || written == NGTCP2_ERR_INVALID_STATE) {
            // Larger than the peer allows (or no DATAGRAM support): this frame is lost, the link is fine.
            c_.datagram_not_accepted_.fetch_add(1);
            return true;
        }
        AbortWithLibError(ngtcp2_err_is_fatal(static_cast<int>(written)) ? ZLINK_QUIC_INTERNAL
                                                                          : ZLINK_QUIC_PROTOCOL_ERROR,
                          static_cast<int>(written));
        return false;
    }
    if (accepted) {
        c_.datagram_accepted_.fetch_add(1);
    } else {
        c_.datagram_not_accepted_.fetch_add(1);
    }
    if (written > 0) SendPacket(tx_.data(), static_cast<size_t>(written));
    return true;
}

void Io::SendPacket(const uint8_t *data, size_t length) {
    for (;;) {
        const ssize_t sent = send(fd_, data, length, MSG_NOSIGNAL);
        if (sent >= 0) {
            c_.udp_sent_.fetch_add(1);
            return;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == ENOBUFS) {
            // Socket full: this packet is lost like any other lost packet; QUIC recovers.
            c_.udp_send_eagain_.fetch_add(1);
            return;
        }
        if (errno == EMSGSIZE) return;  // an oversized path-MTU probe: treated as lost
        NoteSocketError(errno);
        return;
    }
}

void Io::NoteSocketError(int error) {
    if (socket_failure_ != ZLINK_QUIC_REASON_NONE) return;
    socket_failure_ = NetworkDown(error) ? ZLINK_QUIC_NETWORK_UNREACHABLE : ZLINK_QUIC_SOCKET_ERROR;
}

// ---- Ending ----

void Io::Finish(zlink_quic_reason reason) {
    if (done_) return;
    done_ = true;
    result_ = reason;
}

void Io::SendCloseNow(const ngtcp2_ccerr &error) {
    if (!conn_ || ngtcp2_conn_in_closing_period2(conn_) || ngtcp2_conn_in_draining_period2(conn_)) return;
    ngtcp2_pkt_info info;
    const ngtcp2_ssize written =
        ngtcp2_conn_write_connection_close(conn_, &path_, &info, tx_.data(), tx_.size(), &error, Now());
    if (written > 0) SendPacket(tx_.data(), static_cast<size_t>(written));
}

void Io::AbortWith(zlink_quic_reason reason, const ngtcp2_ccerr &error) {
    if (done_) return;
    SendCloseNow(error);
    Finish(reason);
}

void Io::AbortWithLibError(zlink_quic_reason reason, int liberr) {
    ngtcp2_ccerr error;
    ngtcp2_ccerr_default(&error);
    ngtcp2_ccerr_set_liberr(&error, liberr, nullptr, 0);
    AbortWith(reason, error);
}

void Io::BeginLocalClose() {
    if (phase_ == Phase::kClosing || done_) return;
    if (!conn_) {
        Finish(ZLINK_QUIC_LOCAL_CLOSE);
        return;
    }
    ngtcp2_ccerr error;
    ngtcp2_ccerr_default(&error);
    ngtcp2_ccerr_set_application_error(&error, 0, nullptr, 0);
    const uint64_t now = Now();
    ngtcp2_pkt_info info;
    const ngtcp2_ssize written =
        ngtcp2_conn_write_connection_close(conn_, &path_, &info, tx_.data(), tx_.size(), &error, now);
    if (written <= 0) {
        Finish(ZLINK_QUIC_LOCAL_CLOSE);
        return;
    }
    SendPacket(tx_.data(), static_cast<size_t>(written));
    // The closing period is the I/O thread's own deadline: three PTO from now (RFC 9000 10.2).
    closing_deadline_ = now + 3 * ngtcp2_conn_get_pto2(conn_);
    phase_ = Phase::kClosing;
    c_.SetState(Client::kClosing);
}

void Io::RaiseFatal(zlink_quic_reason reason, const ngtcp2_ccerr &error) {
    if (fatal_.set) return;
    fatal_.set = true;
    fatal_.reason = reason;
    fatal_.error = error;
}

void Io::RaiseFatalTransport(zlink_quic_reason reason, uint64_t code) {
    ngtcp2_ccerr error;
    ngtcp2_ccerr_default(&error);
    ngtcp2_ccerr_set_transport_error(&error, code, nullptr, 0);
    RaiseFatal(reason, error);
}

void Io::RaiseFatalApplication(zlink_quic_reason reason) {
    ngtcp2_ccerr error;
    ngtcp2_ccerr_default(&error);
    ngtcp2_ccerr_set_application_error(&error, 0, nullptr, 0);
    RaiseFatal(reason, error);
}

// ---- ngtcp2 callbacks ----

int Io::OnHandshakeCompleted() {
    const ngtcp2_transport_params *remote = ngtcp2_conn_get_remote_transport_params2(conn_);
    if (!remote || remote->max_datagram_frame_size == 0) {
        RaiseFatalTransport(ZLINK_QUIC_NO_DATAGRAM, NGTCP2_PROTOCOL_VIOLATION);
        return 0;
    }
    const unsigned char *selected = nullptr;
    unsigned int selected_length = 0;
    SSL_get0_alpn_selected(ssl_, &selected, &selected_length);
    if (!selected || selected_length != kAlpnLength || std::memcmp(selected, kAlpn, kAlpnLength) != 0) {
        ngtcp2_ccerr error;
        ngtcp2_ccerr_default(&error);
        ngtcp2_ccerr_set_tls_alert(&error, kTlsAlertNoApplicationProtocol, nullptr, 0);
        RaiseFatal(ZLINK_QUIC_ALPN_MISMATCH, error);
        return 0;
    }
    if (ngtcp2_conn_open_bidi_stream(conn_, &stream_id_, nullptr) != 0) {
        stream_id_ = -1;
        RaiseFatalTransport(ZLINK_QUIC_PROTOCOL_ERROR, NGTCP2_PROTOCOL_VIOLATION);
        return 0;
    }
    handshake_ok_ = true;
    was_connected_ = true;
    phase_ = Phase::kEstablished;
    UpdateDatagramLimit();
    c_.SetState(Client::kConnected);
    Client::Event event{};
    event.packet.event.type = ZLINK_QUIC_CONNECTED;
    c_.PushEvent(event);
    return 0;
}

int Io::OnStreamData(uint32_t flags, int64_t stream_id, const uint8_t *data, size_t length) {
    if (!handshake_ok_ || stream_id != stream_id_) {
        RaiseFatalTransport(ZLINK_QUIC_PROTOCOL_ERROR, NGTCP2_PROTOCOL_VIOLATION);
        return 0;
    }
    if (length) {
        try {
            frame_buffer_.insert(frame_buffer_.end(), data, data + length);
        } catch (...) {
            RaiseFatalTransport(ZLINK_QUIC_INTERNAL, NGTCP2_INTERNAL_ERROR);
            return 0;
        }
        ParseFrames();
    }
    // The server ended its half of the only stream: the connection is over.
    if (flags & NGTCP2_STREAM_DATA_FLAG_FIN) RaiseFatalApplication(ZLINK_QUIC_PEER_CLOSED);
    return 0;
}

void Io::ParseFrames() {
    size_t offset = 0;
    while (!fatal_.set && frame_buffer_.size() - offset >= kPacketPrefixBytes) {
        const uint8_t *prefix = frame_buffer_.data() + offset;
        const uint64_t header_size = (static_cast<uint64_t>(prefix[0]) << 8) | prefix[1];
        const uint64_t body_size = (static_cast<uint64_t>(prefix[2]) << 24) | (static_cast<uint64_t>(prefix[3]) << 16) |
                                   (static_cast<uint64_t>(prefix[4]) << 8) | prefix[5];
        const uint64_t total = kPacketPrefixBytes + header_size + body_size;
        if (total > kMaxFrameBytes) {
            // The receive window is as large as the largest frame; anything bigger could never arrive.
            RaiseFatalTransport(ZLINK_QUIC_PROTOCOL_ERROR, NGTCP2_PROTOCOL_VIOLATION);
            return;
        }
        if (frame_buffer_.size() - offset < total) break;
        auto *bytes = static_cast<uint8_t *>(std::malloc(static_cast<size_t>(total)));
        if (!bytes) {
            RaiseFatalTransport(ZLINK_QUIC_INTERNAL, NGTCP2_INTERNAL_ERROR);
            return;
        }
        std::memcpy(bytes, prefix, static_cast<size_t>(total));
        Client::Event event{};
        event.packet.event.type = ZLINK_QUIC_MESSAGE;
        event.packet.event.channel = 0;
        event.packet.event.data = bytes;
        event.packet.event.len = static_cast<size_t>(total);
        event.stream_bytes = static_cast<size_t>(total);
        if (!c_.PushEvent(event)) {
            RaiseFatalTransport(ZLINK_QUIC_INTERNAL, NGTCP2_INTERNAL_ERROR);
            return;
        }
        offset += static_cast<size_t>(total);
    }
    frame_buffer_.erase(frame_buffer_.begin(), frame_buffer_.begin() + static_cast<std::ptrdiff_t>(offset));
}

void Io::SyncReceiveMetrics() {
    const zlink::unreliable::ChannelMetrics &metrics = rx_channels_.Metrics();
    c_.stale_sequence_.store(metrics.stale_sequence);
    c_.invalid_frame_.store(metrics.invalid_frame);
}

int Io::OnDatagram(uint32_t flags, const uint8_t *data, size_t length) {
    if (!handshake_ok_ || (flags & NGTCP2_DATAGRAM_FLAG_0RTT)) return 0;
    if (length > zlink::unreliable::InlinePayloadBytes) {
        c_.oversized_frame_.fetch_add(1);
        return 0;
    }
    zlink::unreliable::UnreliableFrame frame;
    const bool restored = rx_channels_.ReceiveUnreliable(data, length, frame);
    SyncReceiveMetrics();
    if (!restored) return 0;
    // Restore the PACKET frame: header_size:u16 | body_size:u32 | header | payload.
    const size_t size = kPacketPrefixBytes + frame.body.size();
    auto *bytes = static_cast<uint8_t *>(std::malloc(size));
    if (!bytes) {
        RaiseFatalTransport(ZLINK_QUIC_INTERNAL, NGTCP2_INTERNAL_ERROR);
        return 0;
    }
    const auto payload_length = static_cast<uint32_t>(frame.body.size() - frame.header_length);
    const uint8_t prefix[kPacketPrefixBytes] = {
        uint8_t(frame.header_length >> 8), uint8_t(frame.header_length), uint8_t(payload_length >> 24),
        uint8_t(payload_length >> 16),     uint8_t(payload_length >> 8), uint8_t(payload_length)};
    std::memcpy(bytes, prefix, sizeof prefix);
    if (!frame.body.empty()) std::memcpy(bytes + kPacketPrefixBytes, frame.body.data(), frame.body.size());
    Client::Event event{};
    event.packet.event.type = ZLINK_QUIC_MESSAGE;
    event.packet.event.channel = 1;
    event.packet.event.data = bytes;
    event.packet.event.len = size;
    event.packet.info = {frame.sequence, frame.binding_generation, frame.channel, 1};
    c_.PushEvent(event);
    return 0;
}

int Io::CbHandshakeCompleted(ngtcp2_conn *, void *user_data) {
    return static_cast<Io *>(user_data)->OnHandshakeCompleted();
}

int Io::CbRecvStreamData(ngtcp2_conn *, uint32_t flags, int64_t stream_id, uint64_t, const uint8_t *data,
                         size_t length, void *user_data, void *) {
    return static_cast<Io *>(user_data)->OnStreamData(flags, stream_id, data, length);
}

int Io::CbRecvDatagram(ngtcp2_conn *, uint32_t flags, const uint8_t *data, size_t length, void *user_data) {
    return static_cast<Io *>(user_data)->OnDatagram(flags, data, length);
}

int Io::CbAckedStreamData(ngtcp2_conn *, int64_t, uint64_t offset, uint64_t length, void *user_data, void *) {
    static_cast<Io *>(user_data)->c_.Acknowledged(offset + length);
    return 0;
}

int Io::CbStreamReset(ngtcp2_conn *, int64_t, uint64_t, uint64_t, void *user_data, void *) {
    static_cast<Io *>(user_data)->RaiseFatalApplication(ZLINK_QUIC_PEER_CLOSED);
    return 0;
}

int Io::CbStreamStopSending(ngtcp2_conn *, int64_t, uint64_t, void *user_data, void *) {
    static_cast<Io *>(user_data)->RaiseFatalApplication(ZLINK_QUIC_PEER_CLOSED);
    return 0;
}

void Io::CbRand(uint8_t *dest, size_t length, const ngtcp2_rand_ctx *) {
    if (RAND_bytes(dest, static_cast<int>(length)) != 1) std::abort();
}

int Io::CbNewConnectionId(ngtcp2_conn *, ngtcp2_cid *cid, ngtcp2_stateless_reset_token *token, size_t cid_length,
                          void *) {
    if (RAND_bytes(cid->data, static_cast<int>(cid_length)) != 1 ||
        RAND_bytes(token->data, NGTCP2_STATELESS_RESET_TOKENLEN) != 1)
        return NGTCP2_ERR_CALLBACK_FAILURE;
    cid->datalen = cid_length;
    return 0;
}

ngtcp2_conn *Io::CbGetConn(ngtcp2_crypto_conn_ref *reference) {
    return static_cast<Io *>(reference->user_data)->conn_;
}

void Client::IoMain() {
    try {
        Io io(*this);
        io.Run();
    } catch (...) {
        // Out of memory in the I/O thread: end the connection; the thread must not throw.
        SetState(kClosed);
        Event event{};
        event.packet.event.type = ZLINK_QUIC_DISCONNECTED;
        event.packet.event.reason = ZLINK_QUIC_INTERNAL;
        PushEvent(event);
    }
}

}  // namespace zlink_quic
