/* SPDX-License-Identifier: MPL-2.0 */

#include <msquic.h>

#include <atomic>
#include <cstdio>
#include <cstring>
#include <mutex>
#include <new>
#include <string>
#include <string_view>
#include <vector>

namespace {

enum class Mode { echo, alpn, no_datagram, refuse, blocked, pressure };

struct Server {
    const QUIC_API_TABLE *api = nullptr;
    HQUIC registration = nullptr;
    HQUIC configuration = nullptr;
    HQUIC listener = nullptr;
    Mode mode = Mode::echo;
    std::mutex observations_mutex;
    struct Observation {
        uint8_t channel;
        uint32_t sequence;
    };
    std::vector<Observation> observations;
    size_t recovery_start = 0;
    std::atomic<bool> callback_error{false};

    ~Server() { Stop(); }

    void Stop() {
        if (listener) api->ListenerClose(listener);
        if (registration) api->RegistrationShutdown(registration, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
        if (configuration) api->ConfigurationClose(configuration);
        // Wait for shutdown callbacks before reading observations or freeing the API table.
        if (registration) api->RegistrationClose(registration);
        if (api) MsQuicClose(api);
        api = nullptr;
        listener = configuration = registration = nullptr;
    }
};

struct SendBuffer {
    QUIC_BUFFER buffer{};
    std::vector<uint8_t> bytes;
};

template <typename Send>
QUIC_STATUS Echo(Send send, const QUIC_BUFFER *buffers, uint32_t count) {
    auto *pending = new (std::nothrow) SendBuffer;
    if (!pending) return QUIC_STATUS_OUT_OF_MEMORY;
    try {
        for (uint32_t i = 0; i < count; ++i) {
            const auto &buffer = buffers[i];
            if (buffer.Length)
                pending->bytes.insert(pending->bytes.end(), buffer.Buffer, buffer.Buffer + buffer.Length);
        }
    } catch (const std::bad_alloc &) {
        delete pending;
        return QUIC_STATUS_OUT_OF_MEMORY;
    }
    if (pending->bytes.empty()) {
        delete pending;
        return QUIC_STATUS_SUCCESS;
    }
    pending->buffer = {static_cast<uint32_t>(pending->bytes.size()), pending->bytes.data()};
    const auto status = send(&pending->buffer, pending);
    if (QUIC_FAILED(status)) delete pending;
    return status;
}

QUIC_STATUS QUIC_API StreamCallback(HQUIC stream, void *context, QUIC_STREAM_EVENT *event) {
    auto &server = *static_cast<Server *>(context);
    switch (event->Type) {
    case QUIC_STREAM_EVENT_RECEIVE: {
        if (server.mode == Mode::blocked) {
            event->RECEIVE.TotalBufferLength = 0;
            break;
        }
        const auto status = Echo(
            [&](const QUIC_BUFFER *buffer, void *owner) {
                return server.api->StreamSend(stream, buffer, 1, QUIC_SEND_FLAG_NONE, owner);
            },
            event->RECEIVE.Buffers, event->RECEIVE.BufferCount);
        if (QUIC_FAILED(status)) {
            server.callback_error.store(true);
            server.api->StreamShutdown(stream, QUIC_STREAM_SHUTDOWN_FLAG_ABORT, 1);
        }
        break;
    }
    case QUIC_STREAM_EVENT_SEND_COMPLETE:
        delete static_cast<SendBuffer *>(event->SEND_COMPLETE.ClientContext);
        break;
    case QUIC_STREAM_EVENT_SHUTDOWN_COMPLETE:
        server.api->StreamClose(stream);
        break;
    default: break;
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API ConnectionCallback(HQUIC connection, void *context, QUIC_CONNECTION_EVENT *event) {
    auto &server = *static_cast<Server *>(context);
    switch (event->Type) {
    case QUIC_CONNECTION_EVENT_PEER_STREAM_STARTED: {
        const auto stream = event->PEER_STREAM_STARTED.Stream;
        server.api->SetCallbackHandler(stream, reinterpret_cast<void *>(StreamCallback), &server);
        if (server.mode == Mode::blocked && QUIC_FAILED(server.api->StreamReceiveSetEnabled(stream, FALSE)))
            server.callback_error.store(true);
        break;
    }
    case QUIC_CONNECTION_EVENT_DATAGRAM_RECEIVED: {
        if (server.mode == Mode::blocked) break;
        const auto &buffer = *event->DATAGRAM_RECEIVED.Buffer;
        if (server.mode == Mode::pressure) {
            // Record wire sequences before any receive-side deduplication.
            if (buffer.Length < 10 || buffer.Buffer[0] != 1) {
                server.callback_error.store(true);
                break;
            }
            const auto *data = buffer.Buffer;
            const uint32_t sequence = uint32_t(data[2]) << 24 | uint32_t(data[3]) << 16 |
                                      uint32_t(data[4]) << 8 | uint32_t(data[5]);
            try {
                std::lock_guard<std::mutex> lock(server.observations_mutex);
                server.observations.push_back({data[1], sequence});
            } catch (const std::bad_alloc &) {
                server.callback_error.store(true);
            }
            break;
        }
        const auto status = Echo(
            [&](const QUIC_BUFFER *echo, void *owner) {
                return server.api->DatagramSend(connection, echo, 1, QUIC_SEND_FLAG_NONE, owner);
            },
            &buffer, 1);
        if (QUIC_FAILED(status)) server.callback_error.store(true);
        break;
    }
    case QUIC_CONNECTION_EVENT_DATAGRAM_SEND_STATE_CHANGED:
        if (QUIC_DATAGRAM_SEND_STATE_IS_FINAL(event->DATAGRAM_SEND_STATE_CHANGED.State))
            delete static_cast<SendBuffer *>(event->DATAGRAM_SEND_STATE_CHANGED.ClientContext);
        break;
    case QUIC_CONNECTION_EVENT_SHUTDOWN_COMPLETE:
        server.api->ConnectionClose(connection);
        break;
    default: break;
    }
    return QUIC_STATUS_SUCCESS;
}

QUIC_STATUS QUIC_API ListenerCallback(HQUIC, void *context, QUIC_LISTENER_EVENT *event) {
    auto &server = *static_cast<Server *>(context);
    if (event->Type != QUIC_LISTENER_EVENT_NEW_CONNECTION) return QUIC_STATUS_SUCCESS;
    if (server.mode == Mode::refuse) return QUIC_STATUS_CONNECTION_REFUSED;
    const auto connection = event->NEW_CONNECTION.Connection;
    server.api->SetCallbackHandler(connection, reinterpret_cast<void *>(ConnectionCallback), &server);
    return server.api->ConnectionSetConfiguration(connection, server.configuration);
}

bool CheckStatus(const char *operation, QUIC_STATUS status) {
    if (QUIC_SUCCEEDED(status)) return true;
    std::fprintf(stderr, "%s failed: %#x\n", operation, static_cast<unsigned>(status));
    return false;
}

bool Start(Server &server, const char *certificate, const char *key) {
    const QUIC_REGISTRATION_CONFIG registration{"zlink-quic-interop", QUIC_EXECUTION_PROFILE_LOW_LATENCY};
    if (!CheckStatus("MsQuicOpen2", MsQuicOpen2(&server.api)) ||
        !CheckStatus("RegistrationOpen", server.api->RegistrationOpen(&registration, &server.registration)))
        return false;

    std::string alpn = server.mode == Mode::alpn ? "other/1" : "zlink-stream/1";
    QUIC_BUFFER protocol{static_cast<uint32_t>(alpn.size()), reinterpret_cast<uint8_t *>(alpn.data())};
    QUIC_SETTINGS settings{};
    settings.IsSet.PeerBidiStreamCount = TRUE;
    settings.PeerBidiStreamCount = 1;
    settings.IsSet.DatagramReceiveEnabled = TRUE;
    settings.DatagramReceiveEnabled = server.mode != Mode::no_datagram;
    if (!CheckStatus("ConfigurationOpen",
                     server.api->ConfigurationOpen(server.registration, &protocol, 1, &settings,
                                                   sizeof(settings), nullptr, &server.configuration)))
        return false;

    QUIC_CERTIFICATE_FILE files{key, certificate};
    QUIC_CREDENTIAL_CONFIG credentials{};
    credentials.Type = QUIC_CREDENTIAL_TYPE_CERTIFICATE_FILE;
    credentials.CertificateFile = &files;
    QUIC_ADDR address{};
    QuicAddrSetFamily(&address, QUIC_ADDRESS_FAMILY_INET);
    QuicAddrSetToLoopback(&address);
    uint32_t size = sizeof(address);
    if (!CheckStatus("ConfigurationLoadCredential",
                     server.api->ConfigurationLoadCredential(server.configuration, &credentials)) ||
        !CheckStatus("ListenerOpen",
                     server.api->ListenerOpen(server.registration, ListenerCallback, &server, &server.listener)) ||
        !CheckStatus("ListenerStart", server.api->ListenerStart(server.listener, &protocol, 1, &address)) ||
        !CheckStatus("listener address",
                     server.api->GetParam(server.listener, QUIC_PARAM_LISTENER_LOCAL_ADDRESS, &size, &address)))
        return false;

    std::printf("READY %u\n", unsigned(QuicAddrGetPort(&address)));
    std::fflush(stdout);
    return true;
}

}  // namespace

int main(int argc, char **argv) {
    if (argc != 4) {
        std::fprintf(stderr, "usage: %s <echo|alpn|no-datagram|refuse|blocked|pressure> <cert> <key>\n", argv[0]);
        return 2;
    }
    Server server;
    const std::string_view mode = argv[1];
    if (mode == "alpn") server.mode = Mode::alpn;
    else if (mode == "no-datagram") server.mode = Mode::no_datagram;
    else if (mode == "refuse") server.mode = Mode::refuse;
    else if (mode == "blocked") server.mode = Mode::blocked;
    else if (mode == "pressure") server.mode = Mode::pressure;
    else if (mode != "echo") return 2;

    if (!Start(server, argv[2], argv[3])) return 1;
    char command[16];
    while (std::fgets(command, sizeof(command), stdin)) {
        if (std::strcmp(command, "close\n") == 0) {
            server.api->RegistrationShutdown(server.registration, QUIC_CONNECTION_SHUTDOWN_FLAG_NONE, 0);
        } else if (std::strcmp(command, "count\n") == 0 || std::strcmp(command, "mark\n") == 0) {
            std::lock_guard<std::mutex> lock(server.observations_mutex);
            if (command[0] == 'm') server.recovery_start = server.observations.size();
            std::printf("COUNT %zu\n", server.observations.size());
            std::fflush(stdout);
        } else {
            return 2;
        }
    }
    server.Stop();
    for (size_t i = 0; i < server.observations.size(); ++i) {
        const auto &entry = server.observations[i];
        std::printf("RX %u %u %d\n", unsigned(entry.channel), unsigned(entry.sequence),
                    int(i >= server.recovery_start));
    }
    std::printf("DONE\n");
    return server.callback_error.load() ? 1 : 0;
}
