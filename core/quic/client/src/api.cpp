/* SPDX-License-Identifier: MPL-2.0 */

// C ABI: handle registry in front of Client. A call looks the handle up under the registry lock,
// keeps the shared_ptr, and works outside the lock, so destroy() on another thread can never free
// memory a call is still using.

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <new>
#include <string>
#include <utility>

#include "client.hpp"
#include "registry.hpp"
#include "zlink_quic_client.h"

namespace {

zlink_quic::Registry<zlink_quic::Client> &Clients() {
    static zlink_quic::Registry<zlink_quic::Client> registry;
    return registry;
}

}  // namespace

extern "C" {

zlink_quic_client_t zlink_quic_client_create(const zlink_quic_client_options *options) {
    if (!options || options->struct_size < sizeof(zlink_quic_client_options) || !options->host ||
        !options->host[0] || options->port == 0) {
        errno = EINVAL;
        return 0;
    }
    try {
        zlink_quic::Options copy;
        copy.host = options->host;
        copy.port = options->port;
        if (options->server_name) copy.server_name = options->server_name;
        copy.skip_server_certificate_validation = options->skip_server_certificate_validation != 0;
        auto client = zlink_quic::Client::Create(std::move(copy));
        if (!client) {
            errno = ENOMEM;
            return 0;
        }
        return Clients().Add(std::move(client));
    } catch (...) {
        errno = ENOMEM;
        return 0;
    }
}

int zlink_quic_client_connect(zlink_quic_client_t handle) {
    auto client = Clients().Get(handle);
    if (!client) {
        errno = EFAULT;
        return -1;
    }
    return client->Connect();
}

int zlink_quic_client_send(zlink_quic_client_t handle, const uint8_t *data, size_t len) {
    auto client = Clients().Get(handle);
    if (!client) {
        errno = EFAULT;
        return -1;
    }
    return client->Send(data, len);
}

zlink_quic_submit_result zlink_quic_client_send_unreliable(zlink_quic_client_t handle, uint8_t channel,
                                                           uint16_t binding_generation, uint16_t header_length,
                                                           const uint8_t *body, size_t body_size) {
    auto client = Clients().Get(handle);
    if (!client) {
        errno = EFAULT;
        return ZLINK_QUIC_SUBMIT_INVALID_HANDLE;
    }
    return client->SendUnreliable(channel, binding_generation, header_length, body, body_size);
}

size_t zlink_quic_client_poll(zlink_quic_client_t handle, zlink_quic_packet_event *events, size_t max_events) {
    auto client = Clients().Get(handle);
    return client ? client->Poll(events, max_events) : 0;
}

zlink_quic_stats zlink_quic_client_get_stats(zlink_quic_client_t handle) {
    auto client = Clients().Get(handle);
    return client ? client->GetStats() : zlink_quic_stats{};
}

void zlink_quic_client_close(zlink_quic_client_t handle) {
    if (auto client = Clients().Get(handle)) client->Close();
}

void zlink_quic_client_destroy(zlink_quic_client_t handle) {
    // Invalidate first so no new call can start, then stop the thread. Calls already inside hold a
    // shared_ptr and finish normally; the last owner frees the object.
    auto client = Clients().Remove(handle);
    if (client) client->Shutdown();
}

void zlink_quic_event_release(zlink_quic_event *event) {
    if (!event) return;
    std::free(event->data);
    event->data = nullptr;
    event->len = 0;
}

}  // extern "C"
