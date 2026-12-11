/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_QUIC_LISTENER_HPP_INCLUDED__
#define __ZLINK_QUIC_LISTENER_HPP_INCLUDED__

#include "core/io_object.hpp"
#include "core/own.hpp"

#define QUIC_API_ENABLE_PREVIEW_FEATURES 1
#include <msquic.h>

#include <atomic>
#include <optional>
#include <unordered_set>

namespace zlink
{
class quic_listener_t final : public own_t, public io_object_t
{
  public:
    quic_listener_t (io_thread_t *io_thread_, socket_base_t *socket_,
                     const options_t &options_);
    ~quic_listener_t () override;

    int set_local_address (const char *address_);
    const std::string &local_address () const { return _endpoint; }

  private:
    struct connection_t;
    enum class callback_event : unsigned char
    {
        opened,
        connected,
        transport_shutdown,
        peer_shutdown,
        connection_complete,
        datagram_limit,
        datagram_received,
        datagram_released,
        stream_opened,
        stream_received,
        stream_sent,
        stream_peer_closed,
        stream_complete,
        listener_stopped
    };

    static QUIC_STATUS QUIC_API on_listener (
      HQUIC listener_, void *context_, QUIC_LISTENER_EVENT *event_);
    static QUIC_STATUS QUIC_API on_connection (
      HQUIC handle_, void *context_, QUIC_CONNECTION_EVENT *event_);
    static QUIC_STATUS QUIC_API on_stream (
      HQUIC stream_, void *context_, QUIC_STREAM_EVENT *event_);

    bool reserve_slot ();
    void post (callback_event event_, void *subject_ = nullptr,
               QUIC_STATUS status_ = QUIC_STATUS_SUCCESS, void *data_ = nullptr,
               uint16_t max_datagram_wire_size_ = 0);
    void process_quic_callback (unsigned char event_, void *subject_,
                                void *data_, uint32_t status_,
                                uint16_t max_datagram_wire_size_) override;
    void admit (connection_t &connection_);
    void finish (connection_t &connection_);
    void handshake_failed (const endpoint_uri_pair_t &endpoint_, QUIC_STATUS status_);

    void process_plug () override {}
    void process_release_endpoint () override;
    void process_term (int linger_) override;
    void timer_event (int id_) override;
    void finish_term_if_drained ();

    io_thread_t *const _io_thread;
    socket_base_t *const _socket;
    const QUIC_API_TABLE *_api = nullptr;
    HQUIC _registration = nullptr;
    HQUIC _configuration = nullptr;
    HQUIC _listener = nullptr;
    std::string _endpoint;

    // The callback reserves admission before msquic accepts the connection.
    // Core returns the slot after the final handle close.
    std::atomic<int> _slots{0};
    std::atomic<bool> _accepting{false};
    std::unordered_set<connection_t *> _connections;
    std::optional<int> _termination_linger;
    bool _linger_timer = false;
};
}

#endif
