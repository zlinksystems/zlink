/* SPDX-License-Identifier: MPL-2.0 */

#ifndef ZLINK_ASIO_UDP_LISTENER_HPP_INCLUDED
#define ZLINK_ASIO_UDP_LISTENER_HPP_INCLUDED

#include "core/own.hpp"
#include "server/fast_tick.hpp"

#include <array>
#include <chrono>
#include <boost/asio/ip/udp.hpp>
#include <boost/asio/steady_timer.hpp>
#include <memory>
#include <string>

namespace zlink
{
class udp_stream_engine_t;
class socket_base_t;

class asio_udp_listener_t final : public own_t
{
  public:
    asio_udp_listener_t (io_thread_t *io_thread_, socket_base_t *socket_,
                         const options_t &options_);
    ~asio_udp_listener_t () override;

    int set_local_address (const char *address_);
    const std::string &local_address () const { return _endpoint; }

  private:
    friend class udp_stream_engine_t;

    void process_plug () override;
    void process_release_endpoint () override;
    void process_term (int linger_) override;
    using clock_t = std::chrono::steady_clock;

    void schedule_tick (clock_t::time_point deadline_);
    void wait_for_datagrams ();
    void receive_datagrams ();
    void tick (clock_t::time_point started_);
    void send_datagram (const yojimbo::Address &to_, const uint8_t *data_,
                        int size_);
    void connected (int index_);
    void disconnected (int index_);
    void token_rejected (const yojimbo::Address &from_);
    void report_suppressed_token_rejections ();

    io_thread_t *const _io_thread;
    socket_base_t *const _socket;
    boost::asio::ip::udp::socket _datagrams;
    boost::asio::steady_timer _timer;
    clock_t::time_point _next_base_tick;
    std::string _endpoint;
    zlink_udp::Adapter _adapter;
    std::array<udp_stream_engine_t *, yojimbo::MaxClients> _peers{};
    // yojimbo resets a slot's queued messages after the disconnect callback.
    std::array<zlink_udp::ReliableSendBudget, yojimbo::MaxClients> _budget;
    // Each listener has one allocator owner, including in yojimbo debug builds.
    yojimbo::DefaultAllocator _allocator;
    std::unique_ptr<zlink_udp::FastTickServer> _server;
    zlink_udp::FastTickPolicy _fast_tick;
    std::chrono::steady_clock::time_point _auth_window_end{};
    size_t _auth_events = 0;
    uint64_t _auth_events_suppressed = 0;
#ifdef ZLINK_BUILD_TESTS
    bool _test_fail_inbound_allocation = false;
    bool _test_disconnect_before_attach = false;
#endif
    bool _stopped = false;
};
}

#endif
