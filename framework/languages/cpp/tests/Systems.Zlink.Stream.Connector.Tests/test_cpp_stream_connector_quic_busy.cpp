/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/transport/quic_connection.hpp"

#include <boost/asio/executor_work_guard.hpp>
#include <zlink_quic_client.h>

#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <future>
#include <iostream>
#include <stdexcept>

struct zlink_quic_client
{
    std::mutex mutex;
    std::condition_variable changed;
    std::promise<void> worker_exited;
    bool connected_event = true;
    bool budget_ready = false;
    bool send_allowed = false;
    bool closed = false;
    unsigned sends = 0; // Accessed only by the io_context thread.
    std::vector<std::uint8_t> accepted;

    void acknowledge ()
    {
        std::lock_guard lock (mutex);
        budget_ready = true;
        changed.notify_one ();
    }
};

namespace
{
zlink_quic_client native;
zlink_quic_client *native_client = &native;
}

zlink_quic_client *zlink_quic_client_create (const zlink_quic_client_config *)
{
    return native_client;
}
int zlink_quic_client_connect (zlink_quic_client *)
{
    return 0;
}
int zlink_quic_client_close (zlink_quic_client *)
{
    return 0;
}
void zlink_quic_event_release (zlink_quic_event *)
{
}

void zlink_quic_client_destroy (zlink_quic_client **client)
{
    std::lock_guard lock ((*client)->mutex);
    (*client)->closed = true;
    (*client)->changed.notify_one ();
    *client = nullptr;
}

int zlink_quic_client_wait (zlink_quic_client *client, std::uint32_t timeout)
{
    struct worker_exit_t
    {
        std::promise<void> &completion;
        ~worker_exit_t () { completion.set_value (); }
    };
    thread_local worker_exit_t worker_exit{client->worker_exited};

    std::unique_lock lock (client->mutex);
    client->changed.wait_for (lock, std::chrono::milliseconds (timeout), [client] {
        return client->closed || client->connected_event || client->budget_ready;
    });
    if (client->closed) {
        errno = EFAULT;
        return -1;
    }
    if (std::exchange (client->budget_ready, false))
        client->send_allowed = true;
    return client->connected_event ? 1 : 0;
}

std::size_t zlink_quic_client_poll_packet (zlink_quic_client *client,
                                           zlink_quic_packet_event *packet,
                                           std::size_t)
{
    std::lock_guard lock (client->mutex);
    if (!std::exchange (client->connected_event, false))
        return 0;
    packet->event.type = ZLINK_QUIC_CONNECTED;
    return 1;
}

int zlink_quic_client_send (zlink_quic_client *client, const std::uint8_t *data, std::size_t size)
{
    std::lock_guard lock (client->mutex);
    ++client->sends;
    if (!std::exchange (client->send_allowed, false))
        return ZLINK_QUIC_SEND_BUSY;
    client->accepted.assign (data, data + size);
    return 0;
}

zlink_quic_submit_result zlink_quic_client_send_unreliable (zlink_quic_client *,
                                                            std::uint8_t,
                                                            std::uint16_t,
                                                            std::uint16_t,
                                                            const std::uint8_t *,
                                                            std::size_t)
{
    return ZLINK_QUIC_SUBMIT_OK;
}

namespace
{
using namespace std::chrono_literals;
namespace sc = zlink::stream_connector;
namespace detail = sc::detail;

void require (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

void busy_write_waits_for_ack ()
{
    require (!detail::keep_native_module_loaded (), "QUIC in the executable is already resident");
    boost::asio::io_context io;
    auto work = boost::asio::make_work_guard (io);
    unsigned reads = 0;
    unsigned writes = 0;
    unsigned cancelled_writes = 0;
    struct connection_guard_t
    {
        std::shared_ptr<detail::stream_connection_t> connection;
        ~connection_guard_t ()
        {
            if (connection)
                connection->shutdown_and_close ();
        }
    } guard;
    auto &connection = guard.connection;
    detail::connect_quic_async (io, {"localhost", 1}, sc::connector_options_t{},
                                std::make_shared<detail::transport_connect_control_t> (),
                                [&] (auto error, auto connected) {
                                    require (!error, "connect fake QUIC transport");
                                    connection = std::move (connected);
                                });
    require (io.run_one_for (1s) == 1 && connection, "hand off connected QUIC transport");

    connection->async_read_packet (0, [&] (auto, auto, auto) { ++reads; });
    const std::vector<std::uint8_t> packet{0, 1, 0, 0, 0, 1, 42, 43};
    connection->async_write (packet, [&] (auto error) {
        require (!error, "complete retained QUIC write");
        ++writes;
    });
    io.run_for (25ms);
    require (native.sends == 1 && writes == 0 && reads == 0, "retried before native readiness");

    native.acknowledge ();
    require (io.run_one_for (1s) == 1, "ACK did not wake the transport");
    require (native.sends == 2 && native.accepted == packet && writes == 1 && reads == 0,
             "ACK-only wake must resend the same PACKET without completing the read");
    connection->async_write (packet, [&] (auto error) {
        require (error == boost::asio::error::operation_aborted, "cancel retained QUIC write");
        ++cancelled_writes;
    });
    require (io.run_one_for (1s) == 1 && native.sends == 3 && cancelled_writes == 0,
             "retain a second BUSY write until close");
    require (!connection->shutdown_and_close (), "close fake QUIC transport");
    connection.reset ();
    io.poll ();
    require (writes == 1 && cancelled_writes == 1 && reads == 1,
             "close must complete the remaining read and write exactly once");
}

void stopped_context_leaves_ready_handler_for_close ()
{
    zlink_quic_client stopped_client;
    stopped_client.connected_event = false;
    auto worker_exited = stopped_client.worker_exited.get_future ();
    boost::asio::io_context io;
    auto control = std::make_shared<detail::transport_connect_control_t> ();
    unsigned completions = 0;
    native_client = &stopped_client;
    detail::connect_quic_async (
      io, {"localhost", 1}, sc::connector_options_t{}, control, [&] (auto error, auto connected) {
          require (error == boost::asio::error::operation_aborted && !connected,
                   "cancel connect after the worker exits");
          ++completions;
      });
    native_client = &native;

    // The wait handler now holds the last strong reference to the waiter.
    io.stop ();
    stopped_client.acknowledge ();
    if (worker_exited.wait_for (1s) != std::future_status::ready) {
        std::cerr << "QUIC worker did not exit with a stopped io_context\n";
        std::_Exit (1);
    }
    require (!stopped_client.closed && completions == 0, "worker must leave the waiter for close");
    control->cancel ();
    require (stopped_client.closed && completions == 1,
             "close must retire the waiter and cancel connect");
}
} // namespace

int main ()
{
    try {
        busy_write_waits_for_ack ();
        stopped_context_leaves_ready_handler_for_close ();
    }
    catch (const std::exception &error) {
        std::cerr << error.what () << '\n';
        return 1;
    }
    return 0;
}
