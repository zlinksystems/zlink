#include "bench_zmq_setup.hpp"

namespace bench_zmq
{
namespace
{

class monitors_t
{
  public:
    explicit monitors_t (const std::vector<void *> &sockets) : _sockets (sockets) {}
    ~monitors_t ()
    {
        for (size_t i = 0; i < inputs.size (); ++i) {
            zmq_socket_monitor (_sockets[i], nullptr, 0);
            zmq_close (inputs[i]);
        }
    }

    bool open (void *ctx, void *socket)
    {
        const std::string address = "inproc://bench-monitor-" + std::to_string (inputs.size ());
        const int events = ZMQ_EVENT_HANDSHAKE_SUCCEEDED | ZMQ_EVENT_HANDSHAKE_FAILED_AUTH
                           | ZMQ_EVENT_HANDSHAKE_FAILED_NO_DETAIL
                           | ZMQ_EVENT_HANDSHAKE_FAILED_PROTOCOL;
        if (zmq_socket_monitor (socket, address.c_str (), events) != 0)
            return false;
        auto *input = zmq_socket (ctx, ZMQ_PAIR);
        if (!input) {
            zmq_socket_monitor (socket, nullptr, 0);
            return false;
        }
        inputs.push_back (input);
        return set_option (input, ZMQ_LINGER, 0) && zmq_connect (input, address.c_str ()) == 0;
    }

    bool wait (int timeout_ms)
    {
        poller_t poller (inputs, ZMQ_POLLIN);
        if (!poller.valid ())
            return false;
        const auto deadline =
          std::chrono::steady_clock::now () + std::chrono::milliseconds (timeout_ms);
        message_t event, address;
        size_t ready = 0;
        while (ready < inputs.size ()) {
            const auto timeout = remaining_poll_timeout_ms (deadline);
            if (timeout == 0) {
                errno = ETIMEDOUT;
                return false;
            }
            if (!poller.wait (timeout, [&] (size_t index, short mask) {
                    if ((mask & ZMQ_POLLIN) == 0)
                        return false;
                    if (event.receive (inputs[index]) != 6 || !event.more ()
                        || address.receive (inputs[index]) < 0 || address.more ())
                        return false;
                    uint16_t kind = 0;
                    std::memcpy (&kind, event.data (), sizeof (kind));
                    if (kind != ZMQ_EVENT_HANDSHAKE_SUCCEEDED)
                        return false;
                    ++ready;
                    return poller.modify (index, 0);
                }))
                return false;
        }
        return true;
    }

  private:
    const std::vector<void *> &_sockets;
    std::vector<void *> inputs;
};

} // namespace

bool connections_t::connect (ctx_guard_t &ctx,
                             const std::string &endpoint,
                             const bench_settings_t &settings,
                             int type)
{
    sockets.reserve (settings.clients);
    monitors_t monitors (sockets);
    const bool monitor = endpoint.compare (0, 9, "inproc://") != 0;
    for (size_t i = 0; i < settings.clients; ++i) {
        void *socket = zmq_socket (ctx.get (), type);
        if (!socket)
            return false;
        sockets.push_back (socket);
        if (!configure_socket (socket, settings, true, i == 0))
            return false;
        if (type == ZMQ_DEALER || type == ZMQ_ROUTER) {
            const std::string id = "client_" + std::to_string (i);
            if (zmq_setsockopt (socket, ZMQ_ROUTING_ID, id.data (), id.size ()) != 0)
                return false;
        }
        if (type == ZMQ_ROUTER
            && (!set_option (socket, ZMQ_ROUTER_MANDATORY, 1)
                || zmq_setsockopt (socket, ZMQ_CONNECT_ROUTING_ID, "SERVER", 6) != 0))
            return false;
        if (type == ZMQ_SUB && zmq_setsockopt (socket, ZMQ_SUBSCRIBE, "", 0) != 0)
            return false;
        if ((monitor && !monitors.open (ctx.get (), socket))
            || zmq_connect (socket, endpoint.c_str ()) != 0)
            return false;
    }
    return !monitor || monitors.wait (settings.connect_ready_timeout_ms);
}

} // namespace bench_zmq
