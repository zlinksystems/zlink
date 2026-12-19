#ifndef BENCH_ZMQ_MESSAGE_HPP
#define BENCH_ZMQ_MESSAGE_HPP

#include <zmq.h>

#include <cerrno>
#include <cstddef>

namespace bench_zmq
{

class message_t
{
  public:
    message_t () { zmq_msg_init (&_msg); }
    ~message_t () { zmq_msg_close (&_msg); }

    message_t (const message_t &) = delete;
    message_t &operator= (const message_t &) = delete;
    message_t (message_t &&other) noexcept : message_t () { zmq_msg_move (&_msg, &other._msg); }

    bool resize (size_t size)
    {
        zmq_msg_close (&_msg);
        if (zmq_msg_init_size (&_msg, size) == 0)
            return true;
        zmq_msg_init (&_msg);
        return false;
    }

    unsigned char *data () { return static_cast<unsigned char *> (zmq_msg_data (&_msg)); }
    size_t size () { return zmq_msg_size (&_msg); }
    bool more () { return zmq_msg_more (&_msg) != 0; }
    int receive (void *socket) { return zmq_msg_recv (&_msg, socket, ZMQ_DONTWAIT); }
    int send (void *socket, int flags) { return zmq_msg_send (&_msg, socket, flags); }

  private:
    zmq_msg_t _msg;
};

inline bool wait_for_event (void *socket, short events, long timeout)
{
    zmq_pollitem_t item = {socket, 0, events, 0};
    return zmq_poll (&item, 1, timeout) >= 0 || zmq_errno () == EINTR;
}

} // namespace bench_zmq

#endif
