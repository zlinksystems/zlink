#ifndef BENCH_ZMQ_PARTS_HPP
#define BENCH_ZMQ_PARTS_HPP

#include "bench_zmq_message.hpp"

namespace bench_zmq
{

class parts_t
{
  public:
    template <bool Envelope> int receive (void *socket)
    {
        if constexpr (Envelope) {
            if (envelope.receive (socket) < 0)
                return -1;
            if (!envelope.more () || envelope.size () == 0 || body.receive (socket) < 0) {
                errno = EPROTO;
                return -1;
            }
        } else if (body.receive (socket) < 0)
            return -1;

        if (body.more () && (tail.receive (socket) < 0 || tail.more ())) {
            errno = EPROTO;
            return -1;
        }
        return 0;
    }

    bool valid (bool multipart)
    {
        return body.more () == multipart && (!multipart || tail.size () == 0);
    }

    int send (void *socket, const char *prefix, size_t prefix_size, bool multipart, int flags)
    {
        if (prefix && zmq_send (socket, prefix, prefix_size, flags | ZMQ_SNDMORE) < 0)
            return -1;
        if (body.send (socket, flags | (multipart ? ZMQ_SNDMORE : 0)) < 0) {
            if (prefix)
                errno = EPROTO; // The prefix already admitted this multipart.
            return -1;
        }
        if (multipart && zmq_send (socket, nullptr, 0, flags) < 0) {
            errno = EPROTO;
            return -1;
        }
        return 0;
    }

    int forward (void *socket)
    {
        // ROUTER_MANDATORY checks the destination before consuming the route.
        // The received frames are still intact when the route returns EAGAIN.
        if (envelope.send (socket, ZMQ_SNDMORE | ZMQ_DONTWAIT) < 0)
            return -1;
        const bool multipart = body.more ();
        if (body.send (socket, ZMQ_DONTWAIT | (multipart ? ZMQ_SNDMORE : 0)) < 0
            || (multipart && tail.send (socket, ZMQ_DONTWAIT) < 0)) {
            errno = EPROTO;
            return -1;
        }
        return 0;
    }

    message_t envelope;
    message_t body;

  private:
    message_t tail;
};

} // namespace bench_zmq

#endif
