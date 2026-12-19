#ifndef BENCH_ZMQ_POLLER_HPP
#define BENCH_ZMQ_POLLER_HPP

#include <zmq.h>

#include <vector>

namespace bench_zmq
{

class poller_t
{
  public:
    poller_t (const std::vector<void *> &sockets, short events) :
#if defined(BENCH_ZMQ_DRAFT_POLLER)
        _poller (zmq_poller_new ()),
        _ready (sockets.size ()),
        _interests (sockets.size (), events),
        _sockets (sockets),
        _ok (_poller != nullptr)
    {
        for (size_t i = 0; _ok && i < sockets.size (); ++i)
            _ok = zmq_poller_add (_poller, sockets[i], &_interests[i], events) == 0;
    }

    ~poller_t ()
    {
        if (_poller)
            zmq_poller_destroy (&_poller);
    }

    bool valid () const { return _ok; }

    bool modify (size_t index, short events)
    {
        if (_interests[index] == events)
            return true;
        _interests[index] = events;
        return zmq_poller_modify (_poller, _sockets[index], events) == 0;
    }

    template <typename Callback> bool wait (long timeout, Callback callback)
    {
        const int count =
          zmq_poller_wait_all (_poller, _ready.data (), static_cast<int> (_ready.size ()), timeout);
        if (count < 0)
            return zmq_errno () == EAGAIN || zmq_errno () == EINTR;
        for (int i = 0; i < count; ++i) {
            const auto &event = _ready[i];
            const auto index = static_cast<short *> (event.user_data) - _interests.data ();
            if (!callback (static_cast<size_t> (index), event.events))
                return false;
        }
        return true;
    }
#else
        _items (sockets.size ())
    {
        for (size_t i = 0; i < sockets.size (); ++i)
            _items[i] = {sockets[i], 0, events, 0};
    }

    bool valid () const { return true; }

    bool modify (size_t index, short events)
    {
        _items[index].events = events;
        return true;
    }

    template <typename Callback> bool wait (long timeout, Callback callback)
    {
        const int count = zmq_poll (_items.data (), static_cast<int> (_items.size ()), timeout);
        if (count < 0)
            return zmq_errno () == EINTR;
        if (count > 0) {
            for (size_t i = 0; i < _items.size (); ++i) {
                if (_items[i].revents && !callback (i, _items[i].revents))
                    return false;
            }
        }
        return true;
    }
#endif

    poller_t (const poller_t &) = delete;
    poller_t &operator= (const poller_t &) = delete;

  private:
#if defined(BENCH_ZMQ_DRAFT_POLLER)
    void *_poller;
    std::vector<zmq_poller_event_t> _ready;
    std::vector<short> _interests;
    const std::vector<void *> &_sockets;
    bool _ok;
#else
    std::vector<zmq_pollitem_t> _items;
#endif
};

} // namespace bench_zmq

#endif
