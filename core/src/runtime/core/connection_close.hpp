/* SPDX-License-Identifier: MPL-2.0 */

#ifndef __ZLINK_CONNECTION_CLOSE_HPP_INCLUDED__
#define __ZLINK_CONNECTION_CLOSE_HPP_INCLUDED__

#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>

namespace zlink
{
//  The order in which the two connections of a ROUTER-ROUTER lane set end.
//
//  A peer closes the whole set as soon as either connection ends. Replies travel
//  on the Completion connection, so the Application connection ends after it.
//  The two connections can belong to different I/O threads.
class lane_set_end_t
{
  public:
    lane_set_end_t () : _completion_open (false), _application_open (false) {}

    //  The Completion connection keeps the result until it has ended.
    static std::shared_ptr<void> open_completion (const std::shared_ptr<lane_set_end_t> &set_)
    {
        {
            std::lock_guard<std::mutex> lock (set_->_sync);
            set_->_completion_open = true;
        }
        return std::shared_ptr<void> (set_.get (), [set_] (void *) { set_->end_completion (); });
    }

    //  The Application connection keeps the result until its network side ends.
    static std::shared_ptr<void> open_application (const std::shared_ptr<lane_set_end_t> &set_)
    {
        {
            std::lock_guard<std::mutex> lock (set_->_sync);
            set_->_application_open = true;
        }
        return std::shared_ptr<void> (set_.get (), [set_] (void *) { set_->end_application (); });
    }

    //  Returns false when there is nothing to wait for. Otherwise ended_ is
    //  called once, on the thread that ends the Completion connection.
    bool wait_for_completion (std::function<void ()> ended_)
    {
        std::lock_guard<std::mutex> lock (_sync);
        if (!_completion_open)
            return false;
        _ended = std::move (ended_);
        return true;
    }

    //  ended_ is not running and will not be called after this returns.
    void stop_waiting ()
    {
        std::lock_guard<std::mutex> lock (_sync);
        _ended = nullptr;
    }

    //  Returns false when the Application connection has already ended.
    //  Otherwise ended_ is called once on the thread that ends it.
    bool wait_for_application (std::function<void ()> ended_)
    {
        std::lock_guard<std::mutex> lock (_sync);
        if (!_application_open)
            return false;
        _app_ended = std::move (ended_);
        return true;
    }

    void stop_waiting_application ()
    {
        std::lock_guard<std::mutex> lock (_sync);
        _app_ended = nullptr;
    }

  private:
    void end_completion ()
    {
        std::lock_guard<std::mutex> lock (_sync);
        _completion_open = false;
        if (_ended)
            _ended ();
        _ended = nullptr;
    }

    void end_application ()
    {
        std::lock_guard<std::mutex> lock (_sync);
        _application_open = false;
        if (_app_ended)
            _app_ended ();
        _app_ended = nullptr;
    }

    std::mutex _sync;
    bool _completion_open;
    bool _application_open;
    std::function<void ()> _ended;
    std::function<void ()> _app_ended;
};

//  What is left at now_ of a linger period that ends at end_, as a
//  ZLINK_OPT_LINGER value: 0 and -1 have no end and stay as they are.
inline int linger_left (int linger_,
                        std::chrono::steady_clock::time_point end_,
                        std::chrono::steady_clock::time_point now_)
{
    if (linger_ <= 0)
        return linger_;
    const std::chrono::milliseconds left =
      std::chrono::duration_cast<std::chrono::milliseconds> (end_ - now_);
    return left.count () > 0 ? static_cast<int> (left.count ()) : 0;
}

//  How a connection is to be closed (asio_closing_connections_t). By default at
//  once, for a connection that has nothing the peer could still have to read.
struct connection_close_t
{
    connection_close_t () : linger (0) {}

    //  What is left of ZLINK_OPT_LINGER.
    int linger;
    //  Set for the Completion connection of a lane set: released at its end.
    std::shared_ptr<void> completion;
    //  Set for the Application connection of a lane set.
    std::shared_ptr<lane_set_end_t> after_completion;
};
}

#endif
