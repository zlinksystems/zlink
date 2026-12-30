/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <condition_variable>
#include <memory>
#include <mutex>
#include <stop_token>

namespace zlink::framework::runtime
{
// Renewals can continue through the accepted-callback wait. Only owner cleanup
// seals this gate and starts applying the host deadline to outstanding calls.
class renewal_gate_t
{
  public:
    bool admit ()
    {
        std::lock_guard lock (_mutex);
        if (_closed)
            return false;
        ++_pending;
        return true;
    }

    void finish ()
    {
        std::lock_guard lock (_mutex);
        if (--_pending == 0 && _closed)
            _empty.notify_one ();
    }

    void seal ()
    {
        std::lock_guard lock (_mutex);
        _closed = true;
    }

    void drain (std::stop_token deadline)
    {
        std::unique_lock lock (_mutex);
        if (!_empty.wait (lock, deadline, [this] { return _pending == 0; })) {
            lock.unlock ();
            _cutoff.request_stop ();
        }
    }

    std::stop_token cutoff () const noexcept { return _cutoff.get_token (); }

  private:
    std::mutex _mutex;
    std::condition_variable_any _empty;
    std::size_t _pending = 0;
    bool _closed = false;
    std::stop_source _cutoff;
};
} // namespace zlink::framework::runtime
