/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include <mutex>
#include <utility>

namespace zlink::framework::test
{

// A copyable value that threads read and replace whole. It stands in for
// std::atomic<std::shared_ptr<T>>, which Apple's libc++ does not provide. A
// replaced value is destroyed after the lock is released.
template <typename T> class locked_value_t final
{
  public:
    T load () const
    {
        std::lock_guard lock (_mutex);
        return _value;
    }

    void store (T value) { (void) exchange (std::move (value)); }

    T exchange (T value)
    {
        std::lock_guard lock (_mutex);
        std::swap (_value, value);
        return value;
    }

    // Replaces the value only while it still equals expected.
    bool replace_if (const T &expected, T value)
    {
        std::lock_guard lock (_mutex);
        if (_value != expected)
            return false;
        std::swap (_value, value);
        return true;
    }

  private:
    mutable std::mutex _mutex;
    T _value{};
};

} // namespace zlink::framework::test
