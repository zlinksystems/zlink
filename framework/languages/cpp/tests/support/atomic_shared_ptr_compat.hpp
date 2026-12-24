/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

// Diagnosis only: libc++ has no std::atomic<std::shared_ptr<T>>.

#include <atomic>
#include <memory>
#include <mutex>
#include <utility>
#include <version>

#if !defined(__cpp_lib_atomic_shared_ptr)
template <typename T> struct std::atomic<std::shared_ptr<T>>
{
    using value_type = std::shared_ptr<T>;

    atomic () noexcept = default;
    atomic (value_type value) noexcept : _value (std::move (value)) {}
    atomic (const atomic &) = delete;
    atomic &operator= (const atomic &) = delete;

    value_type load (std::memory_order = std::memory_order_seq_cst) const
    {
        std::lock_guard lock (_mutex);
        return _value;
    }
    operator value_type () const { return load (); }
    void store (value_type value, std::memory_order = std::memory_order_seq_cst)
    {
        (void) exchange (std::move (value));
    }
    void operator= (value_type value) { store (std::move (value)); }
    value_type exchange (value_type value, std::memory_order = std::memory_order_seq_cst)
    {
        std::lock_guard lock (_mutex);
        _value.swap (value);
        return value;
    }
    bool compare_exchange_strong (value_type &expected,
                                  value_type desired,
                                  std::memory_order = std::memory_order_seq_cst)
    {
        std::lock_guard lock (_mutex);
        if (_value == expected && !_value.owner_before (expected)
            && !expected.owner_before (_value)) {
            _value.swap (desired);
            return true;
        }
        expected = _value;
        return false;
    }

  private:
    mutable std::mutex _mutex;
    value_type _value;
};
#endif
