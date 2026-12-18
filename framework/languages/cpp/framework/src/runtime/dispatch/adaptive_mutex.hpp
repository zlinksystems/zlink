/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include <mutex>

#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64) || defined(_M_IX86)
#if defined(_MSC_VER)
#include <intrin.h>
#else
#include <immintrin.h>
#endif
#endif

namespace zlink::framework::runtime
{

/// A mutex for short critical sections that several threads enter every message. It retries the
/// lock briefly before blocking, so a holder that is about to leave does not push the next thread
/// into a futex sleep (and itself into a futex wake on unlock) for every message.
class adaptive_mutex_t
{
  public:
    adaptive_mutex_t () = default;
    adaptive_mutex_t (const adaptive_mutex_t &) = delete;
    adaptive_mutex_t &operator= (const adaptive_mutex_t &) = delete;

    void lock ()
    {
        for (int attempt = 0; attempt < spin_attempts; ++attempt) {
            if (_mutex.try_lock ())
                return;
            relax ();
        }
        _mutex.lock ();
    }
    bool try_lock () { return _mutex.try_lock (); }
    void unlock () { _mutex.unlock (); }

  private:
    static constexpr int spin_attempts = 128;
    static void relax () noexcept
    {
#if defined(__x86_64__) || defined(__i386__) || defined(_M_X64) || defined(_M_IX86)
        _mm_pause ();
#elif defined(__aarch64__)
        asm volatile ("yield" ::: "memory");
#endif
    }
    std::mutex _mutex;
};

} // namespace zlink::framework::runtime
