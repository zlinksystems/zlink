/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <utility>

namespace zlink::framework::runtime
{

template <typename T> class process_executor_t
{
  public:
    process_executor_t (const process_executor_t &) = delete;
    process_executor_t &operator= (const process_executor_t &) = delete;
    T &get () noexcept { return _value; }

#ifdef _WIN32
    // Windows ends worker threads before DLL cleanup, so retain process storage until exit.
    template <typename... Args>
    explicit process_executor_t (Args &&...args) : _value (*new T (std::forward<Args> (args)...))
    {
    }

  private:
    T &_value;
#else
    template <typename... Args>
    explicit process_executor_t (Args &&...args) : _value (std::forward<Args> (args)...)
    {
    }

  private:
    T _value;
#endif
};

} // namespace zlink::framework::runtime
