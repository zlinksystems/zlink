/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework.hpp>

#include <chrono>
#include <stdexcept>

namespace zlink::framework::test
{
inline void wait_for_serving (service_provider_t &services)
{
    auto serving = std::make_shared<task_completion_source_t<void>> ();
    auto observation =
      services.get_required<framework_runtime_t> ().observe (1, [serving] (const auto &event) {
          if (event.status.state == framework_runtime_state_t::serving)
              serving->complete (result_t<void>::success ());
          else if (event.status.state == framework_runtime_state_t::error
                   || event.status.state == framework_runtime_state_t::stopped)
              serving->complete (result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                                          "Host startup ended before Serving"));
      });
    auto result = serving->task ().result ();
    observation->close ();
    result.value ();
}

inline void wait_for_serving (service_provider_t &services, std::chrono::milliseconds timeout)
{
    if (timeout <= std::chrono::milliseconds::zero ())
        throw std::runtime_error ("Host startup deadline exceeded before Serving");
    auto serving = std::make_shared<task_completion_source_t<void>> ();
    auto observation =
      services.get_required<framework_runtime_t> ().observe (1, [serving] (const auto &event) {
          if (event.status.state == framework_runtime_state_t::serving)
              serving->complete (result_t<void>::success ());
          else if (event.status.state == framework_runtime_state_t::error
                   || event.status.state == framework_runtime_state_t::stopped)
              serving->complete (result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                                          "Host startup ended before Serving"));
      });
    struct close_guard_t
    {
        decltype (observation) &obs;
        ~close_guard_t ()
        {
            if (obs)
                obs->close ();
        }
    } guard{observation};
    auto result = serving->task ().result_for (timeout);
    if (!result)
        throw std::runtime_error ("Host startup deadline exceeded before Serving");
    result->value ();
}

} // namespace zlink::framework::test
