/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/dispatch/application_job_queue.hpp"

#include <cstdint>

namespace zlink::framework::test
{

inline constexpr std::uint64_t base_job_bytes = runtime::application_job_memory_base_bytes;

inline runtime::application_job_queue_configuration_t limit_one_configuration ()
{
    return {application_job_queue_profile_t::balanced, std::uint32_t{1}, 1, 1};
}

inline runtime::application_job_queue_configuration_t memory_one_configuration ()
{
    auto configuration = limit_one_configuration ();
    configuration.memory_limit_bytes = base_job_bytes;
    return configuration;
}

inline runtime::application_job_queue_configuration_t pressure_configuration (
  std::uint32_t maximum, std::uint32_t pause_percent = 80, std::uint32_t resume_percent = 60)
{
    return {application_job_queue_profile_t::balanced,
            maximum,
            1,
            maximum,
            pause_percent,
            resume_percent};
}

} // namespace zlink::framework::test
