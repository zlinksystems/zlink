/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/dispatch/application_job_queue.hpp"

namespace zlink::framework::test
{

// One waiting job reaches both limits. A reservation alone reaches neither one for a source that
// can pause its peers, so a test that blocks such a source also calls mark_queued ().
inline runtime::application_job_queue_configuration_t one_job_capacity ()
{
    runtime::application_job_queue_configuration_t configuration;
    configuration.configured_manual_max = 1;
    configuration.memory_limit_bytes = 1;
    return configuration;
}

} // namespace zlink::framework::test
