/* SPDX-License-Identifier: Elastic-2.0 */

#pragma once

#include "runtime/diagnostics/dispatch_options_access.hpp"
#include <zlink/framework.hpp>
#include <atomic>
#include <stdexcept>
#include <string_view>

namespace zlink::framework::test
{
struct relocated_spot_initialization_t
{
    std::atomic_int calls{0};
    std::atomic_int diagnostics{0};

    void initialize ()
    {
        ++calls;
        throw std::runtime_error ("relocation initialization probe");
    }

    void observe (const message_flow_event_t &event, std::string_view id)
    {
        if (event.spot_id != id || event.packet_name != "spot_close"
            || event.detail_result != "on_initialize_failed"
            || event.result != message_flow_result_t::failed || !event.exception)
            return;
        try {
            std::rethrow_exception (event.exception);
        }
        catch (const std::exception &error) {
            if (std::string_view (error.what ()) == "relocation initialization probe")
                ++diagnostics;
        }
    }
};
} // namespace zlink::framework::test
