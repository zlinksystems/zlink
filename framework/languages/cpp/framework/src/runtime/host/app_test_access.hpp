/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/app.hpp>
#include <atomic>
#include <cstdint>
#include <future>
#include <memory>
#include <optional>
#include <string>

namespace zlink::framework::runtime
{
class application_job_queue_t;
class mesh_node_host_service_t;
class location_auto_connect_host_service_t;
}

namespace zlink::framework::detail
{
struct app_test_access_t
{
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    static inline std::atomic<std::promise<void> *> stream_retirement{nullptr};
#endif
    static runtime::location_auto_connect_host_service_t *discovery (app_t &app);
    static runtime::mesh_node_host_service_t *mesh_host (app_t &app);
    static std::shared_ptr<runtime::application_job_queue_t> application_jobs (app_t &app);
    static task_t<bool> startup_publication (app_t &app);
    static const std::atomic_bool &stop_requested (app_t &app);
    static std::uint64_t admission_queue_epoch (const app_t &app);
    static bool telemetry_registered (const app_t &app) noexcept;
    static std::optional<std::string> stream_endpoint (app_t &app, const std::string &name);
};
} // namespace zlink::framework::detail
