/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/dispatch/application_job_queue_capacity.hpp"
#include "runtime/dispatch/host_capacity_runtime.hpp"
#include "app_runtime_status.hpp"
#include <typeindex>

namespace zlink::framework::detail
{

void app_state_t::framework_assembly_t::configure_dispatch ()
{
    auto &options = _options;
    const auto &_state = _app_state;
    // Route message-flow records through the application's standard logging
    // provider. With no configured sink diagnostics remain silent.
    // Install the shared, runtime-mutable message-flow mode so set_message_flow_mode
    // can flip tracing on/off live. Seeded from the configured mode; shared across
    // all surfaces because dispatch options copy the shared_ptr.
    // Seed the (already-created) shared atomic from the configured mode and share it
    // with every surface via dispatch options. The shared_ptr is never reassigned,
    // so runtime set_message_flow_mode races only on the atomic (safe).
    _state->message_flow_mode->store (options.configure_dispatch ().diagnostics.message_flow (),
                                      std::memory_order_relaxed);
    detail::dispatch_options_access_t::set_live_mode (options.configure_dispatch (),
                                                      _state->message_flow_mode);
    if (_state->logging.has_output_sink ()) {
        detail::dispatch_options_access_t::set_logger (
          options.configure_dispatch (),
          _state->logging.factory ().create ("zlink.framework.dispatch"));
    }
    detail::dispatch_options_access_t::bind_telemetry (options.configure_dispatch (),
                                                       _state->monitoring->metric_provider,
                                                       _state->monitoring->metric_meter);
}

void app_state_t::framework_assembly_t::bind_core_context (
  std::shared_ptr<zlink::context_t> &core_context, zlink::context_options_t &core_options)
{
    auto &options = _options;
    const auto &_state = _app_state;
    core_options.auto_hwm_enabled (true);
    core_options.core_hwm_profile (
      static_cast<zlink::auto_hwm_profile> (options.core_hwm_profile ()));
    if (options.core_hwm_budget_bytes () != 0) {
        core_options.core_hwm_budget_bytes (
          zlink::byte_count_t::bytes (options.core_hwm_budget_bytes ()));
    }
    if (options.core_hwm_memory_limit_bytes () != 0) {
        core_options.core_hwm_memory_limit_bytes (
          zlink::byte_count_t::bytes (options.core_hwm_memory_limit_bytes ()));
    }
    detail::zlink_builder_access_t::bind_shared_core_context (_state->zlink,
                                                              std::move (core_context));
}

void app_state_t::framework_assembly_t::configure_job_queue_and_host_capacity (
  const runtime::application_job_queue_configuration_t &job_queue_configuration,
  const std::shared_ptr<monitoring_runtime_state_t> &monitoring)
{
    auto &options = _options;
    const auto &_state = _app_state;
    auto configured_job_queue = job_queue_configuration;
    const auto configured_memory_limit = options.core_hwm_memory_limit_bytes ();
    const auto resolved_memory_limit =
      configured_memory_limit != 0
        ? configured_memory_limit
        : detail::zlink_builder_access_t::shared_core_context (_state->zlink)
            ->core_hwm_budget_snapshot ()
            .resolved_memory_limit_bytes ();
    configured_job_queue.memory_limit_bytes =
      runtime::calculate_application_job_memory_limit_bytes (resolved_memory_limit);
    _state->application_job_queue = std::make_shared<runtime::application_job_queue_t> (
      configured_job_queue,
      [monitoring] {
          detail::monitoring_runtime_t (monitoring).publish_application_job_queue_failure ();
      },
      [monitoring] (std::uint64_t local_waiters, std::uint32_t maximum) {
          detail::monitoring_runtime_t (monitoring)
            .publish_local_job_backlog (local_waiters, maximum);
      });
    _state->host_capacity = std::make_shared<runtime::host_capacity_runtime_t> (
      detail::zlink_builder_access_t::shared_core_context (_state->zlink),
      _state->application_job_queue,
      options.core_hwm_memory_limit_bytes () == 0
        ? std::nullopt
        : std::optional<std::uint64_t> (options.core_hwm_memory_limit_bytes ()),
      options.core_hwm_budget_bytes () == 0
        ? std::nullopt
        : std::optional<std::uint64_t> (options.core_hwm_budget_bytes ()),
      options.core_hwm_profile (), _state->monitoring);
}

void app_state_t::framework_assembly_t::bind_channel_core_context ()
{
    const auto &_state = _app_state;
    detail::channel_runtime_t::from (_state->zlink.message_bus ())
      .bind_core_context (detail::zlink_builder_access_t::shared_core_context (_state->zlink));
}

void app_state_t::framework_assembly_t::register_framework_runtime ()
{
    const auto &_state = _app_state;
    if (!_state->services.contains (std::type_index (typeid (framework_runtime_t)))) {
        auto *state = _state.get ();
        _state->services.add_factory<framework_runtime_t> (
          [state] (service_provider_t &) {
              return std::unique_ptr<framework_runtime_t> (
                std::make_unique<detail::public_framework_runtime_t> (*state));
          },
          service_lifetime_t::singleton);
    }
}

} // namespace zlink::framework::detail
