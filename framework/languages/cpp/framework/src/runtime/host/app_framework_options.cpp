/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_internal.hpp"

#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"

#include <typeindex>

namespace zlink::framework
{

zlink_framework_options_t &app_t::add_zlink_framework ()
{
    if (_state->framework_applied) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "ZLink Framework configuration is already applied");
    }
    if (_state->framework_options) {
        return *_state->framework_options;
    }
    auto bus = _state->zlink.message_bus ();
    auto channel = detail::channel_runtime_t::from (bus);
    channel.bind_runtime_admission ([started = _state->run_started, draining = _state->draining] {
        return std::pair{draining->load (std::memory_order_acquire),
                         started->load (std::memory_order_acquire)};
    });
    _state->framework_hosted_service_position = _state->hosted_services.size ();
    detail::channel_runtime_t::from (_state->zlink.message_bus ())
      .bind_serializers (_state->serializers);
    if (!_state->services.contains (std::type_index (typeid (logger_factory_t)))) {
        _state->services.add_singleton<logger_factory_t> (
          std::make_unique<logger_factory_t> (_state->logging.factory ()));
    }
    if (!_state->services.contains (std::type_index (typeid (detail::actor_gateway_runtime_t)))) {
        _state->services.add_singleton<detail::actor_gateway_runtime_t> ();
    }
    if (!_state->services.contains (std::type_index (typeid (session_actor_manager_t)))) {
        _state->services.add_factory<session_actor_manager_t> (
          [] (service_provider_t &provider) {
              return std::make_unique<session_actor_manager_t> (
                provider.get_required<detail::actor_gateway_runtime_t> ().manager ());
          },
          service_lifetime_t::scoped);
    }
    _state->services.add_singleton<channel_client_t> (
      std::make_unique<channel_client_t> (_state->zlink.message_bus ()));
    _state->services.add_singleton<channel_runtime_options_t> (
      std::make_unique<channel_runtime_options_t> (_state->zlink.message_bus ()));
    _state->services.add_singleton<publisher_t> (
      std::make_unique<publisher_t> (_state->zlink.publisher ()));
    _state->services.add_factory<route_client_t> (
      [state = _state.get ()] (service_provider_t &) {
          return std::make_unique<route_client_t> (state->zlink.route_client (state->serializers));
      },
      service_lifetime_t::singleton);
    if (!_state->services.contains (std::type_index (typeid (serializer_registry_t)))) {
        _state->services.add_factory<serializer_registry_t> (
          [serializers = &_state->serializers] (service_provider_t &) {
              return std::shared_ptr<serializer_registry_t> (
                serializers, [] (serializer_registry_t *) noexcept {});
          },
          service_lifetime_t::singleton);
    }
    _state->framework_options = std::make_unique<zlink_framework_options_t> (
      _state->services, _state->handlers, _state->serializers, _state->zlink);
    // Runtime logs can be captured even when dispatch has no logging provider.
    auto &dispatch = _state->framework_options->configure_dispatch ();
    detail::dispatch_options_access_t::register_telemetry (dispatch);
    auto &logger = _state->monitoring->diagnostics_logger;
    logger = _state->logging.create_logger ("zlink.framework.runtime");
    detail::diagnostic_event_sink_t::bind_log_registration (
      logger, detail::dispatch_options_access_t::telemetry_registration (dispatch));
    return *_state->framework_options;
}

app_t &app_t::add_zlink_framework (std::function<void (zlink_framework_options_t &)> configure)
{
    auto &options = add_zlink_framework ();
    if (configure) {
        configure (options);
    }
    _apply_zlink_framework ();
    return *this;
}

} // namespace zlink::framework
