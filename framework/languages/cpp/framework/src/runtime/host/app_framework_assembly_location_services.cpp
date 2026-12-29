/* SPDX-License-Identifier: Elastic-2.0 */

#include "app_framework_assembly_steps.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/channels/channel_runtime.hpp"
#include "runtime/configuration/service_scope.hpp"
#include "runtime/diagnostics/monitoring_runtime.hpp"
#include "runtime/locations/live_location_reader.hpp"
#include "runtime/locations/location_lifecycle.hpp"
#include "runtime/locations/location_runtime.hpp"
#include "runtime/locations/peer_owner_tracker.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/stateful/public_store_adapters.hpp"
#include "runtime/streams/stream_runtime.hpp"
#include "app_framework_assembly_internal.hpp"
#include <typeindex>

namespace zlink::framework::detail
{

void app_state_t::framework_assembly_t::register_location_services (
  const std::shared_ptr<runtime::actor_location_observer_t> &actor_location_observer,
  const std::shared_ptr<std::string> &actor_mesh_name)
{
    auto &options = _options;
    const auto &_state = _app_state;
    if (_state->services.contains (std::type_index (typeid (location_repository_t)))) {
        if (!_state->services.contains (
              std::type_index (typeid (runtime::stateful::authority_relocation_port_t)))) {
            _state->services.add_factory<runtime::stateful::authority_relocation_port_t> (
              [logger = detail::dispatch_options_access_t::logger (options.configure_dispatch ())] (
                service_provider_t &provider) {
                  return std::unique_ptr<runtime::stateful::authority_relocation_port_t> (
                    std::make_unique<runtime::stateful::public_authority_store_adapter_t> (
                      provider.get_required<location_repository_t> (), logger,
                      [&locations = provider.get_required<runtime::location_runtime_t> ()] (
                        aggregate_fence_t fence, location_owner_token_t owner, std::string mesh) {
                          return locations.cleanup_committed_inventory (
                            std::move (fence), std::move (owner), std::move (mesh));
                      }));
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (std::type_index (typeid (runtime::peer_owner_tracker_t)))) {
            _state->services.add_factory<runtime::peer_owner_tracker_t> (
              [] (service_provider_t &provider) {
                  auto &store = provider.get_required<location_repository_t> ();
                  auto tracker = std::make_shared<runtime::peer_owner_tracker_t> (store);
                  store.set_peer_owner_observer (tracker);
                  return tracker;
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (
              std::type_index (typeid (runtime::live_location_reader_t)))) {
            const auto location_options = options.location_options ();
            _state->services.add_factory<runtime::live_location_reader_t> (
              [location_options] (service_provider_t &provider) {
                  const auto tracker = detail::service_scope_access_t::get_required_shared<
                    runtime::peer_owner_tracker_t> (provider);
                  return std::make_unique<runtime::live_location_reader_t> (
                    provider.get_required<location_repository_t> (), location_options, tracker);
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (
              std::type_index (typeid (runtime::store_location_resolvers_t)))) {
            const auto resolver_location_options = options.location_options ();
            _state->services.add_factory<runtime::store_location_resolvers_t> (
              [resolver_location_options, actor_location_observer] (service_provider_t &provider) {
                  return std::make_shared<runtime::store_location_resolvers_t> (
                    provider.get_required<runtime::live_location_reader_t> (),
                    resolver_location_options, actor_location_observer);
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (std::type_index (typeid (runtime::location_runtime_t)))) {
            const auto location_options = options.location_options ();
            _state->services.add_factory<runtime::location_runtime_t> (
              [location_options, monitoring = _state->monitoring] (service_provider_t &provider) {
                  const auto resolver = detail::service_scope_access_t::get_required_shared<
                    runtime::store_location_resolvers_t> (provider);
                  const auto tracker = detail::service_scope_access_t::get_required_shared<
                    runtime::peer_owner_tracker_t> (provider);
                  auto runtime = std::make_unique<runtime::location_runtime_t> (
                    provider.get_required<location_repository_t> (), location_options,
                    [resolver] (authority_key_t key, std::optional<std::string> version,
                                std::optional<std::uint64_t> read_sequence) {
                        resolver->observe_authority_version (key, std::move (version),
                                                             read_sequence);
                    });
                  runtime->bind_monitoring (monitoring);
                  const auto right = runtime->execution_right ();
                  const auto confirmed_store_time = [right] {
                      return right->confirmed_store_time ();
                  };
                  tracker->configure_store_time_reached (
                    [right] (std::chrono::system_clock::time_point expires_at) {
                        const auto confirmed = right->confirmed_store_time ();
                        return confirmed && *confirmed >= expires_at;
                    });
                  provider.get_required<runtime::live_location_reader_t> ()
                    .configure_confirmed_store_time (confirmed_store_time);
                  tracker->configure_local_lease ([runtime_ptr = runtime.get ()] {
                      return runtime_ptr->current_owner_observation ();
                  });
                  runtime->on_store_replaced ([resolver, tracker] {
                      tracker->store_replaced ();
                      (void) resolver->invalidate_all_routes_after_store_recovery_async ();
                  });
                  return runtime;
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (std::type_index (typeid (runtime::location_lifecycle_t)))) {
            _state->services.add_factory<runtime::location_lifecycle_t> (
              [] (service_provider_t &provider) {
                  return std::make_unique<runtime::location_lifecycle_t> (
                    provider.get_required<runtime::location_runtime_t> ());
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (
              std::type_index (typeid (runtime::spot_address_resolver_t)))) {
            _state->services.add_factory<runtime::spot_address_resolver_t> (
              [] (service_provider_t &provider) {
                  // Shares the store resolvers' ownership: runtimes that bind this
                  // resolver keep it for their late operations.
                  const auto resolvers = detail::service_scope_access_t::get_required_shared<
                    runtime::store_location_resolvers_t> (provider);
                  return std::shared_ptr<runtime::spot_address_resolver_t> (resolvers,
                                                                            resolvers.get ());
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (
              std::type_index (typeid (runtime::actor_address_resolver_t)))) {
            _state->services.add_factory<runtime::actor_address_resolver_t> (
              [] (service_provider_t &provider) {
                  return std::shared_ptr<runtime::actor_address_resolver_t> (
                    &provider.get_required<runtime::store_location_resolvers_t> (),
                    [] (runtime::actor_address_resolver_t *) noexcept {});
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (std::type_index (typeid (actor_directory_t)))) {
            _state->services.add_factory<actor_directory_t> (
              [actor_location_observer, actor_mesh_name] (service_provider_t &provider) {
                  return std::shared_ptr<actor_directory_t> (
                    std::make_shared<detail::store_actor_directory_t> (
                      provider.get_required<runtime::live_location_reader_t> (),
                      actor_location_observer, actor_mesh_name));
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (std::type_index (typeid (location_readiness_t)))) {
            _state->services.add_factory<location_readiness_t> (
              [] (service_provider_t &provider) {
                  return std::shared_ptr<location_readiness_t> (
                    &provider.get_required<runtime::store_location_resolvers_t> (),
                    [] (location_readiness_t *) noexcept {});
              },
              service_lifetime_t::singleton);
        }
        if (!_state->services.contains (std::type_index (typeid (location_runtime_query_t)))) {
            const auto location_options = options.location_options ();
            _state->services.add_factory<location_runtime_query_t> (
              [location_options, actor_location_observer] (service_provider_t &provider) {
                  return std::shared_ptr<location_runtime_query_t> (
                    std::make_shared<runtime::store_location_runtime_query_t> (
                      provider.get_required<runtime::live_location_reader_t> (),
                      provider.get_required<runtime::location_runtime_t> (), location_options,
                      actor_location_observer));
              },
              service_lifetime_t::singleton);
        }
    }
}

} // namespace zlink::framework::detail
