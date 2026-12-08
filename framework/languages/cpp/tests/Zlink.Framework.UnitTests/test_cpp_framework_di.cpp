/* SPDX-License-Identifier: Elastic-2.0 */

#include <zlink/framework.hpp>
#include "runtime/configuration/service_scope.hpp"

#include <array>
#include <atomic>
#include <iostream>
#include <memory>
#include <string_view>
#include <thread>
#include <typeindex>
#include <utility>
#include <vector>

namespace
{

struct singleton_t
{
    int value = 1;
};

struct scoped_t
{
    static inline int constructed = 0;
    static inline int destroyed = 0;
    int generation = ++constructed;
    ~scoped_t () { ++destroyed; }
};

struct transient_t
{
};

struct dependent_t
{
    explicit dependent_t (singleton_t &singleton) : value (singleton.value) {}
    int value;
};

struct second_dependent_t
{
    second_dependent_t (singleton_t &singleton, dependent_t &dependent) :
        value (singleton.value + dependent.value)
    {
    }
    int value;
};

template <std::size_t Index> struct indexed_scoped_t
{
    static inline int destroyed = 0;
    ~indexed_scoped_t () { ++destroyed; }
};

template <std::size_t... Indices>
bool verify_independent_scoped_cache (std::index_sequence<Indices...>)
{
    zlink::framework::service_collection_t registrations;
    (registrations.add_scoped<indexed_scoped_t<Indices>> (), ...);
    auto provider = registrations.build_provider ();
    auto first = zlink::framework::detail::service_scope_t::create (provider);
    auto second = zlink::framework::detail::service_scope_t::create (provider);
    const bool isolated = ((&first.get_required<indexed_scoped_t<Indices>> ()
                            != &second.get_required<indexed_scoped_t<Indices>> ())
                           && ...);
    const std::array<const void *, sizeof...(Indices)> retained{
      &second.get_required<indexed_scoped_t<Indices>> ()...};
    first.close ();
    const bool released = ((indexed_scoped_t<Indices>::destroyed == 1) && ...);
    const bool stable =
      ((retained[Indices] == &second.get_required<indexed_scoped_t<Indices>> ()) && ...);
    second.close ();
    return isolated && released && stable && ((indexed_scoped_t<Indices>::destroyed == 2) && ...);
}

struct logger_dependent_t
{
    explicit logger_dependent_t (zlink::framework::logger_t<logger_dependent_t> &logger) :
        logger (logger)
    {
    }

    void write () { logger.info ("dependency logger resolved"); }

    zlink::framework::logger_t<logger_dependent_t> logger;
};

struct inferred_logger_handler_t
{
    explicit inferred_logger_handler_t (
      zlink::framework::logger_t<inferred_logger_handler_t> &logger) :
        logger (logger)
    {
    }

    void write () { logger.info ("inferred handler logger resolved"); }

    zlink::framework::logger_t<inferred_logger_handler_t> logger;
};

template <int Id> struct destruction_probe_t
{
    explicit destruction_probe_t (std::vector<int> &destroyed) : destroyed (destroyed) {}
    ~destruction_probe_t () { destroyed.push_back (Id); }

    std::vector<int> &destroyed;
};

bool verify_reverse_creation_cleanup ()
{
    std::vector<int> destroyed;
    {
        zlink::framework::service_collection_t services;
        services.add_factory<destruction_probe_t<1>> (
          [&destroyed] (zlink::framework::service_provider_t &) {
              return std::make_unique<destruction_probe_t<1>> (destroyed);
          },
          zlink::framework::service_lifetime_t::singleton);
        services.add_factory<destruction_probe_t<2>> (
          [&destroyed] (zlink::framework::service_provider_t &provider) {
              (void) provider.get_required<destruction_probe_t<1>> ();
              return std::make_unique<destruction_probe_t<2>> (destroyed);
          },
          zlink::framework::service_lifetime_t::singleton);
        services.add_factory<destruction_probe_t<3>> (
          [&destroyed] (zlink::framework::service_provider_t &) {
              return std::make_unique<destruction_probe_t<3>> (destroyed);
          },
          zlink::framework::service_lifetime_t::scoped);
        services.add_factory<destruction_probe_t<4>> (
          [&destroyed] (zlink::framework::service_provider_t &provider) {
              (void) provider.get_required<destruction_probe_t<3>> ();
              return std::make_unique<destruction_probe_t<4>> (destroyed);
          },
          zlink::framework::service_lifetime_t::transient);
        services.add_factory<destruction_probe_t<5>> (
          [&destroyed] (zlink::framework::service_provider_t &provider) {
              (void) provider.get_required<destruction_probe_t<4>> ();
              return std::make_unique<destruction_probe_t<5>> (destroyed);
          },
          zlink::framework::service_lifetime_t::scoped);

        auto provider = services.build_provider ();
        (void) provider.get_required<destruction_probe_t<2>> ();
        {
            auto scope = zlink::framework::detail::service_scope_t::create (provider);
            (void) scope.get_required<destruction_probe_t<5>> ();
        }
        if (destroyed != std::vector<int>{5, 4, 3}) {
            return false;
        }
    }
    if (destroyed != std::vector<int>{5, 4, 3, 2, 1}) {
        return false;
    }

    destroyed.clear ();
    {
        zlink::framework::service_collection_t services;
        auto first = std::make_unique<destruction_probe_t<6>> (destroyed);
        auto second = std::make_unique<destruction_probe_t<7>> (destroyed);
        services.add_singleton<destruction_probe_t<6>> (std::move (first));
        services.add_singleton<destruction_probe_t<7>> (std::move (second));
        auto provider = services.build_provider ();
        (void) provider.get_required<destruction_probe_t<7>> ();
        (void) provider.get_required<destruction_probe_t<6>> ();
    }
    return destroyed == std::vector<int>{7, 6};
}

} // namespace

int verify_immediate_application_logging ()
{
    using namespace zlink::framework;
    auto called_on_caller = std::make_shared<std::atomic_bool> (false);
    logging_builder_t logging;
    logging.use_callback_sink (
      [called_on_caller, caller = std::this_thread::get_id ()] (const log_record_t &) {
          called_on_caller->store (std::this_thread::get_id () == caller);
      });
    service_collection_t services;
    services.add_singleton<logger_factory_t> (
      std::make_unique<logger_factory_t> (logging.factory ()));
    services.add_transient<logger_dependent_t, logger_t<logger_dependent_t>> ();
    auto provider = services.build_provider ();
    provider.get_required<logger_dependent_t> ().write ();
    const auto passed = called_on_caller->load ();
    std::cout << "application sink ran on caller before return: " << passed << '\n';
    return passed ? 0 : 28;
}

int main (int argc, char **argv)
{
    if (argc == 2 && std::string_view (argv[1]) == "--immediate-application-logging")
        return verify_immediate_application_logging ();
    zlink::framework::service_collection_t services;
    services.add_singleton<singleton_t> ();
    services.add_scoped<scoped_t> ();
    services.add_transient<transient_t> ();
    services.add_transient<dependent_t, singleton_t> ();
    services.add_transient<second_dependent_t, singleton_t, dependent_t> ();

    auto provider = services.build_provider ();

    auto &singleton_a = provider.get_required<singleton_t> ();
    auto &singleton_b = provider.get_required<singleton_t> ();
    if (&singleton_a != &singleton_b) {
        return 1;
    }

    auto &transient_a = provider.get_required<transient_t> ();
    auto &transient_b = provider.get_required<transient_t> ();
    if (&transient_a == &transient_b) {
        return 2;
    }

    if (provider.get_required<dependent_t> ().value != 1) {
        return 3;
    }

    if (provider.get_required<second_dependent_t> ().value != 2) {
        return 12;
    }

    struct unregistered_t
    {
    };
    if (provider.get<unregistered_t> ().has_value ()) {
        return 13;
    }
    const auto optional_singleton = provider.get<singleton_t> ();
    if (!optional_singleton.has_value () || &optional_singleton->get () != &singleton_a) {
        return 14;
    }

    bool scoped_from_root_failed = false;
    try {
        (void) provider.get_required<scoped_t> ();
    }
    catch (const zlink::framework::framework_exception_t &error) {
        scoped_from_root_failed =
          error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!scoped_from_root_failed) {
        return 4;
    }

    scoped_t::constructed = 0;
    scoped_t::destroyed = 0;
    int first_scope_generation = 0;
    {
        auto scope = zlink::framework::detail::service_scope_t::create (
          provider, zlink::framework::detail::service_scope_kind_t::stream_session);
        if (scope.kind () != zlink::framework::detail::service_scope_kind_t::stream_session) {
            return 5;
        }
        auto &scoped_a = scope.get_required<scoped_t> ();
        auto &scoped_b = scope.get_required<scoped_t> ();
        if (&scoped_a != &scoped_b) {
            return 6;
        }
        first_scope_generation = scoped_a.generation;
        if (first_scope_generation != 1 || scoped_t::constructed != 1 || scoped_t::destroyed != 0) {
            return 19;
        }
    }
    if (scoped_t::constructed != 1 || scoped_t::destroyed != 1) {
        return 7;
    }

    {
        auto scope = zlink::framework::detail::service_scope_t::create (
          provider, zlink::framework::detail::service_scope_kind_t::spot_activation);
        if (scope.kind () != zlink::framework::detail::service_scope_kind_t::spot_activation) {
            return 8;
        }
        auto &scoped_c = scope.get_required<scoped_t> ();
        if (scoped_c.generation != first_scope_generation + 1 || scoped_t::constructed != 2
            || scoped_t::destroyed != 1 || &scope.get_required<scoped_t> () != &scoped_c) {
            return 9;
        }
    }

    if (scoped_t::constructed != 2 || scoped_t::destroyed != 2) {
        return 20;
    }
    {
        auto scope = zlink::framework::detail::service_scope_t::create (
          provider, zlink::framework::detail::service_scope_kind_t::actor_creation);
        if (scope.get_required<scoped_t> ().generation != 3 || scoped_t::constructed != 3
            || scoped_t::destroyed != 2) {
            return 21;
        }
    }
    if (scoped_t::constructed != 3 || scoped_t::destroyed != 3) {
        return 22;
    }
    {
        auto scope = zlink::framework::detail::service_scope_t::create (
          provider, zlink::framework::detail::service_scope_kind_t::entry_spot);
        if (scope.get_required<scoped_t> ().generation != 4 || scoped_t::constructed != 4
            || scoped_t::destroyed != 3) {
            return 23;
        }
    }
    if (scoped_t::constructed != 4 || scoped_t::destroyed != 4) {
        return 24;
    }
    {
        auto first = zlink::framework::detail::service_scope_t::create (provider);
        auto second = zlink::framework::detail::service_scope_t::create (provider);
        auto &first_instance = first.get_required<scoped_t> ();
        auto &second_instance = second.get_required<scoped_t> ();
        if (&first_instance == &second_instance || first_instance.generation != 5
            || second_instance.generation != 6 || scoped_t::constructed != 6
            || scoped_t::destroyed != 4) {
            return 25;
        }
        first.close ();
        if (scoped_t::destroyed != 5 || scoped_t::constructed != 6
            || &second.get_required<scoped_t> () != &second_instance
            || second_instance.generation != 6) {
            return 26;
        }
    }
    if (scoped_t::constructed != 6 || scoped_t::destroyed != 6) {
        return 27;
    }

    provider.close ();
    bool shutdown_resolve_failed = false;
    try {
        (void) provider.get_required<singleton_t> ();
    }
    catch (const zlink::framework::framework_exception_t &error) {
        shutdown_resolve_failed = zlink::framework::detail::boundary_state (error)
                                  == zlink::framework::detail::boundary_error_t::shutdown;
    }
    if (!shutdown_resolve_failed) {
        return 10;
    }

    bool duplicate_failed = false;
    try {
        zlink::framework::service_collection_t duplicate_services;
        duplicate_services.add_singleton<singleton_t> ();
        duplicate_services.add_singleton<singleton_t> ();
    }
    catch (const zlink::framework::framework_exception_t &error) {
        duplicate_failed =
          error.kind () == zlink::framework::framework_error_kind_t::protocol_error;
    }
    if (!duplicate_failed) {
        return 11;
    }

    zlink::framework::logging_builder_t logging;
    zlink::framework::service_collection_t logging_services;
    logging_services.add_singleton<zlink::framework::logger_factory_t> (
      std::make_unique<zlink::framework::logger_factory_t> (logging.factory ()));
    logging_services
      .add_transient<logger_dependent_t, zlink::framework::logger_t<logger_dependent_t>> ();
    auto logging_provider = logging_services.build_provider ();
    logging_provider.get_required<logger_dependent_t> ().write ();
    if (logging.captured_records ().empty ()) {
        return 13;
    }

    zlink::framework::service_collection_t handler_logging_services;
    handler_logging_services.add_singleton<zlink::framework::logger_factory_t> (
      std::make_unique<zlink::framework::logger_factory_t> (logging.factory ()));
    if (handler_logging_services.contains (
          std::type_index (typeid (zlink::framework::logger_t<inferred_logger_handler_t>)))) {
        return 15;
    }
    auto handler_logging_provider = handler_logging_services.build_provider ();
    const auto records_before_handler = logging.captured_records ().size ();
    zlink::framework::detail::create_dispatch_instance<inferred_logger_handler_t> (
      handler_logging_provider)
      .write ();
    if (logging.captured_records ().size () != records_before_handler + 1) {
        return 16;
    }

    if (!verify_independent_scoped_cache (std::make_index_sequence<32>{})) {
        return 17;
    }

    if (!verify_reverse_creation_cleanup ()) {
        return 18;
    }

    return 0;
}
