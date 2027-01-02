/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/errors/error.hpp>

#include "runtime/diagnostics/mesh_request_metrics.hpp"

#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <utility>

namespace zlink::framework::detail
{

// The MeshNode's single activation admission record (MeshNode §5.1 "Pending activation").
// Actor creation, User Spot creation, Instance Spot cold activation and a relocation
// target's Restore each hold one admission, keyed by the object, from the moment the
// target MeshNode receives the operation until it reaches Ready or target commit, or is
// rejected, fails or is cleaned up. Entry Spot and Actor Join never enter. Runtime
// monitoring §5 reads the current value and the headroom from here, and the limit is
// enforced here.
class activation_admission_t : public std::enable_shared_from_this<activation_admission_t>
{
  public:
    void configure_metrics (std::string mesh_name,
                            runtime::metric_provider_t provider = runtime::noop_metric_provider ())
    {
        if (_active_metric || _limit_metric)
            return;
        _metric_mesh = std::move (mesh_name);
        _metric_provider = provider;
        if (dynamic_cast<opentelemetry::metrics::NoopMeterProvider *> (provider.get ()))
            return;
        auto meter = provider->GetMeter ("zlink.framework");
        if (!meter)
            return;
        _active_metric =
          meter->CreateDoubleObservableGauge ("zlink.object.activation.active", "", "{activation}");
        _limit_metric =
          meter->CreateDoubleObservableGauge ("zlink.object.activation.limit", "", "{activation}");
        if (_active_metric)
            _active_metric->AddCallback (&observe_active, this);
        if (_limit_metric)
            _limit_metric->AddCallback (&observe_limit, this);
    }
    ~activation_admission_t ()
    {
        if (_active_metric)
            _active_metric->RemoveCallback (&observe_active, this);
        if (_limit_metric)
            _limit_metric->RemoveCallback (&observe_limit, this);
    }
    static constexpr std::int32_t default_limit = 128;

    // The limit is fixed before the MeshNode starts (MeshNode §5.1).
    void set_limit (std::int32_t limit)
    {
        if (limit <= 0)
            throw framework_exception_t (framework_error_kind_t::not_configured,
                                         "Activation concurrency limit must be positive");
        std::lock_guard lock (_mutex);
        _limit = limit;
    }

    std::int32_t limit () const
    {
        std::lock_guard lock (_mutex);
        return _limit;
    }

    std::uint32_t active () const
    {
        std::lock_guard lock (_mutex);
        return static_cast<std::uint32_t> (_admitted.size ());
    }

    bool has_headroom () const
    {
        std::lock_guard lock (_mutex);
        return _admitted.size () < static_cast<std::size_t> (_limit);
    }

    bool holds (const std::string &key) const
    {
        std::lock_guard lock (_mutex);
        const auto found = _admitted.lower_bound ({key, 0});
        return found != _admitted.end () && found->first == key;
    }

    // Unnumbered admissions stay idempotent. Overlapping User Spot generations
    // each occupy a slot until their own callback ends.
    bool try_enter (const std::string &key, std::uint64_t attempt = 0)
    {
        std::lock_guard lock (_mutex);
        if (_admitted.contains ({key, attempt}))
            return true;
        if (_admitted.size () >= static_cast<std::size_t> (_limit))
            return false;
        return _admitted.emplace (key, attempt).second;
    }

    // Ends the admission for `key`. Ending an admission that is not held is a no-op, so
    // every terminal path of an operation may end it.
    void leave (const std::string &key) noexcept
    {
        std::lock_guard lock (_mutex);
        const auto found = _admitted.find ({key, 0});
        if (found != _admitted.end ())
            _admitted.erase (found);
    }

    // This type records where rejection occurred. A factory can throw the same
    // public error kind after admission and must never trigger another activation.
    struct full_t final : framework_exception_t
    {
        full_t () :
            framework_exception_t (
              make_framework_origin_exception (framework_error_kind_t::unavailable,
                                               "Object activation concurrency limit was reached"))
        {
        }
    };

    // Admits the operation for `key` for the lifetime of the returned handle, or throws
    // `unavailable` when the limit has no room.
    std::shared_ptr<void> enter_scoped (std::string key, std::uint64_t attempt = 0)
    {
        if (!try_enter (key, attempt))
            throw full_t{};
        auto self = shared_from_this ();
        return std::shared_ptr<void> (
          nullptr, [self, slot = std::make_pair (std::move (key), attempt)] (void *) {
              std::lock_guard lock (self->_mutex);
              self->_admitted.erase (slot);
          });
    }

    static constexpr std::string_view actor_key_prefix = "actor:";
    static constexpr std::string_view spot_key_prefix = "spot:";

    static std::string actor_key (const std::string &actor_id)
    {
        return std::string (actor_key_prefix) + actor_id;
    }
    static std::string spot_key (const std::string &spot_id)
    {
        return std::string (spot_key_prefix) + spot_id;
    }

  private:
    static void observe (opentelemetry::metrics::ObserverResult result,
                         activation_admission_t &admission,
                         double value)
    {
        auto observer = opentelemetry::nostd::get<
          opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObserverResultT<double>>> (
          result);
        observer->Observe (value, {{"mesh_name", admission._metric_mesh}});
    }
    static void observe_active (opentelemetry::metrics::ObserverResult result, void *context)
    {
        auto &admission = *static_cast<activation_admission_t *> (context);
        observe (result, admission, admission.active ());
    }
    static void observe_limit (opentelemetry::metrics::ObserverResult result, void *context)
    {
        auto &admission = *static_cast<activation_admission_t *> (context);
        observe (result, admission, admission.limit ());
    }
    runtime::metric_provider_t _metric_provider;
    std::string _metric_mesh;
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObservableInstrument> _active_metric;
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::ObservableInstrument> _limit_metric;
    mutable std::mutex _mutex;
    std::int32_t _limit = default_limit;
    std::set<std::pair<std::string, std::uint64_t>> _admitted;
};

} // namespace zlink::framework::detail
