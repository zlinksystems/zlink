/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <opentelemetry/metrics/meter.h>
#include "runtime/diagnostics/metric_provider.hpp"

#include <zlink/framework/contracts/configuration/logging.hpp>
#include <zlink/framework/contracts/monitoring/spot_events.hpp>
#include <zlink/framework/contracts/locations/diagnostics.hpp>
#include <zlink/framework/contracts/spots/spot.hpp>
#include <zlink/framework/contracts/timers/timer.hpp>

#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/host/runtime_failure_collector.hpp"
#include "runtime/execution/state_lane.hpp"

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework::detail
{

enum class socket_event_kind_t
{
    connected,
    connection_ready,
    disconnected,
    handshake_failed,
    closed
};

enum class stream_event_kind_t
{
    connected,
    disconnected,
    transport_error,
    handler_exception
};

enum class actor_event_kind_t
{
    bound,
    unbound,
    relay_failed,
    session_disconnected
};

enum class metric_instrument_kind_t
{
    counter,
    updown,
    observable,
    histogram
};

enum class metric_temporality_t
{
    delta,
    current,
    sample
};

enum class drain_state_t
{
    draining,
    stopped,
    force_stopping
};

struct socket_event_payload_t
{
    std::string source_name;
    socket_event_kind_t event = socket_event_kind_t::connected;
};

struct stream_event_payload_t
{
    std::string source_name;
    stream_event_kind_t event = stream_event_kind_t::connected;
    std::string stream_name;
    std::string session_id;
    std::string message;
};

struct actor_event_payload_t
{
    std::string source_name;
    actor_event_kind_t event = actor_event_kind_t::bound;
    std::string actor_type;
    std::string actor_id;
    std::string session_id;
    std::string message;
};

struct metric_event_payload_t
{
    std::string name;
    double value = 0;
    std::string unit;
    metric_instrument_kind_t instrument_kind = metric_instrument_kind_t::counter;
    metric_temporality_t temporality = metric_temporality_t::delta;
    std::map<std::string, std::string> tags;
};

class metric_instrument_t;

class monitoring_runtime_state_t
{
  public:
    monitoring_runtime_state_t ();
    void use_metric_provider (runtime::metric_provider_t provider);
    runtime::metric_provider_t metric_provider = runtime::noop_metric_provider ();
    mutable runtime::state_lane_t lane;
    logger_t<> diagnostics_logger;
    std::shared_ptr<runtime::runtime_failure_collector_t> runtime_failures;
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::Meter> metric_meter;
    std::mutex metric_mutex;
    std::map<std::string, std::shared_ptr<metric_instrument_t>> metric_instruments;
    std::vector<std::string> spot_sources;
    std::vector<spot_event_handler_t> spot_handlers;
};

inline std::shared_ptr<runtime::runtime_failure_collector_t>
runtime_failures_for (const std::shared_ptr<monitoring_runtime_state_t> &monitoring)
{
    if (!monitoring || !monitoring->runtime_failures)
        throw std::invalid_argument ("A host runtime failure collector is required");
    return monitoring->runtime_failures;
}

class monitoring_runtime_t
{
  public:
    explicit monitoring_runtime_t (std::shared_ptr<monitoring_runtime_state_t> state);

    static monitoring_runtime_t from (const monitoring_builder_t &builder);

    const std::shared_ptr<monitoring_runtime_state_t> &state () const noexcept { return _state; }

    void publish_socket (socket_event_payload_t event) const;
    void publish_location_snapshot (std::string source_name,
                                    location_runtime_status_t status,
                                    std::vector<location_topology_entry_t> topology,
                                    std::vector<location_service_summary_t> summary) const;
    void
    publish_location_changes (std::string source_name,
                              location_runtime_status_t status,
                              bool status_changed,
                              std::optional<std::vector<location_topology_entry_t>> topology,
                              std::optional<std::vector<location_service_summary_t>> summary) const;
    void publish_stream (stream_event_payload_t event) const;
    void publish_actor (actor_event_payload_t event) const;
    void publish_application_job_queue_failure () const;
    void publish_local_job_backlog (std::uint64_t local_waiters, std::uint32_t maximum) const;
    void publish_timer_failure (std::string source_name,
                                spot_id_t spot_id,
                                timer_failure_event_t failure) const;
    void publish_metric (metric_event_payload_t event) const;
    void publish_drain (drain_state_t state) const noexcept;
    void publish_unfinished_join_deliveries (std::size_t count, std::string deliveries) const;

  private:
    void
    log (log_level_t level, std::string identifier, std::vector<log_field_t> fields) const noexcept;

    std::shared_ptr<monitoring_runtime_state_t> _state;
};

} // namespace zlink::framework::detail
