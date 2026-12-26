/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/configuration/detail/framework_options_state.hpp>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <set>
#include <string>

namespace zlink::framework::detail
{

inline void validate_dispatch_options (const dispatch_options_t &options)
{
    if (std::isnan (options.diagnostics.sample_rate ()) || options.diagnostics.sample_rate () < 0.0
        || options.diagnostics.sample_rate () > 1.0) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "dispatch diagnostics sample rate must be between 0.0 and 1.0");
    }
}

/* Location runtime section 5. Each relation is computed without overflow, and its error
 * names it. The duration sums need more than 63 bits, so they use unsigned values. */
inline void validate_owner_lease_relations (const location_options_t &options)
{
    const auto count = [] (std::chrono::milliseconds value) {
        return static_cast<std::uint64_t> (value.count ());
    };
    const auto maximum_renewal_duration =
      std::max (options.owner_lease_renew_interval, options.owner_lease_renew_timeout);
    const auto fenced_lease_lifetime = options.owner_lease_ttl - options.owner_lease_fencing_margin;
    if (maximum_renewal_duration >= fenced_lease_lifetime
        || options.owner_lease_renew_timeout >= fenced_lease_lifetime - maximum_renewal_duration) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "max(owner_lease_renew_interval, owner_lease_renew_timeout) + owner_lease_renew_timeout "
          "must be shorter than owner_lease_ttl - owner_lease_fencing_margin");
    }

    const auto margin = count (options.owner_lease_fencing_margin);
    const auto isolation = count (effective_owner_isolation_timeout (options));
    // 0.0005 * (isolation + margin) + 1000 <= margin, multiplied by 2000. The division rounds up,
    // which keeps the relation exact because the margin is a whole number of milliseconds.
    if ((isolation + 2'000'000 + 1998) / 1999 > margin) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "0.0005 * (owner_isolation_timeout + owner_lease_fencing_margin) + 1 second must not "
          "exceed owner_lease_fencing_margin");
    }

    // 10 seconds bound the renewals that postpone an expiry, and 5 seconds are the RouteMesh probe
    // interval. The first relation bounds the interval plus twice the timeout below 2^64.
    constexpr std::uint64_t fixed_delay = 10'000 + 5'000;
    const auto takeover = isolation + margin;
    const auto lease_lifetime = count (options.owner_lease_ttl);
    const auto renewal =
      count (options.owner_lease_renew_interval) + 2 * count (options.owner_lease_renew_timeout);
    if (takeover <= fixed_delay || takeover - fixed_delay <= lease_lifetime
        || takeover - fixed_delay - lease_lifetime <= renewal) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "(10 seconds + owner_lease_renew_timeout + owner_lease_ttl) + "
          "(owner_lease_renew_interval + owner_lease_renew_timeout + 5 seconds) must be shorter "
          "than owner_isolation_timeout + owner_lease_fencing_margin");
    }
}

inline void validate_location_options (const location_options_t &options)
{
    using namespace std::chrono_literals;
    if (options.owner_lease_renew_interval <= 0ms || options.owner_lease_ttl <= 0ms
        || options.polling_interval <= 0ms || options.store_failure_grace <= 0ms
        || options.owner_lease_fencing_margin <= 0ms || options.owner_lease_renew_timeout <= 0ms
        || effective_owner_isolation_timeout (options) <= 0ms) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "location lease, polling, failure-grace, fencing, renewal, "
                                     "and isolation durations must be greater than zero");
    }
    validate_owner_lease_relations (options);
    if (options.route_cache_max_age < 0ms || options.message_follow_duration < 0ms) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "route cache age and Message Follow duration must not be negative");
    }
    if (options.session_relocation_seal_timeout <= 0ms) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "Session relocation seal timeout must be a positive whole-millisecond duration");
    }
    if (options.route_cache_max_age > 0ms && options.message_follow_duration > 0ms
        && options.message_follow_duration < options.route_cache_max_age + 5s) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "Message Follow duration must be at least five seconds longer than route cache max age");
    }
    if (options.relocation_cutover_wait_timeout <= 0ms) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "relocation cutover wait timeout must be a positive whole-millisecond duration");
    }
    if (options.relocation_payload_chunk_limit_bytes == 0
        || options.relocation_payload_chunk_limit_bytes > relocation_chunk_wire_limit_bytes) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "relocation payload chunk limit must be greater than zero and "
                                     "within the transport frame limit");
    }
    if (options.max_active_outbound_relocations == 0 || options.max_active_inbound_relocations == 0
        || options.max_concurrent_relocation_captures == 0
        || options.max_concurrent_relocation_restores == 0
        || options.max_relocation_payload_in_flight_bytes == 0) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "relocation concurrency and payload limits must be greater than zero");
    }
}

inline void validate_framework_options (const framework_options_state_t &options,
                                        const handler_group_options_state_t &handler_groups)
{
    validate_dispatch_options (options.dispatch);
    validate_location_options (options.locations);
    if (options.session_replacement_callback_timeout <= std::chrono::milliseconds::zero ()) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "Session replacement callback timeout must be a positive whole-millisecond duration");
    }
    switch (options.core_hwm_profile) {
        case core_hwm_profile_t::compact:
        case core_hwm_profile_t::low_latency:
        case core_hwm_profile_t::balanced:
        case core_hwm_profile_t::throughput:
            break;
        default:
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "Core HWM profile is invalid");
    }
    switch (options.application_job_queue_profile) {
        case application_job_queue_profile_t::compact:
        case application_job_queue_profile_t::low_latency:
        case application_job_queue_profile_t::balanced:
        case application_job_queue_profile_t::throughput:
            break;
        default:
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "Application Job Queue profile is invalid");
    }
    if (options.max_queued_application_jobs
        && (*options.max_queued_application_jobs == 0
            || *options.max_queued_application_jobs
                 > static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ()))) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "maximum queued application jobs must be between 1 and 2147483647");
    }
    if (options.application_job_queue_pause_threshold_percent < 1
        || options.application_job_queue_pause_threshold_percent > 100) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "Application Job Queue pause threshold percent must be between 1 and 100");
    }
    if (options.application_job_queue_resume_threshold_percent > 99) {
        throw framework_exception_t (
          framework_error_kind_t::protocol_error,
          "Application Job Queue resume threshold percent must be between 0 and 99");
    }
    if (options.application_job_queue_resume_threshold_percent
        >= options.application_job_queue_pause_threshold_percent) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "Application Job Queue resume threshold percent must be less "
                                     "than the pause threshold percent");
    }
    for (const auto &channel_name : options.client_server_channels) {
        if (!options.client_server_channels_with_server.contains (channel_name)
            && !options.client_server_channels_with_client.contains (channel_name)) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "client/server channel '" + channel_name
                                           + "' must enable server or client capability");
        }
        const auto client_count =
          options.client_server_client_registration_counts.contains (channel_name)
            ? options.client_server_client_registration_counts.at (channel_name)
            : 0;
        const auto server_count =
          options.client_server_server_registration_counts.contains (channel_name)
            ? options.client_server_server_registration_counts.at (channel_name)
            : 0;
        if (client_count > 1) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "client/server channel '" + channel_name
                                           + "' registers the Client role more than once");
        }
        if (server_count > 1) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "client/server channel '" + channel_name
                                           + "' registers the Server role more than once");
        }
        if (options.route_mesh_channels.contains (channel_name)
            || options.mesh_node_channel_names.contains (channel_name)) {
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "ChannelName '" + channel_name
                + "' cannot be registered by both ClientServer and RouteMesh");
        }
    }
    for (const auto &channel_name : options.fanout_channels) {
        if (!options.fanout_channels_with_publisher.contains (channel_name)
            && !options.fanout_channels_with_subscriber.contains (channel_name)) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "fanout channel '" + channel_name
                                           + "' must enable publisher or subscriber capability");
        }
        if (options.fanout_channels_with_automatic_subscriber.contains (channel_name)
            && options.fanout_channels_with_manual_subscriber.contains (channel_name)) {
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "fanout channel '" + channel_name
                + "' cannot combine automatic discovery with manual subscriber endpoints");
        }
        if (options.fanout_channels_with_publisher_configuration.contains (channel_name)
            && !options.fanout_channels_with_publisher.contains (channel_name)) {
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "fanout channel '" + channel_name
                + "': NoDrop and send timeout require the publisher role");
        }
        if (options.fanout_subscription_topics.contains (channel_name)
            && !options.fanout_channels_with_subscriber.contains (channel_name)) {
            throw framework_exception_t (
              framework_error_kind_t::protocol_error,
              "fanout channel '" + channel_name
                + "' cannot subscribe without enabling the subscriber capability");
        }
    }
    for (const auto &channel_name : options.route_mesh_channels) {
        if (!options.route_mesh_channels_with_bind.contains (channel_name)
            && !options.route_mesh_channels_with_client.contains (channel_name)) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "route mesh channel '" + channel_name
                                           + "' must enable server or client capability");
        }
    }
    for (const auto &stream_node_name : options.stream_nodes) {
        if (!options.stream_nodes_with_bind.contains (stream_node_name)) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "STREAM node '" + stream_node_name
                                           + "' must configure a bind endpoint");
        }
        if (!options.stream_nodes_with_session.contains (stream_node_name)) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "STREAM node '" + stream_node_name
                                           + "' must register a packet session");
        }
    }
    for (const auto &channel_name : options.client_server_channels_with_server) {
        if (!handler_groups.channel_exposes_any (
              channel_name, {handler_group_kind_t::request, handler_group_kind_t::send})) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "client/server channel '" + channel_name
                                           + "' server must map a request or send handler group");
        }
    }
    for (const auto &channel_name : options.fanout_channels_with_subscriber) {
        if (!handler_groups.channel_exposes_any (channel_name, {handler_group_kind_t::publish})) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "fanout channel '" + channel_name
                                           + "' subscriber must map a publish handler group");
        }
    }
}

} // namespace zlink::framework::detail
