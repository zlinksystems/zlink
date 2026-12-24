/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/fanout/fanout_location_runtime.hpp"

#include "runtime/execution/task_result.hpp"
#include "runtime/diagnostics/topology_projection.hpp"
#include "runtime/transport/listener_identity.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include <runtime/locations/location_repository.hpp>
#include "runtime/configuration/service_scope.hpp"

#include <zlink/Contracts/Messaging/message.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <limits>
#include <random>
#include <stdexcept>
#include <utility>

namespace zlink::framework::runtime::fanout
{

namespace
{


framework_runtime_state_t current_state (const location_runtime_t &locations)
{
    return locations.draining () ? framework_runtime_state_t::draining
                                 : framework_runtime_state_t::serving;
}

mesh::service_node_state_t service_state (framework_runtime_state_t state)
{
    switch (state) {
        case framework_runtime_state_t::preparing:
            return mesh::service_node_state_t::preparing;
        case framework_runtime_state_t::serving:
            return mesh::service_node_state_t::serving;
        case framework_runtime_state_t::relocating:
        case framework_runtime_state_t::relocated:
        case framework_runtime_state_t::draining:
            return mesh::service_node_state_t::draining;
        case framework_runtime_state_t::stopped:
            return mesh::service_node_state_t::stopped;
        case framework_runtime_state_t::error:
            return mesh::service_node_state_t::error;
        default:
            throw std::invalid_argument ("invalid fanout runtime state");
    }
}

} // namespace

struct fanout_location_runtime_t::publisher_entry_t
{
    std::shared_ptr<raw_fanout_publisher_t> owner;
    fanout_publisher_descriptor_t descriptor;
};

struct fanout_location_runtime_t::subscriber_resource_t
{
    std::string channel_name;
    std::shared_ptr<raw_fanout_subscriber_t> owner;
    std::shared_ptr<serial_execution_queue_t> dispatch_queue;
    std::shared_ptr<std::atomic_size_t> active_dispatches =
      std::make_shared<std::atomic_size_t> (0);
};

struct fanout_location_runtime_t::subscriber_entry_t : subscriber_resource_t
{
    subscriber_entry_t (offload_executor_t &executor,
                        std::shared_ptr<runtime_failure_collector_t> failures)
    {
        dispatch_queue = std::make_shared<serial_execution_queue_t> (
          executor, serial_execution_queue_options_t{},
          [failures = std::move (failures)] (const std::string &, const std::exception_ptr &error) {
              failures->report (error);
          });
    }
    std::vector<fanout_publisher_intent_t> desired;
};

struct fanout_location_runtime_t::resource_snapshot_t
{
    std::vector<std::shared_ptr<raw_fanout_publisher_t>> publishers;
    std::vector<subscriber_resource_t> subscribers;
};

namespace
{

class fanout_observation_t final : public fanout_runtime_observation_t
{
  public:
    explicit fanout_observation_t (
      std::shared_ptr<fanout_location_runtime_t::observer_t> observer) :
        _observer (std::move (observer))
    {
    }

    ~fanout_observation_t () override { close (); }

    void close () override
    {
        if (_observer) {
            _observer->close ();
            _observer.reset ();
        }
    }

  private:
    std::shared_ptr<fanout_location_runtime_t::observer_t> _observer;
};

} // namespace

fanout_location_runtime_t::fanout_location_runtime_t (
  message_bus_t bus,
  std::vector<channel_snapshot_t> channels,
  location_runtime_t &locations,
  location_repository_t &store,
  location_repository_t &leases,
  service_provider_t &services,
  serializer_registry_t &serializers,
  const handler_registry_t &handlers,
  std::function<framework_runtime_state_t ()> framework_state,
  std::shared_ptr<offload_executor_t> dispatch_executor,
  std::map<std::string, std::string> publisher_advertise_hosts,
  std::shared_ptr<listener_status_registry_t> listener_statuses,
  std::shared_ptr<application_job_queue_t> application_jobs) :
    _bus (std::move (bus)),
    _channel_runtime (detail::channel_runtime_t::from (_bus)),
    _channels (std::move (channels)),
    _publisher_advertise_hosts (std::move (publisher_advertise_hosts)),
    _listener_statuses (std::move (listener_statuses)),
    _locations (&locations),
    _store (&store),
    _leases (&leases),
    _services (services),
    _framework_state (std::move (framework_state)),
    _serializers (&serializers),
    _handlers (&handlers),
    _application_jobs (
      application_jobs
        ? std::move (application_jobs)
        : std::make_shared<application_job_queue_t> (application_job_queue_configuration_t{
            application_job_queue_profile_t::balanced,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ()), 1,
            static_cast<std::uint32_t> (std::numeric_limits<std::int32_t>::max ())})),
    _dispatch_executor (std::move (dispatch_executor)),
    _lane (*_dispatch_executor),
    _resources (std::make_shared<const resource_snapshot_t> ())
{
}

fanout_location_runtime_t::~fanout_location_runtime_t () noexcept
{
    auto failures = _channel_runtime.runtime_failures ();
    if (!failures->capture ([&] { stop (); })) {
        for (const auto &[name, _] : _publishers)
            _channel_runtime.unbind_fanout_transport (name);
        failures->retain ([poller = std::move (_subscriber_poller),
                           publishers = std::move (_publishers),
                           subscribers = std::move (_subscribers),
                           supply = std::move (_application_supply)] () mutable {
            runtime_failure_collector_t failures;
            failures.capture ([&] { runtime_failure_collector_t::close_resources (supply); });
            for (auto &[_, subscriber] : subscribers)
                failures.capture ([&] { subscriber->owner->close (); });
            for (auto &[_, publisher] : publishers)
                failures.capture ([&] { publisher->owner->close (); });
            failures.rethrow_if_failed ();
            runtime_failure_collector_t::close_resources (poller);
        });
    }
}

bool fanout_location_runtime_t::empty () const noexcept
{
    return std::none_of (_channels.begin (), _channels.end (), [] (const auto &channel) {
        return (channel.publisher.enabled && channel.publisher.discovery)
               || (channel.subscriber.enabled && channel.subscriber.discovery);
    });
}

void fanout_location_runtime_t::start ()
{
    if (empty ())
        return;
    const auto owner = _locations->current_owner_token ();
    _stop = std::stop_source{};
    try {
        auto poller = std::make_unique<zlink::poller_t> ();
        _lane.run ([&] { _subscriber_poller = std::move (poller); }).get ();
        _wake_timer.attach (*_subscriber_poller);
        _application_supply = std::make_unique<application_supply_slot_t> (
          _application_jobs, [this] { _wake_timer.signal (); },
          application_job_queue_t::source_kind_t::unpausable);
        for (const auto &channel : _channels) {
            _locations->register_metric_scope ("channel", channel.name);
            if (channel.publisher.enabled && channel.publisher.discovery)
                start_publisher (channel, owner);
            if (channel.subscriber.enabled && channel.subscriber.discovery)
                start_subscriber (channel);
        }
        reconcile_subscribers ();
        publish_snapshot_changes ();
        _channel_runtime.mark_auto_connect_active ();
        _thread = std::thread ([this] { run (); });
    }
    catch (...) {
        stop ();
        throw;
    }
}

void fanout_location_runtime_t::start_publisher (const channel_snapshot_t &channel,
                                                 const std::optional<location_owner_token_t> &owner)
{
    if (!channel.publisher.routing_id || channel.publisher.bind_endpoints.size () != 1)
        throw std::invalid_argument (
          "discovery fanout publisher requires one routing id and one bind endpoint");
    auto raw = std::make_shared<raw_fanout_publisher_t> (
      channel.publisher.bind_endpoints.front (), _channel_runtime.core_context (),
      channel.publisher.no_drop, channel.publisher.send_timeout,
      _channel_runtime.runtime_failures ());
    raw->start ();
    std::optional<std::string> advertise_host;
    if (const auto found = _publisher_advertise_hosts.find (channel.name);
        found != _publisher_advertise_hosts.end ()) {
        advertise_host = found->second;
    }
    fanout_publisher_descriptor_t descriptor{
      .channel_name = channel.name,
      .publisher_rid = *channel.publisher.routing_id,
      .lifecycle_generation = make_lifecycle_generation (),
      .descriptor_revision = 1,
      .endpoint = transport::advertised_tcp_endpoint (raw->endpoint (), advertise_host, "Fanout"),
      .state = framework_runtime_state_t::serving,
      .security_identity = std::string (transport::default_security_identity),
      .owner_id = owner ? owner->owner_id : std::string{},
      .lease_generation = owner ? owner->lease_generation : 0};
    if (owner) {
        const auto stored = infrastructure_result ([&] {
                                return _locations->descriptor_write_confirmed ([&] {
                                    return _store->update_fanout_publisher (
                                      descriptor, location_write_intent_t::new_claim);
                                });
                            }).value ();
        if (!stored) {
            descriptor.owner_id.clear ();
            descriptor.lease_generation = 0;
        }
    }
    auto entry = std::make_unique<publisher_entry_t> ();
    entry->owner = std::move (raw);
    entry->descriptor = std::move (descriptor);
    if (_listener_statuses)
        _listener_statuses->update (listener_kind_t::fanout, channel.name,
                                    entry->descriptor.endpoint);
    _lane
      .run ([&] {
          _publishers.emplace (channel.name, std::move (entry));
          publish_resources_on_lane ();
      })
      .get ();
    _channel_runtime.bind_fanout_transport (
      channel.name, [this, name = channel.name] (std::string topic, std::string packet_name,
                                                 std::string content_type, zlink::message_t message,
                                                 std::chrono::milliseconds) {
          return publish (name, std::move (topic), std::move (packet_name),
                          std::move (content_type), std::move (message));
      });
}

void fanout_location_runtime_t::start_subscriber (const channel_snapshot_t &channel)
{
    auto entry = std::make_unique<subscriber_entry_t> (*_dispatch_executor,
                                                       _channel_runtime.runtime_failures ());
    entry->channel_name = channel.name;
    entry->owner = std::make_shared<raw_fanout_subscriber_t> (
      _channel_runtime.core_context (), _subscriber_poller.get (),
      channel.subscriber.subscription_topics, _channel_runtime.runtime_failures ());
    entry->owner->set_pollin_enabled (_subscriber_pollin_enabled,
                                      std::chrono::steady_clock::now ());
    _lane
      .run ([&] {
          _subscribers.emplace (channel.name, std::move (entry));
          publish_resources_on_lane ();
      })
      .get ();
}

void fanout_location_runtime_t::publish_resources_on_lane ()
{
    auto resources = std::make_shared<resource_snapshot_t> ();
    for (const auto &[_, publisher] : _publishers)
        resources->publishers.push_back (publisher->owner);
    for (const auto &[_, subscriber] : _subscribers)
        resources->subscribers.push_back (*subscriber);
    // These lifetime claims contain no desired, descriptor or observation state.
    // Start installs them before the loop; stop joins the loop before retiring them.
    std::atomic_store_explicit (&_resources,
                                std::shared_ptr<const resource_snapshot_t> (std::move (resources)),
                                std::memory_order_release);
}

void fanout_location_runtime_t::run ()
{
    auto next_reconcile = std::chrono::steady_clock::now ();
    bool had_pollin = false;
    while (!_stop.stop_requested ()) {
        const auto now = std::chrono::steady_clock::now ();
        if (now >= next_reconcile) {
            try {
                if (!_descriptor_renewal || _descriptor_renewal->await_ready ()) {
                    if (_descriptor_renewal) {
                        auto previous = std::move (*_descriptor_renewal);
                        _descriptor_renewal.reset ();
                        previous.await_resume ();
                    }
                    _descriptor_renewal.emplace (
                      publish_descriptors (location_write_intent_t::renew));
                }
                reconcile_subscribers ();
            }
            catch (...) {
                _channel_runtime.runtime_failures ()->report (std::current_exception ());
            }
            next_reconcile = now + _locations->options ().polling_interval;
        }
        pump (had_pollin);
        had_pollin = false;
        request_snapshot_changes ();
        if (_stop.stop_requested ())
            break;
        auto wake_at = next_reconcile;
        const auto resources = std::atomic_load_explicit (&_resources, std::memory_order_acquire);
        for (const auto &publisher : resources->publishers)
            wake_at = std::min (wake_at, publisher->next_activity ());
        const auto after_pump = std::chrono::steady_clock::now ();
        if (wake_at <= after_pump)
            continue;
        had_pollin = wait_for_activity (
          std::chrono::duration_cast<std::chrono::milliseconds> (wake_at - after_pump));
    }
}

bool fanout_location_runtime_t::wait_for_activity (std::chrono::milliseconds timeout) noexcept
{
    if (!_subscriber_poller || timeout <= std::chrono::milliseconds::zero ())
        return false;
    bool had_pollin = false;
    try {
        std::array<zlink::poll_event_t, 8> readiness;
        const auto count = _subscriber_poller->wait (readiness.data (), readiness.size (), timeout);
        for (std::size_t index = 0; index < count; ++index) {
            if (_wake_timer.is_event (readiness[index])) {
                _wake_timer.consume ();
            } else if ((static_cast<short> (readiness[index].revents)
                        & static_cast<short> (zlink::poll_event_flag_t::pollin))
                       != 0) {
                had_pollin = true;
            }
        }
    }
    catch (...) {
    }
    return had_pollin;
}

task_t<bool> fanout_location_runtime_t::publish_descriptors (
  location_write_intent_t intent, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    auto completion = std::make_shared<task_completion_source_t<void>> ();
    struct release_t
    {
        std::shared_ptr<task_completion_source_t<void>> completion;
        ~release_t () { completion->complete (result_t<void>::success ()); }
    } release{completion};
    // The lane orders whole external publications. Waiting for the predecessor
    // happens after run_task has left its turn, including on failure paths.
    co_await _lane.run_task ([this, completion] {
        auto previous = std::exchange (_descriptor_publication, completion);
        return previous ? previous->task () : task_t<void> (result_t<void>::success ());
    });
    const auto owner = _locations->current_owner_token ();
    if (!owner || _stop.stop_requested ())
        co_return false;
    struct pending_descriptor_t
    {
        std::string channel_name;
        fanout_publisher_descriptor_t descriptor;
        location_write_intent_t intent;
    };
    bool published = true;
    const auto state = current_state (*_locations);
    auto pending = co_await _lane.run_task ([this, owner, state, intent, &published] {
        std::vector<pending_descriptor_t> result;
        for (const auto &[channel_name, publisher] : _publishers) {
            const bool new_owner =
              publisher->descriptor.owner_id.empty ()
              || publisher->descriptor.owner_id != owner->owner_id
              || publisher->descriptor.lease_generation != owner->lease_generation;
            if (!new_owner && publisher->descriptor.state == state)
                continue;
            if (new_owner && intent == location_write_intent_t::renew) {
                published = false;
                continue;
            }
            if (publisher->descriptor.descriptor_revision
                == static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ()))
                throw std::overflow_error ("fanout publisher descriptor revision is exhausted");
            auto descriptor = publisher->descriptor;
            if (!publisher->descriptor.owner_id.empty ())
                ++descriptor.descriptor_revision;
            descriptor.state = state;
            descriptor.owner_id = owner->owner_id;
            descriptor.lease_generation = owner->lease_generation;
            result.push_back (
              {channel_name, std::move (descriptor),
               new_owner ? location_write_intent_t::new_claim : location_write_intent_t::renew});
        }
        return result;
    });
    for (auto &item : pending) {
        if (_stop.stop_requested ())
            co_return false;
        const auto written = co_await _locations->descriptor_write_confirmed (
          [store = _store, descriptor = item.descriptor, intent = item.intent] {
              return store->update_fanout_publisher (descriptor, intent);
          },
          std::chrono::steady_clock::now, _stop.get_token (), deadline);
        if (_stop.stop_requested ())
            co_return false;
        if (!written) {
            published = false;
            continue;
        }
        co_await _lane.run_task ([this, &item] {
            // stop_publishers may already own the entry; its draining write wins.
            const auto found = _publishers.find (item.channel_name);
            if (found != _publishers.end ())
                found->second->descriptor = std::move (item.descriptor);
        });
    }
    co_return published;
}

task_t<bool> fanout_location_runtime_t::republish_after_store_recovery (
  location_write_intent_t intent, std::optional<std::chrono::steady_clock::time_point> deadline)
{
    return publish_descriptors (intent, deadline);
}

void fanout_location_runtime_t::reconcile_subscribers ()
{
    const auto resources = std::atomic_load_explicit (&_resources, std::memory_order_acquire);
    for (const auto &subscriber : resources->subscribers)
        reconcile_subscriber (subscriber);
}

void fanout_location_runtime_t::reconcile_subscriber (const subscriber_resource_t &subscriber)
{
    std::vector<fanout_publisher_intent_t> desired;
    location_page_request_t page;
    do {
        const auto listed =
          _store->list_fanout_publishers (subscriber.channel_name, page).result ().value ();
        for (const auto &descriptor : listed.items) {
            const auto live = owner_is_live (descriptor);
            desired.push_back (fanout_publisher_intent_t{
              descriptor.publisher_rid.to_bytes (), descriptor.lifecycle_generation,
              descriptor.endpoint,
              live ? service_state (descriptor.state) : mesh::service_node_state_t::stopped});
        }
        page.continuation_token = listed.continuation_token;
    } while (page.continuation_token);
    subscriber.owner->reconcile_automatic (desired);
    if (!_lane.try_post (
          [this, name = subscriber.channel_name, desired = std::move (desired)] () mutable {
              try {
                  _subscribers.at (name)->desired = std::move (desired);
              }
              catch (...) {
                  _channel_runtime.runtime_failures ()->report (std::current_exception ());
              }
          }))
        throw std::runtime_error ("fanout reconcile publication rejected");
}

fanout_channel_snapshot_t fanout_location_runtime_t::snapshot (std::string channel_name) const
{
    if (!is_observable_channel (channel_name))
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "automatic Fanout channel is not configured: " + channel_name);
    return _lane
      .run ([&] { return publish_snapshot_on_lane (build_snapshot_on_lane (channel_name)); })
      .get ();
}

std::unique_ptr<fanout_runtime_observation_t> fanout_location_runtime_t::observe (
  std::string channel_name,
  std::size_t capacity,
  std::function<void (const observed_status_t<fanout_channel_snapshot_t> &)> observer)
{
    if (channel_name.empty () || capacity == 0 || !observer)
        throw std::invalid_argument ("Fanout observation requires a channel and callback");
    if (!is_observable_channel (channel_name))
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "automatic Fanout channel is not configured: " + channel_name);
    auto value =
      std::make_shared<observer_t> (capacity, std::move (observer), _locations->monitoring ());
    value->start ();
    {
        _lane
          .run ([&] {
              _observers[channel_name].push_back (value);
              const auto current = build_snapshot_on_lane (channel_name);
              publish_snapshot_on_lane (current, value);
          })
          .get ();
    }
    return std::make_unique<fanout_observation_t> (std::move (value));
}

bool fanout_location_runtime_t::is_observable_channel (std::string_view channel_name) const noexcept
{
    return std::any_of (_channels.begin (), _channels.end (), [channel_name] (const auto &channel) {
        return channel.name == channel_name
               && ((channel.publisher.enabled && channel.publisher.discovery)
                   || (channel.subscriber.enabled && channel.subscriber.discovery));
    });
}

fanout_channel_snapshot_t
fanout_location_runtime_t::build_snapshot_on_lane (const std::string &channel_name) const
{
    fanout_channel_snapshot_t result;
    result.channel_name = channel_name;
    result.observed_at = std::chrono::system_clock::now ();
    const auto subscriber = _subscribers.find (channel_name);
    if (subscriber != _subscribers.end ()) {
        const auto raw = subscriber->second->owner->connection_snapshots ();
        result.publishers.reserve (subscriber->second->desired.size ());
        for (const auto &intent : subscriber->second->desired) {
            const auto connected =
              std::find_if (raw.begin (), raw.end (), [&intent] (const auto &entry) {
                  return entry.publisher_routing_id == intent.publisher_routing_id
                         && entry.lifecycle_generation == intent.lifecycle_generation;
              });
            const bool ready = connected != raw.end () && connected->ready;
            const bool connecting =
              connected != raw.end ()
              && (connected->state == raw_fanout_connection_state_t::connecting
                  || connected->state == raw_fanout_connection_state_t::reconnecting);
            result.publishers.push_back (detail::project_topology_peer (
              zlink::routing_id_t::from (intent.publisher_routing_id), intent.state, ready,
              connecting, topology_reason_t::no_ready_peer));
        }
    }
    const auto ready_count =
      std::count_if (result.publishers.begin (), result.publishers.end (),
                     [] (const auto &publisher) { return publisher.state == peer_state_t::ready; });
    result.ready_publisher_count = static_cast<std::uint32_t> (
      std::min<std::size_t> (ready_count, std::numeric_limits<std::uint32_t>::max ()));
    const auto host_state = _stop.stop_requested ()
                              ? (_subscriber_poller ? framework_runtime_state_t::draining
                                                    : framework_runtime_state_t::stopped)
                              : _framework_state ();
    result.state = detail::topology_state_for_host (host_state, result.ready_publisher_count > 0
                                                                  ? topology_state_t::ready
                                                                  : topology_state_t::degraded);
    result.is_ready = result.state == topology_state_t::ready;
    const auto sequence = _snapshot_sequences.find (channel_name);
    result.sequence = sequence == _snapshot_sequences.end () ? 0 : sequence->second;
    return result;
}

bool fanout_location_runtime_t::snapshot_equivalent (
  const fanout_channel_snapshot_t &left, const fanout_channel_snapshot_t &right) noexcept
{
    return left.channel_name == right.channel_name && left.state == right.state
           && left.is_ready == right.is_ready
           && left.ready_publisher_count == right.ready_publisher_count
           && std::equal (left.publishers.begin (), left.publishers.end (),
                          right.publishers.begin (), right.publishers.end (),
                          [] (const auto &a, const auto &b) {
                              return a.node_rid == b.node_rid && a.state == b.state
                                     && a.unavailable_reason == b.unavailable_reason;
                          });
}

fanout_channel_snapshot_t fanout_location_runtime_t::publish_snapshot_on_lane (
  fanout_channel_snapshot_t current, const std::shared_ptr<observer_t> &initial_observer) const
{
    const auto &channel_name = current.channel_name;
    const auto previous = _last_snapshots.find (channel_name);
    const bool changed =
      previous == _last_snapshots.end () || !snapshot_equivalent (previous->second, current);
    if (changed) {
        current.sequence = ++_snapshot_sequences[channel_name];
        current.observed_at = std::chrono::system_clock::now ();
        _last_snapshots.insert_or_assign (channel_name, current);
    } else {
        current = previous->second;
    }
    const bool terminal = detail::topology_is_terminal (current.state);
    auto &registered = _observers[channel_name];
    auto write = registered.begin ();
    for (auto read = registered.begin (); read != registered.end (); ++read) {
        if (auto value = read->lock ()) {
            if (changed || value == initial_observer)
                value->enqueue (channel_name, current, terminal);
            *write++ = *read;
        }
    }
    registered.erase (write, registered.end ());
    return current;
}

void fanout_location_runtime_t::publish_snapshot_changes ()
{
    _lane.run ([this] { publish_snapshot_changes_on_lane (); }).get ();
}

void fanout_location_runtime_t::publish_snapshot_changes_on_lane () const
{
    for (const auto &channel : _channels) {
        if (is_observable_channel (channel.name))
            (void) publish_snapshot_on_lane (build_snapshot_on_lane (channel.name));
    }
}

void fanout_location_runtime_t::request_snapshot_changes ()
{
    if (_snapshot_publication && !_snapshot_publication->await_ready ())
        return;
    try {
        if (_snapshot_publication) {
            auto previous = std::move (*_snapshot_publication);
            _snapshot_publication.reset ();
            previous.await_resume ();
        }
        _snapshot_publication.emplace (
          _lane.run_task ([this] { publish_snapshot_changes_on_lane (); }));
    }
    catch (...) {
        _channel_runtime.runtime_failures ()->report (std::current_exception ());
    }
}

void fanout_location_runtime_t::pump (
  bool had_pollin, std::optional<std::chrono::steady_clock::time_point> now_override)
{
    const auto now = now_override.value_or (std::chrono::steady_clock::now ());
    const auto resources = std::atomic_load_explicit (&_resources, std::memory_order_acquire);
    for (const auto &publisher : resources->publishers)
        (void) publisher->tick (now);
    const auto &subscribers = resources->subscribers;
    if (subscribers.empty ())
        return;
    const auto set_pollin = [&] (bool enabled) {
        if (_subscriber_pollin_enabled == enabled)
            return;
        _subscriber_pollin_enabled = enabled;
        for (const auto &subscriber : subscribers)
            subscriber.owner->set_pollin_enabled (enabled, now);
    };
    bool readable = had_pollin;
    if (!_subscriber_pollin_enabled) {
        if (_application_supply->has_supply ()) {
            set_pollin (true);
            readable = true;
        }
    } else if (!readable && _subscriber_poller) {
        try {
            std::array<zlink::poll_event_t, 8> readiness;
            const auto count = _subscriber_poller->wait (readiness.data (), readiness.size (),
                                                         std::chrono::milliseconds::zero ());
            for (std::size_t index = 0; index < count; ++index) {
                if (_wake_timer.is_event (readiness[index])) {
                    _wake_timer.consume ();
                } else if ((static_cast<short> (readiness[index].revents)
                            & static_cast<short> (zlink::poll_event_flag_t::pollin))
                           != 0) {
                    readable = true;
                }
            }
        }
        catch (...) {
        }
    }
    // Only acquire unpausable permits after observing POLLIN so idle
    // subscribers never consume slots from the combined unpausable limit.
    // Still run tick() and advance the cursor for every subscriber below so
    // silent publishers time out and reconnect.
    const auto start = _subscriber_pump_cursor % subscribers.size ();
    for (std::size_t offset = 0; offset < subscribers.size (); ++offset) {
        const auto &subscriber = subscribers[(start + offset) % subscribers.size ()];
        receive_batch_budget_t budget;
        while (readable && budget.can_receive ()) {
            _application_supply->ensure_waiter ();
            auto reserved = _application_supply->take ();
            if (!reserved) {
                set_pollin (false);
                readable = false;
                break;
            }
            auto application_permit =
              std::make_shared<application_job_queue_t::permit_t> (std::move (*reserved));
            auto [status, received] = subscriber.owner->try_receive (now);
            const auto received_at = status == fanout_receive_status_t::application && received
                                       ? std::chrono::system_clock::now ()
                                       : std::chrono::system_clock::time_point{};
            if (status == fanout_receive_status_t::no_data)
                break;
            budget.account (received ? received->wire_bytes : 0);
            if (status != fanout_receive_status_t::application || !received) {
                if (budget.exhausted ())
                    break;
                continue;
            }
            try {
                application_permit->mark_queued (received->wire_bytes);
                if (_application_jobs)
                    _application_jobs->publish_pressure ();
                const auto message = zlink::message_t::from (received->payload.payload_bytes ());
                detail::inbound_message_context_t inbound{.message = {.received_at = received_at}};
                inbound.before_application_handler = [permit = application_permit] () mutable {
                    if (!permit)
                        return;
                    permit->release_for_handler_entry ();
                    permit.reset ();
                };
                inbound.message.channel_name = subscriber.channel_name;
                inbound.message.packet_name = received->payload.packet_name ();
                inbound.message.content_type = received->payload.content_type ();
                inbound.topic = received->topic;
                auto retained = std::move (received->retained);
                auto runtime = _channel_runtime;
                auto packet_name = received->payload.packet_name ();
                auto channel_name = subscriber.channel_name;
                auto topic = received->topic;
                const auto finish_dispatch = [active = subscriber.active_dispatches,
                                              progress = _dispatch_progress] {
                    {
                        std::lock_guard lock (progress->mutex);
                        active->fetch_sub (1, std::memory_order_acq_rel);
                    }
                    progress->changed.notify_all ();
                };
                std::unique_lock lock (_dispatch_progress->mutex);
                subscriber.active_dispatches->fetch_add (1, std::memory_order_acq_rel);
                bool accepted = false;
                try {
                    accepted = subscriber.dispatch_queue->try_post_async (
                      subscriber.channel_name,
                      [this, finish_dispatch, message = std::move (message),
                       inbound = std::move (inbound), retained = std::move (retained),
                       runtime = std::move (runtime), packet_name = std::move (packet_name),
                       channel_name = std::move (channel_name),
                       topic = std::move (topic)] (auto complete) mutable {
                          try {
                              auto scope =
                                std::make_shared<zlink::framework::detail::service_scope_t> (
                                  zlink::framework::detail::service_scope_t::create (
                                    _services, zlink::framework::detail::service_scope_kind_t::
                                                 handler_invocation));
                              // A ChannelName pipeline does not inherit the FIFO's serial turn.
                              // The hot task enters before this start turn advances to the next record.
                              detail::serial_turn_scope_t pipeline_turn ({});
                              auto dispatched = runtime.dispatch_send_on_handler_executor (
                                channel_name, topic, packet_name, scope->provider (), *_serializers,
                                *_handlers, std::move (message), std::move (inbound));
                              detail::observe_task_terminal (
                                dispatched,
                                [scope = std::move (scope), retained = std::move (retained),
                                 runtime = std::move (runtime),
                                 packet_name = std::move (packet_name),
                                 channel_name = std::move (channel_name), topic = std::move (topic),
                                 finish_dispatch] (const result_t<void> &result) mutable {
                                    static_cast<void> (scope);
                                    static_cast<void> (retained);
                                    if (!result) {
                                        zlink::framework::detail::dispatch_error_reporter_t (
                                          runtime.dispatch_options_ref ())
                                          .report_lazy ([&] {
                                              return message_dispatch_error_event_t{
                                                .surface = dispatch_error_surface_t::classic_fanout,
                                                .message_kind = dispatch_message_kind_t::send,
                                                .reason = zlink::framework::detail::
                                                  dispatch_reason_from_error (result.error ()),
                                                .action = dispatch_error_action_t::drop,
                                                .packet_name = packet_name,
                                                .channel_name = channel_name,
                                                .topic = topic,
                                                .exception =
                                                  result.error ()
                                                    ? std::make_exception_ptr (*result.error ())
                                                    : std::exception_ptr{}};
                                          });
                                    }
                                    scope.reset ();
                                    retained.reset ();
                                    finish_dispatch ();
                                });
                          }
                          catch (...) {
                              finish_dispatch ();
                              throw;
                          }
                          complete ([] {});
                      });
                }
                catch (...) {
                    subscriber.active_dispatches->fetch_sub (1, std::memory_order_acq_rel);
                    _dispatch_progress->changed.notify_all ();
                    throw;
                }
                if (!accepted) {
                    subscriber.active_dispatches->fetch_sub (1, std::memory_order_acq_rel);
                    _dispatch_progress->changed.notify_all ();
                }
            }
            catch (...) {
                _channel_runtime.runtime_failures ()->report (std::current_exception ());
            }
            if (budget.exhausted ())
                break;
        }
        (void) subscriber.owner->tick (now);
    }
    _subscriber_pump_cursor = (start + 1) % subscribers.size ();
}

task_t<void> fanout_location_runtime_t::publish (const std::string &channel_name,
                                                 std::string topic,
                                                 std::string packet_name,
                                                 std::string content_type,
                                                 zlink::message_t message)
{
    if (_stop.stop_requested ())
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "fanout runtime is shutting down");
    std::shared_ptr<raw_fanout_publisher_t> publisher;
    {
        _lane
          .run ([&] {
              const auto found = _publishers.find (channel_name);
              if (found == _publishers.end ()
                  || found->second->descriptor.state != framework_runtime_state_t::serving)
                  throw framework_exception_t (framework_error_kind_t::unavailable,
                                               "fanout publisher is not serving");
              publisher = found->second->owner;
          })
          .get ();
    }
    if (_stop.stop_requested ())
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "fanout runtime is shutting down");
    auto encoded = protocol::application_payload_t{std::move (packet_name),
                                                   std::move (content_type), message.to_bytes ()};
    co_await publisher->publish (channel_name, topic, std::move (encoded));
}

bool fanout_location_runtime_t::accepted_callbacks_drained (const resource_snapshot_t &resources)
{
    return std::all_of (
      resources.subscribers.begin (), resources.subscribers.end (), [] (const auto &subscriber) {
          return subscriber.active_dispatches->load (std::memory_order_acquire) == 0;
      });
}

void fanout_location_runtime_t::seal_application_dispatch () noexcept
{
    const auto resources = std::atomic_load_explicit (&_resources, std::memory_order_acquire);
    std::lock_guard lock (_dispatch_progress->mutex);
    for (const auto &subscriber : resources->subscribers)
        subscriber.dispatch_queue->close ();
}

bool fanout_location_runtime_t::wait_for_accepted_callbacks_until (
  std::chrono::steady_clock::time_point deadline) noexcept
{
    const auto resources = std::atomic_load_explicit (&_resources, std::memory_order_acquire);
    std::unique_lock lock (_dispatch_progress->mutex);
    return _dispatch_progress->changed.wait_until (
      lock, deadline, [&] { return accepted_callbacks_drained (*resources); });
}

void fanout_location_runtime_t::request_stop () noexcept
{
    _stop.request_stop ();
    _wake_timer.signal ();
}

void fanout_location_runtime_t::stop (
  std::optional<std::chrono::steady_clock::time_point> requested_deadline)
{
    const auto deadline = requested_deadline.value_or (
      std::chrono::steady_clock::now () + _locations->options ().owner_lease_renew_timeout);
    _lane.throw_if_reentrant ();
    runtime_failure_collector_t failures;
    request_stop ();
    if (_thread.joinable ())
        failures.capture ([&] { _thread.join (); });
    if (_descriptor_renewal) {
        failures.capture ([&] { _descriptor_renewal->result ().value (); });
        _descriptor_renewal.reset ();
    }
    if (_snapshot_publication) {
        failures.capture ([&] { _snapshot_publication->result ().value (); });
        _snapshot_publication.reset ();
    }
    failures.capture ([&] {
        _lane
          .run_task ([this] {
              return _descriptor_publication ? _descriptor_publication->task ()
                                             : task_t<void> (result_t<void>::success ());
          })
          .result ()
          .value ();
    });
    failures.capture ([&] { runtime_failure_collector_t::close_resources (_application_supply); });
    failures.capture ([&] { _wake_timer.detach (); });
    const auto resources = std::atomic_load_explicit (&_resources, std::memory_order_acquire);
    bool has_publishers = !resources->publishers.empty ();
    bool has_subscribers = !resources->subscribers.empty ();
    if (has_publishers || has_subscribers) {
        has_subscribers = !failures.capture ([&] { stop_subscribers (); });
        has_publishers = !failures.capture ([&] { stop_publishers (deadline); });
    }
    /* Keep the automatic binding until its owner has rejected and completed
     * every pending retry. Removing it first lets the generic publish path
     * fall through to the manual publisher during shutdown. */
    for (const auto &channel : _channels) {
        if (channel.publisher.enabled && channel.publisher.discovery)
            failures.capture ([&] { _channel_runtime.unbind_fanout_transport (channel.name); });
    }
    const bool poller_closed = !has_subscribers && !has_publishers && failures.capture ([&] {
        if (_subscriber_poller)
            _subscriber_poller->close ();
    });
    failures.capture ([&] {
        _lane
          .run ([&] {
              if (poller_closed)
                  _subscriber_poller.reset ();
              publish_snapshot_changes_on_lane ();
          })
          .get ();
    });
    failures.rethrow_if_failed ();
}

void fanout_location_runtime_t::stop_subscribers ()
{
    runtime_failure_collector_t failures;
    const auto resources = std::atomic_load_explicit (&_resources, std::memory_order_acquire);
    for (const auto &subscriber : resources->subscribers)
        subscriber.dispatch_queue->close ();
    for (const auto &subscriber : resources->subscribers)
        failures.capture ([&] { subscriber.dispatch_queue->drain (); });
    {
        std::unique_lock lock (_dispatch_progress->mutex);
        _dispatch_progress->changed.wait (lock,
                                          [&] { return accepted_callbacks_drained (*resources); });
    }
    for (const auto &subscriber : resources->subscribers)
        failures.capture ([&] { subscriber.owner->close (); });
    failures.rethrow_if_failed ();
    _lane
      .run ([&] {
          _subscribers.clear ();
          publish_resources_on_lane ();
      })
      .get ();
}

void fanout_location_runtime_t::stop_publishers (std::chrono::steady_clock::time_point deadline)
{
    runtime_failure_collector_t failures;
    auto publishers = _lane
                        .run ([this] {
                            decltype (_publishers) result;
                            result.swap (_publishers);
                            publish_resources_on_lane ();
                            return result;
                        })
                        .get ();
    for (auto &[_, publisher] : publishers) {
        failures.capture ([&] { publisher->owner->close (); });
        if (!publisher->descriptor.owner_id.empty ()) {
            failures.capture ([&] {
                auto draining = publisher->descriptor;
                if (draining.descriptor_revision
                    < static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ())) {
                    ++draining.descriptor_revision;
                    draining.state = framework_runtime_state_t::draining;
                    const auto written =
                      infrastructure_result ([this, draining, deadline] {
                          return _locations->descriptor_write_confirmed (
                            [store = _store, draining] {
                                return store->update_fanout_publisher (
                                  draining, location_write_intent_t::renew);
                            },
                            std::chrono::steady_clock::now, std::stop_token{}, deadline);
                      }).value ();
                    if (written)
                        publisher->descriptor = std::move (draining);
                }
            });
            const auto &descriptor = publisher->descriptor;
            failures.capture ([&] {
                (void) infrastructure_result ([this, descriptor, deadline] {
                    return _locations->descriptor_write_confirmed (
                      [store = _store, descriptor] {
                          return store->remove_fanout_publisher (
                            {descriptor.channel_name, descriptor.publisher_rid},
                            {descriptor.owner_id, descriptor.lease_generation});
                      },
                      std::chrono::steady_clock::now, std::stop_token{}, deadline);
                }).value ();
            });
        }
        if (_listener_statuses)
            failures.capture ([&] {
                _listener_statuses->remove (listener_kind_t::fanout,
                                            publisher->descriptor.channel_name);
            });
    }
    try {
        failures.rethrow_if_failed ();
    }
    catch (...) {
        _lane
          .run ([&] {
              _publishers.swap (publishers);
              publish_resources_on_lane ();
          })
          .get ();
        throw;
    }
}

bool fanout_location_runtime_t::owner_is_live (
  const fanout_publisher_descriptor_t &descriptor) const
{
    const auto lease = _leases->read_owner_lease (descriptor.owner_id).result ().value ();
    const auto *found = std::get_if<owner_lease_found_t> (&lease);
    return found != nullptr && found->token.owner_id == descriptor.owner_id
           && found->token.lease_generation == descriptor.lease_generation
           && found->lease_expires_at > found->store_now;
}

std::uint64_t fanout_location_runtime_t::make_lifecycle_generation ()
{
    static std::atomic_uint64_t counter{1};
    const auto random = (static_cast<std::uint64_t> (std::random_device{}()) << 32u)
                        ^ static_cast<std::uint64_t> (std::random_device{}());
    const auto time =
      static_cast<std::uint64_t> (std::chrono::steady_clock::now ().time_since_epoch ().count ());
    auto value = (random ^ time ^ counter.fetch_add (1))
                 & static_cast<std::uint64_t> (std::numeric_limits<std::int64_t>::max ());
    return value == 0 ? 1 : value;
}

} // namespace zlink::framework::runtime::fanout
