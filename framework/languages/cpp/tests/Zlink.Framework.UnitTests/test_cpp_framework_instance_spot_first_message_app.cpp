/* SPDX-License-Identifier: Elastic-2.0 */
#include "../support/owner_lease_options.hpp"
#include "../support/scope_exit.hpp"
#include "../support/spot_host_relocation_fixture.hpp"
#include "runtime/execution/serial_execution_queue.hpp"
#include "runtime/locations/base64.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/locations/location_record_fields.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"
#include <gtest/gtest.h>
#include <nlohmann/json.hpp>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>
#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

// Location runtime §7.1 and Spot address messaging §4 with real application hosts: the first
// message of an Instance Spot is held in memory from its arrival to the end of its handler.
namespace
{
struct note_t
{
    static constexpr const char *packet_name = "first-message-note";
    int item = 0;
    std::string text;
};
struct question_t
{
    static constexpr const char *packet_name = "first-message-question";
    int item = 0;
};
}

template <> struct zlink::json::dto_traits<note_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &note_t::item),
                                              zlink::json::field ("text", &note_t::text)};
};
template <> struct zlink::json::dto_traits<question_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("item", &question_t::item)};
};

namespace
{
namespace fw = zlink::framework;
namespace fields = fw::runtime::location_record_fields;
using namespace std::chrono_literals;
using fw::test::spot_host_relocation::host_t;
using fw::test::spot_host_relocation::observe;
using signal_t = fw::task_completion_source_t<void>;

constexpr auto mesh_name = "first-message-app";
constexpr auto room_type = "room";
constexpr auto room_id = "first-message-app-room";
constexpr auto source_rid = "first-message-source";
constexpr auto target_rid = "first-message-target";
constexpr auto secret = "first message content";
constexpr auto relocation_budget = 30s;

void complete (signal_t &signal)
{
    (void) signal.complete (fw::result_t<void>::success ());
}

std::string_view as_text (const std::vector<std::byte> &bytes)
{
    return {reinterpret_cast<const char *> (bytes.data ()), bytes.size ()};
}

// Keeps every stored value. It can also hide one reservation, as if its write landed later.
class recording_store_t final : public fw::location_store_t
{
  public:
    fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
    {
        if (hidden && key.value == authority_key ()) {
            ++hidden_reads;
            co_return fw::store_missing_t{std::chrono::system_clock::now ()};
        }
        co_return co_await inner.read (std::move (key));
    }

    fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
    {
        bool about_room = false;
        for (const auto &mutation : request.mutations) {
            const auto *put = std::get_if<fw::store_put_t> (&mutation);
            if (!put)
                continue;
            about_room = about_room || put->key.value == authority_key ();
            if (put->key.value.starts_with ("owner-lease"))
                ++lease_writes;
            const std::lock_guard lock (_mutex);
            _values.push_back (put->bytes);
        }
        const bool hides = about_room && hide_reservation.exchange (false);
        if (!hides && !(about_room && hidden))
            co_return co_await inner.write (std::move (request));
        if (hides) {
            const auto written = co_await inner.write (std::move (request));
            reservation_landed = std::holds_alternative<fw::store_write_applied_t> (written);
            hidden = true;
        }
        throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                         "injected Store failure");
    }

    fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
    {
        return inner.scan (std::move (request));
    }

    // Writes a record of the room as another build or a fault would leave it.
    bool replace_room (const std::string &record)
    {
        const auto *bytes = reinterpret_cast<const std::byte *> (record.data ());
        fw::store_put_t put;
        put.key = {authority_key ()};
        put.bytes.assign (bytes, bytes + record.size ());
        fw::store_write_request_t write;
        write.mutations.push_back (std::move (put));
        return std::holds_alternative<fw::store_write_applied_t> (
          inner.write (std::move (write)).result ().value ());
    }

    bool room_is_missing ()
    {
        return std::holds_alternative<fw::store_missing_t> (
          inner.read ({authority_key ()}).result ().value ());
    }

    std::vector<std::vector<std::byte>> values () const
    {
        const std::lock_guard lock (_mutex);
        return _values;
    }

    // The Creating records that were written.
    std::vector<nlohmann::json> reservations () const
    {
        std::vector<nlohmann::json> found;
        for (const auto &bytes : values ()) {
            const auto text = as_text (bytes);
            auto record = nlohmann::json::parse (text.begin (), text.end (), nullptr, false);
            if (record.is_object () && record.contains (fields::pendingCreation)
                && !record.at (fields::pendingCreation).is_null ())
                found.push_back (std::move (record));
        }
        return found;
    }

    std::atomic_bool hide_reservation{false};
    std::atomic_bool reservation_landed{false};
    std::atomic_bool hidden{false};
    std::atomic_int hidden_reads{0};
    std::atomic_int lease_writes{0};
    fw::runtime::in_memory_location_store_t inner;

  private:
    static std::string authority_key ()
    {
        return std::string ("authority") + '\0' + "spot" + '\0' + room_id;
    }

    mutable std::mutex _mutex;
    std::vector<std::vector<std::byte>> _values;
};

// Whether a stored value holds the text, plainly or in a Base64 string of its JSON.
bool holds (const nlohmann::json &value, std::string_view text)
{
    if (value.is_structured ()) {
        for (const auto &item : value)
            if (holds (item, text))
                return true;
        return false;
    }
    if (!value.is_string ())
        return false;
    const auto &content = value.get_ref<const std::string &> ();
    if (content.find (text) != std::string::npos)
        return true;
    try {
        return as_text (fw::runtime::base64_decode (content)).find (text) != std::string_view::npos;
    }
    catch (const std::exception &) {
        return false;
    }
}

struct scenario_t
{
    void record (std::string event)
    {
        const std::lock_guard lock (_mutex);
        _events.push_back (std::move (event));
    }
    std::vector<std::string> events () const
    {
        const std::lock_guard lock (_mutex);
        return _events;
    }

    std::shared_ptr<recording_store_t> store = std::make_shared<recording_store_t> ();
    signal_t first_entered, first_release;

  private:
    mutable std::mutex _mutex;
    std::vector<std::string> _events;
};

class room_t final : public fw::instance_spot_t
{
  public:
    room_t (fw::instance_spot_context_t context, scenario_t &scenario) :
        _context (std::move (context)), _scenario (scenario)
    {
    }
    fw::instance_spot_context_t &context () noexcept override { return _context; }
    const fw::instance_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ().add_handler<&room_t::note> ();
        _context.handlers ().add_handler<&room_t::question> ();
    }

    fw::task_t<void> note (const note_t &message)
    {
        const auto name = here (message.item);
        _scenario.record (name);
        if (message.item != 1)
            co_return;
        complete (_scenario.first_entered);
        co_await _scenario.first_release.task ();
        _scenario.record (name + " ended");
    }
    question_t question (const question_t &message)
    {
        _scenario.record (here (message.item));
        if (message.item == 42)
            throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                             "relocated room refused");
        return message;
    }

  private:
    std::string here (int item) const
    {
        return std::to_string (item) + "@" + std::string (_context.node_rid ().value ());
    }

    fw::instance_spot_context_t _context;
    scenario_t &_scenario;
};

void configure (host_t &host,
                scenario_t &scenario,
                const char *rid,
                bool fast_renewal = false,
                std::shared_ptr<fw::location_store_t> store_override = nullptr,
                std::optional<int> placement_weight = std::nullopt)
{
    auto &options = host.app.add_zlink_framework ();
    if (fast_renewal) {
        options.configure_locations ().owner_lease_renew_interval = 10ms;
        options.configure_locations ().owner_lease_fencing_margin =
          zlink::framework::test::short_owner_lease_fencing_margin;
    }
    options.add_location_store (store_override ? std::move (store_override) : scenario.store);
    auto mesh = options.add_route_mesh (mesh_name);
    mesh.set_object_role (fw::object_role_t::server)
      .set_routing_id (zlink::routing_id_t::from (rid))
      .listen ("tcp://127.0.0.1:0")
      .add_instance_spot_factory<room_t> (
        room_type,
        [&scenario] (fw::instance_spot_context_t context) {
            return std::make_shared<room_t> (std::move (context), scenario);
        },
        [] (auto &factory) { factory.recreate_on_relocation (); });
    if (placement_weight)
        mesh.set_placement_weight (*placement_weight);
}

// The application side of one started host.
struct client_t
{
    explicit client_t (host_t &host) :
        services (host.app.advanced ().services ().build_provider ()),
        route (host.app.advanced ().zlink ().route_client (
          services.get_required<fw::serializer_registry_t> ()))
    {
    }

    bool send (int item)
    {
        return static_cast<bool> (route.send_to_spot (fw::spot_id_t (room_id), note_t{item, secret})
                                    .instance_spot (room_type)
                                    .async ()
                                    .result ());
    }

    auto ask (int item, std::string id = room_id)
    {
        return route.request_to_spot (fw::spot_id_t (std::move (id)), question_t{item})
          .instance_spot (room_type)
          .timeout (relocation_budget)
          .async<question_t> ();
    }

    fw::service_provider_t services;
    fw::route_client_t route;
};

fw::detail::spot_node_runtime_t spots_of (host_t &host)
{
    return fw::detail::spot_node_runtime_t (
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
        .front ()
        ->spot_state);
}

// The messages that wait in the queue of the Spot behind the first one.
bool observe_waiting (host_t &host, std::size_t count)
{
    const auto queue = spots_of (host).spot_execution_queue (room_id).result ().value ();
    return queue && observe ([&] {
               return queue->pending_count (fw::runtime::serial_work_lane_t::application) >= count;
           });
}

TEST (InstanceSpotFirstMessageApp, FirstRequestsSkipFullRunsAndStopWhenAllRefuse)
{
    scenario_t scenario;
    host_t source, target;
    configure (source, scenario, source_rid);
    configure (target, scenario, target_rid);
    ASSERT_TRUE (source.start (mesh_name));
    ASSERT_TRUE (target.start (mesh_name));
    client_t client (source);
    client_t other (target);
    for (auto *services : {&client.services, &other.services})
        ASSERT_TRUE (observe ([&] {
            return services->get_required<fw::route_mesh_runtime_t> ()
                     .snapshot (mesh_name)
                     ->ready_peer_count
                   == 1;
        }));

    const auto fill = [] (host_t &host) {
        auto admission =
          fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
            .front ()
            ->spot_state->activation_admission;
        std::vector<std::shared_ptr<void>> held;
        for (int i = 0; i < admission->limit (); ++i)
            held.push_back (admission->enter_scoped ("occupied-" + std::to_string (i)));
        return held;
    };
    const auto full = fill (source);
    auto temporary = fill (target);
    auto pending = client.ask (1);
    ASSERT_TRUE (observe ([&] { return pending.await_ready (); }));
    ASSERT_FALSE (pending.result ());
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, pending.result ().error_kind ());
    EXPECT_TRUE (scenario.events ().empty ());
    EXPECT_TRUE (scenario.store->room_is_missing ());

    temporary.clear ();
    // Opposite hash buckets exercise both the serving and the refusing first choice.
    // MSVC's FNV-1a keeps the low bit when the same even byte is appended.
    const auto first_bucket = std::hash<std::string>{}(room_id) % 2;
    std::string second;
    for (int i = 0; i < 32; ++i) {
        second = std::string (room_id) + std::to_string (i);
        if (std::hash<std::string>{}(second) % 2 != first_bucket)
            break;
    }
    ASSERT_NE (first_bucket, std::hash<std::string>{}(second) % 2);
    ASSERT_TRUE (client.ask (2).result ());
    ASSERT_TRUE (client.ask (3, second).result ());
    EXPECT_EQ (
      (std::vector<std::string>{"2@" + std::string (target_rid), "3@" + std::string (target_rid)}),
      scenario.events ());
}

TEST (InstanceSpotFirstMessageApp, TheFirstMessageIsHandledInOrderAndNeverStored)
{
    scenario_t scenario;
    host_t host;
    fw::test::scope_exit_t release ([&] { complete (scenario.first_release); });
    configure (host, scenario, source_rid);
    ASSERT_TRUE (host.start (mesh_name));
    client_t client (host);

    ASSERT_TRUE (client.send (1));
    ASSERT_TRUE (observe ([&] { return scenario.first_entered.task ().await_ready (); }));
    ASSERT_TRUE (client.send (2));
    auto third = client.ask (3);
    ASSERT_TRUE (observe_waiting (host, 2));
    const std::string at = std::string ("@") + source_rid;
    EXPECT_EQ ((std::vector<std::string>{"1" + at}), scenario.events ());
    release.run ();
    ASSERT_TRUE (observe ([&] { return third.await_ready (); }));
    ASSERT_TRUE (third.result ());
    EXPECT_EQ (3, third.result ().value ().item);
    EXPECT_EQ ((std::vector<std::string>{"1" + at, "1" + at + " ended", "2" + at, "3" + at}),
               scenario.events ());

    for (const auto &bytes : scenario.store->values ()) {
        const auto text = as_text (bytes);
        EXPECT_EQ (std::string_view::npos, text.find (secret));
        const auto record = nlohmann::json::parse (text.begin (), text.end (), nullptr, false);
        if (!record.is_discarded ())
            EXPECT_FALSE (holds (record, secret)) << record.dump ();
    }
    const auto reservations = scenario.store->reservations ();
    ASSERT_EQ (1u, reservations.size ());
    const auto &pending = reservations.front ().at (fields::pendingCreation);
    EXPECT_EQ (1u, pending.size ()) << pending.dump ();
    EXPECT_TRUE (pending.contains (fields::reservationId));
}

// Spot address messaging §4 and location runtime §7.1: only this node holds the first message, so
// a Spot of any relocation policy moves after that handler ends.
TEST (InstanceSpotFirstMessageApp, ASpotRelocatesAfterItsFirstHandlerEnds)
{
    scenario_t scenario;
    host_t source, target;
    fw::test::scope_exit_t release ([&] { complete (scenario.first_release); });
    configure (source, scenario, source_rid);
    ASSERT_TRUE (source.start (mesh_name));
    client_t client (source);
    ASSERT_TRUE (client.send (1));
    ASSERT_TRUE (observe ([&] { return scenario.first_entered.task ().await_ready (); }));

    configure (target, scenario, target_rid);
    ASSERT_TRUE (target.start (mesh_name));
    client_t other (target);
    for (auto *services : {&client.services, &other.services})
        ASSERT_TRUE (observe ([&] {
            return services->get_required<fw::route_mesh_runtime_t> ()
                     .snapshot (mesh_name)
                     ->ready_peer_count
                   == 1;
        }));
    auto queued = client.ask (42);
    ASSERT_TRUE (observe_waiting (source, 1));
    EXPECT_FALSE (spots_of (source).relocation_ready_async ().result ().value ());

    auto moving = source.app.relocate (
      {.mode = fw::relocation_mode_t::planned_maintenance, .deadline = relocation_budget});
    const auto relocating = [&] {
        return source.app.runtime_state () == fw::framework_runtime_state_t::relocating;
    };
    ASSERT_TRUE (observe (relocating));
    EXPECT_FALSE (moving.await_ready ());
    const auto first = std::string ("1@") + source_rid;
    EXPECT_EQ ((std::vector<std::string>{first}), scenario.events ());
    release.run ();
    ASSERT_TRUE (fw::test::host_lifecycle::wait_until ([&] { return moving.await_ready (); },
                                                       relocation_budget));
    const auto moved = moving.result ();
    ASSERT_TRUE (moved);
    EXPECT_EQ (fw::relocation_outcome_t::relocated, moved.value ().outcome)
      << "reason=" << static_cast<int> (moved.value ().reason);

    ASSERT_TRUE (observe ([&] { return queued.await_ready (); }));
    ASSERT_FALSE (queued.result ());
    ASSERT_TRUE (queued.result ().error ());
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, queued.result ().error_kind ());
    EXPECT_STREQ ("relocated room refused", queued.result ().error ()->what ());
    auto last = other.ask (3);
    ASSERT_TRUE (observe ([&] { return last.await_ready (); }));
    ASSERT_TRUE (last.result ());
    const auto events = scenario.events ();
    ASSERT_EQ (4u, events.size ());
    EXPECT_EQ (first, events[0]);
    EXPECT_EQ (first + " ended", events[1]);
    // The second message runs once, on whichever node held it when the Spot moved.
    EXPECT_EQ ("42@", events[2].substr (0, 3));
    EXPECT_EQ (std::string ("3@") + target_rid, events[3]);
}

// Location runtime §7.1 and §12: a reservation that lands after its request ended belongs to
// nobody. Its target deletes it on an owner lease renewal, and the ID works again.
TEST (InstanceSpotFirstMessageApp, ALateReservationIsDeletedOnALeaseRenewal)
{
    scenario_t scenario;
    complete (scenario.first_release);
    host_t host;
    configure (host, scenario, source_rid, true);
    ASSERT_TRUE (host.start (mesh_name));
    client_t client (host);
    auto &store = *scenario.store;
    store.hide_reservation = true;
    const auto refused = client.route.request_to_spot (fw::spot_id_t (room_id), question_t{1})
                           .instance_spot (room_type)
                           .timeout (500ms)
                           .async<question_t> ()
                           .result ();
    EXPECT_FALSE (refused);
    ASSERT_TRUE (store.reservation_landed);
    EXPECT_TRUE (scenario.events ().empty ());

    // Every renewal reads the record again, although the earlier ones read Missing.
    const auto seen = store.hidden_reads.load ();
    ASSERT_TRUE (observe ([&] { return store.hidden_reads.load () >= seen + 3; }));
    EXPECT_FALSE (store.room_is_missing ());
    store.hidden = false;
    ASSERT_TRUE (observe ([&] { return store.room_is_missing (); }));
    auto next = client.ask (2);
    ASSERT_TRUE (observe ([&] { return next.await_ready (); }));
    ASSERT_TRUE (next.result ());
    EXPECT_EQ ((std::vector<std::string>{std::string ("2@") + source_rid}), scenario.events ());
}

// Location runtime §3.5: an unreadable record stops its own ID only. A host that runs while the
// record appears and a host that starts after it both create Spots of other IDs.
TEST (InstanceSpotFirstMessageApp, AnUnreadableReservationDoesNotStopOtherIds)
{
    for (const bool old_form : {true, false}) {
        SCOPED_TRACE (old_form);
        scenario_t scenario;
        complete (scenario.first_release);
        auto &store = *scenario.store;
        host_t host, later;
        configure (host, scenario, source_rid, true);
        ASSERT_TRUE (host.start (mesh_name));
        client_t client (host);
        const auto answered = [] (auto reply) {
            return observe ([&] { return reply.await_ready (); }) && reply.result ();
        };
        ASSERT_TRUE (answered (client.ask (1)));
        const auto reservations = store.reservations ();
        ASSERT_EQ (1u, reservations.size ());
        auto record = reservations.front ();
        record.at (fields::pendingCreation)[fields::requestContentReference] = "zlr-01";
        ASSERT_TRUE (store.replace_room (old_form ? record.dump () : std::string ("{")));

        // The later host has no Spot of this ID, so its request reads the record.
        configure (later, scenario, target_rid, true);
        ASSERT_TRUE (later.start (mesh_name));
        client_t other (later);
        auto refused = other.ask (2);
        ASSERT_TRUE (observe ([&] { return refused.await_ready (); }));
        ASSERT_FALSE (refused.result ());
        EXPECT_EQ (fw::framework_error_kind_t::data_lost, refused.result ().error_kind ());
        for (const int round : {0, 1}) {
            const auto suffix = std::to_string (round);
            EXPECT_TRUE (answered (client.ask (3, "unrelated-source-" + suffix)));
            EXPECT_TRUE (answered (other.ask (4, "unrelated-target-" + suffix)));
            // Both hosts renew their lease and see the isolated ID before the second round.
            const auto seen = store.lease_writes.load ();
            ASSERT_TRUE (observe ([&] { return store.lease_writes.load () >= seen + 6; }));
        }
    }
}

// Location runtime §7.1: a first request whose target cannot read the authority completes with a
// channel error reply without selecting another candidate.
TEST (InstanceSpotFirstMessageApp, InitialAuthorityReadCompletesWithChannelError)
{
    class target_read_failure_store_t final : public fw::location_store_t
    {
      public:
        target_read_failure_store_t (std::shared_ptr<fw::location_store_t> inner,
                                     std::shared_ptr<std::atomic_int> reads) :
            _inner (std::move (inner)), _reads (std::move (reads))
        {
        }
        fw::task_t<fw::store_read_result_t> read (fw::store_key_t key) override
        {
            if (key.value == std::string ("authority") + '\0' + "spot" + '\0' + room_id
                && _reads->fetch_add (1, std::memory_order_acq_rel) == 0)
                throw fw::framework_exception_t (fw::framework_error_kind_t::unavailable,
                                                 "authority read unavailable");
            co_return co_await _inner->read (std::move (key));
        }
        fw::task_t<fw::store_write_result_t> write (fw::store_write_request_t request) override
        {
            return _inner->write (std::move (request));
        }
        fw::task_t<fw::store_scan_result_t> scan (fw::store_scan_request_t request) override
        {
            return _inner->scan (std::move (request));
        }

      private:
        std::shared_ptr<fw::location_store_t> _inner;
        std::shared_ptr<std::atomic_int> _reads;
    };

    scenario_t scenario;
    auto target_reads = std::make_shared<std::atomic_int> (0);
    auto target_store =
      std::make_shared<target_read_failure_store_t> (scenario.store, target_reads);
    host_t source, target_a, target_b;
    configure (source, scenario, source_rid, false, nullptr, 0);
    configure (target_a, scenario, "first-message-target-a", false, target_store);
    configure (target_b, scenario, "first-message-target-b", false, target_store);
    ASSERT_TRUE (source.start (mesh_name));
    ASSERT_TRUE (target_a.start (mesh_name));
    ASSERT_TRUE (target_b.start (mesh_name));
    client_t client (source);
    client_t peer_a (target_a);
    client_t peer_b (target_b);
    for (auto *services : {&client.services, &peer_a.services, &peer_b.services})
        ASSERT_TRUE (observe ([&] {
            return services->get_required<fw::route_mesh_runtime_t> ()
                     .snapshot (mesh_name)
                     ->ready_peer_count
                   == 2;
        }));

    auto first = client.ask (1);
    ASSERT_TRUE (observe ([&] { return first.await_ready (); }));
    ASSERT_FALSE (first.result ());
    EXPECT_EQ (fw::framework_error_kind_t::unavailable, first.result ().error_kind ());
    EXPECT_EQ (1, target_reads->load (std::memory_order_acquire));
    EXPECT_TRUE (scenario.events ().empty ());
    EXPECT_TRUE (scenario.store->room_is_missing ());

    auto second = client.ask (2);
    ASSERT_TRUE (observe ([&] { return second.await_ready (); }));
    ASSERT_TRUE (second.result ());
    EXPECT_EQ (2, second.result ().value ().item);
    ASSERT_EQ (1u, scenario.events ().size ());
    EXPECT_TRUE (scenario.events ().front ().starts_with ("2@"));
}
} // namespace
