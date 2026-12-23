/* SPDX-License-Identifier: Elastic-2.0 */
// What a Session relays and what a same-host caller sends reach one Actor in the
// order of the calls, and none of it is lost, also when the host's application
// job permits run out and come back. A parked thread fixes the order in which
// the returned permits are carried to the host.

#include "../support/host_readiness.hpp"

#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/locations/in_memory_store_providers.hpp"
#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <zlink/framework.hpp>
#include <zlink/stream_connector.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace fw = zlink::framework;
namespace client = zlink::stream_connector;
using namespace std::chrono_literals;

struct note_t
{
    static constexpr const char *packet_name = "Note";
    std::string label;
};
struct ask_t
{
    static constexpr const char *packet_name = "Ask";
    std::string label;
};
struct answer_t
{
    static constexpr const char *packet_name = "Answer";
    std::string label;
};
struct join_t
{
    static constexpr const char *packet_name = "Join";
    std::string spot;
};
struct mark_t
{
    static constexpr const char *packet_name = "Mark";
    std::string label;
};
struct pair_t
{
    static constexpr const char *packet_name = "Pair";
    std::string second;
};
template <> struct zlink::json::dto_traits<note_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("label", &note_t::label)};
};
template <> struct zlink::json::dto_traits<ask_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("label", &ask_t::label)};
};
template <> struct zlink::json::dto_traits<answer_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("label", &answer_t::label)};
};
template <> struct zlink::json::dto_traits<join_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("spot", &join_t::spot)};
};
template <> struct zlink::json::dto_traits<mark_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("label", &mark_t::label)};
};
template <> struct zlink::json::dto_traits<pair_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("second", &pair_t::second)};
};

namespace
{
using signal_t = std::shared_ptr<fw::task_completion_source_t<void>>;
using order_t = std::vector<std::string>;

struct probe_t
{
    std::mutex mutex;
    std::condition_variable changed;
    order_t ran; // handler start order
    std::vector<std::string> failures;
    signal_t first, second, held;
    int relayed = 0;
    int holding = 0; // handlers stopped at "hold"
    bool session_entered = false, joined = false;
    std::optional<fw::stream_t> connected;

    void reset ()
    {
        const std::lock_guard lock (mutex);
        ran.clear ();
        failures.clear ();
        relayed = 0;
        holding = 0;
        session_entered = false;
        for (auto *signal : {&first, &second, &held})
            *signal = std::make_shared<fw::task_completion_source_t<void>> ();
    }
    template <class Change> void set (Change change)
    {
        {
            const std::lock_guard lock (mutex);
            change ();
        }
        changed.notify_all ();
    }
    template <class Ready> bool wait (Ready ready, std::chrono::milliseconds limit = 10s)
    {
        std::unique_lock lock (mutex);
        return changed.wait_for (lock, limit, ready);
    }
    bool has_run (const std::string &label) const
    {
        return std::find (ran.begin (), ran.end (), label) != ran.end ();
    }
} probe;

void require (bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error (message);
}

template <class T> T await (fw::task_t<T> task)
{
    auto result = task.result_for (15s);
    require (result.has_value (), "operation deadline");
    if (!*result)
        throw *result->error ();
    if constexpr (!std::is_void_v<T>)
        return result->value ();
}

fw::task_t<void> run (std::string label)
{
    signal_t held;
    probe.set ([&] {
        probe.ran.push_back (label);
        if (label == "hold") {
            ++probe.holding;
            held = probe.held;
        }
    });
    if (held)
        co_await held->task ();
}

class player_t final : public fw::actor_t
{
    fw::actor_context_t _context;

  public:
    explicit player_t (fw::actor_context_t context) : _context (std::move (context)) {}
    fw::actor_context_t &context () noexcept override { return _context; }
    const fw::actor_context_t &context () const noexcept override { return _context; }
};
class player_factory_t final : public fw::actor_factory_t<player_t>
{
  public:
    fw::task_t<std::shared_ptr<player_t>> create (fw::actor_context_t context,
                                                  std::stop_token) override
    {
        co_return std::make_shared<player_t> (std::move (context));
    }
};
class entry_t final : public fw::entry_spot_t<player_t>
{
    fw::entry_spot_context_t _context;

  public:
    explicit entry_t (fw::entry_spot_context_t context) : _context (std::move (context)) {}
    fw::entry_spot_context_t &context () noexcept override { return _context; }
    const fw::entry_spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ()
          .add_actor_send<&entry_t::note> ()
          .add_actor_send<&entry_t::join> ()
          .add_actor_request<&entry_t::ask> ();
    }
    fw::task_t<void> note (player_t &, fw::message_context_t &, const note_t &m)
    {
        co_await run (m.label);
    }
    fw::task_t<answer_t> ask (player_t &, fw::message_context_t &, const ask_t &m)
    {
        const auto label = m.label;
        co_await run (label);
        co_return answer_t{label};
    }
    fw::task_t<void> join (player_t &actor, fw::message_context_t &, const join_t &m)
    {
        actor.context ().join_spot (fw::spot_id_t (m.spot)).defer ();
        co_return;
    }
    fw::task_t<void> on_actor_joined (player_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (player_t &) override { co_return; }
};
class room_t final : public fw::spot_t<player_t>
{
    fw::spot_context_t _context;

  public:
    explicit room_t (fw::spot_context_t context) : _context (std::move (context)) {}
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override
    {
        _context.handlers ()
          .add_handler<&room_t::mark> ()
          .add_actor_send<&room_t::note> ()
          .add_actor_request<&room_t::ask> ();
    }
    fw::task_t<void> mark (const mark_t &m) { co_await run (m.label); }
    fw::task_t<void> note (player_t &, fw::message_context_t &, const note_t &m)
    {
        co_await run (m.label);
    }
    fw::task_t<answer_t> ask (player_t &, fw::message_context_t &, const ask_t &m)
    {
        const auto label = m.label;
        co_await run (label);
        co_return answer_t{label};
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (player_t &) override
    {
        probe.set ([] { probe.joined = true; });
        co_return;
    }
    fw::task_t<void> on_leave_actor (player_t &) override { co_return; }
};

class session_t final : public fw::packet_stream_session_t
{
  public:
    fw::task_t<void> on_connected (fw::stream_t &stream) override
    {
        probe.set ([&] { probe.connected = stream; });
        co_return;
    }
    fw::task_t<void> on_disconnected (fw::stream_t &) override { co_return; }
    fw::task_t<void> on_error (fw::stream_t &, const fw::stream_error_t &) override { co_return; }

    fw::task_t<void> on_packet (fw::stream_t &stream,
                                const fw::session_message_context_t &dispatch,
                                const fw::message_t &message) override
    {
        const auto actor = dispatch.actor;
        if (!actor)
            co_return;
        if (dispatch.can_reply) {
            auto reply = co_await actor->relay_request (message).async ();
            co_await stream.reply_packet (reply).async ();
            co_return;
        }
        if (dispatch.packet_name != "Pair")
            co_return;
        // One handler relays twice and awaits the first relay before the second.
        const bool request = message.decode<pair_t> ().second == "request";
        signal_t first, second;
        probe.set ([&] {
            first = probe.first;
            second = probe.second;
            probe.session_entered = true;
        });
        try {
            co_await first->task ();
            co_await actor->relay ("Note", fw::message_t::from (note_t{"first"}));
            probe.set ([] { probe.relayed = 1; });
            co_await second->task ();
            if (request)
                (void) co_await actor->relay_request ("Ask", fw::message_t::from (ask_t{"second"}))
                  .async ();
            else
                co_await actor->relay ("Note", fw::message_t::from (note_t{"second"}));
        }
        catch (const fw::framework_exception_t &error) {
            probe.set ([&] { probe.failures.push_back (error.what ()); });
        }
        probe.set ([] { probe.relayed = 2; });
    }
};

class observer_t final : public fw::hosted_service_t
{
  public:
    std::promise<void> started;
    fw::service_provider_t *services = nullptr;
    fw::task_t<void> start (fw::service_provider_t &provided) override
    {
        services = &provided;
        started.set_value ();
        co_return;
    }
    void stop () noexcept override {}
};

struct app_fixture_t
{
    fw::app_t app = fw::app_t::create ();
    observer_t *observer = nullptr;
    std::thread thread;

    explicit app_fixture_t (fw::user_spot_execution_mode_t mode,
                            std::optional<std::uint32_t> maximum_jobs = 256)
    {
        auto &options = app.add_zlink_framework ();
        if (maximum_jobs)
            options.configure_inbound_dispatch ().set_max_queued_application_jobs (*maximum_jobs);
        options.add_location_store (std::make_shared<fw::runtime::in_memory_location_store_t> ());
        options.add_relocation_store (
          std::make_shared<fw::runtime::in_memory_relocation_store_t> ());
        auto mesh = options.add_route_mesh ("game")
                      .set_automatic_routing_id_prefix ("relay-order")
                      .listen ("tcp://127.0.0.1:0");
        mesh.objects ()
          .server ()
          .add_entry_spot<entry_t> ()
          .add_spot_factory<room_t> ("room")
          .set_execution_mode (mode)
          .recreate_on_relocation ()
          .add_actor_factory<player_t, player_factory_t> ("player")
          .recreate_on_relocation ();
        options.add_stream_node ("clients")
          .bind ("tcp://127.0.0.1:0")
          .enable_actor_dispatch ()
          .register_session<session_t> ();
        auto service = std::make_unique<observer_t> ();
        observer = service.get ();
        auto started = observer->started.get_future ();
        app.add_hosted_service (std::move (service));
        thread = std::thread ([this] {
            char name[] = "relay-order";
            char *args[] = {name, nullptr};
            app.run (1, args);
        });
        if (started.wait_for (15s) != std::future_status::ready) {
            stop ();
            throw std::runtime_error ("host startup deadline");
        }
        fw::test::wait_for_serving (*observer->services);
    }
    ~app_fixture_t () { stop (); }
    void stop ()
    {
        app.stop ();
        if (thread.joinable ())
            thread.join ();
    }
    template <class T> T &get () { return observer->services->get_required<T> (); }
};

using jobs_t = fw::runtime::application_job_queue_t;

// Parks the thread that carries the first job's permit: this waiter stands right
// before the job, so one release takes both out of the queue's line and runs
// this callback first.
class carrier_t
{
  public:
    explicit carrier_t (jobs_t &jobs) :
        _waiter (jobs.wait_for_supply (
          [this, open = _open.get_future ().share ()] (std::optional<jobs_t::permit_t> permit) {
              _permit = std::move (permit);
              _entered.set_value ();
              open.wait ();
          },
          jobs_t::origin_t::remote))
    {
    }
    ~carrier_t () { finish (); }
    void release (jobs_t::permit_batch_t permits)
    {
        _thread = std::thread (
          [permits = std::move (permits)] () mutable { permits.release_without_handler (); });
        _entered.get_future ().wait ();
    }
    void finish ()
    {
        if (!_opened)
            _open.set_value ();
        _opened = true;
        if (_thread.joinable ())
            _thread.join ();
        _permit.reset ();
    }

  private:
    std::promise<void> _entered, _open;
    bool _opened = false;
    std::optional<jobs_t::permit_t> _permit;
    std::thread _thread;
    jobs_t::waiter_t _waiter;
};

// A case that ends early lets its Session handler go on, so the host stops at once.
struct let_go_t
{
    ~let_go_t ()
    {
        signal_t first, second;
        probe.set ([&] {
            first = probe.first;
            second = probe.second;
        });
        first->complete (fw::result_t<void>::success ());
        second->complete (fw::result_t<void>::success ());
    }
};

enum class shape_t
{
    relay,
    relay_request,
    actor_send
};

class LocalRelayOrder : public ::testing::TestWithParam<const char *>
{
};

TEST_P (LocalRelayOrder, JobsForOneActorKeepCallOrderWhenPermitsReturn)
{
    const std::string where = GetParam ();
    fw::completion_owner_t completion;
    probe.reset ();
    probe.set ([] {
        probe.connected.reset ();
        probe.joined = false;
    });
    app_fixture_t host (where == "per-actor" ? fw::user_spot_execution_mode_t::per_actor
                                             : fw::user_spot_execution_mode_t::spot_wide);
    auto &actors = host.get<fw::actor_manager_t> ();
    auto &sender = host.get<fw::actor_client_t> ();
    const fw::actor_id_t id ("a1");
    await (actors.create (id, "player").in_mesh ("game").async ());
    if (where != "entry") {
        auto room =
          await (host.get<fw::spot_manager_t> ().create ("room").in_mesh ("game").async ());
        await (sender.send (id, join_t{std::string (room.spot.spot_id ())}).async ());
        ASSERT_TRUE (probe.wait ([] { return probe.joined; }));
    }
    client::connector_options_t options;
    options.endpoint = host.get<fw::framework_runtime_t> ()
                         .listener_status (fw::listener_kind_t::stream, "clients")
                         .endpoint;
    options.dispatch_mode = client::dispatch_mode_t::immediate;
    options.reconnect.enabled = false;
    auto connector = client::connector_factory_t::create (options);
    std::promise<std::shared_ptr<client::actor_t>> bound;
    auto observation =
      connector.on_actor_bound ([&] (const auto &actor) { bound.set_value (actor); });
    ASSERT_TRUE (static_cast<bool> (connector.connect ()));
    ASSERT_TRUE (probe.wait ([] { return probe.connected.has_value (); }));
    auto ref = await (actors.find (id)).value ();
    await (probe.connected->actors ().bind (ref).async ());
    auto bound_actor = bound.get_future ();
    ASSERT_EQ (bound_actor.wait_for (10s), std::future_status::ready);
    const auto actor = bound_actor.get ();
    {
        auto warm = actor->request (ask_t{"warm"}).submit<answer_t> ();
        ASSERT_TRUE (static_cast<bool> (warm));
    }

    const auto registration =
      fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ()).front ();
    const auto jobs = registration->application_jobs;
    const auto node = fw::detail::spot_node_runtime_t (registration->spot_state).native_node ();
    const auto maximum = jobs->snapshot ().effective_max_queued_application_jobs;
    constexpr auto batch =
      static_cast<std::uint32_t> (fw::runtime::dispatch_limits::receive_batch_messages);
    // Asks once per turn: a step can change what it asks about.
    const auto settle = [] (auto ready, const char *step) {
        for (int turn = 0; turn != 10000; ++turn) {
            if (ready ())
                return;
            std::this_thread::sleep_for (1ms);
        }
        require (false, step);
    };
    const auto waiters = [&] { return jobs->snapshot ().capacity_waiters; };

    const let_go_t let_go;
    for (const auto shape : {shape_t::relay, shape_t::relay_request, shape_t::actor_send}) {
        for (const bool second_waits : {true, false}) {
            for (const bool parked : {true, false}) {
                SCOPED_TRACE (std::to_string (static_cast<int> (shape))
                              + (second_waits ? " second waits" : " second arrives late")
                              + (parked ? ", parked" : ", control"));
                probe.reset ();
                const auto first = probe.first, second = probe.second;
                if (shape != shape_t::actor_send) {
                    actor->send (pair_t{shape == shape_t::relay_request ? "request" : "send"})
                      .submit ();
                    ASSERT_TRUE (probe.wait ([] { return probe.session_entered; }));
                }
                const auto submit = [&] (bool is_first) {
                    if (shape == shape_t::actor_send)
                        await (sender.send (id, note_t{is_first ? "first" : "second"}).async ());
                    else
                        (is_first ? first : second)->complete (fw::result_t<void>::success ());
                };
                jobs_t::permit_batch_t held;
                settle (
                  [&] {
                      held = jobs->try_reserve_supply_batch (maximum);
                      if (held.size () != maximum)
                          held.release_without_handler ();
                      return held.size () == maximum;
                  },
                  "take every permit");
                // The receive role asks for a whole batch on its next turn. It stands first.
                settle (
                  [&] {
                      node->signal_dispatch_activity ();
                      return waiters () == 1;
                  },
                  "receive role waits");
                {
                    carrier_t carrier (*jobs);
                    submit (true);
                    settle ([&] { return waiters () == 3; }, "first job waits");
                    if (shape != shape_t::actor_send) {
                        ASSERT_TRUE (probe.wait ([] { return probe.relayed == 1; }));
                    }
                    if (second_waits) {
                        submit (false);
                        if (shape == shape_t::relay) {
                            ASSERT_TRUE (probe.wait ([] { return probe.relayed == 2; }));
                        } else if (shape == shape_t::relay_request) {
                            // A request reports nothing until its reply. The order does
                            // not depend on this pause; it only lets the request arrive.
                            std::this_thread::sleep_for (100ms);
                        }
                    }
                    carrier.release (held.take_batch (batch + 2));
                    if (!parked)
                        carrier.finish ();
                    held.release_without_handler ();
                    if (!second_waits)
                        submit (false);
                    // A job that can pass the first one runs now. Nothing may.
                    if (parked) {
                        EXPECT_FALSE (probe.wait ([] { return probe.has_run ("second"); }, 200ms));
                    }
                }
                EXPECT_TRUE (probe.wait ([] { return probe.has_run ("second"); }));
                await (sender.send (id, note_t{"last"}).async ());
                ASSERT_TRUE (probe.wait ([] { return probe.has_run ("last"); }));
                if (shape != shape_t::actor_send) {
                    ASSERT_TRUE (probe.wait ([] { return probe.relayed == 2; }));
                }
                const std::lock_guard lock (probe.mutex);
                EXPECT_EQ (probe.ran, (order_t{"first", "second", "last"}));
                EXPECT_TRUE (probe.failures.empty ());
            }
        }
    }
    (void) connector.close ();
    settle ([&] { return jobs->snapshot ().permits_in_use == 0; }, "every permit returned");
}

INSTANTIATE_TEST_SUITE_P (Spots,
                          LocalRelayOrder,
                          ::testing::Values ("entry", "per-actor", "spot-wide"));

// A stopped owner keeps its own jobs waiting. Jobs for the others pass it: the
// line is held for a permit, never for an owner's handler.
TEST (LocalRelayOrderIsolation, StoppedOwnersDoNotStopTheOthers)
{
    fw::completion_owner_t completion;
    probe.reset ();
    app_fixture_t host (fw::user_spot_execution_mode_t::spot_wide);
    auto &actors = host.get<fw::actor_manager_t> ();
    auto &spots = host.get<fw::spot_manager_t> ();
    auto &sender = host.get<fw::actor_client_t> ();
    auto &route = host.get<fw::route_client_t> ();
    const fw::actor_id_t busy ("busy"), other ("other");
    await (actors.create (busy, "player").in_mesh ("game").async ());
    await (actors.create (other, "player").in_mesh ("game").async ());
    const auto spot = [&] {
        auto created = await (spots.create ("room").in_mesh ("game").async ());
        return fw::spot_id_t (std::string (created.spot.spot_id ()));
    };
    const auto busy_spot = spot (), other_spot = spot ();
    const auto held = probe.held;
    await (sender.send (busy, note_t{"hold"}).async ());
    await (route.send_to_spot (busy_spot, mark_t{"hold"}).async ());
    ASSERT_TRUE (probe.wait ([] { return probe.holding == 2; }));
    for (int index = 0; index != 100; ++index) {
        await (sender.send (busy, note_t{"queued"}).async ());
        await (route.send_to_spot (busy_spot, mark_t{"queued"}).async ());
    }
    await (sender.send (other, note_t{"other-actor"}).async ());
    await (route.send_to_spot (other_spot, mark_t{"other-spot"}).async ());
    EXPECT_TRUE (
      probe.wait ([] { return probe.has_run ("other-actor") && probe.has_run ("other-spot"); }));
    {
        const std::lock_guard lock (probe.mutex);
        EXPECT_FALSE (probe.has_run ("queued"));
    }
    held->complete (fw::result_t<void>::success ());
    EXPECT_TRUE (probe.wait ([] { return probe.ran.size () == 204; }));
}

// Real queued work uses every permit of the default configuration: a stopped
// Spot handler keeps the permits of the Spot messages behind it. The Spots then
// go on together, so many threads return permits while more jobs arrive.
TEST (LocalRelayOrderIsolation, ActorJobsKeepOrderWhenStoppedSpotsUsedEveryPermit)
{
    constexpr int rounds = 10, waiting_sends = 200, later_sends = 300;
    constexpr std::size_t spot_count = 8;
    fw::completion_owner_t completion;
    probe.reset ();
    app_fixture_t host (fw::user_spot_execution_mode_t::spot_wide, std::nullopt);
    auto &sender = host.get<fw::actor_client_t> ();
    auto &route = host.get<fw::route_client_t> ();
    const fw::actor_id_t id ("a1");
    await (host.get<fw::actor_manager_t> ().create (id, "player").in_mesh ("game").async ());
    std::vector<fw::spot_id_t> spots;
    for (std::size_t index = 0; index != spot_count; ++index) {
        auto created =
          await (host.get<fw::spot_manager_t> ().create ("room").in_mesh ("game").async ());
        spots.emplace_back (std::string (created.spot.spot_id ()));
    }
    const auto jobs = fw::detail::mesh_node_runtime_t::registrations (host.app.advanced ().zlink ())
                        .front ()
                        ->application_jobs;
    const auto maximum = jobs->snapshot ().effective_max_queued_application_jobs;
    int rounds_out_of_order = 0;
    for (int round = 0; round != rounds; ++round) {
        probe.reset ();
        const auto held = probe.held;
        for (const auto &spot : spots)
            await (route.send_to_spot (spot, mark_t{"hold"}).async ());
        ASSERT_TRUE (probe.wait ([] { return probe.holding == static_cast<int> (spot_count); }));
        const std::size_t marks = maximum + 64;
        for (std::size_t index = 0; index != marks; ++index)
            await (route.send_to_spot (spots[index % spots.size ()], mark_t{"mark"}).async ());
        order_t expected;
        const auto send = [&] (int count) {
            for (int index = 0; index != count; ++index) {
                expected.push_back (std::to_string (expected.size ()));
                await (sender.send (id, note_t{expected.back ()}).async ());
            }
        };
        send (waiting_sends);
        const auto full = jobs->snapshot ();
        std::printf ("permits=%u in_use=%u waiters=%u\n", static_cast<unsigned> (maximum),
                     static_cast<unsigned> (full.permits_in_use),
                     static_cast<unsigned> (full.capacity_waiters));
        // The stage of this test: no permit is left and local jobs wait.
        ASSERT_EQ (full.permits_in_use, maximum);
        ASSERT_GE (full.capacity_waiters, 1u);
        held->complete (fw::result_t<void>::success ());
        send (later_sends);
        const std::size_t total = spot_count + marks + expected.size ();
        ASSERT_TRUE (probe.wait ([&] { return probe.ran.size () == total; }, 20s));
        const std::lock_guard lock (probe.mutex);
        order_t ran;
        std::copy_if (probe.ran.begin (), probe.ran.end (), std::back_inserter (ran),
                      [] (const auto &label) { return label != "hold" && label != "mark"; });
        rounds_out_of_order += ran != expected;
    }
    std::printf ("rounds=%d out_of_order=%d\n", rounds, rounds_out_of_order);
    EXPECT_EQ (rounds_out_of_order, 0);
}
} // namespace
