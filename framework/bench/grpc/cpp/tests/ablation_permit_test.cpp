/* SPDX-License-Identifier: LicenseRef-zlink-License-1.0 */
#include "../common/bench_async.hpp"
#include "../ladder/ladder_wire.hpp"

#include <future>
#include <thread>

namespace
{
namespace ladder = zlink_cpp_bench::ladder;
namespace runtime = zlink::framework::runtime;
using namespace std::chrono_literals;

void expect (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

bool wait_until (auto ready)
{
    const auto deadline = std::chrono::steady_clock::now () + 2s;
    while (!ready () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::sleep_for (1ms);
    return ready ();
}

void verify_permit (int level)
{
    auto queue = std::make_shared<runtime::application_job_queue_t> (
      runtime::application_job_queue_configuration_t{});
    auto held = queue->try_reserve_supply ();
    expect (held.has_value (), "fixture could not reserve the only permit");

    const auto owner_id = zlink::routing_id_t::from ("permit-owner");
    const auto peer_id = zlink::routing_id_t::from ("permit-peer");
    auto options = ladder::owner_options (owner_id, "tcp://127.0.0.1:0");
    options.receive_timeout = 50ms;
    runtime::mesh::raw_mesh_node_owner_t owner (std::move (options));
    owner.ablation_start (level == 1);
    zlink::router_socket_t peer (owner.context ());
    peer.options ().mandatory (true);
    peer.options ().recv_timeout (2s);
    peer.set_routing_id (peer_id);
    peer.connect (owner.endpoint ());
    expect (wait_until ([&] { return !peer.routes_snapshot ().empty (); }),
            "peer route unavailable");

    std::atomic<bool> stop{false};
    std::atomic<unsigned> dispatched{0};
    std::atomic<bool> released_at_entry{false};
    std::packaged_task<void (std::stop_token)> receive ([&] (std::stop_token token) {
        std::stop_callback cancel (token, [&] { stop = true; });
        if (level == 0) {
            owner.ablation_receive (
              stop,
              [] (void *state, zlink::received_t &) {
                  ++*static_cast<std::atomic<unsigned> *> (state);
              },
              &dispatched);
            return;
        }
        ladder::receive_with_permit (owner, queue, stop,
                                     [&] (zlink::received_t &record, auto before_handler) {
                                         const auto part = record.parts ().at (0).bytes ();
                                         if (std::to_integer<char> (part.front ()) == 't')
                                             throw std::runtime_error ("terminal before handler");
                                         before_handler ();
                                         released_at_entry = queue->snapshot ().permits_in_use == 0;
                                         ++dispatched;
                                     });
    });
    auto receiver = receive.get_future ();
    std::jthread pump (std::move (receive));

    auto payload = ladder::message ("ordinary");
    peer.send (owner_id).message (payload).submit ();
    expect (
      wait_until ([&] { return queue->snapshot ().capacity_waiters == 1 || dispatched != 0; }),
      "ordinary record did not reach ingress");
    expect (dispatched == 0, "ordinary record reached the handler while the only permit was held");

    auto request = ladder::message ("outbound");
    auto submitted =
      owner.ablation_socket ().request (peer_id).message (request).timeout (2s).async ();
    auto outcome = std::make_shared<std::promise<bool>> ();
    auto completed = outcome->get_future ();
    zlink_cpp_bench::observe_binding (
      std::move (submitted.reply),
      [outcome] (const auto &reply) { outcome->set_value (reply.size () == 1); },
      [outcome] (const auto &) { outcome->set_value (false); });
    zlink::received_t received;
    expect (peer.recv (received) == 0 && received.reply_token (), "peer did not receive request");
    auto reply = ladder::message ("reply");
    received.reply ().message (reply).submit ();
    expect (completed.wait_for (2s) == std::future_status::ready && completed.get (),
            "binding completion stalled while the permit was held");
    expect (dispatched == 0, "completion processing claimed the ordinary record");

    held.reset ();
    expect (wait_until ([&] { return dispatched == 1; }) && released_at_entry,
            "permit was not returned at handler entry");

    auto terminal = ladder::message ("terminal");
    peer.send (owner_id).message (terminal).submit ();
    expect (receiver.wait_for (2s) == std::future_status::ready, "terminal did not settle");
    try {
        receiver.get ();
        throw std::logic_error ("terminal must propagate");
    }
    catch (const std::runtime_error &error) {
        expect (std::string_view (error.what ()) == "terminal before handler", error.what ());
    }
    expect (dispatched == 1 && queue->snapshot ().permits_in_use == 0,
            "terminal leaked a permit or entered the handler");
    std::puts ("permit gated ordinary receive, completion progressed, and permit returned on entry "
               "and terminal");
}
}

int main ()
{
    try {
        const auto level = zlink::framework::detail::ablation::level ();
        expect (level == 0 || level == 1, "select L0 or L1 for the permit contract check");
        verify_permit (level);
        return 0;
    }
    catch (const std::exception &error) {
        std::fprintf (stderr, "%s\n", error.what ());
        return 1;
    }
}
