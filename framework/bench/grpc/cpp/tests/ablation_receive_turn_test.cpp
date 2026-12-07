/* SPDX-License-Identifier: LicenseRef-zlink-License-1.0 */
#include "../ladder/ladder_wire.hpp"
#include "runtime/dispatch/dispatch_limits.hpp"

#include <thread>

namespace
{
namespace ladder = zlink_cpp_bench::ladder;
namespace runtime = zlink::framework::runtime;
namespace limits = runtime::dispatch_limits;
using namespace std::chrono_literals;

void expect (bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error (message);
}

struct observation_t
{
    zlink::routing_id_t peer;
    std::uint32_t reserved;
};

class receive_fixture_t
{
  public:
    explicit receive_fixture_t (std::uint32_t capacity) :
        _queue (std::make_shared<runtime::application_job_queue_t> (
          runtime::application_job_queue_configuration_t{.effective_max_queued_application_jobs =
                                                           capacity})),
        first (start_owner ()),
        second (owner.context ())
    {
        connect (first, "turn-first");
        connect (second, "turn-second");
    }

    void send (zlink::router_socket_t &peer, std::size_t count)
    {
        for (std::size_t i = 0; i < count; ++i) {
            auto part = ladder::message ("record");
            peer.send (_owner_id).message (part).submit ();
        }
    }

    void send_multipart (std::size_t part_size)
    {
        const std::string bytes (part_size, 'x');
        auto first_part = ladder::message (bytes);
        auto second_part = ladder::message (bytes);
        first.send (_owner_id).message (first_part).message (second_part).submit ();
    }

    std::vector<observation_t> receive (std::size_t count,
                                        std::chrono::milliseconds first_handler_delay = 0ms)
    {
        std::vector<observation_t> records;
        records.reserve (count);
        std::atomic<bool> stop{false};
        ladder::receive_with_permit (
          owner, _queue, stop, [&] (zlink::received_t &record, auto before_handler) {
              const auto reserved = _queue->snapshot ().permits_in_use;
              before_handler ();
              records.push_back ({record.routing_id ().value (), reserved});
              if (records.size () == 1 && first_handler_delay != 0ms)
                  std::this_thread::sleep_for (first_handler_delay);
              if (records.size () == count)
                  stop = true;
          });
        expect (_queue->snapshot ().permits_in_use == 0, "turn left reserved permits on shutdown");
        return records;
    }

  private:
    const zlink::routing_id_t _owner_id = zlink::routing_id_t::from ("turn-owner");
    runtime::mesh::raw_mesh_node_owner_t owner{
      ladder::owner_options (_owner_id, "inproc://ablation-receive-turn")};

    std::shared_ptr<runtime::application_job_queue_t> _queue;

    zlink::context_t &start_owner ()
    {
        owner.ablation_start (true);
        return owner.context ();
    }

    void connect (zlink::router_socket_t &peer, const std::string &name)
    {
        peer.options ().mandatory (true);
        peer.set_routing_id (zlink::routing_id_t::from (name));
        peer.options ().connect_routing_id (_owner_id);
        peer.connect (owner.endpoint ());
        const auto deadline = std::chrono::steady_clock::now () + 2s;
        while (peer.routes_snapshot ().empty ()) {
            expect (std::chrono::steady_clock::now () < deadline, "fixture peer route unavailable");
            std::this_thread::sleep_for (1ms);
        }
    }

  public:
    zlink::router_socket_t first;
    zlink::router_socket_t second;
};

void verify_budget_and_fairness ()
{
    receive_fixture_t fixture (3);
    fixture.send (fixture.first, 8);
    fixture.send (fixture.second, 4);
    const auto records = fixture.receive (6);
    for (std::size_t i = 0; i < records.size (); ++i) {
        expect (records[i].reserved == 3 - (i % 3),
                "receive turn did not use the three-permit budget before reserving again");
        if (i > 0)
            expect (records[i].peer != records[i - 1].peer,
                    "ROUTER did not continue at the next peer across receive turns");
    }
}

void verify_count_limit ()
{
    const auto count = limits::receive_batch_messages;
    receive_fixture_t fixture (count + 1);
    fixture.send (fixture.first, count + 1);
    const auto records = fixture.receive (count + 1);
    expect (records.front ().reserved == count, "first reservation did not cap the turn at 64");
    for (std::size_t i = 1; i < count; ++i)
        expect (records[i].reserved == count - i, "count-limited turn ended before the count cap");
    expect (records[count].reserved == count,
            "record after the count cap did not start a new turn");
}

void verify_byte_limit ()
{
    receive_fixture_t fixture (4);
    fixture.send_multipart (limits::receive_batch_bytes / 2);
    fixture.send (fixture.first, 2);
    const auto records = fixture.receive (3);
    expect (records[0].reserved == 4 && records[1].reserved == 4 && records[2].reserved == 3,
            "multipart wire bytes did not end the receive turn at its byte limit");
}

void verify_time_limit ()
{
    receive_fixture_t fixture (4);
    fixture.send (fixture.first, 3);
    const auto records = fixture.receive (3, limits::receive_batch_time + 1ms);
    expect (records[0].reserved == 4 && records[1].reserved == 4 && records[2].reserved == 3,
            "elapsed receive time did not end the receive turn");
}
}

int main (int argc, char **argv)
{
    try {
        expect (argc == 2, "select one receive turn check");
        const std::string_view scenario = argv[1];
        if (scenario == "budget_and_fairness")
            verify_budget_and_fairness ();
        else if (scenario == "count_limit")
            verify_count_limit ();
        else if (scenario == "byte_limit")
            verify_byte_limit ();
        else if (scenario == "time_limit")
            verify_time_limit ();
        else
            throw std::runtime_error ("unknown receive turn check");
        std::printf ("%s passed\n", argv[1]);
        return 0;
    }
    catch (const std::exception &error) {
        std::fprintf (stderr, "%s\n", error.what ());
        return 1;
    }
}
