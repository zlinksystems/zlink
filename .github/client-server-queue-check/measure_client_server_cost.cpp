/* SPDX-License-Identifier: Elastic-2.0 */
// measure_client_server_cost <server|client> <send|request> <port> <messages> <payload bytes>
// One manual ClientServer channel over TCP. The client keeps 32 messages in flight and ends the run
// with one request. Only the public API is used, so the same source builds against older products.
// Costs are read as the difference between two message counts, which cancels start and stop.
#include <zlink/framework.hpp>
#include <zlink/json.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

namespace fw = zlink::framework;
using namespace std::chrono_literals;

struct cost_send_t
{
    static constexpr const char *packet_name = "cost.send";
    int seq = 0;
    std::string payload;
};

struct cost_request_t
{
    static constexpr const char *packet_name = "cost.request";
    int seq = 0;
    std::string payload;
};

struct cost_reply_t
{
    int seq = 0;
    std::string payload;
};

template <> struct zlink::json::dto_traits<cost_send_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("seq", &cost_send_t::seq),
                                              zlink::json::field ("payload", &cost_send_t::payload)};
};

template <> struct zlink::json::dto_traits<cost_request_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("seq", &cost_request_t::seq),
                 zlink::json::field ("payload", &cost_request_t::payload)};
};

template <> struct zlink::json::dto_traits<cost_reply_t>
{
    static constexpr auto fields =
      std::tuple{zlink::json::field ("seq", &cost_reply_t::seq),
                 zlink::json::field ("payload", &cost_reply_t::payload)};
};

namespace
{
constexpr const char *channel_name = "cost";
constexpr int last_seq = -1;
std::atomic<int> handled{0};
std::atomic<bool> ended{false};

struct cost_send_handler_t
{
    using message_type = cost_send_t;
    void handle (const cost_send_t &) { handled.fetch_add (1, std::memory_order_relaxed); }
};

struct cost_request_handler_t
{
    using request_type = cost_request_t;
    using reply_type = cost_reply_t;
    cost_reply_t handle (const cost_request_t &request)
    {
        if (request.seq == last_seq)
            ended.store (true, std::memory_order_release);
        else
            handled.fetch_add (1, std::memory_order_relaxed);
        return {request.seq, request.payload};
    }
};

template <typename Predicate> bool wait_until (Predicate predicate)
{
    const auto deadline = std::chrono::steady_clock::now () + 120s;
    while (!predicate ()) {
        if (std::chrono::steady_clock::now () > deadline)
            return false;
        std::this_thread::sleep_for (5ms);
    }
    return true;
}

template <typename Submit> bool run_window (int messages, Submit submit)
{
    std::vector<std::optional<decltype (submit (0))>> window (32);
    const auto finish = [] (auto &slot) {
        const bool succeeded = !slot || static_cast<bool> (slot->result ());
        slot.reset ();
        return succeeded;
    };
    bool succeeded = true;
    for (int i = 0; i < messages; ++i) {
        auto &slot = window[static_cast<std::size_t> (i) % window.size ()];
        succeeded = finish (slot) && succeeded;
        slot.emplace (submit (i));
    }
    for (auto &slot : window)
        succeeded = finish (slot) && succeeded;
    return succeeded;
}
}

int main (int argc, char **argv)
{
    if (argc != 6)
        return 2;
    const std::string role = argv[1];
    const std::string mode = argv[2];
    const auto port = static_cast<std::uint16_t> (std::atoi (argv[3]));
    const int messages = std::atoi (argv[4]);
    const std::string payload (static_cast<std::size_t> (std::atoi (argv[5])), 'p');

    auto app = fw::app_t::create ();
    app.add_zlink_framework ([&] (fw::zlink_framework_options_t &options) {
        auto channel = options.add_client_server_channel (channel_name);
        if (role == "server")
            channel.server ()
              .listen (port)
              .add_send_handler<cost_send_handler_t, cost_send_t> ()
              .add_request_handler<cost_request_handler_t, cost_request_t, cost_reply_t> ();
        else
            channel.client ().connect ("tcp://127.0.0.1:" + std::to_string (port));
    });
    auto provider = app.advanced ().services ().build_provider ();
    auto running = std::async (std::launch::async, [&app] {
        char name[] = "measure-client-server-cost";
        char *arguments[] = {name, nullptr};
        return app.run (1, arguments);
    });
    int code = 1;
    if (wait_until ([&] { return app.is_ready (); })) {
        if (role == "server") {
            if (wait_until ([] { return ended.load (std::memory_order_acquire); })) {
                std::this_thread::sleep_for (300ms);
                code = handled.load () == messages ? 0 : 3;
            }
        } else {
            auto &state = provider.get_required<fw::client_server_runtime_t> ();
            auto &client = provider.get_required<fw::channel_client_t> ();
            if (wait_until ([&] { return state.is_ready (channel_name); })) {
                const auto request = [&] (int seq) {
                    return client.request (channel_name, cost_request_t{seq, payload})
                      .timeout (120s)
                      .async<cost_reply_t> ();
                };
                const bool sent = mode == "send"
                                    ? run_window (messages,
                                                  [&] (int seq) {
                                                      return client
                                                        .send (channel_name,
                                                               cost_send_t{seq, payload})
                                                        .async ();
                                                  })
                                    : run_window (messages, request);
                auto last = request (last_seq);
                code = sent && static_cast<bool> (last.result ()) ? 0 : 4;
            }
        }
    }
    app.stop ();
    (void) running.get ();
    std::printf ("%s %s messages=%d exit=%d\n", role.c_str (), mode.c_str (), messages, code);
    return code;
}
