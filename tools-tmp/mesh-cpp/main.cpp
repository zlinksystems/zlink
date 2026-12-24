// Two processes, one mesh node each. args: seconds, big answers asked at once, one|two (who asks).
// Eight more callers ask for 1 KiB at the same time. The last line is the summary.
#include <nlohmann/json.hpp>
#include <zlink/framework.hpp>
#include <zlink/json.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#ifdef _WIN32
#define popen _popen
#endif

namespace fw = zlink::framework;
using namespace std::chrono_literals;

struct ask_t
{
    static constexpr const char *packet_name = "Ask";
    int size = 0; // 0: start, -1: the other process has finished
};

struct answer_t
{
    static constexpr const char *packet_name = "Answer";
    std::string text;
};

template <> struct zlink::json::dto_traits<ask_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("size", &ask_t::size)};
};

template <> struct zlink::json::dto_traits<answer_t>
{
    static constexpr auto fields = std::tuple{zlink::json::field ("text", &answer_t::text)};
};

namespace
{
constexpr int big_size = 1400 * 1024;
constexpr int small_size = 1024;
constexpr int small_callers = 8;
constexpr auto answer_timeout = 10s;

struct part_t
{
    long long big = 0, small = 0, failed = 0, longest_answer = 0, longest_failure = 0,
              longest_gap = 0, over_900 = 0;
};

int node = 0;
int port = 0; // node 1 listens here
int seconds = 0;
int bigs = 0;
bool asks = true;
std::atomic<int> exit_code = 0;

std::mutex gate;
std::condition_variable changed;
part_t part;
long long last = 0;
bool go = false, finished = false;
std::map<std::string, int> errors, logged;

long long now ()
{
    return std::chrono::duration_cast<std::chrono::milliseconds> (
             std::chrono::steady_clock::now ().time_since_epoch ())
      .count ();
}

std::string clean (std::string line)
{
    std::replace (line.begin (), line.end (), '\n', ' ');
    return line.substr (0, 260);
}

class handler_t
{
  public:
    using request_type = ask_t;
    using reply_type = answer_t;

    answer_t handle (const ask_t &ask)
    {
        if (ask.size <= 0) {
            std::lock_guard lock (gate);
            (ask.size == 0 ? go : finished) = true;
            changed.notify_all ();
            return {};
        }
        return {std::string (static_cast<std::size_t> (ask.size), 'x')};
    }
};

answer_t request (fw::route_client_t &client, int size, std::chrono::milliseconds timeout)
{
    const auto pending = client.request_to_channel (node == 0 ? "n1" : "n0", ask_t{size})
                           .timeout (timeout)
                           .async<answer_t> ();
    return pending.result ().value ();
}

void one (fw::route_client_t &client, int size)
{
    const auto from = now ();
    std::string error;
    try {
        if (request (client, size, answer_timeout).text.size () != static_cast<std::size_t> (size))
            error = "length";
    }
    catch (const std::exception &failure) {
        error = failure.what ();
    }
    const auto at = now ();
    {
        std::lock_guard lock (gate);
        if (error.empty ()) {
            ++(size == big_size ? part.big : part.small);
            part.longest_answer = std::max (part.longest_answer, at - from);
            part.over_900 += at - from > 900;
            if (last != 0) {
                part.longest_gap = std::max (part.longest_gap, at - last);
                last = at;
            }
            return;
        }
        ++part.failed;
        part.longest_failure = std::max (part.longest_failure, at - from);
        ++errors[clean ((size == big_size ? "big: " : "small: ") + error)];
    }
    std::this_thread::sleep_for (50ms);
}

void reach (fw::route_client_t &client)
{
    for (const auto until = now () + 30'000;;) {
        try {
            (void) request (client, small_size, 1s);
            break;
        }
        catch (const std::exception &) {
            if (now () > until)
                throw;
        }
        std::this_thread::sleep_for (200ms);
    }
    std::lock_guard lock (gate);
    logged.clear ();
}

// Runs this process's part. Requests under way at the end still finish or fail.
void measure (fw::route_client_t &client)
{
    long long end;
    {
        std::lock_guard lock (gate);
        last = now ();
        end = last + seconds * 1000LL;
    }
    std::vector<std::thread> callers;
    for (int index = 0; asks && index < bigs + small_callers; ++index)
        callers.emplace_back ([&client, end, size = index < bigs ? big_size : small_size] {
            while (now () < end)
                one (client, size);
        });
    while (now () < end)
        std::this_thread::sleep_for (20ms);
    {
        std::lock_guard lock (gate);
        part.longest_gap = asks ? std::max (part.longest_gap, now () - last) : 0;
        last = 0;
    }
    for (auto &caller : callers)
        caller.join ();
    std::lock_guard lock (gate);
    for (const auto &[what, count] : errors)
        std::cout << "  node " << node << " failed " << count << " x " << what << "\n";
    for (const auto &[what, count] : logged)
        std::cout << "  node " << node << " logged " << count << " x " << what << "\n";
    std::cout << std::flush;
}

void answer_side (fw::route_client_t &client)
{
    reach (client);
    std::cout << "READY" << std::endl;
    std::unique_lock lock (gate);
    if (!changed.wait_for (lock, 60s, [] { return go; }))
        throw std::runtime_error ("no start came");
    lock.unlock ();
    measure (client);
    lock.lock ();
    std::cout << "PART " << part.big << ' ' << part.small << ' ' << part.failed << ' '
              << part.longest_answer << ' ' << part.longest_failure << ' ' << part.longest_gap << ' '
              << part.over_900 << std::endl;
    (void) changed.wait_for (lock, 30s, [] { return finished; });
    lock.unlock ();
    std::this_thread::sleep_for (300ms); // the last answer leaves first
}

// What the other process has printed. Its reader thread can outlive the check.
struct heard_t
{
    std::mutex sync;
    std::condition_variable changed;
    bool ready = false, ended = false;
    std::string part;
};

void first_side (fw::route_client_t &client, const std::string &self, const std::string &mode)
{
    std::ostringstream command;
    command << '"' << self << "\" " << seconds << ' ' << bigs << ' ' << mode << ' ' << port;
#ifdef _WIN32
    const auto line = '"' + command.str () + '"';
#else
    const auto line = command.str ();
#endif
    std::FILE *child = popen (line.c_str (), "r");
    if (child == nullptr)
        throw std::runtime_error ("the other process did not start");
    const auto heard = std::make_shared<heard_t> ();
    std::thread ([heard, child] {
        std::array<char, 4096> buffer;
        while (std::fgets (buffer.data (), static_cast<int> (buffer.size ()), child) != nullptr) {
            const std::string text = buffer.data ();
            std::lock_guard lock (heard->sync);
            if (text.rfind ("READY", 0) == 0)
                heard->ready = true;
            else if (text.rfind ("PART ", 0) == 0)
                heard->part = text.substr (5);
            else
                std::cout << text << std::flush;
            heard->changed.notify_all ();
        }
        std::lock_guard lock (heard->sync);
        heard->ended = true;
        heard->changed.notify_all ();
    }).detach ();
    reach (client);
    {
        std::unique_lock lock (heard->sync);
        if (!heard->changed.wait_for (lock, 40s, [&] { return heard->ready || heard->ended; })
            || !heard->ready)
            throw std::runtime_error ("the other process did not get ready");
    }
    (void) request (client, 0, 5s);
    measure (client);
    {
        std::unique_lock lock (heard->sync);
        (void) heard->changed.wait_for (lock, 30s,
                                        [&] { return heard->ended || !heard->part.empty (); });
        std::istringstream fields (heard->part);
        part_t more;
        fields >> more.big >> more.small >> more.failed >> more.longest_answer
          >> more.longest_failure >> more.longest_gap >> more.over_900;
        std::lock_guard results (gate);
        std::cout << "RESULT cpp " << mode << " x" << bigs << ' ' << seconds << " s: big "
                  << part.big + more.big << ", small " << part.small + more.small << ", failed "
                  << part.failed + more.failed << ", longest answer "
                  << std::max (part.longest_answer, more.longest_answer) << " ms, longest failure "
                  << std::max (part.longest_failure, more.longest_failure)
                  << " ms, longest time without an answer "
                  << std::max (part.longest_gap, more.longest_gap) << " ms, over 900 ms "
                  << part.over_900 + more.over_900
                  << (heard->part.empty () ? ", the other process gave no part" : "") << std::endl;
    }
    try {
        (void) request (client, -1, 5s);
    }
    catch (const std::exception &) {
        // The other process also ends by itself.
    }
}

class check_t final : public fw::hosted_service_t
{
  public:
    check_t (fw::app_t &app, std::string self, std::string mode) :
        _app (app), _self (std::move (self)), _mode (std::move (mode))
    {
    }

    fw::task_t<void> start (fw::service_provider_t &services) override
    {
        auto *client = &services.get_required<fw::route_client_t> ();
        std::thread ([this, client] {
            try {
                if (node == 0)
                    first_side (*client, _self, _mode);
                else
                    answer_side (*client);
            }
            catch (const std::exception &failure) {
                std::cout << "node " << node << " ended: " << failure.what () << std::endl;
                exit_code = 2;
            }
            _app.request_stop ();
        }).detach ();
        co_return;
    }

    void stop () noexcept override {}

  private:
    fw::app_t &_app;
    std::string _self, _mode;
};
} // namespace

int main (int argc, char **argv)
{
    if (argc < 4) {
        std::cout << "answers <seconds> <big answers at once> <one|two>" << std::endl;
        return 1;
    }
    seconds = std::atoi (argv[1]);
    bigs = std::atoi (argv[2]);
    const std::string mode = argv[3];
    if (argc > 4) {
        node = 1;
        port = std::atoi (argv[4]);
        asks = mode == "two";
    } else {
        port = 20000 + static_cast<int> (std::random_device{}() % 10000);
    }
    auto app = fw::app_t::create ();
    app.logging ().set_min_level (fw::log_level_t::warn);
    app.logging ().use_callback_sink ([] (const fw::log_record_t &record) {
        if (record.level < fw::log_level_t::warn)
            return;
        auto line = record.category + ": " + record.message;
        std::lock_guard lock (gate);
        ++logged[clean (std::move (line))];
    });
    app.add_zlink_framework ([] (fw::zlink_framework_options_t &options) {
        const auto name = [] (int which) { return "n" + std::to_string (which); };
        const auto endpoint = [] (int which) {
            return "tcp://127.0.0.1:" + std::to_string (port + 1 - which);
        };
        auto mesh = options.add_route_mesh ("m")
                      .listen (endpoint (node))
                      .set_object_role (fw::object_role_t::none)
                      .set_routing_id (zlink::routing_id_t::from (name (node)))
                      .set_advertise_host ("127.0.0.1");
        mesh.channel_name (name (node)).server ().add_request_handler<handler_t, ask_t, answer_t> ();
        mesh.channel_name (name (1 - node)).client ();
        if (node == 0)
            mesh.peer_connections ().connect (endpoint (1));
    });
    app.add_hosted_service (std::make_unique<check_t> (app, argv[0], mode));
    char *arguments[] = {argv[0], nullptr};
    const int code = app.run (1, arguments);
    return exit_code != 0 ? exit_code.load () : code;
}
