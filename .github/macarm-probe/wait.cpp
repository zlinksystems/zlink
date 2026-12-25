#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#include <sys/event.h>
#include <unistd.h>
using clk = std::chrono::steady_clock;
using namespace std::chrono_literals;
static double ms (clk::duration d) { return std::chrono::duration<double, std::milli> (d).count (); }
template <class F> void row (const char *name, std::chrono::milliseconds want, int n, F wait)
{
    std::vector<double> late;
    std::thread ([&] {
        for (int i = 0; i < n; ++i) {
            const auto at = clk::now () + want;
            wait (at);
            late.push_back (ms (clk::now () - at));
        }
    }).join ();
    std::sort (late.begin (), late.end ());
    std::printf ("%-12s want=%3lldms late median=%.2f p90=%.2f max=%.2f ms\n", name, (long long) want.count (), late[n / 2], late[n * 9 / 10], late.back ());
}
int main ()
{
    auto owner = std::make_shared<int> (1);
    std::weak_ptr<int> weak = owner;
    std::function<void ()> f = [owner] {};
    owner.reset ();
    { std::function<void ()> g = std::move (f); }
    std::printf ("moved-from std::function keeps its capture: %s\n", weak.expired () ? "no" : "yes");
    std::mutex m;
    std::condition_variable cv;
    const int kq = kqueue ();
    for (auto want : {5ms, 25ms, 100ms}) {
        const int n = want == 100ms ? 20 : 60;
        row ("cv", want, n, [&] (auto at) { std::unique_lock l (m); while (clk::now () < at) cv.wait_until (l, at); });
        row ("sleep_for", want, n, [&] (auto at) { std::this_thread::sleep_for (at - clk::now ()); });
        row ("kevent", want, n, [&] (auto at) {
            auto left = std::chrono::duration_cast<std::chrono::nanoseconds> (at - clk::now ()).count ();
            timespec t{left / 1000000000, left % 1000000000};
            struct kevent e;
            kevent (kq, nullptr, 0, &e, 1, &t);
        });
    }
}
