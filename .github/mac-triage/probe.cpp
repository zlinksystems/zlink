// Diagnosis only. Small programs that answer platform questions without the Framework.
#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <sys/event.h>
#include <sys/socket.h>
#include <unistd.h>

#include <mach/mach.h>
#include <mach/mach_time.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

using steady = std::chrono::steady_clock;
using namespace std::chrono_literals;

__attribute__ ((noinline)) void triage_hang_here (std::shared_future<void> gate)
{
    gate.wait ();
    std::puts ("released");
}

int hang ()
{
    std::promise<void> never;
    auto gate = never.get_future ().share ();
    std::thread worker ([gate] { triage_hang_here (gate); });
    worker.join ();
    return 0;
}

__attribute__ ((noinline)) void triage_crash_here (int *volatile target)
{
    *target = 1;
}

int crash ()
{
    std::thread worker ([] { triage_crash_here (nullptr); });
    worker.join ();
    return 0;
}

// Does a moved-from std::function still hold its target?
int moved ()
{
    auto owner = std::make_shared<int> (1);
    std::function<void ()> small = [owner] {};
    std::function<void ()> small_target = std::move (small);
    const long after_construct = owner.use_count ();
    std::function<void ()> assigned;
    assigned = std::move (small_target);
    const long after_assign = owner.use_count ();
    auto big_owner = std::make_shared<int> (2);
    std::array<long, 8> pad{};
    std::function<void ()> big = [big_owner, pad] { (void) pad; };
    auto big_target = std::move (big);
    assigned ();
    std::printf ("small: source empty=%d, owners after construct=%ld assign=%ld (2 when emptied); "
                 "large: source empty=%d\n",
                 !small, after_construct, after_assign, !big);
    return !small && after_construct == 2 && after_assign == 2 ? 0 : 3;
}

template <typename Wait> void measure (const char *name, long requested_us, Wait wait)
{
    std::vector<long> samples;
    for (int index = 0; index != 200; ++index) {
        const auto started = steady::now ();
        wait ();
        samples.push_back (static_cast<long> (
          std::chrono::duration_cast<std::chrono::microseconds> (steady::now () - started)
            .count ()));
    }
    std::sort (samples.begin (), samples.end ());
    std::printf ("%-34s requested=%6ldus p10=%6ld median=%6ld p90=%6ld max=%6ld\n", name,
                 requested_us, samples[20], samples[100], samples[180], samples[199]);
    std::fflush (stdout);
}

void timers_once (const char *label)
{
    std::printf ("-- %s\n", label);
    mach_timebase_info_data_t base;
    mach_timebase_info (&base);
    for (const long us : {100L, 1000L, 5000L}) {
        const auto wait = std::chrono::microseconds (us);
        measure ("sleep_for", us, [&] { std::this_thread::sleep_for (wait); });
        measure ("condition_variable wait_for", us, [&] {
            std::mutex mutex;
            std::condition_variable changed;
            std::unique_lock lock (mutex);
            changed.wait_for (lock, wait);
        });
        measure ("mach_wait_until", us, [&] {
            const auto ticks = static_cast<std::uint64_t> (us) * 1000 * base.denom / base.numer;
            mach_wait_until (mach_absolute_time () + ticks);
        });
        measure ("kevent timeout", us, [&] {
            static const int queue = kqueue ();
            struct kevent event;
            const timespec timeout{0, us * 1000};
            (void) kevent (queue, nullptr, 0, &event, 1, &timeout);
        });
        measure ("kevent NOTE_CRITICAL timer", us, [&] {
            static const int queue = kqueue ();
            struct kevent change;
            struct kevent event;
            EV_SET (&change, 1, EVFILT_TIMER, EV_ADD | EV_ONESHOT, NOTE_USECONDS | NOTE_CRITICAL,
                    us, nullptr);
            (void) kevent (queue, &change, 1, &event, 1, nullptr);
        });
    }
}

int timers ()
{
    timers_once ("default thread");
    std::thread ([] {
        pthread_set_qos_class_self_np (QOS_CLASS_USER_INTERACTIVE, 0);
        timers_once ("QOS_CLASS_USER_INTERACTIVE");
    }).join ();
    std::thread ([] {
        mach_timebase_info_data_t base;
        mach_timebase_info (&base);
        thread_time_constraint_policy_data_t policy;
        const auto ms = [&] (double value) {
            return static_cast<std::uint32_t> (value * 1e6 * base.denom / base.numer);
        };
        policy.period = 0;
        policy.computation = ms (0.5);
        policy.constraint = ms (1);
        policy.preemptible = 1;
        const auto result = thread_policy_set (
          pthread_mach_thread_np (pthread_self ()), THREAD_TIME_CONSTRAINT_POLICY,
          reinterpret_cast<thread_policy_t> (&policy), THREAD_TIME_CONSTRAINT_POLICY_COUNT);
        std::printf ("time constraint policy result=%d\n", result);
        timers_once ("time constraint");
    }).join ();
    return 0;
}

// What a connection attempt sees when the port is bound without listening, and when nobody has it.
void connect_once (const char *name, const char *address, bool bound)
{
    const int reservation = socket (AF_INET, SOCK_STREAM, 0);
    sockaddr_in where{};
    where.sin_family = AF_INET;
    inet_pton (AF_INET, address, &where.sin_addr);
    socklen_t size = sizeof where;
    if (bind (reservation, reinterpret_cast<sockaddr *> (&where), size) != 0) {
        std::printf ("%-30s bind %s: %s\n", name, address, std::strerror (errno));
        close (reservation);
        return;
    }
    getsockname (reservation, reinterpret_cast<sockaddr *> (&where), &size);
    if (!bound)
        close (reservation);
    const int client = socket (AF_INET, SOCK_STREAM, 0);
    fcntl (client, F_SETFL, O_NONBLOCK);
    const auto started = steady::now ();
    (void) connect (client, reinterpret_cast<sockaddr *> (&where), size);
    pollfd ready{client, POLLOUT, 0};
    const int count = poll (&ready, 1, 3000);
    int error = 0;
    socklen_t length = sizeof error;
    getsockopt (client, SOL_SOCKET, SO_ERROR, &error, &length);
    const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds> (steady::now () - started).count ();
    std::printf ("%-30s %s: %s after %lldms\n", name, address,
                 count == 0 ? "no answer" : std::strerror (error), static_cast<long long> (elapsed));
    close (client);
    if (bound)
        close (reservation);
}

int sockets ()
{
    connect_once ("bound without listening", "127.0.0.1", true);
    connect_once ("nobody has the port", "127.0.0.1", false);
    connect_once ("second loopback address", "127.0.0.2", false);
    for (const auto &[name, type] : {std::pair{"tcp", SOCK_STREAM}, std::pair{"udp", SOCK_DGRAM}}) {
        const int fd = socket (AF_INET, type, 0);
        int send = 0, receive = 0;
        socklen_t length = sizeof send;
        getsockopt (fd, SOL_SOCKET, SO_SNDBUF, &send, &length);
        getsockopt (fd, SOL_SOCKET, SO_RCVBUF, &receive, &length);
        std::printf ("%s default buffers: send=%d receive=%d\n", name, send, receive);
        close (fd);
    }
    std::thread ([] {
        std::printf ("std::thread stack: %zu\n", pthread_get_stacksize_np (pthread_self ()));
    }).join ();
    return 0;
}

int main (int argc, char **argv)
{
    const std::string mode = argc > 1 ? argv[1] : "";
    if (mode == "hang")
        return hang ();
    if (mode == "crash")
        return crash ();
    if (mode == "moved")
        return moved ();
    if (mode == "timers")
        return timers ();
    if (mode == "sockets")
        return sockets ();
    return 2;
}
