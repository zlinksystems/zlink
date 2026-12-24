/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

// Diagnostic only: an in-memory event log and a stack dump of every thread.

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <functional>
#include <map>
#include <string>
#include <thread>
#include <vector>

#if defined(__linux__)
#include <csignal>
#include <cstdlib>
#include <dirent.h>
#include <dlfcn.h>
#include <execinfo.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace zlink::framework::stall_probe
{
inline long thread_id () noexcept
{
#if defined(__linux__)
    return ::syscall (SYS_gettid);
#else
    return static_cast<long> (std::hash<std::thread::id>{}(std::this_thread::get_id ()));
#endif
}

struct event_t
{
    const char *where = nullptr;
    long value = 0;
    long thread = 0;
    std::int64_t at_us = 0;
};

inline std::array<event_t, 8192> events;
inline std::atomic_size_t next_event{0};
inline std::atomic_long posted{0}, started{0}, finished{0};

inline void mark (const char *where, long value = 0) noexcept
{
    auto &event = events[next_event.fetch_add (1, std::memory_order_relaxed) % events.size ()];
    event = {where, value, thread_id (),
             std::chrono::duration_cast<std::chrono::microseconds> (
               std::chrono::steady_clock::now ().time_since_epoch ())
               .count ()};
}

struct span_t
{
    const char *name;
    explicit span_t (const char *value) noexcept : name (value) { mark (name, 1); }
    ~span_t () { mark (name, -1); }
};

inline void print_events (const char *title)
{
    const auto end = next_event.load ();
    const auto begin = end > 600 ? end - 600 : 0;
    std::fprintf (stderr, "[probe] %s dispatcher posted=%ld started=%ld finished=%ld\n", title,
                  posted.load (), started.load (), finished.load ());
    for (auto index = begin; index != end; ++index) {
        const auto &event = events[index % events.size ()];
        std::fprintf (stderr, "[probe] %lld.%06lld t%ld %s %ld\n",
                      static_cast<long long> (event.at_us / 1000000),
                      static_cast<long long> (event.at_us % 1000000), event.thread, event.where,
                      event.value);
    }
}

#if defined(__linux__)
struct capture_t
{
    std::atomic_long thread{0};
    std::atomic_int count{-1};
    std::array<void *, 64> frames{};
};
inline std::array<capture_t, 512> captures;

inline void on_signal (int)
{
    const auto self = thread_id ();
    for (auto &capture : captures) {
        if (capture.thread.load (std::memory_order_acquire) != self)
            continue;
        const int count =
          ::backtrace (capture.frames.data (), static_cast<int> (capture.frames.size ()));
        capture.count.store (count, std::memory_order_release);
        return;
    }
}

inline std::map<void *, std::string> resolve (const std::vector<void *> &addresses)
{
    std::map<void *, std::string> names;
    std::map<std::string, std::vector<std::pair<void *, std::uintptr_t>>> modules;
    for (auto *address : addresses) {
        Dl_info info{};
        if (!::dladdr (address, &info) || !info.dli_fname)
            continue;
        const auto base = reinterpret_cast<std::uintptr_t> (info.dli_fbase);
        const auto value = reinterpret_cast<std::uintptr_t> (address) - 1;
        const std::string file =
          std::string (info.dli_fname).find ('/') == std::string::npos ? "/proc/self/exe"
                                                                       : info.dli_fname;
        modules[file].emplace_back (address, base < 0x10000000 ? value : value - base);
    }
    char executable[4096]{};
    (void) !::readlink ("/proc/self/exe", executable, sizeof (executable) - 1);
    for (const auto &[file, entries] : modules) {
        const auto path = file == "/proc/self/exe" ? std::string (executable) : file;
        for (std::size_t first = 0; first < entries.size (); first += 200) {
            std::string command = "addr2line -Cfsp -e '" + path + "'";
            const auto last = std::min (entries.size (), first + 200);
            for (auto index = first; index != last; ++index) {
                char text[32];
                std::snprintf (text, sizeof (text), " 0x%llx",
                               static_cast<unsigned long long> (entries[index].second));
                command += text;
            }
            command += " 2>/dev/null";
            auto *pipe = ::popen (command.c_str (), "r");
            if (!pipe)
                continue;
            std::vector<char> line (65536);
            for (auto index = first;
                 index != last && std::fgets (line.data (), static_cast<int> (line.size ()), pipe);
                 ++index) {
                std::string name (line.data ());
                while (!name.empty () && name.back () == '\n')
                    name.pop_back ();
                if (name.size () > 260)
                    name = name.substr (0, 170) + " ... " + name.substr (name.size () - 80);
                names[entries[index].first] = std::move (name);
            }
            (void) ::pclose (pipe);
        }
    }
    return names;
}

inline void print_stacks (const char *title)
{
    void *warm[1];
    (void) ::backtrace (warm, 1);
    struct sigaction action{};
    action.sa_handler = &on_signal;
    action.sa_flags = SA_RESTART;
    ::sigaction (SIGUSR2, &action, nullptr);
    std::vector<long> threads;
    if (auto *directory = ::opendir ("/proc/self/task")) {
        while (const auto *entry = ::readdir (directory))
            if (entry->d_name[0] != '.')
                threads.push_back (std::atol (entry->d_name));
        ::closedir (directory);
    }
    for (auto &capture : captures) {
        capture.thread.store (0);
        capture.count.store (-1);
    }
    const auto count = std::min (threads.size (), captures.size ());
    std::vector<void *> addresses;
    for (std::size_t index = 0; index != count; ++index) {
        auto &capture = captures[index];
        capture.thread.store (threads[index], std::memory_order_release);
        (void) ::syscall (SYS_tgkill, ::getpid (), threads[index], SIGUSR2);
        for (int wait = 0; wait != 200 && capture.count.load (std::memory_order_acquire) < 0;
             ++wait)
            std::this_thread::sleep_for (std::chrono::milliseconds (1));
        for (int frame = 0; frame < capture.count.load (); ++frame)
            addresses.push_back (capture.frames[static_cast<std::size_t> (frame)]);
    }
    std::sort (addresses.begin (), addresses.end ());
    addresses.erase (std::unique (addresses.begin (), addresses.end ()), addresses.end ());
    const auto names = resolve (addresses);
    std::map<std::string, std::string> groups;
    for (std::size_t index = 0; index != count; ++index) {
        const auto &capture = captures[index];
        std::string stack;
        for (int frame = 2; frame < capture.count.load (); ++frame) {
            auto *address = capture.frames[static_cast<std::size_t> (frame)];
            const auto name = names.find (address);
            char raw[32];
            std::snprintf (raw, sizeof (raw), "%p", address);
            stack += "    " + (name == names.end () ? std::string (raw) : name->second) + "\n";
        }
        if (capture.count.load () < 0)
            stack = "    (no answer)\n";
        std::string label = " t" + std::to_string (threads[index]);
        const auto file = "/proc/self/task/" + std::to_string (threads[index]) + "/comm";
        if (auto *comm = std::fopen (file.c_str (), "r")) {
            char text[64]{};
            if (std::fgets (text, sizeof (text), comm))
                label += "(" + std::string (text, std::char_traits<char>::length (text) - 1) + ")";
            std::fclose (comm);
        }
        groups[stack] += label;
    }
    std::fprintf (stderr, "[probe] stacks: %s\n", title);
    for (const auto &[stack, owners] : groups)
        std::fprintf (stderr, "[probe] threads%s\n%s", owners.c_str (), stack.c_str ());
    std::fflush (stderr);
}
#else
inline void print_stacks (const char *)
{
}
#endif
} // namespace zlink::framework::stall_probe
