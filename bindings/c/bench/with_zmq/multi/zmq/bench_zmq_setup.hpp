#ifndef BENCH_ZMQ_SETUP_HPP
#define BENCH_ZMQ_SETUP_HPP

#include "bench_zmq_message.hpp"
#include "bench_zmq_poller.hpp"
#include "perf_common_multi.hpp"
#include "perf_multi_metrics.hpp"

#include <atomic>
#include <chrono>
#include <climits>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>
#include <vector>

namespace bench_zmq
{

inline constexpr char k_stop_token[] = "__zlink_perf_stop__";
inline constexpr int perf_stop_send_timeout_ms ()
{
    return 2000;
}
inline constexpr int perf_stop_send_max_attempts ()
{
    return 5;
}
inline constexpr int perf_aux_poll_wait_ms ()
{
    return 100;
}

inline std::atomic<bool> &perf_stop_requested ()
{
    static std::atomic<bool> stop (false);
    return stop;
}

inline void stop_on_signal (int)
{
    perf_stop_requested ().store (true, std::memory_order_release);
}

inline void install_perf_signal_handlers ()
{
    std::signal (SIGINT, stop_on_signal);
    std::signal (SIGTERM, stop_on_signal);
}

inline bool set_option (void *socket, int option, int value)
{
    return zmq_setsockopt (socket, option, &value, sizeof (value)) == 0;
}

inline bool get_option (void *socket, int option, int &value)
{
    size_t size = sizeof (value);
    return zmq_getsockopt (socket, option, &value, &size) == 0;
}

class ctx_guard_t
{
  public:
    ctx_guard_t () : _ctx (zmq_ctx_new ())
    {
        if (!_ctx)
            return;
        const auto clients =
          resolve_multi_int_env_with_fallback ("PERF_MULTI_CLIENTS", "PERF_CLIENTS", 0, 0);
        const auto capacity = static_cast<int> (std::min (4096LL + 3LL * clients, 1LL * INT_MAX));
        const int maximum = resolve_multi_int_env ("PERF_MAX_SOCKETS", clients ? capacity : 0, 0);
        const int threads = resolve_multi_int_env ("PERF_IO_THREADS", 4, 1);
        const int blocky = resolve_multi_int_env ("PERF_CTX_BLOCKY", 0, 0) != 0;
        if (zmq_ctx_set (_ctx, ZMQ_IO_THREADS, threads) != 0
            || (maximum && zmq_ctx_set (_ctx, ZMQ_MAX_SOCKETS, maximum) != 0)
            || zmq_ctx_set (_ctx, ZMQ_BLOCKY, blocky) != 0) {
            zmq_ctx_term (_ctx);
            _ctx = nullptr;
        }
    }

    ~ctx_guard_t ()
    {
        if (_ctx)
            zmq_ctx_term (_ctx);
    }

    ctx_guard_t (const ctx_guard_t &) = delete;
    ctx_guard_t &operator= (const ctx_guard_t &) = delete;
    void *get () const { return _ctx; }
    bool valid () const { return _ctx != nullptr; }

  private:
    void *_ctx;
};

// Call after the last measured window, before the sockets close.
inline void report_end_hwm (const std::vector<void *> &sockets)
{
    int sndhwm = 0, rcvhwm = 0;
    for (size_t i = 0; i < sockets.size (); ++i) {
        int snd = 0, rcv = 0;
        if (!get_option (sockets[i], ZMQ_SNDHWM, snd) || !get_option (sockets[i], ZMQ_RCVHWM, rcv)
            || (i != 0 && (snd != sndhwm || rcv != rcvhwm)))
            return;
        sndhwm = snd;
        rcvhwm = rcv;
    }
    if (!sockets.empty ())
        std::cout << "LIBZMQ_END_HWM," << sndhwm << ',' << rcvhwm << std::endl;
}

class socket_guard_t
{
  public:
    socket_guard_t (void *ctx, int type) : _socket (zmq_socket (ctx, type)) {}
    ~socket_guard_t ()
    {
        if (_socket) {
            report_end_hwm ({_socket});
            zmq_close (_socket);
        }
    }

    socket_guard_t (const socket_guard_t &) = delete;
    socket_guard_t &operator= (const socket_guard_t &) = delete;
    void *get () const { return _socket; }
    bool valid () const { return _socket != nullptr; }

  private:
    void *_socket;
};

inline bool is_supported_transport (const std::string &transport)
{
    return transport == "tcp" || transport == "ws" || transport == "inproc"
           || (transport == "ipc" && zmq_has ("ipc"));
}

inline bool parse_endpoint_arg (int argc, char **argv, std::string *endpoint)
{
    for (int i = 4; i + 1 < argc; ++i) {
        if (std::strcmp (argv[i], "--endpoint") == 0) {
            *endpoint = argv[i + 1];
            return !endpoint->empty ();
        }
    }
    return false;
}

inline std::string
bind_server_endpoint (void *socket, const std::string &transport, const std::string &id)
{
    const int port = resolve_multi_int_env ("PERF_MULTI_SERVER_BIND_PORT", 0, 0);
    std::string endpoint;
    if (transport == "inproc")
        endpoint = "inproc://" + id;
    else if (transport == "ipc")
        endpoint = "ipc://*";
    else
        endpoint = transport + "://0.0.0.0:" + (port ? std::to_string (port) : "*");
    if (zmq_bind (socket, endpoint.c_str ()) != 0) {
        std::cerr << "bind failed for " << endpoint << ": " << zmq_strerror (zmq_errno ())
                  << std::endl;
        return {};
    }
    char buffer[256] = {};
    size_t size = sizeof (buffer);
    if (zmq_getsockopt (socket, ZMQ_LAST_ENDPOINT, buffer, &size) != 0)
        return {};
    endpoint = buffer;
    const auto any = endpoint.find ("://0.0.0.0:");
    if (any != std::string::npos)
        endpoint.replace (any, sizeof ("://0.0.0.0:") - 1, "://127.0.0.1:");
    return endpoint;
}

inline std::vector<size_t> resolve_bench_msg_sizes (size_t fallback)
{
    std::vector<size_t> sizes;
    const char *env = std::getenv ("PERF_MSG_SIZES");
    if (env) {
        std::istringstream input (env);
        std::string token;
        while (std::getline (input, token, ',')) {
            const auto value = std::strtoull (token.c_str (), nullptr, 10);
            if (value > 0)
                sizes.push_back (value);
        }
    }
    if (sizes.empty ())
        sizes.push_back (fallback > 0 ? fallback : 64);
    return sizes;
}

inline bool multipart_measurement ()
{
    const char *parts = std::getenv ("PERF_PART_COUNT");
    return !parts || std::strcmp (parts, "1") != 0;
}

inline int remaining_poll_timeout_ms (std::chrono::steady_clock::time_point deadline)
{
    const auto left = deadline - std::chrono::steady_clock::now ();
    if (left <= left.zero ())
        return 0;
    return static_cast<int> (
      std::clamp (std::chrono::duration_cast<std::chrono::milliseconds> (left).count (),
                  decltype (std::chrono::milliseconds ().count ()) (1),
                  decltype (std::chrono::milliseconds ().count ()) (INT_MAX)));
}

inline int socket_buffer (const char *value)
{
    if (!value)
        return 0;
    char *end = nullptr;
    const auto count = std::strtoull (value, &end, 10);
    if (end == value)
        return 0;
    std::string suffix (end);
    std::transform (suffix.begin (), suffix.end (), suffix.begin (),
                    [] (unsigned char ch) { return std::tolower (ch); });
    unsigned long long scale = 1;
    if (suffix == "k" || suffix == "kb")
        scale = 1024;
    else if (suffix == "m" || suffix == "mb")
        scale = 1024 * 1024;
    else if (suffix == "g" || suffix == "gb")
        scale = 1024 * 1024 * 1024;
    else if (!suffix.empty () && suffix != "b")
        return 0;
    return static_cast<int> (std::min (count, INT_MAX / scale) * scale);
}

inline bool
configure_socket (void *socket, const bench_settings_t &settings, bool buffers, bool report_hwm)
{
    const char *manual = resolve_multi_env_value ("PERF_MULTI_ALLOW_MANUAL_SOCKET_OVERRIDES",
                                                  "PERF_ALLOW_MANUAL_SOCKET_OVERRIDES");
    const bool overrides = manual && std::strcmp (manual, "1") == 0;
    const int fallback =
      static_cast<int> (std::min (settings.hwm, static_cast<uint64_t> (INT_MAX)));
    const int sndhwm = overrides ? resolve_multi_int_env_with_fallback ("PERF_MULTI_SNDHWM",
                                                                        "PERF_SNDHWM", fallback, 0)
                                 : 0;
    const int rcvhwm = overrides ? resolve_multi_int_env_with_fallback ("PERF_MULTI_RCVHWM",
                                                                        "PERF_RCVHWM", fallback, 0)
                                 : 0;
    const int sndbuf =
      buffers && overrides
        ? socket_buffer (resolve_multi_env_value ("PERF_MULTI_SNDBUF", "PERF_SNDBUF"))
        : 0;
    const int rcvbuf =
      buffers && overrides
        ? socket_buffer (resolve_multi_env_value ("PERF_MULTI_RCVBUF", "PERF_RCVBUF"))
        : 0;
    const int send_ms =
      resolve_multi_int_env_with_fallback ("PERF_MULTI_SNDTIMEO_MS", "PERF_SNDTIMEO_MS", 200, 1);
    const int recv_ms =
      resolve_multi_int_env_with_fallback ("PERF_MULTI_RCVTIMEO_MS", "PERF_RCVTIMEO_MS", 200, 1);
    if (!set_option (socket, ZMQ_LINGER, 0) || !set_option (socket, ZMQ_SNDTIMEO, send_ms)
        || !set_option (socket, ZMQ_RCVTIMEO, recv_ms)
        || (sndhwm && !set_option (socket, ZMQ_SNDHWM, sndhwm))
        || (rcvhwm && !set_option (socket, ZMQ_RCVHWM, rcvhwm))
        || (sndbuf && !set_option (socket, ZMQ_SNDBUF, sndbuf))
        || (rcvbuf && !set_option (socket, ZMQ_RCVBUF, rcvbuf)))
        return false;
    int applied_snd = 0, applied_rcv = 0;
    if (!get_option (socket, ZMQ_SNDHWM, applied_snd)
        || !get_option (socket, ZMQ_RCVHWM, applied_rcv) || (sndhwm && applied_snd != sndhwm)
        || (rcvhwm && applied_rcv != rcvhwm)) {
        std::cerr << "libzmq HWM differs from the configured limit" << std::endl;
        return false;
    }
    if (report_hwm)
        std::cout << "LIBZMQ_HWM," << applied_snd << ',' << applied_rcv << std::endl;
    return true;
}

inline bool is_stop_token (const void *data, size_t size)
{
    return size == sizeof (k_stop_token) - 1 && std::memcmp (data, k_stop_token, size) == 0;
}

enum stop_submit_t
{
    perf_stop_submit_ok,
    perf_stop_submit_retry,
    perf_stop_submit_fatal
};

template <typename Submit> bool send_stop_token_bounded (void *socket, Submit send)
{
    if (!set_option (socket, ZMQ_SNDTIMEO, perf_stop_send_timeout_ms ()))
        return false;
    for (int attempt = 0; attempt < perf_stop_send_max_attempts (); ++attempt) {
        const auto result = send (socket);
        if (result != perf_stop_submit_retry)
            return result == perf_stop_submit_ok;
    }
    errno = ETIMEDOUT;
    return false;
}

class connections_t
{
  public:
    connections_t () = default;
    ~connections_t ()
    {
        report_end_hwm (sockets);
        for (auto *socket : sockets)
            zmq_close (socket);
    }

    connections_t (const connections_t &) = delete;
    connections_t &operator= (const connections_t &) = delete;

    bool connect (ctx_guard_t &ctx,
                  const std::string &endpoint,
                  const bench_settings_t &settings,
                  int type);

    std::vector<void *> sockets;
};

} // namespace bench_zmq

#endif
