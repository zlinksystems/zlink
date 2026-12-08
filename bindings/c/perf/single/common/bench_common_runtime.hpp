#ifndef PERF_SINGLE_BENCH_COMMON_RUNTIME_HPP
#define PERF_SINGLE_BENCH_COMMON_RUNTIME_HPP

#include "perf_single_monitor.hpp"

#include <stdexcept>

inline void require_single (bool ok, const char *operation)
{
    if (!ok)
        throw std::runtime_error (std::string (operation) + ": " + zlink_strerror (zlink_errno ()));
}

inline void require_single_submit (zlink_submit_result_t result, const char *operation)
{
    if (result == ZLINK_SUBMIT_BACKPRESSURED)
        throw std::runtime_error (std::string (operation) + ": BACKPRESSURED");
    require_single (result == ZLINK_SUBMIT_OK, operation);
}

inline void apply_ctx_options (void *ctx)
{
    require_single (set_ctx_opt_int (ctx, ZLINK_IO_THREADS,
                                    parse_positive_env ("PERF_IO_THREADS", 1), "ZLINK_IO_THREADS"),
                    "configure I/O threads");
    const int max_sockets = parse_positive_env ("PERF_MAX_SOCKETS", 0);
    if (max_sockets > 0)
        require_single (set_ctx_opt_int (ctx, ZLINK_MAX_SOCKETS, max_sockets, "ZLINK_MAX_SOCKETS"),
                        "configure maximum sockets");
    require_single (set_ctx_opt_int (ctx, ZLINK_CTX_OPT_BLOCKY, 0, "ZLINK_CTX_OPT_BLOCKY"),
                    "configure context shutdown");
    require_single (set_ctx_opt_int (ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0,
                                    "ZLINK_CTX_OPT_AUTO_HWM_ENABLE"),
                    "disable context auto-HWM");
}

class ctx_guard_t
{
  public:
    ctx_guard_t () : _ctx (zlink_ctx_new ()) {}
    ~ctx_guard_t ()
    {
        if (_ctx) {
            zlink_ctx_shutdown (_ctx);
            zlink_ctx_term (_ctx);
        }
    }

    void *get () const { return _ctx; }
    bool valid () const { return _ctx != NULL; }

  private:
    ctx_guard_t (const ctx_guard_t &);
    ctx_guard_t &operator= (const ctx_guard_t &);

    void *_ctx;
};

class socket_guard_t
{
  public:
    socket_guard_t (void *ctx_, int type_) :
        _socket (zlink_socket (ctx_, static_cast<zlink_socket_type_t> (type_)))
    {
    }
    ~socket_guard_t ()
    {
        if (_socket)
            zlink_close (_socket);
    }

    void *get () const { return _socket; }
    bool valid () const { return _socket != NULL; }

  private:
    socket_guard_t (const socket_guard_t &);
    socket_guard_t &operator= (const socket_guard_t &);

    void *_socket;
};

inline int resolve_single_nonnegative_env (const char *env_name_, int default_value_)
{
    const char *value = std::getenv (env_name_);
    if (!value || !*value)
        return default_value_;

    char *end = NULL;
    const long parsed = std::strtol (value, &end, 10);
    if (end == value || *end != '\0')
        return default_value_;
    if (parsed < 0)
        return 0;
    if (parsed > INT_MAX)
        return INT_MAX;
    return static_cast<int> (parsed);
}

// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2.
constexpr int SINGLE_PUBSUB_READY_SETTLE_MS = 1000;

inline int resolve_single_pubsub_ready_settle_ms ()
{
    return resolve_single_nonnegative_env ("PERF_SINGLE_PUBSUB_READY_SETTLE_MS",
                                           SINGLE_PUBSUB_READY_SETTLE_MS);
}

inline bool bench_single_manual_socket_overrides_allowed ()
{
    const char *value = std::getenv ("PERF_SINGLE_ALLOW_MANUAL_SOCKET_OVERRIDES");
    return value && std::strcmp (value, "1") == 0;
}

inline uint64_t parse_single_u64_env (const char *name_, uint64_t default_value_)
{
    const char *value = std::getenv (name_);
    if (!value || !*value)
        return default_value_;
    if (std::strspn (value, "0123456789") != std::strlen (value))
        throw std::invalid_argument (std::string ("invalid ") + name_);

    errno = 0;
    char *end = NULL;
    const unsigned long long parsed = std::strtoull (value, &end, 10);
    if (errno != 0 || end == value || *end != '\0')
        throw std::invalid_argument (std::string ("invalid ") + name_);
    return static_cast<uint64_t> (parsed);
}

inline int parse_single_byte_size_token (const char *value_, int default_value_)
{
    if (!value_ || !*value_)
        return default_value_;

    errno = 0;
    char *end = NULL;
    const unsigned long long parsed = std::strtoull (value_, &end, 10);
    if (errno != 0 || end == value_)
        return default_value_;

    unsigned long long multiplier = 1;
    if (end && *end) {
        char suffix[3] = {0, 0, 0};
        size_t suffix_len = 0;
        while (suffix_len < 2 && end[suffix_len] != '\0') {
            suffix[suffix_len] =
              static_cast<char> (std::tolower (static_cast<unsigned char> (end[suffix_len])));
            ++suffix_len;
        }
        if (end[suffix_len] != '\0')
            return default_value_;

        if (suffix[0] == 'b' && suffix[1] == '\0')
            multiplier = 1;
        else if (suffix[0] == 'k' && (suffix[1] == '\0' || suffix[1] == 'b'))
            multiplier = 1024ULL;
        else if (suffix[0] == 'm' && (suffix[1] == '\0' || suffix[1] == 'b'))
            multiplier = 1024ULL * 1024ULL;
        else if (suffix[0] == 'g' && (suffix[1] == '\0' || suffix[1] == 'b'))
            multiplier = 1024ULL * 1024ULL * 1024ULL;
        else
            return default_value_;
    }

    if (parsed == 0)
        return default_value_;
    if (parsed > static_cast<unsigned long long> (INT_MAX) / multiplier)
        return INT_MAX;
    return static_cast<int> (parsed * multiplier);
}

// doc/perf/PERF_SINGLE_TEST_POLICY.md §7.2.
constexpr int SINGLE_DEFAULT_SOCKET_TIMEOUT_MS = 200;

inline int parse_single_socket_timeout (const char *name, int default_value)
{
    const uint64_t value = parse_single_u64_env (name, default_value);
    if (value == 0 || value > INT_MAX)
        throw std::invalid_argument (std::string (name) + " must be a positive int");
    return static_cast<int> (value);
}

struct single_socket_options_t
{
    explicit single_socket_options_t (bool pubsub) :
        allow_manual_overrides (bench_single_manual_socket_overrides_allowed ()),
        sndtimeo (parse_single_socket_timeout ("PERF_SINGLE_SNDTIMEO_MS",
                                              SINGLE_DEFAULT_SOCKET_TIMEOUT_MS)),
        rcvtimeo (parse_single_socket_timeout ("PERF_SINGLE_RCVTIMEO_MS",
                                              SINGLE_DEFAULT_SOCKET_TIMEOUT_MS)),
        sub_rcvtimeo (pubsub ? parse_single_socket_timeout ("PERF_SINGLE_PUBSUB_RCVTIMEO_MS", rcvtimeo)
                           : rcvtimeo)
    {
        if (allow_manual_overrides) {
            const uint64_t hwm = parse_single_u64_env ("PERF_SINGLE_HWM", 0);
            sndhwm = parse_single_u64_env ("PERF_SINGLE_SNDHWM", hwm);
            rcvhwm = parse_single_u64_env ("PERF_SINGLE_RCVHWM", hwm);
            sndbuf = parse_single_byte_size_token (std::getenv ("PERF_SINGLE_SNDBUF"), -1);
            rcvbuf = parse_single_byte_size_token (std::getenv ("PERF_SINGLE_RCVBUF"), -1);
        }
    }

    void apply (void *socket) const
    {
        require_single (set_sockopt_u64 (socket, ZLINK_OPT_SNDHWM, sndhwm, "ZLINK_OPT_SNDHWM")
                          && set_sockopt_u64 (socket, ZLINK_OPT_RCVHWM, rcvhwm, "ZLINK_OPT_RCVHWM")
                          && set_sockopt_int (socket, ZLINK_OPT_LINGER, 0, "ZLINK_OPT_LINGER")
                          && set_sockopt_int (socket, ZLINK_OPT_SNDTIMEO, sndtimeo, "ZLINK_OPT_SNDTIMEO")
                          && set_sockopt_int (socket, ZLINK_OPT_RCVTIMEO, -1, "ZLINK_OPT_RCVTIMEO")
                          && (sndbuf < 0 || set_sockopt_int (socket, ZLINK_OPT_SNDBUF, sndbuf, "ZLINK_OPT_SNDBUF"))
                          && (rcvbuf < 0 || set_sockopt_int (socket, ZLINK_OPT_RCVBUF, rcvbuf, "ZLINK_OPT_RCVBUF")),
                        "configure benchmark socket");
    }

    const bool allow_manual_overrides;
    uint64_t sndhwm = 0;
    uint64_t rcvhwm = 0;
    int sndbuf = -1;
    int rcvbuf = -1;
    int sndtimeo;
    int rcvtimeo;
    int sub_rcvtimeo;
};

inline std::string
bind_and_resolve_endpoint (void *socket_, const std::string &transport, const std::string &id)
{
    std::string endpoint = make_endpoint (transport, id);
    if (endpoint.empty ()) {
        std::cerr << "No endpoint available for transport " << transport << std::endl;
        return std::string ();
    }
    endpoint =
      perf_bind_endpoint_once (socket_, endpoint, transport, &perf_bind_socket_endpoint, true);
    if (endpoint.empty ())
        return std::string ();
    if (transport == "inproc")
        return endpoint;
    if (bench_debug_enabled ()) {
        std::cerr << "Resolved endpoint (" << transport << "): " << endpoint << std::endl;
    }
    return endpoint;
}

inline bool transport_available (const std::string &transport)
{
    if (transport == "tcp" || transport == "inproc")
        return true;
    if (transport == "ipc")
        return zlink_has ("ipc") != 0;
    if (transport == "tls")
        return zlink_has ("tls") != 0;
    if (transport == "ws")
        return zlink_has ("ws") != 0;
    if (transport == "wss")
        return zlink_has ("wss") != 0;
    return false;
}

inline bool connect_checked (void *socket_, const std::string &endpoint)
{
    if (zlink_connect (socket_, endpoint.c_str ()) != ZLINK_CONNECT_OK) {
        std::cerr << "connect failed for " << endpoint << ": " << zlink_strerror (zlink_errno ())
                  << std::endl;
        return false;
    }
    if (bench_debug_enabled ()) {
        std::cerr << "Connected to " << endpoint << std::endl;
    }
    return true;
}

inline bool setup_connected_pair (void *binder, void *connector,
                                  const std::string &transport, const std::string &id,
                                  void *bind_activity = NULL, void *connect_activity = NULL)
{
    if (!setup_tls_server (binder, transport) || !setup_tls_client (connector, transport))
        return false;

    const std::string endpoint = bind_and_resolve_endpoint (binder, transport, id);
    if (endpoint.empty ())
        return false;

    void *bound = open_configured_socket_monitor (binder, ZLINK_EVENT_CONNECTION_READY);
    void *connected = open_configured_socket_monitor (connector, ZLINK_EVENT_CONNECTION_READY);
    const int timeout = parse_positive_env ("PERF_CONNECT_READY_TIMEOUT_MS", 1000);
    const bool ready = bound && connected && connect_checked (connector, endpoint)
      && wait_for_socket_monitor_event_with_activity (
        bound, bind_activity, ZLINK_EVENT_CONNECTION_READY, timeout)
      && wait_for_socket_monitor_event_with_activity (
        connected, connect_activity, ZLINK_EVENT_CONNECTION_READY, timeout);
    if (connected)
        zlink_monitor_close (&connected);
    if (bound)
        zlink_monitor_close (&bound);
    return ready;
}

inline uint64_t single_socket_hwm (void *socket, zlink_option_t option)
{
    uint64_t value = 0;
    size_t size = sizeof (value);
    require_single (zlink_get_option (socket, option, &value, &size) == ZLINK_CONFIG_OK
                      && size == sizeof (value), "read applied socket HWM");
    return value;
}

#endif
