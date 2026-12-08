#ifndef PERF_SINGLE_ONE_WAY_HPP
#define PERF_SINGLE_ONE_WAY_HPP

#include "bench_common.hpp"
#include "perf_single_latency.hpp"
#include "perf_single_metric_header.hpp"
#include "../../common/perf_zlink_part_helpers.hpp"

#include <limits>

namespace perf_single
{
namespace metric = perf_single_metric;

struct received_parts_t
{
    zlink_msg_t *data () { return overflow.empty () ? inline_parts : overflow.data (); }
    size_t capacity () const { return overflow.empty () ? 2 : overflow.size (); }
    void grow () { overflow.resize (count); }

    size_t count = 0;
    bool owns_parts = false;

    ~received_parts_t ()
    {
        if (owns_parts)
            zlink_multipart_close (data (), count);
    }

  private:
    zlink_msg_t inline_parts[2];
    std::vector<zlink_msg_t> overflow;
};

template <typename Receive>
inline void receive_one (received_parts_t &message, bool first, Receive receive)
{
    auto result = receive (first ? ZLINK_RECV_FLAGS_NONE : ZLINK_RECV_FLAGS_DONTWAIT);
    // A transport may still be delivering the batch. RCVTIMEO bounds the wait.
    if (!first && result == ZLINK_RECV_NO_DATA)
        result = receive (ZLINK_RECV_FLAGS_NONE);

    // Core retains an oversized record. Consume its parts so the next receive
    // can advance and the caller can exclude this record from measurement.
    if (result == ZLINK_RECV_BUFFER_TOO_SMALL && message.count > message.capacity ()) {
        message.grow ();
        result = receive (ZLINK_RECV_FLAGS_NONE);
    }
    require_single (result == ZLINK_RECV_OK, "receive batch message");
    message.owns_parts = true;
}

struct batch_t
{
    batch_t (size_t size, size_t count) :
        msg_size (size),
        payload_size (std::max (size, metric::header_size ())),
        n (count)
    {
    }

    template <typename Submit>
    uint64_t send_all (Submit submit)
    {
        const uint64_t first_sequence = sequence + 1;
        for (size_t i = 0; i < n; ++i) {
            zlink_msg_t payload;
            require_single (zlink_msg_init_size (&payload, payload_size) == 0, "initialize payload");
            void *data = zlink_msg_data (&payload);
            std::memset (data, 'a', payload_size);
            metric::stamp_payload (data, payload_size, run_id, phase, msg_size,
                                   ++sequence, metric::now_ns ());
            const auto result = submit (&payload);
            zlink_msg_close (&payload);
            require_single_submit (result, "submit batch message");
        }
        return first_sequence;
    }

    void record (zlink_msg_t *parts, size_t count, uint64_t received_at, uint64_t expected_seq = 0)
    {
        metric::header_t header;
        if (phase == metric::phase_active && received_at < deadline
            && perf_zlink_measurement_parts_valid (parts, count)
            && zlink_msg_size (parts) == payload_size
            && metric::decode_header (zlink_msg_data (parts), payload_size, &header)
            && metric::is_expected (header, run_id, metric::phase_active, msg_size)
            && (expected_seq == 0 || header.seq == expected_seq)
            && header.sent_ts_ns > 0
            && static_cast<uint64_t> (header.sent_ts_ns) >= start
            && static_cast<uint64_t> (header.sent_ts_ns) <= received_at) {
            latency.add (static_cast<double> (received_at - header.sent_ts_ns));
        }
    }

    template <typename RunBatch>
    void measure (int seconds, RunBatch run_batch)
    {
        run_window (metric::phase_warmup, 1000000000ULL, run_batch);
        run_window (metric::phase_active, static_cast<uint64_t> (seconds) * 1000000000ULL,
                    run_batch);
    }

    const size_t msg_size;
    const size_t payload_size;
    const size_t n;
    latency_stats_builder_t latency;

  private:
    template <typename RunBatch>
    void run_window (metric::phase_t next_phase, uint64_t duration_ns, RunBatch run_batch)
    {
        phase = next_phase;
        start = metric::now_ns ();
        deadline = start + duration_ns;
        for (uint64_t now = start; now < deadline; now = metric::now_ns ())
            run_batch (*this);
    }

    // A binary invocation owns just one case and one pair of sockets.
    static constexpr uint32_t run_id = 1;
    uint64_t sequence = 0;
    uint64_t start = 0;
    uint64_t deadline = 0;
    metric::phase_t phase = metric::phase_warmup;
};

template <typename Submit, typename Receive>
inline void run_one_way_batch (batch_t &batch, Submit submit, Receive receive)
{
    const uint64_t first_sequence = batch.send_all (submit);
    for (size_t i = 0; i < batch.n; ++i) {
        received_parts_t message;
        receive_one (message, i == 0, [&] (zlink_recv_flags_t flags) {
            return receive (message, flags);
        });
        batch.record (message.data (), message.count, metric::now_ns (), first_sequence + i);
    }
}

inline zlink_recv_result_t receive_raw (void *socket, received_parts_t &message,
                                       zlink_recv_flags_t flags)
{
    const zlink_routing_id_t *source = NULL;
    const auto result = zlink_recv (socket, &source, message.data (), message.capacity (), &message.count, flags);
    if (result == ZLINK_RECV_OK && source) {
        message.owns_parts = true;
        throw std::runtime_error ("unexpected raw receive routing identity");
    }
    return result;
}

inline bool routing_id_matches (const zlink_routing_id_t *source, const zlink_routing_id_t &expected)
{
    return source && source->size == expected.size
           && std::memcmp (source->data, expected.data, expected.size) == 0;
}

inline void configure_routing_id (void *socket, const zlink_routing_id_t &id)
{
    require_single (zlink_set_routing_id (socket, id.data, id.size) == ZLINK_CONFIG_OK,
                    "configure routing identity");
}

inline void configure_router_mandatory (void *socket)
{
    const int enabled = 1;
    require_single (zlink_set_router_option (socket, ZLINK_ROUTER_OPT_MANDATORY, &enabled,
                                            sizeof (enabled)) == ZLINK_CONFIG_OK,
                    "configure mandatory routing");
}

inline zlink_recv_result_t receive_router_one_way (void *socket, const zlink_routing_id_t &peer,
                                                  received_parts_t &message,
                                                  zlink_recv_flags_t flags)
{
    const zlink_routing_id_t *source = NULL;
    zlink_reply_token_t token = 0;
    const auto result = zlink_router_recv (socket, &source, &token, message.data (),
                                           message.capacity (), &message.count, flags);
    if (result == ZLINK_RECV_OK && (!routing_id_matches (source, peer) || token != 0)) {
        message.owns_parts = true;
        throw std::runtime_error ("invalid one-way ROUTER receive metadata");
    }
    return result;
}

inline size_t one_way_batch_size (size_t size)
{
    return std::min<size_t> (1024, std::max<size_t> (1, (4u << 20) / size));
}

template <typename Setup, typename RunBatch>
inline int run_case (int argc, char **argv, const char *pattern,
                     zlink_socket_type_t sender_type, zlink_socket_type_t receiver_type,
                     Setup setup, RunBatch run_batch,
                     size_t (*default_batch_size) (size_t) = one_way_batch_size)
{
    if (argc != 4) {
        std::cerr << "Usage: " << argv[0] << " <lib_name> <transport> <size>\n"
                  << "PERF_SINGLE_BATCH overrides the default batch (1-1048576). "
                     "SOCKET_OPTIONS reports the applied batch.\n";
        return 1;
    }
    const std::string lib = argv[1];
    const std::string transport = argv[2];
    size_t size = 0;
    try {
        if (!*argv[3] || std::strspn (argv[3], "0123456789") != std::strlen (argv[3]))
            throw std::invalid_argument ("invalid message size");
        const auto requested_size = std::stoull (argv[3]);
        if (requested_size == 0 || requested_size > (std::numeric_limits<uint32_t>::max) ())
            throw std::invalid_argument ("invalid message size");
        size = static_cast<size_t> (requested_size);
        if (!transport_available (transport))
            throw std::invalid_argument ("transport unavailable");

        const uint64_t n = parse_single_u64_env ("PERF_SINGLE_BATCH", default_batch_size (size));
        if (n == 0 || n > 1048576)
            throw std::invalid_argument ("PERF_SINGLE_BATCH must be in 1-1048576");
        batch_t batch (size, static_cast<size_t> (n));
        const int seconds = parse_positive_env ("PERF_SINGLE_DURATION_SECONDS", 5);
        const single_socket_options_t options (receiver_type == ZLINK_SOCKET_SUB);

        ctx_guard_t ctx;
        require_single (ctx.valid (), "create context");
        apply_ctx_options (ctx.get ());
        socket_guard_t sender (ctx.get (), sender_type);
        socket_guard_t receiver (ctx.get (), receiver_type);
        require_single (sender.valid () && receiver.valid (), "create sockets");
        options.apply (sender.get (), options.rcvtimeo);
        options.apply (receiver.get (), options.sub_rcvtimeo);
        setup (sender.get (), receiver.get (), transport, lib + "_" + pattern);

        bool zero_hwm = true;
        for (const auto &role : {std::make_pair ("sender", sender.get ()),
                                 std::make_pair ("receiver", receiver.get ())}) {
            const auto sndhwm = single_socket_hwm (role.second, ZLINK_OPT_SNDHWM);
            const auto rcvhwm = single_socket_hwm (role.second, ZLINK_OPT_RCVHWM);
            std::cerr << "SOCKET_OPTIONS," << role.first << ',' << sndhwm << ','
                      << rcvhwm << ',' << batch.n << '\n';
            zero_hwm = zero_hwm && sndhwm == 0 && rcvhwm == 0;
        }
        if (!zero_hwm && !options.allow_manual_overrides)
            throw std::runtime_error ("expected SNDHWM=0 and RCVHWM=0 on both sockets");

        batch.measure (seconds, [&] (batch_t &window) {
            run_batch (sender.get (), receiver.get (), window, options);
        });
        const auto received = batch.latency.count ();
        if (received == 0)
            throw std::runtime_error ("no valid active samples");
        const auto latency = batch.latency.snapshot ();
        print_result (lib, pattern, transport, size,
                      static_cast<double> (received) / seconds,
                      latency.mean_ns, latency.p95_ns, latency.p99_ns);
        return 0;
    } catch (const std::exception &error) {
        print_failure_diagnostics (lib, pattern, transport, size, error.what ());
        return 1;
    }
}

} // namespace perf_single

#endif
