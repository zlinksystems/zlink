#ifndef PERF_MULTI_METRIC_HEADER_HPP
#define PERF_MULTI_METRIC_HEADER_HPP

#include <chrono>
#include <cstddef>
#include <cstring>
#include <stdint.h>

namespace perf_metric
{

static const uint32_t k_magic = 0x5A4C4E4BU;

enum phase_t : uint8_t
{
    phase_warmup = 0,
    phase_active = 1,
    phase_cooldown = 2,
    phase_latency = 3,
    phase_drain_fence = 4
};

struct header_t
{
    uint32_t magic;
    uint32_t run_id;
    uint8_t phase;
    uint32_t msg_size;
    uint64_t seq;
    int64_t sent_ts_ns;
};

inline size_t header_size ()
{
    return 29U;
}

inline uint32_t load_u32_le (const unsigned char *src)
{
    return static_cast<uint32_t> (src[0]) | (static_cast<uint32_t> (src[1]) << 8)
           | (static_cast<uint32_t> (src[2]) << 16) | (static_cast<uint32_t> (src[3]) << 24);
}

inline uint64_t load_u64_le (const unsigned char *src)
{
    uint64_t value = 0;
    for (size_t i = 0; i < 8; ++i)
        value |= static_cast<uint64_t> (src[i]) << (i * 8);
    return value;
}

inline void store_u32_le (unsigned char *dst, uint32_t value)
{
    dst[0] = static_cast<unsigned char> (value & 0xFFU);
    dst[1] = static_cast<unsigned char> ((value >> 8) & 0xFFU);
    dst[2] = static_cast<unsigned char> ((value >> 16) & 0xFFU);
    dst[3] = static_cast<unsigned char> ((value >> 24) & 0xFFU);
}

inline void store_u64_le (unsigned char *dst, uint64_t value)
{
    for (size_t i = 0; i < 8; ++i)
        dst[i] = static_cast<unsigned char> ((value >> (i * 8)) & 0xFFU);
}

inline int64_t now_ns ()
{
    // PERF_POLICY.md 1.1: every runner reads elapsed time, deadlines, timeouts
    // and the metric header `sent_ts_ns` from a monotonic clock. On this host
    // `steady_clock` is `CLOCK_MONOTONIC`, whose epoch is boot time and is
    // therefore shared by every perf process on the host, so a client stamp can
    // be compared against a server clock. This mirrors the C reference
    // (`bindings/c/perf/multi/common/perf_multi_metric_header.hpp` now_ns).
    return static_cast<int64_t> (std::chrono::duration_cast<std::chrono::nanoseconds> (
                                   std::chrono::steady_clock::now ().time_since_epoch ())
                                   .count ());
}

inline double elapsed_latency_ns (int64_t now_ns, int64_t sent_ts_ns)
{
    if (sent_ts_ns <= 0)
        return 0.0;
    return now_ns >= sent_ts_ns ? static_cast<double> (now_ns - sent_ts_ns) : 0.0;
}

inline void init_header (
  header_t *out, uint32_t run_id, phase_t phase, size_t msg_size, uint64_t seq, int64_t sent_ts_ns)
{
    if (!out)
        return;

    out->magic = k_magic;
    out->run_id = run_id;
    out->phase = static_cast<uint8_t> (phase);
    out->msg_size = static_cast<uint32_t> (msg_size);
    out->seq = seq;
    out->sent_ts_ns = sent_ts_ns;
}

inline bool encode_header (void *dst, size_t dst_size, const header_t &h)
{
    if (!dst || dst_size < header_size ())
        return false;

    unsigned char *p = static_cast<unsigned char *> (dst);
    store_u32_le (p + 0, h.magic);
    store_u32_le (p + 4, h.run_id);
    p[8] = h.phase;
    store_u32_le (p + 9, h.msg_size);
    store_u64_le (p + 13, h.seq);
    store_u64_le (p + 21, static_cast<uint64_t> (h.sent_ts_ns));
    return true;
}

inline bool decode_header (const void *src, size_t src_size, header_t *out)
{
    if (!src || src_size < header_size () || !out)
        return false;

    const unsigned char *p = static_cast<const unsigned char *> (src);
    out->magic = load_u32_le (p + 0);
    out->run_id = load_u32_le (p + 4);
    out->phase = p[8];
    out->msg_size = load_u32_le (p + 9);
    out->seq = load_u64_le (p + 13);
    out->sent_ts_ns = static_cast<int64_t> (load_u64_le (p + 21));
    return true;
}

inline bool stamp_payload (void *payload,
                           size_t payload_size,
                           uint32_t run_id,
                           phase_t phase,
                           size_t msg_size,
                           uint64_t seq,
                           int64_t sent_ts_ns)
{
    if (!payload || payload_size < header_size ())
        return false;

    header_t h;
    init_header (&h, run_id, phase, msg_size, seq, sent_ts_ns);
    return encode_header (payload, payload_size, h);
}

inline bool decode_payload_header (const void *payload, size_t payload_size, header_t *out)
{
    if (!decode_header (payload, payload_size, out))
        return false;
    return out->magic == k_magic;
}

inline bool is_expected (const header_t &h, uint32_t run_id, phase_t phase, size_t msg_size)
{
    return h.magic == k_magic && h.run_id == run_id && h.phase == static_cast<uint8_t> (phase)
           && h.msg_size == static_cast<uint32_t> (msg_size);
}

} // namespace perf_metric

#endif
