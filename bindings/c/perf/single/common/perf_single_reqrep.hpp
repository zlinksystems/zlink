#ifndef PERF_SINGLE_REQREP_HPP
#define PERF_SINGLE_REQREP_HPP

#include "perf_single_one_way.hpp"

#include <memory>

namespace perf_single
{
// doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3 (#6743).
constexpr std::pair<size_t, size_t> SINGLE_REQREP_BATCH[] = {
    {64, SINGLE_BATCH_MAX}, {256, SINGLE_BATCH_MAX}, {1024, SINGLE_BATCH_MAX},
    {4096, 466}, {16384, 7}, {65536, 1}
};

// zlink_request requires a finite uint32_t timeout and 0 selects Core's
// default. Let the runner's case timeout expire before the request timer.
constexpr uint32_t REQUEST_CASE_TIMEOUT_MS = (std::numeric_limits<uint32_t>::max) ();

inline size_t reqrep_batch_size (size_t size)
{
    for (const auto &entry : SINGLE_REQREP_BATCH) {
        if (entry.first == size)
            return entry.second;
    }
    throw std::invalid_argument ("message size is absent from the REQREP batch table");
}

template <typename Submit>
inline void run_reqrep_batch (void *requester, void *replier, const zlink_routing_id_t &requester_id,
                              batch_t &batch, int finish_timeout, Submit submit)
{
    batch.send_all (submit);

    for (size_t i = 0; i < batch.n; ++i) {
        received_parts_t request;
        const zlink_routing_id_t *source = NULL;
        zlink_reply_token_t token = 0;
        receive_one (request, i == 0, replier, -1, [&] (zlink_recv_flags_t flags) {
            return zlink_router_recv (replier, &source, &token, request.data (),
                                      request.capacity (), &request.count, flags);
        });
        if (!routing_id_matches (source, requester_id) || token == 0)
            throw std::runtime_error ("invalid ROUTER request");

        // Echo malformed payloads too so their completions can be drained
        // and excluded by the same measurement checks.
        require_single_submit (zlink_reply (replier, source, token, request.data (), request.count),
                               "reply to batch request");
    }

    for (size_t i = 0; i < batch.n; ++i) {
        zlink_completion_t completion = {};
        completion.struct_size = sizeof (completion);
        const auto close = [] (zlink_completion_t *value) { zlink_completion_close (value); };
        std::unique_ptr<zlink_completion_t, decltype (close)> guard (&completion, close);
        const auto pull = [&] (zlink_recv_flags_t flags) {
            return zlink_completion_recv (requester, &completion, flags);
        };
        auto result = pull (i == 0 ? ZLINK_RECV_FLAGS_NONE : ZLINK_RECV_FLAGS_DONTWAIT);
        // A blocking completion pull advances the requester's socket on
        // this thread when the completion queue is momentarily empty.
        if (i != 0 && result == ZLINK_RECV_NO_DATA) {
            result = batch.finishing ()
                       ? receive_batch_finish (requester, finish_timeout, pull)
                       : pull (ZLINK_RECV_FLAGS_NONE);
        }
        require_single (result == ZLINK_RECV_OK, "pull batch completion");
        const uint64_t received_at = metric::now_ns ();
        if (completion.kind != ZLINK_COMPLETION_REQUEST || completion.completion_id == 0
            || completion.request_result != ZLINK_REQUEST_OK)
            throw std::runtime_error ("invalid request completion, result="
                                      + std::to_string (completion.request_result));
        batch.record (completion.reply_parts, completion.reply_part_count, received_at);
    }
}
} // namespace perf_single

#endif
