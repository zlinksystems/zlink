#ifndef PERF_CPP_SINGLE_REQREP_HPP
#define PERF_CPP_SINGLE_REQREP_HPP

#include "perf_single_router.hpp"

namespace perf::single
{

using reply_result_t = zlink::async_result_t<std::vector<zlink::message_t>>;

inline perf::async_task_t<void> complete_replies (std::vector<reply_result_t> &replies,
                                                 measurement_t &measurement)
{
    for (auto &result : replies) {
        auto parts = co_await std::move (result);
        measurement.record (parts, metric::now_ns ());
    }
}

template <typename Requester, typename Request>
bool run_reqrep (measurement_t &measurement, const char *pattern, const std::string &transport,
                 const std::string &lib, Requester &requester, zlink::router_socket_t &replier,
                 Request make_request)
{
    // The public poller owns the requester's completions. Awaiters resume inline
    // when this same thread drains completion events in poller.wait().
    zlink::poller_t poller;
    poller.add (requester, zlink::poll_event_flag_t::pollcompletion, 0);
    std::vector<reply_result_t> replies;
    replies.reserve (measurement.batch_size);
    zlink::received_t request;
    auto receive = receive_from (replier, &zlink::router_socket_t::recv);
    const std::chrono::milliseconds request_timeout (receive_timeout_ms ());

    return measurement.run (pattern, transport, lib, [&] {
        for (size_t i = 0; i < measurement.batch_size; ++i) {
            auto submission = with_payload (make_request (), measurement.make_payload (),
                                            measurement.multipart)
                                .timeout (request_timeout)
                                .async ();
            if (submission.result != ZLINK_SUBMIT_OK)
                throw std::runtime_error ("request submission " + std::to_string (i + 1)
                                          + " failed with submit result "
                                          + std::to_string (submission.result));
            replies.push_back (std::move (submission.reply));
        }

        for (size_t i = 0; i < measurement.batch_size;) {
            receive_batch_message (request, receive, i == 0);
            if (!request.reply_token ()) {
                request.close ();
                continue;
            }

            // Preserve the application parts so completion can retire the request
            // and apply the same metric validation as one-way receives.
            auto &parts = request.parts ();
            if (parts.empty ())
                parts.emplace_back (0);
            auto reply = request.reply ().message (parts.front ());
            for (size_t part = 1; part < parts.size (); ++part)
                std::move (reply).message (parts[part]);
            std::move (reply).submit ();
            request.close ();
            ++i;
        }

        auto completions = complete_replies (replies, measurement);
        while (!completions.done ()) {
            zlink::poll_event_t event;
            (void) poller.wait (&event, 1, -1ms);
        }
        completions.get ();
        replies.clear ();
    });
}

} // namespace perf::single

#endif
