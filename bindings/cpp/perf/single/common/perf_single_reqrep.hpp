#ifndef PERF_CPP_SINGLE_REQREP_HPP
#define PERF_CPP_SINGLE_REQREP_HPP

#include "perf_single_router.hpp"

namespace perf::single
{

using reply_result_t = zlink::async_result_t<std::vector<zlink::message_t>>;

template <typename Requester, typename Request>
bool run_reqrep (measurement_t &measurement, const char *pattern, const std::string &transport,
                 const std::string &lib, Requester &requester, zlink::router_socket_t &replier,
                 Request make_request)
{
    zlink::poller_t completions;
    completions.add (requester, zlink::poll_event_flag_t::pollcompletion, 0);
    zlink::poller_t incoming;
    incoming.add (replier, zlink::poll_event_flag_t::pollin, 0);
    std::vector<reply_result_t> replies;
    replies.reserve (measurement.batch_size);
    zlink::received_t request;
    const auto timeout = batch_receive_timeout ();
    auto receive = [&replier] (zlink::received_t &message, zlink::recv_flags_t flags) {
        return replier.recv (message, flags);
    };

    return measurement.run (pattern, transport, lib, [&] {
        for (size_t i = 0; i < measurement.batch_size; ++i) {
            auto submission = with_payload (make_request (), measurement.make_payload (),
                                            measurement.multipart)
                                .async ();
            if (submission.result != ZLINK_SUBMIT_OK)
                throw std::runtime_error ("request submission " + std::to_string (i + 1)
                                          + " failed with submit result "
                                          + std::to_string (submission.result));
            replies.push_back (std::move (submission.reply));
        }

        for (size_t i = 0; i < measurement.batch_size; ++i) {
            receive_batch_message (request, receive, measurement, incoming, timeout);
            require (request.reply_token ().has_value (), "REQREP message has no reply token");

            auto &parts = request.parts ();
            if (parts.empty ())
                parts.emplace_back (0);
            auto reply = request.reply ().message (parts.front ());
            for (size_t part = 1; part < parts.size (); ++part)
                std::move (reply).message (parts[part]);
            std::move (reply).submit ();
            request.close ();
        }

        // Drive the public awaiters on this thread without a coroutine frame per batch.
        for (auto &result : replies) {
            auto reply = std::move (result).operator co_await ();
            while (!reply.await_ready ()) {
                if (!measurement.wait_for_batch_input (completions, timeout))
                    throw std::runtime_error ("reply completion timed out during batch finish");
            }
            auto parts = reply.await_resume ();
            measurement.record (parts, metric::now_ns ());
        }
        replies.clear ();
    });
}

} // namespace perf::single

#endif
