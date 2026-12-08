#ifndef PERF_CPP_SINGLE_REQREP_HPP
#define PERF_CPP_SINGLE_REQREP_HPP

#include "perf_single_router.hpp"

#include <coroutine>
#include <exception>

namespace perf::single
{

using reply_result_t = zlink::async_result_t<std::vector<zlink::message_t>>;

class reply_collector_t
{
  public:
    struct promise_type;
    using handle_t = std::coroutine_handle<promise_type>;

    struct promise_type
    {
        std::exception_ptr error;

        reply_collector_t get_return_object () { return reply_collector_t (handle_t::from_promise (*this)); }
        std::suspend_always initial_suspend () noexcept { return {}; }
        std::suspend_always final_suspend () noexcept { return {}; }
        void return_void () noexcept {}
        void unhandled_exception () noexcept { error = std::current_exception (); }
    };

    reply_collector_t (const reply_collector_t &) = delete;
    reply_collector_t &operator= (const reply_collector_t &) = delete;
    ~reply_collector_t () { handle.destroy (); }

    void collect (const measurement_t &measurement, zlink::poller_t &completions,
                  std::chrono::milliseconds timeout, bool &pending)
    {
        pending = true;
        handle.resume ();
        while (pending && !handle.done ()) {
            if (!measurement.wait_for_batch_input (completions, timeout))
                throw std::runtime_error ("reply completion timed out during batch finish");
        }
        if (handle.promise ().error)
            std::rethrow_exception (handle.promise ().error);
    }

  private:
    explicit reply_collector_t (handle_t coroutine) : handle (coroutine) {}

    handle_t handle;
};

inline reply_collector_t collect_replies (measurement_t &measurement,
                                          std::vector<reply_result_t> &replies, bool &pending,
                                          std::chrono::milliseconds timeout)
{
    for (;;) {
        for (auto &result : replies) {
            auto parts = co_await std::move (result);
            const auto received_at = metric::now_ns ();
            require (!measurement.batch_finish_expired (received_at, timeout),
                     "reply completion timed out during batch finish");
            measurement.record (parts, received_at);
        }
        // The caller starts the next batch after the poller's drain returns.
        pending = false;
        co_await std::suspend_always{};
    }
}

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
    const auto timeout = batch_receive_timeout ();
    bool replies_pending = false;
    auto collector = collect_replies (measurement, replies, replies_pending, timeout);
    zlink::received_t request;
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
            receive_batch_message (request, receive, measurement, incoming, timeout, i == 0);
            require (request.reply_token ().has_value (), "REQREP message has no reply token");

            auto &parts = request.parts ();
            auto reply = request.reply ().message (parts.front ());
            for (size_t part = 1; part < parts.size (); ++part)
                std::move (reply).message (parts[part]);
            std::move (reply).submit ();
            request.close ();
        }

        collector.collect (measurement, completions, timeout, replies_pending);
        replies.clear ();
    });
}

} // namespace perf::single

#endif
