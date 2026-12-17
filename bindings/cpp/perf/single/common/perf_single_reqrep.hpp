#ifndef PERF_CPP_SINGLE_REQREP_HPP
#define PERF_CPP_SINGLE_REQREP_HPP

#include "perf_single_router.hpp"

#include <coroutine>
#include <exception>
#include <utility>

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
    reply_collector_t (reply_collector_t &&other) noexcept :
        handle (std::exchange (other.handle, {}))
    {
    }

    ~reply_collector_t ()
    {
        if (handle)
            handle.destroy ();
    }

    void start () { handle.resume (); }

    void check () const
    {
        if (handle.promise ().error)
            std::rethrow_exception (handle.promise ().error);
    }

  private:
    explicit reply_collector_t (handle_t coroutine) : handle (coroutine) {}

    handle_t handle;
};

// Each slot registers a continuation before the first poll. The public
// poller then records each result in completion order on this thread.
inline reply_collector_t collect_reply (measurement_t &measurement,
                                        std::vector<reply_result_t> &replies,
                                        size_t slot, size_t &pending)
{
    for (;;) {
        try {
            auto parts = co_await std::move (replies[slot]);
            measurement.record (parts, metric::now_ns ());
        }
        catch (...) {
            --pending;
            throw;
        }
        --pending;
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
    std::vector<reply_result_t> replies;
    replies.reserve (measurement.batch_size);
    const auto timeout = batch_receive_timeout ();
    size_t pending = 0;
    std::vector<reply_collector_t> collectors;
    collectors.reserve (measurement.batch_size);
    for (size_t i = 0; i < measurement.batch_size; ++i)
        collectors.push_back (collect_reply (measurement, replies, i, pending));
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
            receive_batch_message (request, receive, measurement, replier, timeout, i == 0);
            require (request.reply_token ().has_value (), "REQREP message has no reply token");

            require (request.routing_id () == sender_id, "invalid ROUTER request source");
            auto &parts = request.parts ();
            auto reply = request.reply ().message (parts.front ());
            for (size_t part = 1; part < parts.size (); ++part)
                std::move (reply).message (parts[part]);
            std::move (reply).submit ();
            request.close ();
        }

        pending = replies.size ();
        for (auto &collector : collectors)
            collector.start ();
        while (pending) {
            zlink::poll_event_t event;
            const auto wait = measurement.remaining_wait (timeout);
            completions.wait (&event, 1, wait);
            if (pending && wait == 0ms)
                throw std::runtime_error ("reply completion timed out during batch finish");
        }
        for (const auto &collector : collectors)
            collector.check ();
        replies.clear ();
    });
}

} // namespace perf::single

#endif
