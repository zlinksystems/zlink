/* SPDX-License-Identifier: Elastic-2.0 */
#include "stream_connect_token_fixture.hpp"

namespace zlink::framework::test::stream_connect_tokens
{
namespace
{

enum class terminal_t
{
    rejected,
    exception,
    cancellation,
    bind_failure,
    disconnected
};

void test_release (fixture_t &fixture, terminal_t terminal, std::string_view description)
{
    const auto token = issue ();
    const auto actor = fixture.actor ();
    auto stream = fixture.open ();
    auto retry = fixture.open ();
    task_completion_source_t<void> pending;
    task_completion_source_t<void> reserved;
    auto admission_lease = terminal == terminal_t::rejected ? std::make_shared<int> (1) : nullptr;
    const std::weak_ptr<int> admission = admission_lease;
    session_t session;
    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        require (active.connect_tokens ().try_verify (token, client_id).has_value (),
                 "first session reserved token");
        if (terminal == terminal_t::bind_failure) {
            fixture.gateway.on_bound_session ([] (const actor_ref_t &) {
                return result_t<void>::failure (framework_error_kind_t::unavailable,
                                                "Test bind failure");
            });
            co_await active.actors ().bind (actor).async ();
        }
        if (terminal == terminal_t::exception) {
            co_await active.actors ().bind (actor).async ();
            throw std::runtime_error ("Test handler failure after bind");
        }
        if (terminal == terminal_t::rejected) {
            co_await active.reply_packet (message_t::from (std::string ("denied"))).async ();
            require (admission.expired (),
                     "reply released admission before authentication completed");
        }
        if (terminal == terminal_t::rejected || terminal == terminal_t::cancellation
            || terminal == terminal_t::disconnected) {
            reserved.complete (result_t<void>::success ());
            co_await pending.task ();
        }
    };

    session_t next;
    bool accepted = false;
    next.handle = [&] (stream_t &active, const session_message_context_t &,
                       const message_t &) -> task_t<void> {
        accepted = active.connect_tokens ().try_verify (token, client_id).has_value ();
        co_return;
    };

    auto attempt = fixture.dispatch (stream, session, true, std::move (admission_lease));
    if (terminal == terminal_t::rejected || terminal == terminal_t::disconnected
        || terminal == terminal_t::cancellation) {
        const auto entered = reserved.task ().result_for (3s);
        if (!entered || !*entered) {
            pending.complete (result_t<void>::success ());
            require (false, "handler did not reserve the token");
        }
        fixture.dispatch (retry, next).result ().value ();
        if (terminal == terminal_t::disconnected) {
            const bool excluded = !accepted;
            stream.close ().result ().value ();
            fixture.dispatch (retry, next).result ().value ();
            pending.complete (result_t<void>::success ());
            attempt.result ().value ();
            require (excluded, "concurrent pending reservation rejected");
            require (accepted, description);
            return;
        }
        if (terminal == terminal_t::cancellation) {
            pending.complete (detail::result_access_t::failure<void> (
              detail::make_cancellation_exception ("Test handler cancellation")));
        } else {
            pending.complete (result_t<void>::success ());
        }
        require (!accepted, "concurrent pending reservation rejected");
    }
    const auto result = std::move (attempt).result ();
    fixture.gateway.on_bound_session ({});
    require (static_cast<bool> (result) == (terminal == terminal_t::rejected),
             "authentication handler terminal result observed");
    require (!fixture.unreliable_written (stream),
             "unreliable send dropped after authentication failed");
    fixture.dispatch (retry, next).result ().value ();
    require (accepted, description);
}

} // namespace

void completion ()
{
    fixture_t fixture;
    const auto token = issue ();
    const auto actor = fixture.actor ();
    auto stream = fixture.open ();
    auto retry = fixture.open ();
    session_t session;
    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        for (const auto reuse : {false, true}) {
            try {
                auto bind =
                  reuse ? active.actors ().bind_or_get (actor) : active.actors ().bind (actor);
                co_await bind.async ();
            }
            catch (const framework_exception_t &error) {
                require (error.kind () == framework_error_kind_t::invalid_operation
                           && std::string_view (error.what ()) == "Authentication failed.",
                         reuse ? "bind_or_get rejected before verification"
                               : "bind rejected before verification");
                continue;
            }
            require (false, "bind succeeded without a reservation");
        }
        require (active.connect_tokens ().try_verify (token, client_id).has_value (),
                 "verified before binding Actor");
        co_await active.actors ().bind_or_get (actor).async ();
    };

    require (!fixture.unreliable_written (stream), "unreliable send dropped before bind");
    fixture.dispatch (stream, session).result ().value ();
    require (fixture.unreliable_written (stream), "unreliable send written after bind");
    fixture.gateway.unbind_session_stream (std::string (actor.actor_id ().value ()),
                                           stream.session_id ());
    require (fixture.unreliable_written (stream),
             "unbind keeps the connection authenticated for unreliable sends");
    session.handle = [&] (stream_t &active, const session_message_context_t &,
                          const message_t &) -> task_t<void> {
        require (!active.connect_tokens ().try_verify (token, client_id),
                 "reused token rejected after handler and bind success");
        co_return;
    };
    fixture.dispatch (retry, session).result ().value ();

    test_release (fixture, terminal_t::rejected, "handler rejection released reservation");
    test_release (fixture, terminal_t::exception,
                  "handler exception after bind released reservation");
    test_release (fixture, terminal_t::cancellation, "handler cancellation released reservation");
    test_release (fixture, terminal_t::bind_failure, "bind failure released reservation");
    test_release (fixture, terminal_t::disconnected,
                  "disconnect released reservation before handler completed");
}

} // namespace zlink::framework::test::stream_connect_tokens
