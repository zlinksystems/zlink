/* SPDX-License-Identifier: Elastic-2.0 */

#include "../utils/available_processor_count.hpp"
#include "runtime/dispatch/process_executor.hpp"

#include "stream_runtime.hpp"
#include "stream_header_codec.hpp"

#include <zlink/framework/contracts/configuration/zlink_builder.hpp>
#include <zlink/detail/stream_packet_name.hpp>

#include "runtime/channels/channel_runtime.hpp"
#include "runtime/diagnostics/flow_context.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/diagnostics/diagnostic_stderr.hpp"
#include "runtime/diagnostics/diagnostic_event_sink.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/messaging/application_failure.hpp"
#include "runtime/diagnostics/message_flow_tracer.hpp"
#include "runtime/dispatch/offload_executor.hpp"
#include "runtime/streams/connect_token_verification.hpp"
#include "runtime/transport/endpoint_notation.hpp"
#include "runtime/streams/session_serial_executor.hpp"
#include "runtime/streams/admission_queue_messages.hpp"

#include <nlohmann/json.hpp>
#include <algorithm>
#include <cassert>
#include <cstring>
#include <span>
#include <chrono>
#include <cstddef>
#include <limits>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <utility>

namespace zlink::framework
{

using detail::stream_header_flags_t;
using detail::stream_header_t;
using detail::stream_message_kind_t;
using detail::stream_metadata_t;

namespace detail
{

/* The stream error payload uses the canonical framework wire error name. */
const char *stream_error_code (framework_error_kind_t kind)
{
    switch (kind) {
        case framework_error_kind_t::not_found:
            return "not_found";
        case framework_error_kind_t::already_exists:
            return "already_exists";
        case framework_error_kind_t::type_mismatch:
            return "type_mismatch";
        case framework_error_kind_t::not_configured:
            return "not_configured";
        case framework_error_kind_t::rejected:
            return "rejected";
        case framework_error_kind_t::unavailable:
            return "unavailable";
        case framework_error_kind_t::deadline_exceeded:
            return "deadline_exceeded";
        case framework_error_kind_t::shutting_down:
            return "shutting_down";
        case framework_error_kind_t::protocol_error:
            return "protocol_error";
        case framework_error_kind_t::invalid_operation:
            return "invalid_operation";
        case framework_error_kind_t::data_lost:
            return "data_lost";
        case framework_error_kind_t::internal_failure:
            return "internal_failure";
    }
    return "internal_failure";
}

zlink::message_t stream_error_payload (std::string code, std::string message)
{
    return zlink::message_t::from (
      nlohmann::json{{"code", std::move (code)}, {"message", std::move (message)}}.dump ());
}

zlink::message_t stream_error_payload (const result_t<void> &error)
{
    const auto *failure = error.error ();
    if (!failure)
        return stream_error_payload (
          stream_error_code (framework_error_kind_t::internal_failure),
          std::string (runtime::messaging::remote_application_failure_message));
    return stream_error_payload (
      stream_error_code (failure->kind ()),
      std::string (runtime::messaging::remote_failure_message (*failure)));
}

std::string_view stream_content_type (stream_codec_t codec) noexcept
{
    switch (codec) {
        case stream_codec_t::json:
            return "application/json";
        case stream_codec_t::message_pack:
            return "application/x-msgpack";
        case stream_codec_t::protobuf:
            return "application/x-protobuf";
        case stream_codec_t::raw:
            return "application/octet-stream";
    }
    return "application/octet-stream";
}

stream_reply_submission_t::stream_reply_submission_t (std::shared_ptr<void> admission_lease,
                                                      std::stop_token closed)
{
    auto completion = terminal ();
    detail::observe_task_terminal (
      completion,
      [lease = std::move (admission_lease)] (const result_t<void> &) mutable { lease.reset (); });
    _cancel.emplace (closed, cancel_t{this});
}

stream_reply_submission_t::relay_guard_t &
stream_reply_submission_t::relay_guard_t::operator= (relay_guard_t &&other) noexcept
{
    if (this != &other) {
        if (_owner)
            _owner->end_relay ();
        _owner = std::move (other._owner);
    }
    return *this;
}

stream_reply_submission_t::relay_guard_t::~relay_guard_t ()
{
    if (_owner)
        _owner->end_relay ();
}

namespace
{

void claim_pending_reply_delivery (const std::shared_ptr<std::atomic_int> &admission_state,
                                   const std::shared_ptr<std::function<void ()>> &admission_deliver)
{
    if (!admission_state)
        return;
    const int previous = admission_state->exchange (4, std::memory_order_acq_rel);
    if ((previous == 0 || previous == 1 || previous == 2) && admission_deliver
        && *admission_deliver)
        (*admission_deliver) ();
}

} // namespace

void stream_reply_submission_t::complete ()
{
    std::shared_ptr<void> reply_slot;
    std::shared_ptr<std::atomic_int> prior_admission_state;
    std::shared_ptr<std::function<void ()>> prior_admission_deliver;
    {
        std::lock_guard lock (_relay_mutex);
        _terminal_completed = true;
        _pending_reply = nullptr;
        prior_admission_state = std::move (_reply_admission_state);
        prior_admission_deliver = std::move (_reply_admission_deliver);
        reply_slot = std::move (_reply_slot);
    }
    claim_pending_reply_delivery (prior_admission_state, prior_admission_deliver);
    _terminal.complete (result_t<void>::success ());
    reply_slot.reset ();
}

void stream_reply_submission_t::reply_reservation (reply_reservation_t reservation)
{
    std::lock_guard lock (_relay_mutex);
    if (!_terminal_completed)
        _reply_reservation = std::move (reservation);
}

stream_reply_submission_t::relay_guard_t stream_reply_submission_t::begin_relay ()
{
    std::shared_ptr<void> prior_slot;
    std::shared_ptr<std::atomic_int> prior_admission_state;
    std::shared_ptr<std::function<void ()>> prior_admission_deliver;
    {
        std::lock_guard lock (_relay_mutex);
        if (_terminal_completed)
            return {};
        ++_in_flight_relays;
        _pending_reply = nullptr;
        prior_slot = std::move (_reply_slot);
        prior_admission_state = std::move (_reply_admission_state);
        prior_admission_deliver = std::move (_reply_admission_deliver);
    }
    claim_pending_reply_delivery (prior_admission_state, prior_admission_deliver);
    prior_slot.reset ();
    return relay_guard_t (shared_from_this ());
}

bool stream_reply_submission_t::reserve_reply (std::function<void ()> on_admission)
{
    auto admission_state = std::make_shared<std::atomic_int> (0);
    auto deliver = std::make_shared<std::function<void ()>> (std::move (on_admission));
    const auto admitted = [admission_state, deliver] {
        int state = 0;
        if (admission_state->compare_exchange_strong (state, 1, std::memory_order_acq_rel))
            return;
        state = 2;
        if (admission_state->compare_exchange_strong (state, 3, std::memory_order_acq_rel)
            && *deliver)
            (*deliver) ();
    };
    reply_reservation_t reserve;
    {
        std::lock_guard lock (_relay_mutex);
        if (_terminal_completed || _in_flight_relays != 1 || _pending_reply || _reply_slot
            || !_reply_reservation)
            return false;
        reserve = _reply_reservation;
        _pending_reply = admission_state.get ();
    }
    std::shared_ptr<void> reply_slot;
    try {
        reply_slot = reserve (admitted);
    }
    catch (...) {
        std::lock_guard lock (_relay_mutex);
        if (_pending_reply == admission_state.get ())
            _pending_reply = nullptr;
        throw;
    }
    {
        std::lock_guard lock (_relay_mutex);
        if (_pending_reply != admission_state.get () || !reply_slot) {
            admission_state->store (4, std::memory_order_release);
            if (_pending_reply == admission_state.get ())
                _pending_reply = nullptr;
            return false;
        }
        _reply_slot = std::move (reply_slot);
        _reply_admission_state = admission_state;
        _reply_admission_deliver = deliver;
        _pending_reply = nullptr;
    }
    int state = 0;
    if (admission_state->compare_exchange_strong (state, 2, std::memory_order_acq_rel))
        return true;
    state = 1;
    if (admission_state->compare_exchange_strong (state, 3, std::memory_order_acq_rel) && *deliver)
        (*deliver) ();
    return true;
}

void stream_reply_submission_t::end_relay () noexcept
{
    std::lock_guard lock (_relay_mutex);
    if (_in_flight_relays != 0)
        --_in_flight_relays;
}

stream_codec_t stream_codec_from_content_type (std::string_view content_type) noexcept
{
    if (content_type == "application/json")
        return stream_codec_t::json;
    if (content_type == "application/x-msgpack")
        return stream_codec_t::message_pack;
    if (content_type == "application/x-protobuf")
        return stream_codec_t::protobuf;
    return stream_codec_t::raw;
}

std::mutex &stream_dispatch_executor_mutex ()
{
    static std::mutex mutex;
    return mutex;
}

std::shared_ptr<runtime::offload_executor_t> &stream_dispatch_executor_ref ()
{
    static runtime::process_executor_t<std::shared_ptr<runtime::offload_executor_t>> executor;
    return executor.get ();
}

std::size_t &stream_dispatch_executor_host_owners ()
{
    static std::size_t owners = 0;
    return owners;
}

std::shared_ptr<runtime::offload_executor_t> stream_dispatch_executor ()
{
    std::lock_guard lock (stream_dispatch_executor_mutex ());
    return stream_dispatch_executor_ref ();
}

void ensure_stream_dispatch_executor_locked ()
{
    if (!stream_dispatch_executor_ref ()) {
        stream_dispatch_executor_ref () = std::make_shared<runtime::offload_executor_t> (
          0, ::zlink::framework::runtime::default_channel_handler_worker_count (),
          ::zlink::framework::runtime::default_worker_idle_timeout, "zlink-stream-ex",
          ::zlink::framework::runtime::default_channel_handler_worker_count (),
          ::zlink::framework::runtime::default_application_worker_budget ());
    }
}

class stream_write_call_state_t
{
  public:
    explicit stream_write_call_state_t (result_t<void> result) : _immediate (std::move (result)) {}

    stream_write_call_state_t (
      stream_header_t header,
      zlink::message_t payload,
      std::shared_ptr<const stream_compression_codec_t> compression_codec,
      std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)> submit) :
        _header (std::move (header)),
        _payload (std::move (payload)),
        _submit (std::move (submit)),
        _compression_codec (std::move (compression_codec))
    {
    }

    void metadata (std::string key, std::string value)
    {
        _metadata[std::move (key)] = std::move (value);
    }

    void packet_name (std::string packet_name) { _packet_name = std::move (packet_name); }

    void compress () { _compressed = true; }

    void unreliable (std::uint8_t channel)
    {
        if (_header)
            _header->unreliable = stream_unreliable_t{channel, no_actor_binding_generation};
    }

    void reply_submission (std::shared_ptr<stream_reply_submission_t> submission)
    {
        _reply_submission = std::move (submission);
    }

    result_t<void> claim_submit ()
    {
        if (!_submission.try_claim ()) {
            return result_t<void>::failure (framework_error_kind_t::invalid_operation,
                                            "STREAM write call has already been submitted");
        }
        if (_reply_submission && !_reply_submission->try_claim ()) {
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "STREAM reply token has already been consumed");
        }
        return result_t<void>::success ();
    }

    task_t<void> submit_now ()
    try {
        if (_immediate) {
            if (!*_immediate) {
                throw framework_exception_t (detail::failure_kind (*_immediate),
                                             _immediate->error () ? _immediate->error ()->what ()
                                                                  : "STREAM write failed");
            }
            if (_reply_submission)
                _reply_submission->complete ();
            return task_t<void> (result_t<void>::success ());
        }
        if (!_submit || !_header || !_payload) {
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "STREAM write call is not bound to a stream");
        }

        if (_compressed && _header->unreliable)
            throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                         "STREAM unreliable sends cannot request compression");

        auto metadata = _header->metadata ().values ();
        for (const auto &[key, value] : _metadata) {
            metadata[key] = value;
        }
        auto flags = _header->flags ();
        auto payload = *_payload;
        if (_compressed) {
            if (!_compression_codec) {
                throw framework_exception_t (framework_error_kind_t::internal_failure,
                                             "STREAM compression codec is not configured");
            }
            try {
                payload = _compression_codec->compress (payload);
            }
            catch (const framework_exception_t &) {
                throw;
            }
            catch (const std::exception &error) {
                throw detail::with_cause (
                  framework_exception_t (framework_error_kind_t::internal_failure, error.what ()));
            }
            flags = flags | stream_header_flags_t::payload_compressed;
        }
        const auto packet_name =
          _packet_name ? std::string_view (*_packet_name) : _header->packet_name ();
        if (_packet_name
            && _packet_name->starts_with (zlink::detail::stream_wire::reserved_packet_name_prefix))
            throw framework_exception_t (framework_error_kind_t::protocol_error,
                                         "STREAM packet name is reserved");
        auto header =
          stream_header_t (_header->kind (), _header->codec (), flags, _header->request_seq (),
                           std::string (packet_name), stream_metadata_t (std::move (metadata)));
        if (auto correlation = _header->correlation_id ()) {
            header.with_correlation_id (std::string (*correlation));
        }
        if (auto actor_slot = _header->actor_slot ()) {
            header.with_actor_slot (*actor_slot);
        }
        header.unreliable = _header->unreliable;
        auto submitted = _submit (header, payload);
        if (_reply_submission && !_reply_submission->admission_limited ()) {
            const auto reply_submission = _reply_submission;
            detail::observe_task_completion (
              submitted,
              [reply_submission] (const result_t<void> &) { reply_submission->complete (); });
        }
        return submitted;
    }
    catch (...) {
        if (_reply_submission && !_reply_submission->admission_limited ())
            _reply_submission->complete ();
        return task_t<void> (current_exception_result<void> ());
    }

  private:
    std::optional<result_t<void>> _immediate;
    std::optional<stream_header_t> _header;
    std::optional<zlink::message_t> _payload;
    std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)> _submit;
    std::shared_ptr<const stream_compression_codec_t> _compression_codec;
    std::map<std::string, std::string> _metadata;
    std::optional<std::string> _packet_name;
    bool _compressed = false;
    submit_once_t _submission;
    std::shared_ptr<stream_reply_submission_t> _reply_submission;
};

class stream_session_dispatcher_t
{
  public:
    using dispatch_callback_t = std::function<task_t<void> ()>;

    enum class work_kind_t
    {
        application,
        control,
        infrastructure,
        final
    };

    explicit stream_session_dispatcher_t (stream_state_t &state) : _stream (state) {}

    result_t<void> dispatch_application (dispatch_callback_t callback) const
    {
        return dispatch (work_kind_t::application, std::move (callback));
    }

    result_t<void> dispatch_infrastructure (dispatch_callback_t callback) const
    {
        return dispatch (work_kind_t::infrastructure, std::move (callback));
    }

    result_t<void> dispatch_final (dispatch_callback_t callback) const
    {
        return dispatch (work_kind_t::final, std::move (callback));
    }

    result_t<void>
    dispatch_application_async (dispatch_callback_t callback,
                                stream_runtime_t::async_dispatch_completion_t completion,
                                stream_runtime_t::async_dispatch_started_t started,
                                stream_runtime_t::async_dispatch_cancel_t cancelled) const
    {
        return dispatch_async (work_kind_t::application, std::move (callback),
                               std::move (completion), std::move (started), std::move (cancelled));
    }

    result_t<void>
    dispatch_control_async (dispatch_callback_t callback,
                            stream_runtime_t::async_dispatch_completion_t completion) const
    {
        return dispatch_async (work_kind_t::control, std::move (callback), std::move (completion),
                               {}, {});
    }

    result_t<void>
    dispatch_infrastructure_async (dispatch_callback_t callback,
                                   stream_runtime_t::async_dispatch_completion_t completion) const
    {
        return dispatch_async (work_kind_t::infrastructure, std::move (callback),
                               std::move (completion), {}, {});
    }

    result_t<void>
    dispatch_final_async (dispatch_callback_t callback,
                          stream_runtime_t::async_dispatch_completion_t completion) const
    {
        return dispatch_async (work_kind_t::final, std::move (callback), std::move (completion), {},
                               {});
    }

    result_t<void> dispatch (work_kind_t kind, dispatch_callback_t callback) const
    {
        task_completion_source_t<void> completion;
        auto task = completion.task ();
        auto shared_completion =
          std::make_shared<task_completion_source_t<void>> (std::move (completion));
        const auto submitted =
          dispatch_async (kind, std::move (callback),
                          [shared_completion] (const result_t<void> &result) mutable {
                              shared_completion->complete (result);
                          },
                          {}, {});
        if (!submitted)
            return submitted;
        /* dispatch_async only holds dispatch_mutex while obtaining/creating
         * the per-session serial executor. Waiting here therefore cannot block a
         * callback that re-enters session state through that mutex. */
        return detail::task_result_access_t::read (task);
    }

    result_t<void> dispatch_async (work_kind_t kind,
                                   dispatch_callback_t callback,
                                   stream_runtime_t::async_dispatch_completion_t completion,
                                   stream_runtime_t::async_dispatch_started_t started,
                                   stream_runtime_t::async_dispatch_cancel_t cancelled) const
    {
        auto worker_executor = stream_dispatch_executor ();
        if (!worker_executor) {
            return detail::boundary_failure<void> (detail::boundary_error_t::shutdown,
                                                   "stream dispatch executor is not running");
        }
        std::shared_ptr<runtime::session_serial_executor_t> session_executor;
        {
            const std::lock_guard<std::mutex> dispatch_lock (_stream.dispatch_mutex);
            if (!_stream.session_serial_executor) {
                _stream.session_serial_executor =
                  std::make_shared<runtime::session_serial_executor_t> (
                    std::move (worker_executor), _stream.shutdown_cancellation);
            }
            session_executor = _stream.session_serial_executor;
        }
        // The gate delivers the terminal for discarded work. The started
        // turn delivers its terminal after the callback task settles.
        runtime::session_serial_executor_t::discard_t discarded;
        if (_stream.shutdown_cancellation.stop_possible ())
            discarded = completion;
        auto work = [session_executor, callback = std::move (callback),
                     completion = std::move (completion),
                     started = std::move (started)] (auto complete) mutable {
            struct callback_completion_t
            {
                dispatch_callback_t callback;
                std::shared_ptr<runtime::session_serial_executor_t> session_executor;
                decltype (complete) complete_turn;
                stream_runtime_t::async_dispatch_completion_t completion;

                void operator() (const result_t<void> &result)
                {
                    // The terminal owns callback captures until the task settles.
                    // Release them before publishing completion or allowing drain.
                    callback = {};
                    complete_turn ([session_executor = std::move (session_executor),
                                    completion = std::move (completion), result] () mutable {
                        if (completion) {
                            completion (result);
                        }
                    });
                }
            };
            callback_completion_t finish{std::move (callback), session_executor,
                                         std::move (complete), std::move (completion)};
            try {
                if (started) {
                    started ();
                }
                auto callback_task = finish.callback ();
                detail::observe_task_completion (callback_task, std::move (finish));
            }
            catch (const framework_exception_t &) {
                finish (detail::result_access_t::failure<void> (std::current_exception ()));
            }
            catch (...) {
                finish (detail::result_access_t::failure<void> (
                  runtime::messaging::application_failure_from_current_exception ()));
            }
        };
        bool posted = false;
        switch (kind) {
            case work_kind_t::application:
                posted = session_executor->execute_application (
                  std::move (work), std::move (cancelled), std::move (discarded));
                break;
            case work_kind_t::control:
                posted = session_executor->execute_control (std::move (work), std::move (cancelled),
                                                            std::move (discarded));
                break;
            case work_kind_t::infrastructure:
                posted = session_executor->execute_infrastructure (
                  std::move (work), std::move (cancelled), std::move (discarded));
                break;
            case work_kind_t::final:
                posted = session_executor->execute_final (std::move (work), std::move (cancelled),
                                                          std::move (discarded));
                break;
        }
        if (!posted) {
            return result_t<void>::failure (framework_error_kind_t::shutting_down,
                                            "stream serial dispatch queue is closed or stopping");
        }
        return result_t<void>::success ();
    }

    void drain_async () const
    {
        std::shared_ptr<runtime::session_serial_executor_t> executor;
        {
            const std::lock_guard<std::mutex> dispatch_lock (_stream.dispatch_mutex);
            executor = _stream.session_serial_executor;
        }
        if (executor) {
            executor->drain ();
        }
    }

  private:
    stream_state_t &_stream;
};

// The STREAM session message-flow event of one inbound packet (spec 26 §2.1). Callers build it only
// inside a tracer gate, so a trace-off dispatch allocates nothing here.
message_flow_event_t stream_packet_flow_event (message_flow_outcome_t outcome,
                                               const stream_header_t &header)
{
    return message_flow_event_t{.outcome = outcome,
                                .surface = dispatch_error_surface_t::stream_session,
                                .message_kind = header.kind () == stream_message_kind_t::request
                                                  ? dispatch_message_kind_t::request
                                                  : dispatch_message_kind_t::send,
                                .packet_name = std::string (header.packet_name ()),
                                .correlation_id =
                                  header.correlation_id ()
                                    ? std::make_optional (std::string (*header.correlation_id ()))
                                    : std::nullopt};
}

// One owner retains the callback arguments until its coroutine settles. Keeping
// metadata in place also avoids allocating map sentinels when MSVC moves a map.
struct packet_dispatch_state_t
{
    explicit packet_dispatch_state_t (const stream_header_t &value) : header (value) {}
    ~packet_dispatch_state_t ()
    {
        // The queue retires the same invocation on refusal or callback exit.
        if (reply_submission)
            reply_submission->complete_at_dispatch_end ();
    }
    stream_header_t header;
    std::shared_ptr<stream_reply_submission_t> reply_submission;
    session_message_context_t context;
    message_t payload;
    std::optional<zlink::message_t> deferred_compressed_payload;
    std::shared_ptr<void> global_admission_permit;
    stream_runtime_t::async_dispatch_started_t ticket_used;
};

task_t<void> dispatch_packet_session_callback (
  packet_stream_session_t *session,
  stream_t stream,
  std::shared_ptr<packet_dispatch_state_t> packet,
  std::shared_ptr<detail::connect_token_authentication_t> authentication)
{
    // The callback arguments retire before the coroutine publishes its result.
    auto invocation = std::move (packet);
    struct authentication_completion_t
    {
        std::shared_ptr<detail::connect_token_authentication_t> authentication;
        bool succeeded = false;
        ~authentication_completion_t ()
        {
            if (authentication)
                authentication->finish (succeeded);
        }
    } completion{std::move (authentication)};
    try {
        auto task = [&] {
            const stream_relay_dispatch_scope_t relay_scope (invocation->header,
                                                             invocation->reply_submission);
            if (invocation->ticket_used)
                invocation->ticket_used ();
            return session->on_packet (stream, invocation->context, invocation->payload);
        }();
        co_await task;
    }
    catch (const framework_exception_t &) {
        std::rethrow_exception (runtime::messaging::handler_failure (std::current_exception ()));
    }
    catch (...) {
        throw runtime::messaging::application_failure_from_current_exception ();
    }
    completion.succeeded = true;
}

task_t<void> dispatch_packet_session (
  packet_stream_session_t *session,
  stream_t stream,
  std::shared_ptr<packet_dispatch_state_t> packet,
  session_actor_manager_t *actors,
  detail::message_flow_tracer_t flow_tracer,
  stream_state_t &state,
  std::shared_ptr<detail::connect_token_authentication_t> authentication = {})
{
    auto &header = packet->header;
    auto &context = packet->context;
    const auto generation =
      header.unreliable ? std::optional (header.unreliable->binding_generation) : std::nullopt;
    const auto actor_slot = header.actor_slot ();
    auto actor =
      actor_slot && actors
        ? detail::session_actor_manager_access_t::find_slot (*actors, *actor_slot, generation)
        : std::nullopt;
    if (generation && (actor_slot ? !actor : *generation != 0)) {
        if (state.count_stale_unreliable)
            state.count_stale_unreliable ();
        flow_tracer.trace (message_flow_outcome_t::dropped, [&] {
            auto event = stream_packet_flow_event (message_flow_outcome_t::dropped, header);
            event.reason = message_flow_reason_t::stale_target;
            return event;
        });
        return task_t<void> (result_t<void>::success ());
    }
    if (generation) {
        if (packet->deferred_compressed_payload) {
            auto decoded = stream_runtime_t::decode_compressed_packet (
              *packet->deferred_compressed_payload, state, header.codec ());
            if (!decoded)
                return task_t<void> (detail::result_access_t::failure<void> (decoded.exception ()));
            packet->payload = std::move (decoded.value ());
        }
        state.application_codec.store (header.codec (), std::memory_order_release);
    }
    if (actor_slot) {
        if (!actor) {
            if (header.kind () == stream_message_kind_t::send) {
                flow_tracer.trace (message_flow_outcome_t::dropped, [&] {
                    auto event = stream_packet_flow_event (message_flow_outcome_t::dropped, header);
                    event.reason = message_flow_reason_t::stale_target;
                    return event;
                });
                return task_t<void> (result_t<void>::success ());
            }
            return task_t<void> (detail::result_access_t::failure<void> (
              detail::make_origin_exception (framework_error_kind_t::invalid_operation,
                                             detail::failure_origin_t::stale_actor_slot,
                                             "STREAM Actor slot is not a current binding")));
        }
        context.actor = std::make_shared<session_actor_t> (std::move (*actor));
    }
    context.metadata = detail::application_metadata_snapshot (header.metadata ().values ());
    if (flow_tracer.enabled_for (message_flow_outcome_t::dispatched)) {
        flow_tracer.trace (message_flow_outcome_t::dispatched, [&] {
            return stream_packet_flow_event (message_flow_outcome_t::dispatched, header);
        });
    }
    return dispatch_packet_session_callback (session, std::move (stream), std::move (packet),
                                             std::move (authentication));
}

static void start_stream_dispatch_executor (bool acquire_host)
{
    {
        std::lock_guard lock (stream_dispatch_executor_mutex ());
        ensure_stream_dispatch_executor_locked ();
        if (acquire_host)
            ++stream_dispatch_executor_host_owners ();
    }
    const char *trace_value = std::getenv ("ZLINK_CPP_HOST_STOP_TRACE");
    if (trace_value != nullptr && std::string_view (trace_value) != "0"
        && std::string_view (trace_value) != "") {
        detail::submit_diagnostic_stderr ("zlink-cpp-host-stop stage=configure-stream-executor");
    }
}

void configure_stream_dispatch_executor ()
{
    start_stream_dispatch_executor (false);
}

void acquire_stream_dispatch_executor ()
{
    start_stream_dispatch_executor (true);
}

std::shared_ptr<runtime::offload_executor_t> stream_dispatch_executor_for_batch ()
{
    return stream_dispatch_executor ();
}

static void stop_stream_dispatch_executor (bool release_host) noexcept
{
    std::shared_ptr<runtime::offload_executor_t> executor;
    {
        std::lock_guard lock (stream_dispatch_executor_mutex ());
        auto &owners = stream_dispatch_executor_host_owners ();
        if (release_host && owners > 0)
            --owners;
        if (owners != 0)
            return;
        executor = std::move (stream_dispatch_executor_ref ());
    }
    const char *trace_value = std::getenv ("ZLINK_CPP_HOST_STOP_TRACE");
    if (trace_value != nullptr && std::string_view (trace_value) != "0"
        && std::string_view (trace_value) != "") {
        detail::submit_diagnostic_stderr ("zlink-cpp-host-stop stage=shutdown-stream-executor");
    }
    if (executor) {
        executor->drain ();
    }
}

void shutdown_stream_dispatch_executor () noexcept
{
    stop_stream_dispatch_executor (false);
}

void release_stream_dispatch_executor () noexcept
{
    stop_stream_dispatch_executor (true);
}

} // namespace detail

stream_write_call_t::stream_write_call_t (result_t<void> result) :
    _state (std::make_shared<detail::stream_write_call_state_t> (std::move (result)))
{
}

stream_write_call_t::stream_write_call_t (
  detail::stream_header_t header,
  zlink::message_t payload,
  std::shared_ptr<const stream_compression_codec_t> compression_codec,
  submit_fn_t submit) :
    _state (std::make_shared<detail::stream_write_call_state_t> (
      std::move (header), std::move (payload), std::move (compression_codec), std::move (submit)))
{
}

stream_write_call_t::~stream_write_call_t () = default;
stream_write_call_t::stream_write_call_t (stream_write_call_t &&) noexcept = default;
stream_write_call_t &stream_write_call_t::operator= (stream_write_call_t &&) noexcept = default;

stream_write_call_t &stream_write_call_t::metadata (std::string key, std::string value)
{
    _state->metadata (std::move (key), std::move (value));
    return *this;
}

stream_write_call_t &stream_write_call_t::compress ()
{
    _state->compress ();
    return *this;
}

task_t<void> stream_write_call_t::async ()
{
    auto state = _state;
    auto claimed = state->claim_submit ();
    if (!claimed) {
        return task_t<void> (detail::result_access_t::failure<void> (*claimed.error ()));
    }
    return state->submit_now ();
}

task_t<void> stream_write_call_t::submit_now ()
{
    return _state->submit_now ();
}

void stream_write_call_t::submit ()
{
    detail::ensure_blocking_submit_allowed ();
    async ().result ().value ();
}

stream_send_call_t::stream_send_call_t (result_t<void> result) :
    _state (std::make_shared<detail::stream_write_call_state_t> (std::move (result)))
{
}

stream_send_call_t::stream_send_call_t (
  detail::stream_header_t header,
  zlink::message_t payload,
  std::shared_ptr<const stream_compression_codec_t> compression_codec,
  submit_fn_t submit) :
    _state (std::make_shared<detail::stream_write_call_state_t> (
      std::move (header), std::move (payload), std::move (compression_codec), std::move (submit)))
{
}

stream_send_call_t::~stream_send_call_t () = default;
stream_send_call_t::stream_send_call_t (stream_send_call_t &&) noexcept = default;
stream_send_call_t &stream_send_call_t::operator= (stream_send_call_t &&) noexcept = default;

stream_send_call_t &stream_send_call_t::metadata (std::string key, std::string value)
{
    _state->metadata (std::move (key), std::move (value));
    return *this;
}

stream_send_call_t &stream_send_call_t::packet_name (std::string packet_name)
{
    _state->packet_name (std::move (packet_name));
    return *this;
}

stream_send_call_t &stream_send_call_t::compress ()
{
    _state->compress ();
    return *this;
}

stream_send_call_t &stream_send_call_t::unreliable (std::uint8_t channel)
{
    _state->unreliable (channel);
    return *this;
}

task_t<void> stream_send_call_t::async ()
{
    auto state = _state;
    auto claimed = state->claim_submit ();
    if (!claimed) {
        return task_t<void> (detail::result_access_t::failure<void> (*claimed.error ()));
    }
    return state->submit_now ();
}

void stream_send_call_t::submit ()
{
    detail::ensure_blocking_submit_allowed ();
    async ().result ().value ();
}

stream_error_t::stream_error_t (stream_session_error_t error, std::string message) :
    _error (error), _message (std::move (message))
{
}

stream_session_error_t stream_error_t::error () const noexcept
{
    return _error;
}

std::string_view stream_error_t::message () const noexcept
{
    return _message;
}

std::optional<disconnect_reason_t> stream_error_t::disconnect_reason () const noexcept
{
    return _disconnect_reason;
}

stream_metadata_t::stream_metadata_t (const stream_metadata_t &other) :
    _values (other._values && !other._values->empty ()
               ? std::make_unique<std::map<std::string, std::string>> (*other._values)
               : nullptr)
{
}

stream_metadata_t &stream_metadata_t::operator= (const stream_metadata_t &other)
{
    if (this != &other) {
        if (other._values && !other._values->empty ()) {
            if (_values)
                *_values = *other._values;
            else
                _values = std::make_unique<std::map<std::string, std::string>> (*other._values);
        } else {
            _values.reset ();
        }
    }
    return *this;
}

stream_metadata_t::stream_metadata_t (std::map<std::string, std::string> values)
{
    if (!values.empty ())
        _values = std::make_unique<std::map<std::string, std::string>> (std::move (values));
}

stream_metadata_t &stream_metadata_t::with (std::string key, std::string value)
{
    if (!_values)
        _values = std::make_unique<std::map<std::string, std::string>> ();
    (*_values)[std::move (key)] = std::move (value);
    return *this;
}

std::optional<std::string_view> stream_metadata_t::find (std::string_view key) const
{
    if (!_values)
        return std::nullopt;
    const auto found = _values->find (std::string (key));
    if (found == _values->end ()) {
        return std::nullopt;
    }
    return std::string_view (found->second);
}

bool stream_metadata_t::empty () const noexcept
{
    return !_values || _values->empty ();
}

const std::map<std::string, std::string> &stream_metadata_t::values () const noexcept
{
    static const std::map<std::string, std::string> empty_values;
    return _values ? *_values : empty_values;
}

stream_header_t::stream_header_t () = default;

stream_header_t::stream_header_t (stream_message_kind_t kind,
                                  stream_codec_t codec,
                                  stream_header_flags_t flags,
                                  std::optional<std::uint64_t> request_seq,
                                  std::string packet_name,
                                  stream_metadata_t metadata) :
    _kind (kind),
    _codec (codec),
    _flags (flags),
    _request_seq (request_seq),
    _packet_name (std::move (packet_name)),
    _metadata (std::move (metadata))
{
}

stream_message_kind_t stream_header_t::kind () const noexcept
{
    return _kind;
}

stream_codec_t stream_header_t::codec () const noexcept
{
    return _codec;
}

stream_header_flags_t stream_header_t::flags () const noexcept
{
    return _flags;
}

std::optional<std::uint64_t> stream_header_t::request_seq () const noexcept
{
    return _request_seq;
}

std::string_view stream_header_t::packet_name () const noexcept
{
    return _packet_name;
}

std::optional<std::string_view> stream_header_t::metadata (std::string_view key) const
{
    return _metadata.find (key);
}

const stream_metadata_t &stream_header_t::metadata () const noexcept
{
    return _metadata;
}

std::optional<std::string_view> stream_header_t::correlation_id () const
{
    if (_correlation_id.empty ()) {
        return std::nullopt;
    }
    return _correlation_id;
}

stream_header_t &stream_header_t::with_correlation_id (std::string correlation_id)
{
    _correlation_id = std::move (correlation_id);
    return *this;
}

std::optional<std::string_view> stream_header_t::flow_id () const
{
    if (_flow_id.empty ()) {
        return std::nullopt;
    }
    return _flow_id;
}

std::optional<flow_origin_t> stream_header_t::flow_origin () const noexcept
{
    return _flow_origin;
}

stream_header_t &stream_header_t::with_flow (std::string flow_id, flow_origin_t origin)
{
    _flow_id = std::move (flow_id);
    _flow_origin = origin;
    return *this;
}

std::optional<std::uint16_t> stream_header_t::actor_slot () const noexcept
{
    return _actor_slot;
}

stream_header_t &stream_header_t::with_actor_slot (std::uint16_t actor_slot)
{
    _actor_slot = actor_slot;
    return *this;
}

std::optional<std::string_view> stream_header_t::content_type () const
{
    return metadata ("content_type");
}

stream_t::stream_t () : _state (std::make_shared<detail::stream_state_t> ())
{
}

stream_t::stream_t (std::shared_ptr<detail::stream_state_t> state) : _state (std::move (state))
{
}

stream_t::~stream_t () = default;
stream_t::stream_t (stream_t &&) noexcept = default;
stream_t &stream_t::operator= (stream_t &&) noexcept = default;

std::string stream_t::session_id () const
{
    return _state->session_id;
}

std::optional<zlink::routing_id_t> stream_t::routing_id () const
{
    return _state->routing_id;
}

std::optional<std::string> stream_t::local_address () const
{
    return _state->local_address;
}

std::optional<std::string> stream_t::remote_address () const
{
    return _state->remote_address;
}

session_actor_manager_t &stream_t::actors ()
{
    auto *actors = _state->actors.load (std::memory_order_acquire);
    if (!actors) {
        throw framework_exception_t (framework_error_kind_t::not_configured,
                                     "STREAM session Actor manager is not attached");
    }
    return *actors;
}

namespace
{
task_t<void> await_stream_connection_closed (std::shared_ptr<detail::stream_state_t> state)
{
    co_await state->connection_closed.task ();
}
} // namespace

connect_tokens_t stream_t::connect_tokens () const
{
    return connect_tokens_t (_connect_token_authentication);
}

std::optional<connect_token_claims_t>
connect_tokens_t::try_verify (std::span<const std::uint8_t> token, std::uint64_t client_id) const
{
    const auto authentication = _authentication.lock ();
    return authentication ? authentication->try_verify (token, client_id) : std::nullopt;
}

task_t<void> stream_t::close ()
{
    _state->request_close ();
    const auto executor = _state->session_serial_executor;
    if (executor && executor->is_current_turn ())
        return task_t<void> (result_t<void>::success ());
    return await_stream_connection_closed (_state);
}

namespace detail
{

void stream_state_t::request_close (boundary_error_t reason) noexcept
{
    // Publish the first close reason before invoking any stop callbacks.
    auto open = boundary_error_t::none;
    close_reason.compare_exchange_strong (open, reason, std::memory_order_relaxed);
    closed.request_stop ();
}

static void check_stream_shutdown (const stream_state_t &state)
{
    if (state.shutdown_cancellation.stop_requested ())
        throw framework_exception_t (framework_error_kind_t::shutting_down,
                                     "STREAM session Host is shutting down");
}

static void check_stream_disconnected (const stream_state_t &state)
{
    const auto reason = state.close_reason.load (std::memory_order_relaxed);
    if (reason == boundary_error_t::none)
        return;
    const bool shutdown = reason == boundary_error_t::shutdown;
    throw framework_exception_t (
      shutdown ? framework_error_kind_t::shutting_down : framework_error_kind_t::unavailable,
      shutdown ? "STREAM listener is shutting down" : "STREAM session is disconnected");
}

task_t<void> stream_runtime_t::submit_stream_write (
  const stream_t &stream,
  const stream_header_t &submitted_header,
  const zlink::message_t &submitted_payload,
  const std::shared_ptr<stream_reply_submission_t> &admission_reply,
  runtime::stateful::stream_push_diagnostics_t *push_diagnostics)
{
    const auto &state = stream._state;
    check_stream_shutdown (*state);
    check_stream_disconnected (*state);
    std::shared_ptr<stream_state_t::transport_writer_t> writer;
    {
        const std::lock_guard<std::mutex> lock (state->transport_writer_mutex);
        check_stream_shutdown (*state);
        check_stream_disconnected (*state);
        writer = state->transport_writer;
    }
    const auto write = [&] (const stream_header_t &header, const zlink::message_t &payload) {
        if (writer && *writer) {
            auto submitted = (*writer) (header, payload, admission_reply, push_diagnostics);
            if (!submitted.await_ready ())
                detail::observe_task_completion (submitted, [writer] (const result_t<void> &) {});
            return submitted;
        }
        check_stream_disconnected (*state);
        {
            const std::lock_guard<std::mutex> lock (state->state_mutex);
            state->written_headers.push_back (header);
            state->written_payloads.push_back (payload);
        }
        if (admission_reply)
            admission_reply->complete ();
        return task_t<void> (result_t<void>::success ());
    };
    // One captured reference keeps the std::function in its small buffer: no allocation per push.
    const auto submit = [&write] (const stream_header_t &header, const zlink::message_t &payload) {
        return write (header, payload);
    };
    return session_actor_manager_access_t::submit_terminal (stream, submitted_header,
                                                            submitted_payload, submit);
}

std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)>
stream_runtime_t::stream_submitter (std::shared_ptr<stream_state_t> state,
                                    std::shared_ptr<stream_reply_submission_t> admission_reply)
{
    return [state = std::move (state), admission_reply = std::move (admission_reply)] (
             const stream_header_t &header, const zlink::message_t &payload) {
        return submit_stream_write (stream_t (state), header, payload, admission_reply, nullptr);
    };
}

task_t<void> stream_runtime_t::submit_bound_session_push (
  const stream_t &stream,
  stream_header_t header,
  const zlink::message_t &payload,
  runtime::stateful::stream_push_diagnostics_t *push_diagnostics)
try {
    propagate_flow (header);
    return submit_stream_write (stream, header, payload, {}, push_diagnostics);
}
catch (...) {
    return task_t<void> (current_exception_result<void> ());
}

} // namespace detail

stream_send_call_t stream_t::write_packet (const zlink::framework::message_t &payload)
{
    try {
        detail::check_stream_shutdown (*_state);
        if (!_state->serializers) {
            return stream_send_call_t (
              result_t<void>::failure (framework_error_kind_t::protocol_error,
                                       "STREAM write requires a serializer registry"));
        }
        std::string packet_name;
        auto raw_payload = detail::message_to_raw (payload, *_state->serializers, packet_name);
        stream_header_t header (
          stream_message_kind_t::send, _state->application_codec.load (std::memory_order_acquire),
          stream_header_flags_t::none, std::nullopt, std::move (packet_name), {});
        return stream_send_call_t (std::move (header), std::move (raw_payload),
                                   _state->compression_codec,
                                   detail::stream_runtime_t::stream_submitter (_state));
    }
    catch (const framework_exception_t &) {
        return stream_send_call_t (
          detail::result_access_t::failure<void> (std::current_exception ()));
    }
}

stream_write_call_t stream_t::write_packet_with_header (
  detail::stream_header_t header,
  zlink::message_t payload,
  std::shared_ptr<detail::stream_reply_submission_t> admission_reply)
{
    detail::stream_runtime_t::propagate_flow (header);
    return stream_write_call_t (
      std::move (header), std::move (payload), _state->compression_codec,
      detail::stream_runtime_t::stream_submitter (_state, std::move (admission_reply)));
}

stream_write_call_t stream_t::reply_packet (const zlink::framework::message_t &payload)
{
    const auto request_header = _reply_header;
    if (!request_header) {
        return stream_write_call_t (result_t<void>::failure (
          framework_error_kind_t::protocol_error, "STREAM reply requires current dispatch state"));
    }
    if (!request_header->request_seq ()) {
        return stream_write_call_t (result_t<void>::failure (
          framework_error_kind_t::protocol_error, "STREAM reply requires request sequence"));
    }
    try {
        detail::check_stream_shutdown (*_state);
        if (!_state->serializers) {
            return stream_write_call_t (
              result_t<void>::failure (framework_error_kind_t::protocol_error,
                                       "STREAM reply requires a serializer registry"));
        }
        auto raw_payload = detail::message_to_raw (payload, *_state->serializers);
        auto reply_header = detail::stream_runtime_t::make_terminal_header (
          stream_message_kind_t::response, *request_header);
        auto call = write_packet_with_header (
          std::move (reply_header), std::move (raw_payload),
          _reply_submission && _reply_submission->admission_limited () ? _reply_submission
                                                                       : nullptr);
        call._state->reply_submission (_reply_submission);
        return call;
    }
    catch (const framework_exception_t &) {
        return stream_write_call_t (
          detail::result_access_t::failure<void> (std::current_exception ()));
    }
}

stream_builder_t::stream_builder_t () :
    _state (std::make_shared<detail::stream_builder_state_t> (""))
{
}

stream_builder_t::stream_builder_t (std::shared_ptr<detail::stream_builder_state_t> state) :
    _state (std::move (state))
{
}

stream_builder_t::~stream_builder_t () = default;
stream_builder_t::stream_builder_t (stream_builder_t &&) noexcept = default;
stream_builder_t &stream_builder_t::operator= (stream_builder_t &&) noexcept = default;

stream_builder_t &stream_builder_t::bind (std::string endpoint)
{
    if (endpoint.empty ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM bind endpoint must not be empty");
    }
    _state->snapshot.bind_endpoint = runtime::transport::normalize_endpoint (endpoint);
    return *this;
}

stream_builder_t &stream_builder_t::set_fallback_endpoint (std::string endpoint)
{
    _state->snapshot.fallback_endpoint = runtime::transport::normalize_endpoint (endpoint);
    return *this;
}

stream_builder_t &stream_builder_t::bind (std::uint16_t port)
{
    return bind ("tcp://127.0.0.1:" + std::to_string (port));
}

stream_builder_t &stream_builder_t::set_bind_host (std::string host)
{
    if (host.empty ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM bind host must not be empty");
    }
    auto endpoint = _state->snapshot.bind_endpoint;
    const auto separator = endpoint.rfind (':');
    const auto port =
      separator == std::string::npos ? std::string ("0") : endpoint.substr (separator + 1);
    const auto scheme_end = endpoint.find ("://");
    const auto scheme = scheme_end == std::string::npos ? std::string ("tcp://")
                                                        : endpoint.substr (0, scheme_end + 3);
    return bind (scheme + std::move (host) + ":" + port);
}

stream_builder_t &stream_builder_t::set_advertise_host (std::string host)
{
    if (host.empty ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM advertise host must not be empty");
    }
    _state->advertise_host = std::move (host);
    return *this;
}

stream_builder_t &stream_builder_t::set_liveness (detail::stream_liveness_options_t options)
{
    _state->snapshot.liveness = options;
    return *this;
}

stream_builder_t &
stream_builder_t::set_authentication (detail::stream_authentication_options_t options)
{
    _state->snapshot.authentication = std::move (options);
    return *this;
}

stream_builder_t &stream_builder_t::set_max_message_size (std::int64_t value)
{
    if (value < 0) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM MaxMessageSize must be zero or positive");
    }
    _state->snapshot.max_message_size = value;
    return *this;
}

stream_builder_t &stream_builder_t::configure_tls_server (std::string certificate_file,
                                                          std::string private_key_file,
                                                          bool require_client_certificate)
{
    if (certificate_file.empty () || private_key_file.empty ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM TLS server requires certificate and private key");
    }
    _state->snapshot.tls_certificate_file = std::move (certificate_file);
    _state->snapshot.tls_private_key_file = std::move (private_key_file);
    _state->snapshot.tls_require_client_certificate = require_client_certificate;
    return *this;
}

stream_builder_t &stream_builder_t::register_session (std::string session_name)
{
    if (session_name.empty ()) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM packet session name must not be empty");
    }
    _state->snapshot.packet_session_name = std::move (session_name);
    return *this;
}

stream_snapshot_t stream_builder_t::snapshot () const
{
    return _state->snapshot;
}

stream_builder_t zlink_builder_t::stream (std::string stream_name)
{
    auto state = std::make_shared<detail::stream_builder_state_t> (std::move (stream_name));
    _state->stream_runtime->streams[state->snapshot.name] = state;
    return stream_builder_t (state);
}

} // namespace zlink::framework

namespace zlink::framework::detail
{

stream_runtime_t::stream_runtime_t (std::shared_ptr<stream_runtime_state_t> state) :
    _state (std::move (state))
{
}

stream_runtime_t stream_runtime_t::from (const zlink_builder_t &builder)
{
    stream_runtime_t runtime (builder._state->stream_runtime);
    runtime._default_request_timeout = builder._state->runtime->default_request_timeout;
    return runtime;
}

std::vector<stream_snapshot_t> stream_runtime_t::snapshots () const
{
    std::vector<stream_snapshot_t> result;
    result.reserve (_state->streams.size ());
    for (const auto &[_, state] : _state->streams) {
        result.push_back (state->snapshot);
    }
    return result;
}

std::map<std::string, std::optional<std::string>> stream_runtime_t::advertise_hosts () const
{
    std::map<std::string, std::optional<std::string>> result;
    for (const auto &[name, state] : _state->streams) {
        result.emplace (name, state->advertise_host);
    }
    return result;
}

void bind_stream_serializers (zlink_builder_t &builder, serializer_registry_t &serializers)
{
    builder._state->stream_runtime->serializers = &serializers;
}

void apply_stream_compression_codec (zlink_builder_t &builder,
                                     std::shared_ptr<const stream_compression_codec_t> codec)
{
    builder._state->stream_runtime->compression_codec = std::move (codec);
}

namespace
{

bool has_flag (stream_header_flags_t flags, stream_header_flags_t flag)
{
    return (static_cast<std::uint8_t> (flags) & static_cast<std::uint8_t> (flag)) != 0;
}

constexpr std::size_t max_stream_decompressed_payload_size = 64 * 1024;

result_t<zlink::message_t>
decompress_stream_payload (const zlink::message_t &payload,
                           const std::shared_ptr<const stream_compression_codec_t> &codec)
{
    if (!codec)
        return result_t<zlink::message_t>::failure (framework_error_kind_t::protocol_error,
                                                    "STREAM compression codec is not configured");
    try {
        auto decoded = codec->decompress (payload, max_stream_decompressed_payload_size);
        if (decoded.size () > max_stream_decompressed_payload_size) {
            return result_t<zlink::message_t>::failure (
              framework_error_kind_t::protocol_error,
              "STREAM decompressed payload exceeds configured receive limit");
        }
        return result_t<zlink::message_t>::success (std::move (decoded));
    }
    catch (const framework_exception_t &) {
        return detail::result_access_t::failure<zlink::message_t> (std::current_exception ());
    }
    catch (const std::exception &error) {
        return detail::result_access_t::failure<zlink::message_t> (detail::with_cause (
          framework_exception_t (framework_error_kind_t::protocol_error, error.what ())));
    }
}

bool known_kind (stream_message_kind_t kind)
{
    switch (kind) {
        case stream_message_kind_t::send:
        case stream_message_kind_t::request:
        case stream_message_kind_t::response:
        case stream_message_kind_t::error:
        case stream_message_kind_t::control:
            return true;
    }
    return false;
}

bool known_codec (stream_codec_t codec)
{
    switch (codec) {
        case stream_codec_t::raw:
        case stream_codec_t::json:
        case stream_codec_t::message_pack:
        case stream_codec_t::protobuf:
            return true;
    }
    return false;
}

result_t<void> validate_name (std::string_view name, bool allow_reserved)
{
    if (zlink::detail::stream_wire::validate_packet_name (name, allow_reserved)
        != zlink::detail::stream_wire::packet_name_error_t::none) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM packet name is invalid");
    }
    return result_t<void>::success ();
}

void append_u16 (std::vector<std::uint8_t> &bytes, std::uint16_t value)
{
    bytes.push_back (static_cast<std::uint8_t> ((value >> 8) & 0xff));
    bytes.push_back (static_cast<std::uint8_t> (value & 0xff));
}

std::uint16_t read_u16 (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    const auto value = static_cast<std::uint16_t> ((bytes[offset] << 8) | bytes[offset + 1]);
    offset += 2;
    return value;
}

std::uint64_t read_u64 (std::span<const std::uint8_t> bytes, std::size_t &offset)
{
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) {
        value = (value << 8) | bytes[offset++];
    }
    return value;
}

stream_header_view_t borrow_header (const stream_header_t &header)
{
    return {{header.kind (), header.codec (), header.flags (), header.request_seq (),
             header.packet_name (), header.correlation_id (), header.flow_id (),
             header.flow_origin (), header.actor_slot ()},
            header.metadata ().values ()};
}
// Stream writes propagate the ambient pair only while tracing is enabled;
// control packets and headers with an explicit id preserve their fields.
const runtime::flow_value_t *
ambient_stream_header_flow (stream_message_kind_t kind, std::optional<std::string_view> existing_id)
{
    if (!existing_id && kind != stream_message_kind_t::control) {
        if (const auto &flow = runtime::flow_context_t::current ();
            flow && !flow->flow_id.empty ()
            && runtime::flow_context_t::tracing (flow->diagnostics_mode))
            return &*flow;
    }
    return nullptr;
}
} // namespace

void stream_runtime_t::propagate_flow (stream_header_t &header)
{
    if (const auto *flow = ambient_stream_header_flow (header.kind (), header.flow_id ()))
        header.with_flow (flow->flow_id, flow->origin);
}

void propagate_stream_header_flow (stream_header_view_t &header)
{
    if (const auto *flow = ambient_stream_header_flow (header.kind, header.flow_id)) {
        header.flow_id = flow->flow_id;
        header.flow_origin = flow->origin;
    }
}

namespace
{
result_t<void> validate_stream_header (const stream_header_fields_t &header, bool has_metadata)
{
    if (!known_kind (header.kind) || !known_codec (header.codec)) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM header contains unknown kind or codec");
    }

    const auto raw_flags = static_cast<std::uint8_t> (header.flags);
    constexpr auto known_flags =
      static_cast<std::uint8_t> (stream_header_flags_t::has_request_seq)
      | static_cast<std::uint8_t> (stream_header_flags_t::has_metadata)
      | static_cast<std::uint8_t> (stream_header_flags_t::payload_compressed)
      | static_cast<std::uint8_t> (stream_header_flags_t::has_correlation_id)
      | static_cast<std::uint8_t> (stream_header_flags_t::has_flow_id)
      | static_cast<std::uint8_t> (stream_header_flags_t::has_actor_slot);
    if ((raw_flags & ~known_flags) != 0) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM header contains unknown flags");
    }
    if (header.flow_id.has_value () != header.flow_origin.has_value ()) {
        return result_t<void>::failure (
          framework_error_kind_t::protocol_error,
          "STREAM header flow id and origin must be present together");
    }
    if (header.flow_id && !runtime::flow_id_t::is_valid (*header.flow_id)) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM header flow id must be UUIDv7");
    }
    if (header.flow_origin) {
        const auto raw_origin = static_cast<std::uint8_t> (*header.flow_origin);
        if (raw_origin < 1 || raw_origin > 4) {
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "STREAM header flow origin is invalid");
        }
        if (header.kind == stream_message_kind_t::control) {
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "STREAM control packet must not carry flow fields");
        }
    }
    if (header.actor_slot && *header.actor_slot == 0) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM actor slot must not be zero");
    }

    const bool is_reply =
      header.kind == stream_message_kind_t::response || header.kind == stream_message_kind_t::error;
    if (!is_reply) {
        const bool framework_packet =
          header.kind == stream_message_kind_t::control
          || (header.kind == stream_message_kind_t::request
              && header.packet_name == runtime::admission_queue::client_enqueue_packet)
          || (header.kind == stream_message_kind_t::send
              && runtime::admission_queue::is_client_delivery_packet (header.packet_name));
        if (auto valid_name = validate_name (header.packet_name, framework_packet); !valid_name) {
            return valid_name;
        }
    }

    const bool has_request_seq = header.request_seq.has_value ();
    if (header.kind == stream_message_kind_t::send && has_request_seq) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM send packet must not contain request sequence");
    }
    if ((header.kind == stream_message_kind_t::request
         || header.kind == stream_message_kind_t::response)
        && !has_request_seq) {
        return result_t<void>::failure (
          framework_error_kind_t::protocol_error,
          "STREAM request and response packets require request sequence");
    }
    if (has_request_seq && *header.request_seq == 0) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM request sequence must not be zero");
    }
    if (header.kind == stream_message_kind_t::error && header.codec != stream_codec_t::json) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM error packet must use JSON codec");
    }
    if (header.kind == stream_message_kind_t::control) {
        if (header.flags != stream_header_flags_t::none || header.codec != stream_codec_t::raw
            || has_request_seq || has_metadata || header.actor_slot) {
            return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                            "STREAM control packet must be raw and flagless");
        }
    }
    return result_t<void>::success ();
}

} // namespace

result_t<void> stream_runtime_t::validate_header (const stream_header_t &header)
{
    return validate_stream_header (borrow_header (header), !header.metadata ().empty ());
}

namespace
{
struct stream_header_layout_t
{
    std::size_t size;
    std::uint16_t metadata_size;
    stream_header_flags_t flags;
};

result_t<stream_header_layout_t> measure_header (const stream_header_view_t &header)
{
    using layout_result_t = result_t<stream_header_layout_t>;
    if ((header.kind == stream_message_kind_t::response
         || header.kind == stream_message_kind_t::error)
        && !header.packet_name.empty ()) {
        return layout_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM response and error packet names must be empty");
    }
    if (auto valid = validate_stream_header (header, !header.metadata.empty ()); !valid)
        return layout_result_t::failure (detail::failure_kind (valid), valid.error ()->what ());
    auto flags = header.flags;
    if (header.request_seq)
        flags = flags | stream_header_flags_t::has_request_seq;
    if (!header.metadata.empty ())
        flags = flags | stream_header_flags_t::has_metadata;
    if (header.correlation_id)
        flags = flags | stream_header_flags_t::has_correlation_id;
    if (header.correlation_id
        && header.correlation_id->size () > std::numeric_limits<std::uint8_t>::max ()) {
        return layout_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM correlation id is too large");
    }
    if (header.flow_id)
        flags = flags | stream_header_flags_t::has_flow_id;
    if (header.actor_slot)
        flags = flags | stream_header_flags_t::has_actor_slot;
    if (header.unreliable
        && (header.kind != stream_message_kind_t::send
            || !zlink::detail::stream_wire::valid_unreliable_fields (
              *header.unreliable, static_cast<std::uint8_t> (flags))))
        return layout_result_t::failure (framework_error_kind_t::protocol_error,
                                         "Invalid unreliable STREAM header");
    std::size_t metadata_size = 0;
    if (!header.metadata.empty ()) {
        if (header.metadata.size () > std::numeric_limits<std::uint8_t>::max ())
            return layout_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM metadata item count is too large");
        metadata_size = sizeof (std::uint8_t);
        for (const auto &[key, value] : header.metadata) {
            if (key.empty () || key.size () > std::numeric_limits<std::uint8_t>::max ()
                || value.size () > std::numeric_limits<std::uint16_t>::max ())
                return layout_result_t::failure (framework_error_kind_t::protocol_error,
                                                 "STREAM metadata key or value is too large");
            metadata_size +=
              sizeof (std::uint8_t) + key.size () + sizeof (std::uint16_t) + value.size ();
        }
        if (metadata_size > std::numeric_limits<std::uint16_t>::max ())
            return layout_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM metadata is too large");
    }
    // Marker, kind, codec, flags and packet-name length precede variable fields.
    const auto size =
      sizeof (runtime::flow_id_t::format_marker) + sizeof (header.kind) + sizeof (header.codec)
      + sizeof (header.flags) + sizeof (std::uint8_t)
      + (header.unreliable ? zlink::detail::stream_wire::unreliable_fields_size : 0)
      + (header.request_seq ? sizeof (std::uint64_t) : 0) + header.packet_name.size ()
      + (metadata_size ? sizeof (std::uint16_t) + metadata_size : 0)
      + (header.correlation_id ? sizeof (std::uint8_t) + header.correlation_id->size () : 0)
      + (header.flow_id ? header.flow_id->size () + sizeof (std::uint8_t) : 0)
      + (header.actor_slot ? sizeof (std::uint16_t) : 0);
    if (size > std::numeric_limits<std::uint16_t>::max ())
        return layout_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM encoded header exceeds its 16-bit wire length");
    return layout_result_t::success ({size, static_cast<std::uint16_t> (metadata_size), flags});
}

void write_header (const stream_header_view_t &header,
                   const stream_header_layout_t &layout,
                   std::span<std::byte> output)
{
    std::size_t offset = 0;
    const auto byte = [&] (std::uint8_t value) {
        output[offset++] = static_cast<std::byte> (value);
    };
    const auto integer = [&] (std::uint64_t value, unsigned width) {
        for (unsigned index = width; index != 0; --index)
            byte (static_cast<std::uint8_t> (
              value >> ((index - 1) * std::numeric_limits<std::uint8_t>::digits)));
    };
    const auto text = [&] (std::string_view value) {
        if (!value.empty ())
            std::memcpy (output.data () + offset, value.data (), value.size ());
        offset += value.size ();
    };
    byte (runtime::flow_id_t::format_marker);
    namespace wire = zlink::detail::stream_wire;
    byte (header.unreliable ? wire::unreliable_kind : static_cast<std::uint8_t> (header.kind));
    byte (static_cast<std::uint8_t> (header.codec));
    byte (static_cast<std::uint8_t> (layout.flags));
    if (header.unreliable)
        for (const auto field : wire::encode_unreliable_fields (*header.unreliable))
            byte (field);
    if (header.request_seq)
        integer (*header.request_seq, sizeof (std::uint64_t));
    byte (static_cast<std::uint8_t> (header.packet_name.size ()));
    text (header.packet_name);
    if (!header.metadata.empty ()) {
        integer (layout.metadata_size, sizeof (std::uint16_t));
        byte (static_cast<std::uint8_t> (header.metadata.size ()));
        for (const auto &[key, value] : header.metadata) {
            byte (static_cast<std::uint8_t> (key.size ()));
            text (key);
            integer (value.size (), sizeof (std::uint16_t));
            text (value);
        }
    }
    if (header.correlation_id) {
        byte (static_cast<std::uint8_t> (header.correlation_id->size ()));
        text (*header.correlation_id);
    }
    if (header.flow_id) {
        text (*header.flow_id);
        byte (static_cast<std::uint8_t> (*header.flow_origin));
    }
    if (header.actor_slot)
        integer (*header.actor_slot, sizeof (std::uint16_t));
    assert (offset == output.size ());
}
} // namespace

result_t<std::vector<std::uint8_t>>
stream_runtime_t::encode_header (const stream_header_t &header, bool byte_stream_unreliable) const
{
    auto view = borrow_header (header);
    if (byte_stream_unreliable && header.unreliable)
        view.unreliable = zlink::detail::stream_wire::unreliable_fields_t{
          header.unreliable->channel, header.unreliable->binding_generation};
    const auto layout = measure_header (view);
    if (!layout)
        return result_t<std::vector<std::uint8_t>>::failure (detail::failure_kind (layout),
                                                             layout.error ()->what ());
    std::vector<std::uint8_t> bytes (layout.value ().size);
    write_header (view, layout.value (), std::as_writable_bytes (std::span (bytes)));
    return result_t<std::vector<std::uint8_t>>::success (std::move (bytes));
}

result_t<zlink::message_t> encode_stream_header_message (const stream_header_view_t &header)
{
    const auto layout = measure_header (header);
    if (!layout)
        return result_t<zlink::message_t>::failure (detail::failure_kind (layout),
                                                    layout.error ()->what ());
    zlink::message_t message (layout.value ().size);
    // message_t::from historically returns an invalid message on allocation
    // failure. Preserve that result without accessing its absent storage.
    if (message.valid ())
        write_header (header, layout.value (),
                      std::span<std::byte> (message.data (), layout.value ().size));
    return result_t<zlink::message_t>::success (std::move (message));
}

result_t<void> stream_runtime_t::validate_frame_representation (std::size_t header_size,
                                                                std::uint64_t payload_size)
{
    if (header_size > std::numeric_limits<std::uint16_t>::max ()) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM encoded header exceeds its 16-bit wire length");
    }
    if (payload_size > std::numeric_limits<std::uint32_t>::max ()) {
        return result_t<void>::failure (framework_error_kind_t::protocol_error,
                                        "STREAM payload exceeds its 32-bit wire length");
    }
    return result_t<void>::success ();
}

namespace
{
template <typename Frame>
result_t<Frame> encode_stream_frame (const stream_header_t &header,
                                     const zlink::message_t &payload,
                                     bool byte_stream_unreliable = false)
{
    auto view = borrow_header (header);
    if (byte_stream_unreliable && header.unreliable)
        view.unreliable = zlink::detail::stream_wire::unreliable_fields_t{
          header.unreliable->channel, header.unreliable->binding_generation};
    const auto layout = measure_header (view);
    if (!layout)
        return result_t<Frame>::failure (detail::failure_kind (layout), layout.error ()->what ());

    const auto header_size = layout.value ().size;
    const auto payload_size = payload.size ();
    const auto representable =
      stream_runtime_t::validate_frame_representation (header_size, payload_size);
    if (!representable)
        return result_t<Frame>::failure (detail::failure_kind (representable),
                                         representable.error ()->what ());

    constexpr auto prefix_size = stream_runtime_t::frame_prefix_size;
    const auto size = prefix_size + header_size + payload_size;
    Frame frame (size);
    if constexpr (std::is_same_v<Frame, zlink::message_t>) {
        if (!frame.valid ())
            throw std::bad_alloc ();
    }
    const std::span<std::byte> bytes (reinterpret_cast<std::byte *> (frame.data ()), size);
    bytes[0] = static_cast<std::byte> ((header_size >> 8) & 0xff);
    bytes[1] = static_cast<std::byte> (header_size & 0xff);
    bytes[2] = static_cast<std::byte> ((payload_size >> 24) & 0xff);
    bytes[3] = static_cast<std::byte> ((payload_size >> 16) & 0xff);
    bytes[4] = static_cast<std::byte> ((payload_size >> 8) & 0xff);
    bytes[5] = static_cast<std::byte> (payload_size & 0xff);
    write_header (view, layout.value (), bytes.subspan (prefix_size, header_size));
    std::ranges::copy (payload.bytes (), bytes.begin () + prefix_size + header_size);
    return result_t<Frame>::success (std::move (frame));
}
} // namespace

result_t<std::vector<std::uint8_t>> stream_runtime_t::encode_frame (
  const stream_header_t &header, const zlink::message_t &payload, bool byte_stream_unreliable) const
{
    return encode_stream_frame<std::vector<std::uint8_t>> (header, payload, byte_stream_unreliable);
}

result_t<zlink::message_t> stream_runtime_t::encode_frame_message (const stream_header_t &header,
                                                                   const zlink::message_t &payload)
{
    return encode_stream_frame<zlink::message_t> (header, payload);
}

std::uint16_t stream_runtime_t::frame_header_length (std::span<const std::uint8_t> frame) noexcept
{
    return static_cast<std::uint16_t> ((static_cast<std::uint16_t> (frame[0]) << 8) | frame[1]);
}

std::pair<stream_header_t, zlink::message_t>
stream_runtime_t::decode_frame (const std::vector<zlink::message_t> &parts) const
{
    return decode_frame (parts, message_flow_tracer_t (_state->dispatch).flow_tracing ());
}

std::pair<stream_header_t, zlink::message_t>
stream_runtime_t::decode_frame (const std::vector<zlink::message_t> &parts, bool capture_flow)
{
    if (parts.size () != 1)
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM frame must contain one part");
    const auto frame = parts.front ().bytes ();
    return decode_frame (
      std::span (reinterpret_cast<const std::uint8_t *> (frame.data ()), frame.size ()),
      capture_flow);
}

std::pair<stream_header_t, zlink::message_t>
stream_runtime_t::decode_frame (std::span<const std::uint8_t> bytes, bool capture_flow)
{
    auto [header, payload] = decode_frame_view (bytes, capture_flow);
    return {std::move (header), zlink::message_t::from (payload)};
}

std::pair<stream_header_t, std::span<const std::uint8_t>>
stream_runtime_t::decode_frame_view (std::span<const std::uint8_t> bytes, bool capture_flow)
{
    if (bytes.size () < frame_prefix_size)
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM frame prefix is incomplete");
    const std::size_t header_size = frame_header_length (bytes);
    const auto payload_size =
      (static_cast<std::size_t> (bytes[2]) << 24) | (static_cast<std::size_t> (bytes[3]) << 16)
      | (static_cast<std::size_t> (bytes[4]) << 8) | static_cast<std::size_t> (bytes[5]);
    if (header_size > bytes.size () - frame_prefix_size
        || payload_size != bytes.size () - frame_prefix_size - header_size)
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "STREAM frame size does not match its prefix");
    auto header = decode_header (bytes.subspan (frame_prefix_size, header_size), capture_flow);
    if (!header)
        throw framework_exception_t (detail::failure_kind (header),
                                     header.error () ? header.error ()->what ()
                                                     : "STREAM header decode failed");
    return {std::move (header.value ()), bytes.subspan (frame_prefix_size + header_size)};
}

stream_header_t stream_runtime_t::make_terminal_header (stream_message_kind_t kind,
                                                        const stream_header_t &request_header,
                                                        stream_metadata_t admission_metadata)
{
    const auto codec =
      kind == stream_message_kind_t::error ? stream_codec_t::json : request_header.codec ();
    const bool include_actor_slot = admission_metadata.empty ();
    stream_header_t header (kind, codec, stream_header_flags_t::has_request_seq,
                            request_header.request_seq (), "", std::move (admission_metadata));
    if (auto correlation = request_header.correlation_id ()) {
        header.with_correlation_id (std::string (*correlation));
    }
    if (auto actor_slot = request_header.actor_slot (); include_actor_slot && actor_slot)
        header.with_actor_slot (*actor_slot);
    return header;
}

result_t<stream_header_t> stream_runtime_t::decode_header (const std::vector<std::uint8_t> &bytes,
                                                           bool *forbidden_datagram_kind) const
{
    return decode_header (bytes, message_flow_tracer_t (_state->dispatch).flow_tracing (),
                          forbidden_datagram_kind);
}

result_t<stream_header_fields_t> decode_stream_header_view (
  std::span<const std::byte> input,
  bool capture_flow,
  const std::function<void (std::string_view, std::string_view)> &on_metadata,
  bool *forbidden_datagram_kind)
{
    using header_result_t = result_t<stream_header_fields_t>;
    const std::span<const std::uint8_t> bytes (
      reinterpret_cast<const std::uint8_t *> (input.data ()), input.size ());
    namespace wire = zlink::detail::stream_wire;
    if (forbidden_datagram_kind) {
        *forbidden_datagram_kind = bytes.size () >= 2
                                   && bytes[0] == runtime::flow_id_t::format_marker
                                   && bytes[1] == wire::unreliable_kind;
        if (*forbidden_datagram_kind)
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "Unreliable kind on a datagram connection");
    }
    if (bytes.size () < 5) {
        return header_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM header is too short");
    }
    std::size_t offset = 0;
    auto read_text = [&] (std::size_t size) {
        const std::string_view text (reinterpret_cast<const char *> (bytes.data () + offset), size);
        offset += size;
        return text;
    };
    if (bytes[offset++] != runtime::flow_id_t::format_marker) {
        return header_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM format marker is invalid");
    }
    const auto wire_kind = bytes[offset++];
    const auto kind = wire_kind == wire::unreliable_kind
                        ? stream_message_kind_t::send
                        : static_cast<stream_message_kind_t> (wire_kind);
    const auto codec = static_cast<stream_codec_t> (bytes[offset++]);
    const auto flags = static_cast<stream_header_flags_t> (bytes[offset++]);
    std::optional<wire::unreliable_fields_t> unreliable;
    if (wire_kind == wire::unreliable_kind) {
        unreliable = wire::decode_unreliable_fields (bytes.subspan (offset),
                                                     static_cast<std::uint8_t> (flags));
        if (!unreliable)
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "Invalid unreliable STREAM header");
        offset += wire::unreliable_fields_size;
    }
    std::optional<std::uint64_t> request_seq;
    if (has_flag (flags, stream_header_flags_t::has_request_seq)) {
        if (bytes.size () - offset < 8) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM request sequence is incomplete");
        }
        request_seq = read_u64 (bytes, offset);
    }
    if (offset >= bytes.size ()) {
        return header_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM packet name length is missing");
    }
    const auto name_size = bytes[offset++];
    if (bytes.size () - offset < name_size) {
        return header_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM packet name is invalid");
    }
    const auto name = read_text (name_size);

    bool has_metadata = false;
    if (has_flag (flags, stream_header_flags_t::has_metadata)) {
        if (bytes.size () - offset < 2) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM metadata length is missing");
        }
        const auto metadata_size = read_u16 (bytes, offset);
        if (bytes.size () - offset < metadata_size) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM metadata is incomplete");
        }
        const auto metadata_end = offset + metadata_size;
        if (offset >= metadata_end) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM metadata count is missing");
        }
        const auto count = bytes[offset++];
        has_metadata = count != 0;
        for (std::uint8_t i = 0; i < count; ++i) {
            if (offset >= metadata_end) {
                return header_result_t::failure (framework_error_kind_t::protocol_error,
                                                 "STREAM metadata key length is missing");
            }
            const auto key_size = bytes[offset++];
            if (key_size == 0 || metadata_end - offset < key_size) {
                return header_result_t::failure (framework_error_kind_t::protocol_error,
                                                 "STREAM metadata key is incomplete");
            }
            const auto key = read_text (key_size);
            if (metadata_end - offset < 2) {
                return header_result_t::failure (framework_error_kind_t::protocol_error,
                                                 "STREAM metadata value length is missing");
            }
            const auto value_size = read_u16 (bytes, offset);
            if (metadata_end - offset < value_size) {
                return header_result_t::failure (framework_error_kind_t::protocol_error,
                                                 "STREAM metadata value is incomplete");
            }
            on_metadata (key, read_text (value_size));
        }
        if (offset != metadata_end) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM metadata has trailing bytes");
        }
    }
    std::optional<std::string_view> correlation;
    if (has_flag (flags, stream_header_flags_t::has_correlation_id)) {
        if (offset >= bytes.size ()) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM correlation id length is missing");
        }
        const auto correlation_size = bytes[offset++];
        if (correlation_size == 0 || bytes.size () - offset < correlation_size) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM correlation id is incomplete");
        }
        correlation = read_text (correlation_size);
    }
    std::optional<std::string_view> flow_id;
    std::optional<flow_origin_t> flow_origin;
    if (has_flag (flags, stream_header_flags_t::has_flow_id)) {
        if (bytes.size () - offset < runtime::flow_id_t::encoded_length + 1) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM header flow fields are incomplete");
        }
        if (capture_flow) {
            flow_id = read_text (runtime::flow_id_t::encoded_length);
            flow_origin = static_cast<flow_origin_t> (bytes[offset++]);
        } else {
            /* flow-correlation §4: at Off the observation-only pair is
             * skipped structurally — the 36-byte flow id is neither
             * materialized nor validated (length check above stays). */
            offset += runtime::flow_id_t::encoded_length + 1;
        }
    }
    std::optional<std::uint16_t> actor_slot;
    if (has_flag (flags, stream_header_flags_t::has_actor_slot)) {
        if (bytes.size () - offset < 2) {
            return header_result_t::failure (framework_error_kind_t::protocol_error,
                                             "STREAM actor slot is incomplete");
        }
        actor_slot = read_u16 (bytes, offset);
    }
    if (offset != bytes.size ()) {
        return header_result_t::failure (framework_error_kind_t::protocol_error,
                                         "STREAM header has trailing bytes");
    }

    stream_header_fields_t header{kind,        codec,   flags,       request_seq, name,
                                  correlation, flow_id, flow_origin, actor_slot,  unreliable};
    if (auto valid = validate_stream_header (header, has_metadata); !valid) {
        return result_access_t::failure<stream_header_fields_t> (valid.exception ());
    }
    return header_result_t::success (header);
}

result_t<stream_header_t> stream_runtime_t::decode_header (std::span<const std::uint8_t> bytes,
                                                           bool capture_flow,
                                                           bool *forbidden_datagram_kind)
{
    stream_metadata_t metadata;
    auto add_metadata = [&] (std::string_view key, std::string_view value) {
        metadata.with (std::string (key), std::string (value));
    };
    const auto decoded = decode_stream_header_view (
      std::as_bytes (bytes), capture_flow, std::ref (add_metadata), forbidden_datagram_kind);
    if (!decoded)
        return result_access_t::failure<stream_header_t> (decoded.exception ());
    const auto &wire = decoded.value ();
    stream_header_t header (wire.kind, wire.codec, wire.flags, wire.request_seq,
                            std::string (wire.packet_name), std::move (metadata));
    if (wire.unreliable)
        header.unreliable =
          stream_unreliable_t{wire.unreliable->channel, wire.unreliable->binding_generation};
    if (wire.correlation_id)
        header.with_correlation_id (std::string (*wire.correlation_id));
    if (wire.flow_id && wire.flow_origin)
        header.with_flow (std::string (*wire.flow_id), *wire.flow_origin);
    if (wire.actor_slot)
        header.with_actor_slot (*wire.actor_slot);
    return result_t<stream_header_t>::success (std::move (header));
}

std::vector<std::uint8_t>
stream_runtime_t::encode_session_closing_payload (stream_close_reason_t reason,
                                                  std::string_view diagnostic)
{
    if (diagnostic.size () > 512) {
        diagnostic = diagnostic.substr (0, 512);
    }
    std::vector<std::uint8_t> bytes;
    bytes.reserve (4 + diagnostic.size ());
    bytes.push_back (1);
    bytes.push_back (static_cast<std::uint8_t> (reason));
    bytes.push_back (static_cast<std::uint8_t> ((diagnostic.size () >> 8) & 0xff));
    bytes.push_back (static_cast<std::uint8_t> (diagnostic.size () & 0xff));
    bytes.insert (bytes.end (), diagnostic.begin (), diagnostic.end ());
    return bytes;
}

std::vector<std::uint8_t> stream_runtime_t::encode_actor_bound_payload (std::uint16_t actor_slot,
                                                                        std::string_view actor_id)
{
    if (actor_slot == 0 || actor_id.empty ()
        || actor_id.size () > std::numeric_limits<std::uint8_t>::max ()) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "STREAM Actor binding control is invalid");
    }
    std::vector<std::uint8_t> bytes;
    bytes.reserve (4 + actor_id.size ());
    bytes.push_back (1);
    append_u16 (bytes, actor_slot);
    bytes.push_back (static_cast<std::uint8_t> (actor_id.size ()));
    bytes.insert (bytes.end (), actor_id.begin (), actor_id.end ());
    return bytes;
}

std::vector<std::uint8_t> stream_runtime_t::encode_actor_unbound_payload (std::uint16_t actor_slot)
{
    if (actor_slot == 0) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "STREAM Actor slot must not be zero");
    }
    std::vector<std::uint8_t> bytes{1};
    append_u16 (bytes, actor_slot);
    return bytes;
}

std::vector<std::uint8_t>
stream_runtime_t::encode_actor_generation_payload (std::uint16_t actor_slot,
                                                   std::uint16_t generation)
{
    if (generation == 0) {
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     "STREAM Actor binding generation must not be zero");
    }
    auto bytes = encode_actor_unbound_payload (actor_slot);
    append_u16 (bytes, generation);
    return bytes;
}

task_t<void> stream_runtime_t::write_admission_packet (stream_t stream,
                                                       const char *packet_name,
                                                       const nlohmann::json &payload,
                                                       const stream_header_t *request) const
{
    auto header = request
                    ? make_terminal_header (stream_message_kind_t::response, *request)
                    : stream_header_t (stream_message_kind_t::send, stream_codec_t::json,
                                       stream_header_flags_t::none, std::nullopt, packet_name, {});
    auto bytes =
      encoded_payload_to_raw (_state->serializers->get<nlohmann::json> ().serialize (payload));
    return stream.write_packet_with_header (std::move (header), std::move (bytes)).async ();
}

std::stop_token stream_runtime_t::session_closed (const stream_t &stream) const noexcept
{
    return stream._state->closed.get_token ();
}

task_t<void> stream_runtime_t::connection_closed (const stream_t &stream) const
{
    return stream._state->connection_closed.task ();
}

void stream_runtime_t::mark_connection_closed (stream_t &stream) const
{
    stream._state->connection_closed.complete (result_t<void>::success ());
}

void stream_runtime_t::mark_connection_open (stream_t &stream) const
{
    stream._state->connection_closed = task_completion_source_t<void> ();
}

void stream_runtime_t::send_control_frame (stream_t &stream,
                                           const char *name,
                                           std::optional<stream_close_reason_t> close_reason,
                                           std::string_view diagnostic,
                                           std::function<void ()> completed) const noexcept
{
    const auto report_error = [state = _state, name] (const result_t<void> *result,
                                                      std::exception_ptr exception) {
        dispatch_error_reporter_t (state->dispatch).report_lazy ([&] {
            message_dispatch_error_event_t error{};
            error.surface = dispatch_error_surface_t::stream_session;
            error.message_kind = dispatch_message_kind_t::control;
            error.reason = dispatch_error_reason_t::handler_exception;
            error.action = dispatch_error_action_t::drop;
            error.packet_name = name;
            error.exception = result && result->error ()
                                ? std::make_exception_ptr (*result->error ())
                                : std::move (exception);
            return error;
        });
    };
    try {
        stream_header_t header (stream_message_kind_t::control, stream_codec_t::raw,
                                stream_header_flags_t::none, std::nullopt, name, {});
        auto payload =
          close_reason
            ? zlink::message_t::from (encode_session_closing_payload (*close_reason, diagnostic))
            : zlink::message_t{};
        auto submission = std::make_shared<stream_write_call_t> (
          stream.write_packet_with_header (std::move (header), std::move (payload)));
        auto pending = submission->async ();
        observe_task_completion (
          pending, [submission, report_error, completed] (const result_t<void> &result) {
              if (!result)
                  report_error (&result, {});
              if (completed)
                  completed ();
          });
    }
    catch (...) {
        report_error (nullptr, std::current_exception ());
        if (completed)
            completed ();
    }
}

void stream_runtime_t::send_session_closing (stream_t &stream,
                                             stream_close_reason_t reason,
                                             std::string_view diagnostic,
                                             std::function<void ()> completed) const noexcept
{
    send_control_frame (stream, "session-closing", reason, diagnostic, std::move (completed));
}

void stream_runtime_t::send_heartbeat_ping (stream_t &stream) const noexcept
{
    send_control_frame (stream, detail::heartbeat_ping_name);
}

void stream_runtime_t::send_heartbeat_pong (stream_t &stream) const noexcept
{
    send_control_frame (stream, detail::heartbeat_pong_name);
}

void stream_runtime_t::dispatch_control_frame (stream_t &stream,
                                               const stream_header_t &header,
                                               const zlink::message_t &payload) const
{
    const auto name = header.packet_name ();
    const auto log_ignored = [&] {
        const auto &logger = dispatch_options_access_t::logger (_state->dispatch);
        if (logger && logger->is_enabled (log_level_t::debug)) {
            const auto rid = stream.routing_id ();
            diagnostic_event_sink_t::log_if_configured (
              logger, log_level_t::debug, "Ignored STREAM control",
              {{"control_name", std::string (name)},
               {"payload_bytes", std::to_string (payload.size ())},
               {"peer_session_rid", rid ? rid->to_hex () : std::string{}}});
        }
    };
    if (name == detail::heartbeat_ping_name) {
        if (payload.size () != 0)
            log_ignored ();
        send_heartbeat_pong (stream);
    } else if (name == detail::heartbeat_pong_name) {
        if (payload.size () != 0)
            log_ignored ();
    } else if (name == "$zlink.actor.bound" || name == "$zlink.actor.unbound"
               || name == "$zlink.actor.generation"
               || !name.starts_with (zlink::detail::stream_wire::reserved_packet_name_prefix)) {
        throw framework_exception_t (framework_error_kind_t::protocol_error,
                                     "Unexpected STREAM control packet");
    } else {
        log_ignored ();
    }
}

stream_t
stream_runtime_t::open_session (std::string stream_name,
                                std::stop_token shutdown_cancellation,
                                std::shared_ptr<connect_token_verification_t> verification) const
{
    if (_state->streams.find (stream_name) == _state->streams.end ()) {
        throw framework_exception_t (framework_error_kind_t::not_found,
                                     "STREAM endpoint is not registered");
    }
    auto state = std::make_shared<stream_state_t> ();
    const auto session_id = _state->next_session_id.fetch_add (1, std::memory_order_relaxed);
    state->session_id = std::move (stream_name) + ":" + std::to_string (session_id);
    state->shutdown_cancellation = std::move (shutdown_cancellation);
    if (verification)
        state->connect_tokens = std::make_shared<session_connect_tokens_t> (
          std::move (verification), state->closed.get_token ());
    state->serializers = _state->serializers;
    state->compression_codec = _state->compression_codec;
    return stream_t (state);
}

void stream_runtime_t::set_session_identity (stream_t &stream,
                                             std::optional<zlink::routing_id_t> routing_id,
                                             std::optional<std::string> local_address,
                                             std::optional<std::string> remote_address) const
{
    stream._state->routing_id = std::move (routing_id);
    set_session_addresses (stream, std::move (local_address), std::move (remote_address));
}

void stream_runtime_t::set_session_addresses (stream_t &stream,
                                              std::optional<std::string> local_address,
                                              std::optional<std::string> remote_address) const
{
    stream._state->local_address = std::move (local_address);
    stream._state->remote_address = std::move (remote_address);
}

void stream_runtime_t::set_session_codec (stream_t &stream, stream_codec_t codec) const
{
    if (auto *actors = stream._state->actors.load (std::memory_order_acquire))
        detail::session_actor_manager_access_t::set_codec (*actors, codec);
}

result_t<void>
stream_runtime_t::dispatch_application (stream_t &stream,
                                        std::function<task_t<void> ()> callback) const
{
    return stream_session_dispatcher_t (*stream._state).dispatch_application (std::move (callback));
}

result_t<void>
stream_runtime_t::dispatch_application_async (stream_t &stream,
                                              std::function<task_t<void> ()> callback,
                                              async_dispatch_completion_t completion,
                                              async_dispatch_started_t started,
                                              async_dispatch_cancel_t cancelled) const
{
    return stream_session_dispatcher_t (*stream._state)
      .dispatch_application_async (std::move (callback), std::move (completion),
                                   std::move (started), std::move (cancelled));
}

result_t<void>
stream_runtime_t::dispatch_control_async (stream_t &stream,
                                          std::function<task_t<void> ()> callback,
                                          async_dispatch_completion_t completion) const
{
    return stream_session_dispatcher_t (*stream._state)
      .dispatch_control_async (std::move (callback), std::move (completion));
}

result_t<void>
stream_runtime_t::dispatch_infrastructure (stream_t &stream,
                                           std::function<task_t<void> ()> callback) const
{
    return stream_session_dispatcher_t (*stream._state)
      .dispatch_infrastructure (std::move (callback));
}

result_t<void>
stream_runtime_t::dispatch_infrastructure_async (stream_t &stream,
                                                 std::function<task_t<void> ()> callback,
                                                 async_dispatch_completion_t completion) const
{
    return stream_session_dispatcher_t (*stream._state)
      .dispatch_infrastructure_async (std::move (callback), std::move (completion));
}

result_t<void> stream_runtime_t::dispatch_final (stream_t &stream,
                                                 std::function<task_t<void> ()> callback) const
{
    return stream_session_dispatcher_t (*stream._state).dispatch_final (std::move (callback));
}

result_t<void> stream_runtime_t::dispatch_final_async (stream_t &stream,
                                                       std::function<task_t<void> ()> callback,
                                                       async_dispatch_completion_t completion) const
{
    return stream_session_dispatcher_t (*stream._state)
      .dispatch_final_async (std::move (callback), std::move (completion));
}

result_t<void> stream_runtime_t::dispatch_connected (packet_stream_session_t &session,
                                                     stream_t &stream) const
{
    return dispatch_infrastructure (stream, [&] { return session.on_connected (stream); });
}

result_t<void> stream_runtime_t::dispatch_connected_async (
  packet_stream_session_t &session, stream_t &stream, async_dispatch_completion_t completion) const
{
    auto dispatch_stream = stream;
    return dispatch_infrastructure_async (
      stream,
      [session = &session, dispatch_stream = std::move (dispatch_stream)] () mutable {
          return session->on_connected (dispatch_stream);
      },
      std::move (completion));
}

result_t<message_t> stream_runtime_t::decode_compressed_packet (const zlink::message_t &payload,
                                                                const stream_state_t &state,
                                                                stream_codec_t codec)
{
    auto decoded = decompress_stream_payload (payload, state.compression_codec);
    if (!decoded)
        return detail::result_access_t::failure<message_t> (decoded.exception ());
    return result_t<message_t>::success (message_t::from_raw (
      std::move (decoded.value ()), state.serializers, stream_content_type (codec)));
}

runtime::flow_context_t::scope_t
stream_runtime_t::receive_packet (const stream_header_t &header,
                                  const std::optional<zlink::routing_id_t> &rid) const
{
    const detail::message_flow_tracer_t flow_tracer (_state->dispatch);
    const auto flow_mode = flow_tracer.mode ();
    std::optional<std::string> inbound_flow_id;
    if (runtime::flow_context_t::tracing (flow_mode)) {
        if (auto id = header.flow_id ())
            inbound_flow_id = std::string (*id);
    }
    auto flow_scope = runtime::flow_context_t::enter (
      std::move (inbound_flow_id), header.flow_origin (), flow_mode, flow_origin_t::inbound,
      runtime::flow_context_t::tracing (flow_mode) && rid
        ? std::optional<std::string> (rid->to_hex ())
        : std::nullopt);
    if (flow_tracer.enabled_for (message_flow_outcome_t::received)) {
        flow_tracer.trace (message_flow_outcome_t::received, [&] {
            return stream_packet_flow_event (message_flow_outcome_t::received, header);
        });
    }
    return flow_scope;
}

result_t<void> stream_runtime_t::dispatch_packet (packet_stream_session_t &session,
                                                  stream_t &stream,
                                                  const stream_header_t &header,
                                                  const zlink::message_t &payload) const
{
    if (auto valid = validate_header (header); !valid) {
        return valid;
    }
    const bool compressed = has_flag (header.flags (), stream_header_flags_t::payload_compressed);
    auto handler_payload = payload;
    if (compressed && !header.unreliable) {
        auto decoded = decompress_stream_payload (payload, _state->compression_codec);
        if (!decoded)
            return detail::result_access_t::failure<void> (decoded.exception ());
        handler_payload = std::move (decoded.value ());
    }
    if (!header.unreliable)
        stream._state->application_codec.store (header.codec (), std::memory_order_release);
    const auto flow_scope = receive_packet (header, stream.routing_id ());
    const detail::message_flow_tracer_t flow_tracer (_state->dispatch);
    auto current_flow = runtime::flow_context_t::current ();
    auto dispatch_stream = stream;
    dispatch_stream._reply_header = header;
    dispatch_stream._reply_submission.reset ();
    if (header.request_seq ())
        dispatch_stream._reply_submission = std::make_shared<stream_reply_submission_t> ();
    auto packet = std::make_shared<packet_dispatch_state_t> (header);
    packet->reply_submission = dispatch_stream._reply_submission;
    packet->context.packet_name = std::string (header.packet_name ());
    packet->context.can_reply = header.request_seq ().has_value ();
    if (compressed && header.unreliable)
        packet->deferred_compressed_payload.emplace (std::move (handler_payload));
    else
        packet->payload = message_t::from_raw (std::move (handler_payload), _state->serializers,
                                               detail::stream_content_type (header.codec ()));
    return dispatch_application (
      stream, [session = &session, dispatch_stream = std::move (dispatch_stream),
               packet = std::move (packet), current_flow = std::move (current_flow),
               flow_tracer] () mutable {
          runtime::flow_context_t::scope_t callback_flow (std::move (current_flow));
          auto *actors = dispatch_stream._state->actors.load (std::memory_order_acquire);
          const auto state = dispatch_stream._state;
          return dispatch_packet_session (session, std::move (dispatch_stream), std::move (packet),
                                          actors, flow_tracer, *state);
      });
}

result_t<void> stream_runtime_t::dispatch_packet_async (packet_stream_session_t &session,
                                                        stream_t &stream,
                                                        const stream_header_t &header,
                                                        const zlink::message_t &payload,
                                                        async_dispatch_completion_t completion,
                                                        async_dispatch_started_t started,
                                                        async_dispatch_cancel_t cancelled,
                                                        std::shared_ptr<void> admission_lease,
                                                        std::shared_ptr<void> global_permit,
                                                        async_dispatch_started_t ticket_used,
                                                        bool authentication) const
{
    if (auto valid = validate_header (header); !valid) {
        return valid;
    }
    const auto flow_scope = receive_packet (header, stream.routing_id ());
    return dispatch_packet_async (
      runtime::flow_context_t::current (), session, stream, header, payload, std::move (completion),
      std::move (started), std::move (cancelled), std::move (admission_lease),
      std::move (global_permit), std::move (ticket_used), authentication);
}

result_t<void> stream_runtime_t::dispatch_packet_async (std::optional<runtime::flow_value_t> flow,
                                                        packet_stream_session_t &session,
                                                        stream_t &stream,
                                                        const stream_header_t &header,
                                                        const zlink::message_t &payload,
                                                        async_dispatch_completion_t completion,
                                                        async_dispatch_started_t started,
                                                        async_dispatch_cancel_t cancelled,
                                                        std::shared_ptr<void> admission_lease,
                                                        std::shared_ptr<void> global_permit,
                                                        async_dispatch_started_t ticket_used,
                                                        bool authentication) const
{
    std::shared_ptr<packet_dispatch_state_t> packet;
    if (admission_lease) {
        packet = std::make_shared<packet_dispatch_state_t> (header);
        packet->reply_submission = std::make_shared<stream_reply_submission_t> (
          std::move (admission_lease), stream._state->closed.get_token ());
    }
    const bool compressed = has_flag (header.flags (), stream_header_flags_t::payload_compressed);
    auto handler_payload = payload;
    if (compressed && !header.unreliable) {
        auto decoded = decompress_stream_payload (payload, _state->compression_codec);
        if (!decoded)
            return detail::result_access_t::failure<void> (decoded.exception ());
        handler_payload = std::move (decoded.value ());
    }
    if (!header.unreliable)
        stream._state->application_codec.store (header.codec (), std::memory_order_release);
    const detail::message_flow_tracer_t flow_tracer (_state->dispatch);
    auto dispatch_stream = stream;
    dispatch_stream._reply_header = header;
    if (!packet) {
        packet = std::make_shared<packet_dispatch_state_t> (header);
        if (header.request_seq ())
            packet->reply_submission = std::make_shared<stream_reply_submission_t> ();
    }
    packet->global_admission_permit = std::move (global_permit);
    packet->ticket_used = std::move (ticket_used);
    dispatch_stream._reply_submission = packet->reply_submission;
    packet->context.packet_name = std::string (header.packet_name ());
    packet->context.can_reply = header.request_seq ().has_value ();
    if (compressed && header.unreliable)
        packet->deferred_compressed_payload.emplace (std::move (handler_payload));
    else
        packet->payload = message_t::from_raw (std::move (handler_payload), _state->serializers,
                                               detail::stream_content_type (header.codec ()));
    return dispatch_application_async (
      stream,
      [session = &session, dispatch_stream = std::move (dispatch_stream),
       packet = std::move (packet), flow = std::move (flow), flow_tracer,
       authentication] () mutable {
          if (packet->reply_submission && packet->reply_submission->admission_limited ()
              && dispatch_stream._state->closed.stop_requested ()) {
              return task_t<void> (result_t<void>::failure (framework_error_kind_t::shutting_down,
                                                            "STREAM session is disconnected"));
          }
          runtime::flow_context_t::scope_t callback_flow (std::move (flow));
          auto *actors = dispatch_stream._state->actors.load (std::memory_order_acquire);
          std::shared_ptr<connect_token_authentication_t> verification;
          if (authentication && dispatch_stream._state->connect_tokens) {
              verification = std::make_shared<connect_token_authentication_t> (
                dispatch_stream._state->connect_tokens);
              dispatch_stream._connect_token_authentication = verification;
          }
          const auto state = dispatch_stream._state;
          return dispatch_packet_session (session, std::move (dispatch_stream), std::move (packet),
                                          actors, flow_tracer, *state, std::move (verification));
      },
      std::move (completion), std::move (started), std::move (cancelled));
}

result_t<void> stream_runtime_t::dispatch_disconnected (packet_stream_session_t &session,
                                                        stream_t &stream) const
{
    stream._state->request_close ();
    return dispatch_final (stream, [&] { return session.on_disconnected (stream); });
}

result_t<void> stream_runtime_t::dispatch_disconnected_async (
  packet_stream_session_t &session, stream_t &stream, async_dispatch_completion_t completion) const
{
    auto dispatch_stream = stream;
    return dispatch_final_async (
      stream,
      [session = &session, dispatch_stream = std::move (dispatch_stream)] () mutable {
          dispatch_stream._state->request_close ();
          return session->on_disconnected (dispatch_stream);
      },
      std::move (completion));
}

result_t<void> stream_runtime_t::dispatch_actor_binding_replaced_async (
  stream_t &stream,
  std::string actor_id,
  actor_binding_replaced_dispatch_t dispatch,
  async_dispatch_completion_t completion) const
{
    if (!dispatch) {
        return result_t<void>::failure (framework_error_kind_t::not_configured,
                                        "STREAM Actor binding replacement dispatch is empty");
    }
    auto dispatch_stream = stream;
    return dispatch_control_async (
      stream,
      [dispatch = std::move (dispatch), dispatch_stream = std::move (dispatch_stream),
       actor_id = std::move (actor_id)] () mutable {
          return dispatch (dispatch_stream, std::move (actor_id));
      },
      std::move (completion));
}

std::string stream_runtime_t::running_application (stream_t &stream) const
{
    std::shared_ptr<runtime::session_serial_executor_t> executor;
    {
        std::lock_guard lock (stream._state->dispatch_mutex);
        executor = stream._state->session_serial_executor;
    }
    return executor ? executor->running_application ("host stream=" + stream.session_id ()) : "";
}

void stream_runtime_t::drain_async_dispatch (stream_t &stream) const
{
    stream_session_dispatcher_t (*stream._state).drain_async ();
}

void stream_runtime_t::mark_disconnected (stream_t &stream) const
{
    mark_disconnected (stream, bound_session_stop_reason_t::binding_lost);
}

void stream_runtime_t::mark_disconnected (stream_t &stream,
                                          bound_session_stop_reason_t reason) const
{
    stream._state->request_close (reason == bound_session_stop_reason_t::shutdown
                                    ? boundary_error_t::shutdown
                                    : boundary_error_t::disconnected);
    const std::lock_guard<std::mutex> lock (stream._state->transport_writer_mutex);
    stream._state->transport_writer = {};
}

result_t<void> stream_runtime_t::dispatch_error (packet_stream_session_t &session,
                                                 stream_t &stream,
                                                 const stream_error_t &error) const
{
    return dispatch_infrastructure (stream, [&] { return session.on_error (stream, error); });
}

result_t<void> stream_runtime_t::dispatch_error_async (packet_stream_session_t &session,
                                                       stream_t &stream,
                                                       const stream_error_t &error,
                                                       async_dispatch_completion_t completion) const
{
    auto dispatch_stream = stream;
    return dispatch_infrastructure_async (
      stream,
      [session = &session, dispatch_stream = std::move (dispatch_stream), error] () mutable {
          return session->on_error (dispatch_stream, error);
      },
      std::move (completion));
}

void stream_runtime_t::attach_unreliable_receive (stream_t &stream,
                                                  std::function<void ()> count_stale) const
{
    stream._state->udp = true;
    stream._state->count_stale_unreliable = std::move (count_stale);
}

void stream_runtime_t::attach_transport_writer (
  stream_t &stream,
  std::function<task_t<void> (const stream_header_t &, const zlink::message_t &)> writer) const
{
    if (writer) {
        attach_transport_writer (
          stream, [writer = std::move (writer)] (const auto &header, const auto &payload,
                                                 const auto &admission_reply, auto *) {
              auto submitted = writer (header, payload);
              if (admission_reply) {
                  detail::observe_task_terminal (submitted, [admission_reply] (const auto &result) {
                      if (result)
                          admission_reply->complete ();
                  });
              }
              return submitted;
          });
    } else {
        attach_transport_writer (stream, stream_state_t::transport_writer_t{});
    }
}

void stream_runtime_t::attach_transport_writer (stream_t &stream,
                                                stream_state_t::transport_writer_t writer) const
{
    auto retained =
      writer ? std::make_shared<stream_state_t::transport_writer_t> (std::move (writer)) : nullptr;
    const std::lock_guard<std::mutex> lock (stream._state->transport_writer_mutex);
    stream._state->transport_writer = std::move (retained);
}

std::vector<stream_header_t> stream_runtime_t::written_headers (const stream_t &stream) const
{
    const std::lock_guard<std::mutex> lock (stream._state->state_mutex);
    return stream._state->written_headers;
}

std::vector<zlink::message_t> stream_runtime_t::written_payloads (const stream_t &stream) const
{
    const std::lock_guard<std::mutex> lock (stream._state->state_mutex);
    return stream._state->written_payloads;
}

} // namespace zlink::framework::detail
