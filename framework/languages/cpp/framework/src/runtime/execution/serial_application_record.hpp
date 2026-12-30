/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/spots/spot.hpp>
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/stateful/stateful_object_runtime.hpp"
#include "runtime/stateful/accepted_actor_record.hpp"

#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <variant>

namespace zlink::framework::detail
{
struct handoff_identity_t;
class stream_reply_submission_t;
}

namespace zlink::framework::runtime::foundation
{
class operation_registry_t;
}

namespace zlink::framework::runtime
{
class serial_turn_handle_impl_t;

// The FIFO owns payload, position and the single current permit.
struct serial_application_admission_t
{
    using initial_t = runtime::handler_entry_t;
    // The job queue stopped before this record could run, so its FIFO cancels it.
    struct stopped_t
    {
    };
    struct durable_t
    {
        std::variant<initial_t, application_job_queue_t::permit_t, stopped_t> supply;
        application_job_queue_t::source_kind_t source_kind =
          application_job_queue_t::source_kind_t::pausable;
    };
    std::shared_ptr<application_job_queue_t> jobs;
    std::variant<initial_t, durable_t> reservation;

    serial_application_admission_t () = default;
    serial_application_admission_t (serial_application_admission_t &&) = default;
    serial_application_admission_t &operator= (serial_application_admission_t &&) = default;
    serial_application_admission_t (const serial_application_admission_t &) = delete;
    serial_application_admission_t &operator= (const serial_application_admission_t &) = delete;
    ~serial_application_admission_t () { release_initial (); }

    bool durable () const noexcept { return std::holds_alternative<durable_t> (reservation); }
    bool ready () const noexcept
    {
        if (!durable ())
            return !std::get<initial_t> (reservation).needs_reacquisition ();
        return !jobs
               || std::holds_alternative<application_job_queue_t::permit_t> (
                 std::get<durable_t> (reservation).supply);
    }
    bool stopped () const noexcept
    {
        const auto *owned = std::get_if<durable_t> (&reservation);
        return owned && std::holds_alternative<stopped_t> (owned->supply);
    }
    // Saved work is in memory already, so its permit does not wait. It counts toward the
    // source that received it. False means that the job queue stopped.
    bool reacquire (std::uint64_t payload_bytes)
    {
        auto &owned = std::get<durable_t> (reservation);
        if (jobs->stopped ()) {
            owned.supply.emplace<stopped_t> ();
            return false;
        }
        owned.supply.emplace<application_job_queue_t::permit_t> (
          jobs->acquire_without_waiting (owned.source_kind, payload_bytes));
        return true;
    }
    void retain_initial (initial_t release)
    {
        if (durable ())
            std::get<durable_t> (reservation).supply = std::move (release);
        else
            reservation = std::move (release);
    }
    void release_initial ()
    {
        auto *initial = durable ()
                          ? std::get_if<initial_t> (&std::get<durable_t> (reservation).supply)
                          : std::get_if<initial_t> (&reservation);
        if (initial) {
            if (auto release = std::exchange (*initial, {}))
                release ();
        }
    }
    void take_over (initial_t *detached = nullptr)
    {
        initial_t release;
        if (auto *owned = std::get_if<durable_t> (&reservation)) {
            if (auto *initial = std::get_if<initial_t> (&owned->supply))
                release = std::exchange (*initial, {});
            else if (stopped ())
                owned->supply.emplace<initial_t> ();
        } else {
            release = std::move (std::get<initial_t> (reservation));
            reservation.emplace<durable_t> ();
        }
        if (const auto kind = release.source_kind ())
            std::get<durable_t> (reservation).source_kind = *kind;
        if (detached)
            *detached = std::move (release);
        else if (release)
            release ();
    }
    void discard ()
    {
        release_initial ();
        if (durable ())
            std::get<durable_t> (reservation).supply.emplace<initial_t> ();
    }
    void enter_handler ()
    {
        if (!durable ()) {
            release_initial ();
            return;
        }
        auto &supply = std::get<durable_t> (reservation).supply;
        if (auto *permit = std::get_if<application_job_queue_t::permit_t> (&supply))
            permit->release_for_handler_entry ();
        supply.emplace<initial_t> ();
    }
};

// A process-local accepted target. Its linear terminal returns the existing
// activation admission on completion, export, or a lost mailbox publication.
struct serial_application_target_t
{
    serial_application_target_t () = default;
    serial_application_target_t (const serial_application_target_t &) = delete;
    serial_application_target_t &operator= (const serial_application_target_t &) = delete;
    std::shared_ptr<serial_execution_queue_t> queue;
    std::variant<std::shared_ptr<void>, framework_exception_t> context;
    std::shared_ptr<void> instance;
    std::function<void ()> terminal;
    ~serial_application_target_t () { release (); }
    void release ()
    {
        if (auto complete = std::exchange (terminal, {}))
            complete ();
    }
};

struct admitted_bound_session_reply_target_t
{
    std::vector<std::uint8_t> session_owner_rid;
    std::uint64_t binding_token = 0;
};

struct serial_application_record_t
{
    using invocation_t = std::pair<zlink::message_t, spot_inbound_message_t>;

    struct spot_identity_t
    {
        protocol::spot_message_header_t header;
        protocol::request_source_fence_t source;
    };

    void set_spot_identity (spot_identity_t identity, zlink::message_t header)
    {
        native_t native;
        native.identity = std::move (identity);
        native.header = std::move (header);
        _storage = std::move (native);
    }

    invocation_t *invocation () noexcept
    {
        auto *native = std::get_if<native_t> (&_storage);
        return native ? &native->invocation : nullptr;
    }

    const stateful::turn_record_t *identity () const noexcept
    {
        const auto *native = std::get_if<native_t> (&_storage);
        const auto *owned_native = native ? std::get_if<frozen_t> (&native->identity) : nullptr;
        if (native && !owned_native)
            return nullptr;
        const auto &owned = native ? *owned_native : std::get<frozen_t> (_storage);
        return owned ? &*owned : nullptr;
    }

    // The header and payload that this record keeps in memory.
    std::uint64_t payload_bytes () const noexcept
    {
        if (const auto *native = std::get_if<native_t> (&_storage))
            return native->header.size () + native->invocation.first.size ();
        const auto *frozen = identity ();
        return frozen ? frozen->application_payload_bytes.value_or (frozen->payload.size ()) : 0;
    }

    zlink::message_t application_header () const
    {
        if (const auto *native = std::get_if<native_t> (&_storage))
            return native->header.copy ();
        const auto *frozen = identity ();
        if (!frozen)
            throw protocol::service_wire_error_t ("accepted record has no payload identity");
        return stateful::with_accepted_application (*frozen, [] (auto, const auto &application) {
            return protocol::decode_application_header (application);
        });
    }

    void set_invocation (zlink::message_t body, spot_inbound_message_t metadata)
    {
        if (auto *native = std::get_if<native_t> (&_storage)) {
            native->invocation = {std::move (body), std::move (metadata)};
            return;
        }
        auto &frozen = std::get<frozen_t> (_storage);
        if (frozen) {
            auto &turn = *frozen;
            if (!turn.application_record && !turn.frozen_record && !turn.payload.empty ())
                turn.frozen_record = protocol::decode_saved_record (turn.payload);
            auto header = application_header ();
            set_frozen_invocation (std::move (turn), std::move (header),
                                   {std::move (body), std::move (metadata)});
            return;
        }
        _storage = native_t{frozen_t{}, {}, {std::move (body), std::move (metadata)}};
    }

    void set_frozen_invocation (stateful::turn_record_t turn,
                                zlink::message_t header,
                                invocation_t invocation)
    {
        turn.payload = std::vector<std::uint8_t>{};
        if (turn.application_record) {
            // Typed captures can rebuild their application from the invocation.
            std::visit ([] (auto &value) { value.application.release_body (); },
                        turn.application_record->body);
            turn.frozen_record.reset ();
        }
        // Wire captures keep their original encoded record for a subsequent relocation.
        _storage = native_t{frozen_t{std::move (turn)}, std::move (header), std::move (invocation)};
    }

    std::optional<stateful::turn_record_t> &payload ()
    {
        if (auto *native = std::get_if<native_t> (&_storage)) {
            auto *owned = std::get_if<frozen_t> (&native->identity);
            if (owned && !*owned)
                return *owned;
            const auto invocation_application = [&] {
                std::vector<zlink::message_t> parts;
                parts.push_back (native->header.copy ());
                parts.push_back (native->invocation.first.copy ());
                return protocol::application_payload_t::from_parts (std::move (parts));
            };
            if (const auto *spot = std::get_if<spot_identity_t> (&native->identity)) {
                stateful::turn_record_t turn;
                turn.application_record = stateful::accepted_spot_record (
                  spot->header, spot->source, invocation_application (),
                  spot->header.correlation.has_value ());
                turn.application_payload_bytes = protocol::application_payload_hwm_bytes (
                  std::get<protocol::frozen_spot_application_body_t> (turn.application_record->body)
                    .application);
                _storage = frozen_t{std::move (turn)};
                return std::get<frozen_t> (_storage);
            }
            auto turn = std::move (*owned);
            if (turn->application_record) {
                auto application = invocation_application ();
                std::visit (
                  [&] (auto &value) {
                      auto &identity = value.application;
                      application.flow_id = std::move (identity.flow_id);
                      application.flow_origin = identity.flow_origin;
                      identity = std::move (application);
                  },
                  turn->application_record->body);
            }
            _storage = std::move (turn);
        }
        return std::get<frozen_t> (_storage);
    }
    // Retained across invocation materialization and same-node suffix replay.
    // The original application header and canonical journal keep their existing encoding.
    std::shared_ptr<const detail::handoff_identity_t> actor_handoff_identity;
    std::shared_ptr<serial_application_target_t> target;
    serial_application_admission_t admission;
    std::function<void (result_t<void>)> retire_invocation;
    // Original native terminal follows the accepted payload across local
    // handoffs; the raw dispatcher remains its sole reply owner.
    std::function<bool (std::optional<protocol::application_payload_t>)> native_reply;
    // Settles a remote Actor request reply before the Actor turn releases its
    // serial queue so a following turn cannot enqueue push/close ahead of it.
    std::function<void (const result_t<zlink::message_t> &)> settle_before_turn_end;
    struct local_bound_session_origin_t
    {
        std::shared_ptr<detail::stream_reply_submission_t> reply_submission;
        std::shared_ptr<foundation::operation_registry_t> operation_registry;
    };

    // Admission-time Session owner and binding queue token confirmed when this
    // bound-session Request was accepted (Session-Actor binding §5).
    std::optional<admitted_bound_session_reply_target_t> admitted_bound_session_reply_target;
    std::optional<local_bound_session_origin_t> local_bound_session_origin;
    // Returning this claim does not complete the pending native reply.
    std::function<void ()> transferred;

    // The producer returns the claim. The FIFO owns its wake until the gate runs
    // the control or a suffix cut removes the head. Either can finish first.
    class transfer_t
    {
      public:
        void begin () noexcept { _state.store (pending, std::memory_order_relaxed); }

        bool ready (const std::shared_ptr<serial_turn_handle_impl_t> &head) noexcept
        {
            auto state = _state.load (std::memory_order_acquire);
            if (state != pending)
                return state == 0;
            // Only this FIFO can register a head. A concurrent return either sees
            // the published waiter or clears pending before the CAS.
            _waiter = head;
            _state.compare_exchange_strong (state, pending | waiting, std::memory_order_acq_rel);
            return state == 0;
        }

        std::shared_ptr<serial_turn_handle_impl_t> finish () noexcept
        {
            const auto state = _state.fetch_and (~pending, std::memory_order_acq_rel);
            return (state & waiting) ? _waiter.lock () : nullptr;
        }

        bool detach () noexcept
        {
            return (_state.fetch_and (~waiting, std::memory_order_acq_rel) & waiting) != 0;
        }

      private:
        static constexpr unsigned pending = 1;
        static constexpr unsigned waiting = 2;
        std::atomic<unsigned> _state{0};
        std::weak_ptr<serial_turn_handle_impl_t> _waiter;
    };
    transfer_t transfer;

    bool complete_native (std::optional<protocol::application_payload_t> reply)
    {
        if (auto terminal = std::exchange (native_reply, {}))
            return terminal (std::move (reply));
        return false;
    }

    void settle_native_dispatch ()
    {
        // After a transfer the receiving FIFO owns the native terminal.
        if (transferred)
            (void) complete_native (std::nullopt);
    }

    bool saved_work () const noexcept
    {
        const auto *owned = identity ();
        return admission.durable ()
               || (owned && (owned->application_record || owned->frozen_record));
    }
    void release_native_claim ()
    {
        if (auto release = std::exchange (transferred, {}))
            release ();
    }
    void take_over ()
    {
        admission.take_over ();
        release_native_claim ();
    }

  private:
    using frozen_t = std::optional<stateful::turn_record_t>;
    struct native_t
    {
        std::variant<frozen_t, spot_identity_t> identity;
        zlink::message_t header;
        invocation_t invocation;
    };
    std::variant<frozen_t, native_t> _storage;
};
} // namespace zlink::framework::runtime
