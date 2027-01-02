/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "service-wire-v1.pb.h"
#include <map>

#include "runtime/operations/call_id.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/protocol/service_wire_codec.hpp"
#include <zlink/Contracts/Core/routing_id.hpp>
#include <zlink/Contracts/Messaging/message.hpp>
#include <zlink/framework/contracts/actors/actor.hpp>

#include <atomic>
#include <chrono>
#include <concepts>
#include <variant>
#include <type_traits>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace zlink::framework::runtime
{
struct serial_application_record_t;
}

namespace zlink::framework::runtime::host
{
struct public_host_runtime_test_access_t;
}

namespace zlink::framework::detail
{
class stream_reply_submission_t;
}

namespace zlink::framework::runtime::foundation
{
class operation_registry_t;
}

namespace zlink::framework::runtime::mesh
{
struct service_mailbox_record_t;
struct service_mailbox_claim_t;
class service_mailbox_t;

// Claim credit of one claimed original. The claim mints it into the slot, so only the
// take that moves the original out holds it; a completion that lost the take holds none
// and cannot settle.
class service_mailbox_settlement_t
{
  public:
    service_mailbox_settlement_t () = default;

    explicit operator bool () const noexcept { return static_cast<bool> (_claim); }
    bool operator() () const;

  private:
    friend class service_mailbox_t;
    friend struct host::public_host_runtime_test_access_t;
    service_mailbox_settlement_t (std::shared_ptr<service_mailbox_claim_t> claim,
                                  std::size_t index) noexcept :
        _claim (std::move (claim)), _index (index)
    {
    }

    std::shared_ptr<service_mailbox_claim_t> _claim;
    std::size_t _index = 0;
};


}

namespace zlink::framework::runtime::host
{
struct application_claim_batch_t;
using call_id_t = runtime::call_id_t;

enum class record_kind_t
{
    node_send,
    node_request,
    channel_send,
    channel_request,
    spot_send,
    spot_request,
    actor_send,
    actor_request,
    completion,
    send_ready,
    spot_control,
    spot_multicast
};

enum class ready_domain_t
{
    application,
    infrastructure
};

enum class owner_kind_t
{
    node,
    channel,
    spot,
    actor
};

enum class operation_kind_t
{
    none,
    actor_join
};

enum class lifecycle_kind_t
{
    joined,
    left
};

enum class actor_join_result_t
{
    accepted,
    rejected
};

enum class join_admission_t
{
    accepted,
    rejected
};

struct actor_join_completion_t
{
    join_admission_t join_result = join_admission_t::rejected;
    actor_ref_t current_actor;
};

struct actor_control_t
{
    lifecycle_kind_t kind = lifecycle_kind_t::joined;
    actor_ref_t current_actor;
    std::string content_type;
};

struct send_ready_data_t
{
    enum class destination_kind_t
    {
        node,
        channel,
        spot,
        actor,
        bound_session
    };

    destination_kind_t destination_kind = destination_kind_t::node;
    zlink::routing_id_t target_node_rid = zlink::routing_id_t::from (std::uint32_t{0});
    std::string target_spot_id;
    std::string channel_name;
    actor_ref_t target_actor;
};

class public_host_runtime_t;
struct actor_join_operation_result_t;

struct reply_token_t
{
    std::weak_ptr<public_host_runtime_t> host;
    std::shared_ptr<mesh::service_mailbox_record_t> request;
    std::shared_ptr<detail::stream_reply_submission_t> stream_reply_submission;
    std::shared_ptr<foundation::operation_registry_t> local_operation_registry;
    std::function<bool (const std::vector<zlink::message_t> &)> local_reply;
    std::function<bool (const result_t<actor_join_operation_result_t> &,
                        const std::vector<zlink::message_t> &)>
      local_actor_join;
};

// Claim callbacks carry their concrete ownership value inline. Stateful ingress
// may supply a general callback without changing the terminal contract.
class mailbox_callback_t
{
  public:
    mailbox_callback_t () = default;
    mailbox_callback_t (mesh::service_mailbox_settlement_t settlement) :
        _value (std::move (settlement))
    {
    }
    mailbox_callback_t (std::shared_ptr<std::atomic_bool> retained) : _value (std::move (retained))
    {
    }
    mailbox_callback_t (std::shared_ptr<serial_application_record_t> accepted) :
        _value (std::move (accepted))
    {
    }
    template <typename Callback>
        requires (!std::same_as<std::remove_cvref_t<Callback>, mailbox_callback_t>
                  && std::invocable<Callback &>)
    mailbox_callback_t (Callback callback) :
        _value (std::in_place_type<std::function<void ()>>, std::move (callback))
    {
    }
    explicit operator bool () const noexcept
    {
        return std::visit ([] (const auto &value) { return static_cast<bool> (value); }, _value);
    }
    void operator() () const
    {
        std::visit (
          [] (const auto &value) {
              if (!value)
                  return;
              if constexpr (std::same_as<std::decay_t<decltype (value)>,
                                         std::shared_ptr<std::atomic_bool>>)
                  value->store (true, std::memory_order_release);
              else if constexpr (std::same_as<std::decay_t<decltype (value)>,
                                              std::shared_ptr<serial_application_record_t>>)
                  release_native_claim (*value);
              else
                  (void) value ();
          },
          _value);
    }

  private:
    friend struct public_host_runtime_test_access_t;
    static void release_native_claim (serial_application_record_t &accepted);
    std::variant<std::function<void ()>,
                 mesh::service_mailbox_settlement_t,
                 std::shared_ptr<std::atomic_bool>,
                 std::shared_ptr<serial_application_record_t>>
      _value;
};

struct receive_record_t
{
    record_kind_t kind = record_kind_t::node_send;
    ready_domain_t domain = ready_domain_t::application;
    call_id_t operation_id;
    operation_kind_t operation_kind = operation_kind_t::none;
    zlink::routing_id_t source_node_rid = zlink::routing_id_t::from (std::uint32_t{0});
    std::optional<zlink::routing_id_t> source_session_rid;
    std::uint64_t source_binding_generation = 0;
    std::uint64_t source_session_sequence = 0;
    /* Preserve the target fence until the Spot owner admits the message.
     * The owner must be able to reject stale work before body deserialization. */
    std::optional<protocol::spot_route_fence_t> spot_route;
    std::optional<protocol::actor_route_fence_t> actor_route;
    std::uint8_t message_follow_hop_count = 0;
    std::uint64_t reply_route_id = 0;
    std::string channel_name;
    std::string topic;
    std::shared_ptr<const std::map<std::string, std::string>> metadata;
    int terminal_result = service::v1::REQUEST_TERMINAL_RESULT_OK;
    int failure_errno = service::v1::FRAMEWORK_ERROR_CODE_UNSPECIFIED;
    reply_token_t reply_token;
    std::optional<result_t<actor_join_completion_t>> join_completion;
    std::optional<actor_control_t> actor_control;
    std::optional<send_ready_data_t> send_ready;
    /* The owner queue keeps the original byte reservation while this record
     * is claimed. Its handler terminal releases that reservation once. Stateful
     * gate handoffs carry this exact byte charge without a second admission;
     * their terminal retains release only as a failure fallback. */
    std::size_t transferred_owner_byte_cost = 0;
    mailbox_callback_t retain_mailbox_reservation;
    mailbox_callback_t release_mailbox_reservation;
    std::function<void ()> complete_stateful_dispatch;
    std::function<void ()> before_application_handler;
    std::shared_ptr<serial_application_record_t> application_record;
    std::optional<std::uint64_t> deadline_unix_ms;
    std::optional<std::chrono::steady_clock::time_point> received_request_deadline;
    std::optional<std::chrono::steady_clock::time_point> operation_deadline;
    std::chrono::system_clock::time_point received_at = std::chrono::system_clock::now ();
};

struct ready_record_t
{
    owner_kind_t owner_kind = owner_kind_t::node;
    ready_domain_t domain = ready_domain_t::application;
    std::string spot_id;
    std::optional<actor_ref_t> actor;
    std::string channel_name;
};

struct local_application_dispatch_t
{
    ready_record_t owner;
    receive_record_t record;
    std::vector<zlink::message_t> parts;
    std::string source_spot_id;
    application_job_queue_t::permit_t application_permit;
};

} // namespace zlink::framework::runtime::host
