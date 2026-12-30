/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/location_repository_values.hpp"
#include "runtime/locations/target_reservation.hpp"
#include "runtime/locations/object_creation.hpp"
#include "runtime/stateful/public_host_runtime.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework
{
class location_repository_t;
struct mesh_node_descriptor_t;
} // namespace zlink::framework

namespace zlink::framework::detail
{
struct mesh_node_builder_state_t;
class mesh_node_runtime_t;
} // namespace zlink::framework::detail

namespace zlink::framework::service::v1
{
enum RequestTerminalResult : int;
enum FrameworkErrorCode : int;
}

namespace zlink::framework::runtime
{
class live_location_reader_t;

namespace mesh_node_host_service_detail
{

inline std::optional<framework_error_kind_t>
creation_admission_failure (framework_runtime_state_t state) noexcept
{
    if (state == framework_runtime_state_t::relocating
        || state == framework_runtime_state_t::relocated
        || state == framework_runtime_state_t::error || state == framework_runtime_state_t::stopped)
        return framework_error_kind_t::unavailable;
    if (state == framework_runtime_state_t::draining)
        return framework_error_kind_t::shutting_down;
    return std::nullopt;
}
mesh_node_descriptor_t
choose_placement_target (const std::vector<mesh_node_descriptor_t> &candidates,
                         std::string_view identity);

task_t<std::vector<mesh_node_descriptor_t>>
placement_candidates (live_location_reader_t &discovery,
                      std::string mesh_name,
                      placement_object_kind_t kind,
                      std::string stable_type,
                      std::shared_ptr<host::public_host_runtime_t> source,
                      std::optional<location_owner_token_t> local_owner,
                      std::chrono::steady_clock::time_point deadline,
                      std::function<bool (const mesh_node_descriptor_t &)> excluded,
                      bool &refresh_available);

location_write_intent_t mesh_new_claim_intent (
  const std::vector<std::shared_ptr<detail::mesh_node_builder_state_t>> &registrations,
  const mesh_node_descriptor_t &descriptor);

task_t<std::optional<pending_object_creation_t>>
read_actor_creation_reservation (location_repository_t &store,
                                 const protocol::actor_create_header_t &request);

std::optional<framework_error_kind_t>
creation_interruption (std::chrono::system_clock::time_point deadline,
                       std::exception_ptr failure = {});
// The same for a creation on this host. Unavailable comes first when the host discarded it.
std::optional<framework_error_kind_t>
creation_interruption (const object_creation_t &attempt,
                       std::chrono::system_clock::time_point deadline,
                       std::exception_ptr failure = {});

// The one typed Failed terminal of a creation (01-location-runtime.ko.md:1189, 07-framework-error-model.ko.md:72):
// internalError with actorCreateFailed or spotCreateFailed by object kind.
std::vector<std::byte> creation_failed_envelope (placement_object_kind_t kind);

std::optional<host::actor_create_operation_result_t>
decode_actor_creation_terminal_reply (const std::vector<std::byte> &envelope,
                                      const protocol::actor_create_header_t &request);

struct user_spot_creation_terminal_t
{
    protocol::user_spot_create_reply_t reply;
    std::optional<protocol::application_payload_t> application_reply;
};

std::optional<user_spot_creation_terminal_t>
decode_user_spot_creation_terminal (const std::vector<std::byte> &envelope,
                                    const protocol::user_spot_create_header_t &request);

// Builds a dependency-injected target_reservation_ops_t backed by location_repository_t.
target_reservation_ops_t
make_target_reservation_ops (std::shared_ptr<location_repository_t> store,
                             std::function<bool ()> owns_live = {},
                             on_owner_lease_ended_fn on_owner_lease_ended = {},
                             cleanup_discarded_reservation_fn cleanup_reservation = {});

// Extracts raw application creation payload bytes from frame 2 of cmd 47/49.
std::optional<std::vector<std::uint8_t>>
extract_creation_payload_frame (const std::vector<zlink::message_t> &parts);

inline constexpr std::size_t kMaxCreationTerminalResultBytes = 1024u * 1024u;

struct prepared_creation_terminal_t
{
    std::vector<std::byte> envelope;
    bool oversized = false;
    bool encode_failed = false;

    bool failed () const noexcept { return oversized || encode_failed; }
};

// Serializes the creation terminal result (including Application reply) and checks
// the 1,048,576-byte limit before submitting to the Store (01-location-runtime §7).
// When the serialized terminal exceeds the limit OR encoding/validation fails,
// returns failed() == true with the typed Failed envelope for `kind` so callers
// treat it identically to a callback exception (delete Creating, return capacity,
// discard object, record Failed once, and finish with InternalFailure).
prepared_creation_terminal_t
prepare_creation_terminal_envelope (placement_object_kind_t kind,
                                    service::v1::RequestTerminalResult terminal_result,
                                    std::optional<service::v1::FrameworkErrorCode> failure_code,
                                    std::optional<protocol::actor_create_result_t> creation_result,
                                    const std::optional<actor_ref_t> &actor,
                                    const std::optional<protocol::application_payload_t> &reply);

std::vector<std::byte>
actor_terminal_envelope (service::v1::RequestTerminalResult terminal_result,
                         std::optional<service::v1::FrameworkErrorCode> failure_code,
                         std::optional<protocol::actor_create_result_t> creation_result,
                         const std::optional<actor_ref_t> &actor,
                         const std::optional<protocol::application_payload_t> &reply);

task_t<object_complete_creation_result_t>
complete_actor_creation (std::shared_ptr<host::public_host_runtime_t> node,
                         std::shared_ptr<location_repository_t> store,
                         object_creation_t attempt,
                         object_complete_creation_request_t request,
                         std::string stable_type);

std::vector<std::byte> target_actor_authority_payload (actor_authority_state_t state,
                                                       const std::string &stable_type,
                                                       const actor_id_t &actor_id,
                                                       const mesh_node_descriptor_t &target);

void execute_actor_create_operation_target (
  std::shared_ptr<detail::mesh_node_runtime_t> node,
  std::shared_ptr<location_repository_t> store,
  std::shared_ptr<detail::mesh_node_builder_state_t> registration,
  object_creation_t attempt,
  const protocol::actor_create_header_t &request,
  std::vector<std::uint8_t> creation_payload,
  std::shared_ptr<unconfirmed_reservation_tracker_t> tracker,
  std::function<std::optional<location_owner_token_t> ()> current_owner,
  std::function<bool ()> owns_live,
  on_owner_lease_ended_fn on_owner_lease_ended,
  cleanup_discarded_reservation_fn cleanup_reservation,
  host::actor_create_operation_target_completion_t completion);

class terminal_callback_guard_t final
{
  public:
    explicit terminal_callback_guard_t (host::mailbox_callback_t release) :
        _release (std::move (release))
    {
    }

    ~terminal_callback_guard_t () noexcept
    {
        if (_release) {
            try {
                _release ();
            }
            catch (...) {
            }
        }
    }

    terminal_callback_guard_t (const terminal_callback_guard_t &) = delete;
    terminal_callback_guard_t &operator= (const terminal_callback_guard_t &) = delete;

    void dismiss () noexcept { _release = {}; }

  private:
    host::mailbox_callback_t _release;
};

void trace_mesh_application (std::string_view stage,
                             const host::receive_record_t &record,
                             std::size_t parts,
                             std::string_view detail,
                             const dispatch_options_t &options);

void reject_application_request (host::record_kind_t kind,
                                 const host::reply_token_t &reply_token,
                                 std::vector<zlink::message_t> parts,
                                 framework_error_kind_t error_kind,
                                 std::string message);
} // namespace mesh_node_host_service_detail
} // namespace zlink::framework::runtime
