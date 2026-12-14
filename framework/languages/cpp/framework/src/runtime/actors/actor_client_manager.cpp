/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/actors/actor_client.hpp"

#include "runtime/mesh/mesh_node_runtime.hpp"
#include "runtime/dispatch/owned_task.hpp"
#include "runtime/diagnostics/dispatch_error_reporter.hpp"
#include "runtime/actors/actor_manager_access.hpp"
#include "runtime/actors/actor_gateway_runtime.hpp"
#include "runtime/execution/actor_execution_context.hpp"
#include "runtime/execution/task_result.hpp"
#include "runtime/execution/state_lane.hpp"
#include "runtime/handlers/handler_registry_runtime.hpp"
#include "runtime/messaging/client_call_codec.hpp"
#include "runtime/messaging/submit_result_mapper.hpp"
#include "runtime/locations/store_location_resolvers.hpp"
#include "runtime/locations/actor_authority_payload.hpp"
#include "runtime/locations/authority_key_codec.hpp"

#include <zlink/framework/contracts/locations/stores.hpp>

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstdint>
#include <memory>
#include <map>
#include <mutex>
#include <string>
#include <system_error>
#include <utility>
#include <tuple>
#include <vector>

namespace zlink::framework
{

namespace detail
{

class actor_manager_state_t
{
  public:
    actor_manager_access_t::create_fn_t create_actor;
    actor_manager_access_t::find_fn_t find_actor;
    actor_manager_access_t::find_spot_fn_t find_spot;
    actor_manager_access_t::destroy_fn_t destroy_actor;
    std::atomic<std::uint64_t> operation_sequence{1};
};

class actor_create_call_state_t
{
  public:
    std::shared_ptr<actor_manager_state_t> manager;
    bool exclusive = false;
    std::optional<actor_id_t> actor_id;
    std::string stable_type;
    std::optional<std::string> mesh_name;
    std::optional<message_t> request;
    std::chrono::milliseconds timeout{std::chrono::seconds (30)};
    bool mesh_set = false;
    bool request_set = false;
    bool timeout_set = false;
    bool submitted = false;
    runtime::state_lane_t lane;
};
} // namespace detail

namespace
{
void require_call_option (bool &flag, const char *name)
{
    if (flag)
        throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                     std::string ("Actor create option was set more than once: ")
                                       + name);
    flag = true;
}
} // namespace

actor_create_call_t::actor_create_call_t (
  std::shared_ptr<detail::actor_create_call_state_t> state) :
    _state (std::move (state))
{
}

actor_create_call_t::~actor_create_call_t () = default;
actor_create_call_t::actor_create_call_t (actor_create_call_t &&) noexcept = default;
actor_create_call_t &actor_create_call_t::operator= (actor_create_call_t &&) noexcept = default;

actor_create_call_t &actor_create_call_t::in_mesh (std::string mesh_name)
{
    _state->lane
      .run ([&] {
          require_call_option (_state->mesh_set, "in_mesh");
          _state->mesh_name = std::move (mesh_name);
      })
      .get ();
    return *this;
}

actor_create_call_t &actor_create_call_t::creation_request (message_t request)
{
    _state->lane
      .run ([&] {
          require_call_option (_state->request_set, "creation_request");
          _state->request = std::move (request);
      })
      .get ();
    return *this;
}

actor_create_call_t &actor_create_call_t::timeout (std::chrono::milliseconds timeout)
{
    _state->lane
      .run ([&] {
          require_call_option (_state->timeout_set, "timeout");
          if (timeout <= std::chrono::milliseconds::zero ())
              throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                           "Actor create timeout must be positive");
          _state->timeout = timeout;
      })
      .get ();
    return *this;
}

task_t<actor_create_result_t> actor_create_call_t::async ()
{
    const auto state = _state;
    auto [create, exclusive, actor_id, stable_type, mesh_name, request, timeout, operation] =
      co_await state->lane.run_task ([state] {
          if (state->submitted)
              throw framework_exception_t (framework_error_kind_t::invalid_operation,
                                           "Actor create call was already submitted");
          state->submitted = true;
          if (!state->manager || !state->manager->create_actor)
              throw framework_exception_t (framework_error_kind_t::not_configured,
                                           "Actor manager is not bound to an object runtime");
          const auto sequence = state->manager->operation_sequence.fetch_add (1);
          const creation_operation_id_t operation{
            static_cast<std::uint64_t> (reinterpret_cast<std::uintptr_t> (state->manager.get ())),
            sequence};
          return std::tuple{state->manager->create_actor,
                            state->exclusive,
                            *state->actor_id,
                            state->stable_type,
                            state->mesh_name,
                            state->request,
                            state->timeout,
                            operation};
      });
    co_return co_await create (exclusive, std::move (actor_id), std::move (stable_type),
                               std::move (mesh_name), std::move (request), timeout, operation);
}

actor_create_result_t actor_create_call_t::submit ()
{
    detail::ensure_blocking_submit_allowed ();
    return std::move (async ()).result ().value ();
}

task_t<actor_create_result_t> actor_create_call_t::yield ()
{
    return detail::yield_call<actor_create_result_t> ([this] { return async (); });
}

actor_manager_t::actor_manager_t () : _state (std::make_shared<detail::actor_manager_state_t> ())
{
}

actor_manager_t::actor_manager_t (std::shared_ptr<detail::actor_manager_state_t> state) :
    _state (std::move (state))
{
}

actor_manager_t::~actor_manager_t () = default;
actor_manager_t::actor_manager_t (actor_manager_t &&) noexcept = default;
actor_manager_t &actor_manager_t::operator= (actor_manager_t &&) noexcept = default;

actor_create_call_t actor_manager_t::create (actor_id_t actor_id, std::string stable_type)
{
    auto state = std::make_shared<detail::actor_create_call_state_t> ();
    state->manager = _state;
    state->exclusive = true;
    state->actor_id = std::move (actor_id);
    state->stable_type = std::move (stable_type);
    return actor_create_call_t (std::move (state));
}

actor_create_call_t actor_manager_t::get_or_create (actor_id_t actor_id, std::string stable_type)
{
    auto state = std::make_shared<detail::actor_create_call_state_t> ();
    state->manager = _state;
    state->actor_id = std::move (actor_id);
    state->stable_type = std::move (stable_type);
    return actor_create_call_t (std::move (state));
}

task_t<std::optional<actor_ref_t>> actor_manager_t::find (actor_id_t actor_id) const
{
    if (!_state || !_state->find_actor)
        return task_t<std::optional<actor_ref_t>> (result_t<std::optional<actor_ref_t>>::failure (
          framework_error_kind_t::not_configured,
          "Actor manager is not bound to an object runtime"));
    return _state->find_actor (std::move (actor_id));
}

task_t<std::optional<spot_ref_t>> actor_manager_t::find_spot (actor_id_t actor_id) const
{
    if (!_state || !_state->find_spot)
        return task_t<std::optional<spot_ref_t>> (result_t<std::optional<spot_ref_t>>::failure (
          framework_error_kind_t::not_configured,
          "Actor manager is not bound to an object runtime"));
    return _state->find_spot (std::move (actor_id));
}

task_t<bool> actor_manager_t::destroy (actor_ref_t actor)
{
    if (!_state || !_state->destroy_actor)
        return task_t<bool> (
          result_t<bool>::failure (framework_error_kind_t::not_configured,
                                   "Actor manager is not bound to an object runtime"));
    return _state->destroy_actor (std::move (actor));
}

actor_manager_t detail::actor_manager_access_t::create (create_fn_t create_actor,
                                                        find_fn_t find_actor,
                                                        find_spot_fn_t find_spot,
                                                        destroy_fn_t destroy_actor)
{
    auto state = std::make_shared<actor_manager_state_t> ();
    state->create_actor = std::move (create_actor);
    state->find_actor = std::move (find_actor);
    state->find_spot = std::move (find_spot);
    state->destroy_actor = std::move (destroy_actor);
    return actor_manager_t (std::move (state));
}

} // namespace zlink::framework
