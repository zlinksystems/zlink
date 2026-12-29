/* SPDX-License-Identifier: Elastic-2.0 */
// MeshNode §5.1 "Pending activation": a relocation target's Restore holds one activation
// admission in the MeshNode's record until the target commit or abort, and the record's limit
// rejects new activations while it is full.

#include "../support/committed_authority_fixture.hpp"
#include "runtime/spots/activation_admission.hpp"
#include "runtime/spots/spot_runtime.hpp"

#include <zlink/framework.hpp>

#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

namespace
{
namespace fw = zlink::framework;
using namespace zlink::framework::runtime::stateful;

class restore_spot_t final : public fw::spot_t<fw::actor_t>
{
  public:
    explicit restore_spot_t (fw::spot_context_t context) : _context (std::move (context)) {}
    fw::spot_context_t &context () noexcept override { return _context; }
    const fw::spot_context_t &context () const noexcept override { return _context; }
    void configure () override {}
    inline static std::atomic<int> closing_calls{0};
    fw::task_t<void> on_closing (const fw::spot_closing_context_t &, std::stop_token) override
    {
        ++closing_calls;
        co_return;
    }
    fw::task_t<fw::spot_actor_join_result_t> on_actor_join (std::string_view,
                                                            const fw::message_t &) override
    {
        co_return fw::spot_actor_join_result_t::accept ();
    }
    fw::task_t<void> on_actor_joined (fw::actor_t &) override { co_return; }
    fw::task_t<void> on_leave_actor (fw::actor_t &) override { co_return; }

  private:
    fw::spot_context_t _context;
};

int failures = 0;

void require (bool condition, const char *message)
{
    if (!condition) {
        std::cerr << "[activation-admission] " << message << '\n';
        ++failures;
    }
}

frozen_object_state_t frozen (const std::string &key)
{
    return {.owner = {.kind = object_kind_t::user_spot,
                      .key = key,
                      .object_generation = 1,
                      .authority_owner_generation = 1,
                      .mesh_name = "mesh",
                      .node_id = "source"},
            .stable_type = "restore-spot",
            .application_state = {},
            .pending_application = {},
            .timers = {}};
}

object_ref_t target (const std::string &key)
{
    return {.kind = object_kind_t::user_spot,
            .key = key,
            .object_generation = 1,
            .authority_owner_generation = 2,
            .mesh_name = "mesh",
            .node_id = "target"};
}

void relocation_target_restore_holds_admission_until_commit_or_abort ()
{
    fw::spot_node_builder_t builder;
    builder.add_spot_factory<restore_spot_t> (
      "restore-spot",
      [] (fw::spot_context_t context) {
          return std::make_shared<restore_spot_t> (std::move (context));
      },
      [] (auto &factory) { factory.recreate_on_relocation (); });
    auto runtime = fw::detail::spot_node_runtime_t::from (builder);
    runtime.bind_relocation_authority (
      std::make_shared<fw::test::committed_authority_fixture_t> (target ("first")));
    const auto admission = runtime.weak_state ().lock ()->activation_admission;
    admission->set_limit (1);

    require (
      runtime.restore_spot_relocation_state (frozen ("first"), target ("first")).result ().value (),
      "the first Restore must be admitted");
    require (admission->active () == 1 && !admission->has_headroom (),
             "a restored target holds its admission until the target commit");
    require (!runtime.restore_spot_relocation_state (frozen ("second"), target ("second"))
                .result ()
                .value (),
             "a Restore beyond the limit must be rejected");
    bool creation_rejected = false;
    try {
        (void) runtime.get_or_create_spot ("restore-spot", fw::spot_id_t ("created"));
    }
    catch (const fw::framework_exception_t &error) {
        creation_rejected = error.kind () == fw::framework_error_kind_t::unavailable;
    }
    require (creation_rejected, "a User Spot creation beyond the limit must be unavailable");
    require (admission->active () == 1, "rejected operations must not hold an admission");

    (void) runtime.commit_relocation_materialization ({target ("first")});
    require (admission->active () == 0, "the target commit must end the Restore admission");

    require (runtime.restore_spot_relocation_state (frozen ("second"), target ("second"))
               .result ()
               .value (),
             "a Restore must be admitted again after the commit");
    require (admission->active () == 1, "the second Restore must hold one admission");
    const auto node = runtime.weak_state ().lock ();
    const auto context = node->lane.run_sync ([&] {
        return fw::detail::spot_context_access_t::state (node->spot_contexts_by_id.at ("second"));
    });
    admission->set_limit (2);
    require (
      runtime.restore_spot_relocation_state (frozen ("third"), target ("third")).result ().value (),
      "the third Restore must be admitted");
    context->enter_callback ();
    auto aborted =
      runtime.abort_relocation_materialization_async ({target ("second"), target ("third")});
    const auto deadline = std::chrono::steady_clock::now () + std::chrono::seconds (5);
    const auto closing = [&] {
        return node->lane.run_sync ([&] {
            return context->closed.has_value () && !node->spot_contexts_by_id.contains ("third");
        });
    };
    while (!closing () && std::chrono::steady_clock::now () < deadline)
        std::this_thread::yield ();
    require (closing (), "another target must finish independent cleanup");
    require (!aborted.await_ready (), "abort must observe the admitted callback");
    require (admission->active () == 2, "admission must remain held through cleanup");
    context->leave_callback ();
    aborted.result ().value ();
    require (admission->active () == 0, "the target abort must end the Restore admission");
    require (node->lane.run_sync ([&] { return !node->spot_contexts_by_id.contains ("second"); }),
             "the target abort must release its local activation");

    require (restore_spot_t::closing_calls == 0, "unready Spots must not run OnClosing");
    auto unknown = frozen ("unknown");
    unknown.stable_type = "unregistered-spot";
    require (
      !runtime.restore_spot_relocation_state (unknown, target ("unknown")).result ().value (),
      "a Restore of an unregistered type must fail");
    require (admission->active () == 0, "a failed Restore must end its admission");

    runtime.request_stop ();
    runtime.cancel_pending_dispatch ();
    runtime.cancel_pending_work ();
    runtime.release_native_handles ();
}

} // namespace

int main (int, char **)
{
    zlink::framework::completion_owner_t completion_owner;
    relocation_target_restore_holds_admission_until_commit_or_abort ();
    if (failures == 0)
        std::cout << "[activation-admission] passed\n";
    return failures == 0 ? 0 : 1;
}
