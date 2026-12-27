/* SPDX-License-Identifier: MPL-2.0 */

#include "contract_socket_pair_fixture.hpp"
#include "core/ctx.hpp"
#include "core/ctx_physical_queue_registry.hpp"

#include <atomic>
#include <chrono>
#include <future>
#include <string>
#include <thread>
#include <utility>
#include <vector>

SETUP_TEARDOWN_TESTCONTEXT

namespace zlink
{
class ctx_termination_test_access_t
{
  public:
    static ctx_physical_queue_registry_t &registry (ctx_t *ctx_)
    {
        return ctx_->_physical_queue_registry;
    }
};

class session_termination_test_access_t
{
  public:
    //  A network connector attaches its Application pipe before the peer is
    //  known. The lane count arrives with the handshake, and the bind command
    //  then brings the same pipe back.
    static void stage_application (socket_base_t *socket_, pipe_t *pipe_)
    {
        const unsigned char lane_count = pipe_->get_transport_lane_count ();
        pipe_->_transport_lane_count.store (0);
        socket_->attach_pipe (pipe_, false, true, false);
        pipe_->set_transport_lane_count (lane_count);
    }

    //  The limit the writer enforces, which the pipe caches from the plan.
    static uint64_t application_send_window (socket_base_t *socket_)
    {
        scoped_lock_t lock (socket_->monitor_runtime ().sync);
        for (size_t i = 0; i != socket_->endpoint_runtime ().attached_pipe_count (); ++i) {
            pipe_t *const pipe = socket_->endpoint_runtime ().attached_pipe (i);
            if (pipe && pipe->get_transport_lane () == transport_lane_application)
                return pipe->_out_planned_hwm->load (std::memory_order_acquire);
        }
        return 0;
    }

    static bool application_pipe_hwms (socket_base_t *socket_,
                                       uint64_t *planned_in_,
                                       uint64_t *applied_in_,
                                       uint64_t *planned_out_,
                                       uint64_t *applied_out_)
    {
        scoped_lock_t lock (socket_->monitor_runtime ().sync);
        for (size_t i = 0; i != socket_->endpoint_runtime ().attached_pipe_count (); ++i) {
            pipe_t *const pipe = socket_->endpoint_runtime ().attached_pipe (i);
            if (pipe && pipe->get_transport_lane () == transport_lane_application) {
                if (planned_in_)
                    *planned_in_ = pipe->planned_in_hwm ();
                if (applied_in_)
                    *applied_in_ = pipe->applied_in_hwm ();
                if (planned_out_)
                    *planned_out_ = pipe->planned_out_hwm ();
                if (applied_out_)
                    *applied_out_ = pipe->applied_out_hwm ();
                return true;
            }
        }
        return false;
    }
};
}

namespace
{
//  Every field the context plan owns. The attach extension must produce the
//  same plan a full recalculation of the same topology produces.
//  `extension_expected_` says whether this attach could take the extension:
//  only then may the applied total stay above the planned total, which is the
//  deferral 06-auto-hwm.ko.md §2 grants the attaching path. A fallback attach
//  ran the full planner and must match in every field.
void assert_plan_equal (const zlink_auto_hwm_budget_snapshot_t &attached_,
                        const zlink_auto_hwm_budget_snapshot_t &replanned_,
                        bool extension_expected_, const char *what_)
{
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.configured_memory_limit_bytes,
                                    attached_.configured_memory_limit_bytes,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.runtime_memory_limit_bytes,
                                    attached_.runtime_memory_limit_bytes,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.resolved_memory_limit_bytes,
                                    attached_.resolved_memory_limit_bytes,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.configured_core_budget_bytes,
                                    attached_.configured_core_budget_bytes,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.effective_core_budget_bytes,
                                    attached_.effective_core_budget_bytes,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.total_planned_hwm_bytes,
                                    attached_.total_planned_hwm_bytes,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.manual_reserved_hwm_bytes,
                                    attached_.manual_reserved_hwm_bytes,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.active_directional_queue_count,
                                    attached_.active_directional_queue_count,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.active_send_queue_count,
                                    attached_.active_send_queue_count,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.active_receive_queue_count,
                                    attached_.active_receive_queue_count,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.unlimited_manual_queue_count,
                                    attached_.unlimited_manual_queue_count,
                                    __LINE__, what_);
    UNITY_TEST_ASSERT_EQUAL_UINT32 (replanned_.flags, attached_.flags,
                                    __LINE__, what_);
    if (extension_expected_) {
        UNITY_TEST_ASSERT (attached_.total_applied_hwm_bytes
                             >= replanned_.total_applied_hwm_bytes,
                           __LINE__, what_);
    } else {
        UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.total_applied_hwm_bytes,
                                        attached_.total_applied_hwm_bytes,
                                        __LINE__, what_);
    }
    //  Every queue here is empty, so a full pass always leaves the published
    //  targets equal to the plan.
    UNITY_TEST_ASSERT_EQUAL_UINT64 (replanned_.total_planned_hwm_bytes,
                                    replanned_.total_applied_hwm_bytes,
                                    __LINE__, what_);
}

void configure (void *ctx_, uint64_t budget_, int debounce_ms_)
{
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_ctx_set (ctx_, ZLINK_CTX_OPT_AUTO_HWM_PROFILE,
                     ZLINK_AUTO_HWM_PROFILE_BALANCED));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_ctx_set (ctx_, ZLINK_CTX_OPT_AUTO_HWM_RECALC_DEBOUNCE_MS,
                     debounce_ms_));
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_ctx_set_data (ctx_, ZLINK_CTX_OPT_AUTO_HWM_CORE_BUDGET_BYTES,
                          &budget_, sizeof (budget_)));
}

std::string endpoint_for (const char *prefix_, size_t index_)
{
    return std::string ("inproc://") + prefix_ + "-"
           + std::to_string (index_);
}

//  Creating a socket makes a planning request of its own, so an attach right
//  after it always falls back. Serving that request first is what puts the
//  next attach on the extension.
void settle (void *ctx_)
{
    TEST_ASSERT_SUCCESS_ERRNO (zlink_ctx_auto_hwm_recalculate (ctx_));
}

//  One pending connect publishes one staged application pipe and therefore
//  adds two directions. Returns the snapshot the attach left behind, having
//  checked that the attach recorded exactly one plan.
zlink_auto_hwm_budget_snapshot_t attach_pending_connect (void *ctx_,
                                                         void *socket_,
                                                         const std::string &endpoint_)
{
    const uint64_t before =
      read_auto_hwm_budget_snapshot (ctx_).budget_generation;
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (socket_, endpoint_.c_str ()));
    const zlink_auto_hwm_budget_snapshot_t attached =
      read_auto_hwm_budget_snapshot (ctx_);
    //  Extension or fallback, an attach records one plan and only one.
    TEST_ASSERT_EQUAL_UINT64 (before + 1, attached.budget_generation);
    return attached;
}

//  Attaches `connects_` pending connects, each from a socket whose creation
//  request has already been served, so every attach after the first can take
//  the extension. Compares what each attach recorded with what a full
//  recalculation of the same topology records.
void compare_settled_attach_steps (void *ctx_, int socket_type_,
                                   const char *prefix_, size_t connects_,
                                   bool extension_expected_)
{
    std::vector<void *> sockets;
    for (size_t i = 0; i != connects_; ++i) {
        void *socket = test_context_socket (socket_type_);
        sockets.push_back (socket);
        settle (ctx_);
        const bool plan_has_automatic_directions =
          read_auto_hwm_budget_snapshot (ctx_).active_directional_queue_count
          != 0;
        const zlink_auto_hwm_budget_snapshot_t attached =
          attach_pending_connect (ctx_, socket, endpoint_for (prefix_, i));
        settle (ctx_);
        //  An empty plan has no water level to extend, so the first attach of
        //  a topology always falls back and must match in every field.
        assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx_),
                           extension_expected_
                             && plan_has_automatic_directions,
                           prefix_);
    }
    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}
}

//  Unsaturated water level: the budget cannot give every direction its role
//  maximum, so the level and the queue-ID remainder move on every attach.
//  From the second attach on, the extension leaves the directions it did not
//  visit above the new plan — that gap is the observable proof it ran.
void test_extension_runs_and_matches_full_recalculation_unsaturated ()
{
    void *ctx = get_test_context ();
    configure (ctx, 1024ull * 1024ull + 3ull, 3000);
    std::vector<void *> sockets;
    for (size_t i = 0; i != 5; ++i) {
        void *socket = test_context_socket (ZLINK_SOCKET_DEALER);
        sockets.push_back (socket);
        settle (ctx);
        const zlink_auto_hwm_budget_snapshot_t attached =
          attach_pending_connect (
            ctx, socket, endpoint_for ("auto-hwm-extension-unsaturated", i));
        //  A fallback attach replans every direction and can never leave the
        //  applied total above the planned one, so this inequality is only
        //  reachable through the extension. Require it on every attach that
        //  had a water level to extend — the first has none.
        if (i != 0) {
            TEST_ASSERT_GREATER_THAN_UINT64 (
              attached.total_planned_hwm_bytes,
              attached.total_applied_hwm_bytes);
        } else {
            TEST_ASSERT_EQUAL_UINT64 (attached.total_planned_hwm_bytes,
                                      attached.total_applied_hwm_bytes);
        }
        settle (ctx);
        assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx),
                           i != 0, "unsaturated");
    }
    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}

//  Starts saturated at the role maximum and crosses into the unsaturated
//  regime as directions accumulate.
void test_extension_matches_full_recalculation_across_saturation ()
{
    void *ctx = get_test_context ();
    configure (ctx, 4ull * 1024ull * 1024ull + 7ull, 3000);
    compare_settled_attach_steps (ctx, ZLINK_SOCKET_DEALER,
                                  "auto-hwm-extension-saturation", 6, true);
}

//  A finite manual reservation stays out of the automatic level but inside the
//  budget the level divides.
void test_extension_matches_full_recalculation_with_finite_manual ()
{
    void *ctx = get_test_context ();
    configure (ctx, 2ull * 1024ull * 1024ull + 5ull, 3000);
    void *manual = test_context_socket (ZLINK_SOCKET_DEALER);
    const uint64_t manual_hwm = 128ull * 1024ull;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      manual, ZLINK_OPT_SNDHWM, &manual_hwm, sizeof (manual_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (manual, "inproc://auto-hwm-extension-manual-anchor"));
    compare_settled_attach_steps (ctx, ZLINK_SOCKET_DEALER,
                                  "auto-hwm-extension-manual", 4, true);
    test_context_socket_close_zero_linger (manual);
}

//  An unlimited manual direction makes the aggregate HWM invalid, so the
//  extension must refuse the plan. The fallback is then exact in every field,
//  applied total included.
void test_unlimited_manual_falls_back_to_full_recalculation ()
{
    void *ctx = get_test_context ();
    configure (ctx, 2ull * 1024ull * 1024ull + 11ull, 3000);
    void *unlimited = test_context_socket (ZLINK_SOCKET_DEALER);
    const uint64_t unlimited_hwm = 0;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      unlimited, ZLINK_OPT_SNDHWM, &unlimited_hwm, sizeof (unlimited_hwm)));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (unlimited, "inproc://auto-hwm-extension-unlimited-anchor"));
    settle (ctx);
    TEST_ASSERT_GREATER_THAN_UINT64 (
      0, read_auto_hwm_budget_snapshot (ctx).unlimited_manual_queue_count);

    compare_settled_attach_steps (ctx, ZLINK_SOCKET_DEALER,
                                  "auto-hwm-extension-unlimited", 3, false);
    test_context_socket_close_zero_linger (unlimited);
}

void test_mixed_roles_extend_through_attach ()
{
    void *ctx = get_test_context ();
    configure (ctx, 3ull * 1024ull * 1024ull + 13ull, 3000);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (router, "inproc://auto-hwm-extension-role-anchor"));
    std::vector<void *> dealers;
    for (size_t i = 0; i != 4; ++i) {
        void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
        settle (ctx);
        const zlink_auto_hwm_budget_snapshot_t attached =
          attach_pending_connect (ctx, dealer,
                                  endpoint_for ("auto-hwm-extension-role", i));
        settle (ctx);
        assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx), true,
                           "mixed-role attach");
        TEST_ASSERT_GREATER_THAN_UINT64 (attached.total_planned_hwm_bytes,
                                         attached.total_applied_hwm_bytes);
        dealers.push_back (dealer);
    }
    for (size_t i = 0; i != dealers.size (); ++i)
        test_context_socket_close_zero_linger (dealers[i]);
    test_context_socket_close_zero_linger (router);
}

namespace
{
using namespace zlink;
const uint64_t kib = 1024;

struct registry_plan_fixture_t
{
    registry_plan_fixture_t (zlink_auto_hwm_profile_t profile_, uint64_t budget_)
    {
        input.enabled = true;
        input.profile = profile_;
        input.configured_core_budget_bytes = budget_;
        input.configured_memory_limit_bytes = 64 * 1024 * kib;
        auto_hwm_context_plan_make (input, &plan);
    }

    ~registry_plan_fixture_t ()
    {
        for (size_t i = 0; i != queues.size (); ++i) {
            physical_queue_handle_t peer = queues[i];
            registry.release_endpoint (&queues[i]);
            registry.release_endpoint (&peer);
        }
    }

    void create_pair (physical_queue_endpoint_policy_t (&pair_)[2],
                      auto_hwm_role_t first_, auto_hwm_role_t second_)
    {
        TEST_ASSERT_SUCCESS_ERRNO (registry.create_pipepair_queues (
          kib, kib, physical_queue_class_application, first_, true, plan,
          &pair_[0].queue, &pair_[1].queue));
        pair_[0].role = first_;
        pair_[1].role = second_;
        pair_[0].planning_enabled = pair_[1].planning_enabled = true;
        pair_[0].writer = true;
        pair_[1].writer = false;
        queues.push_back (pair_[0].queue);
        queues.push_back (pair_[1].queue);
    }

    void full_recalculation (const physical_queue_endpoint_policy_t (&pair_)[2])
    {
        auto_hwm_context_plan_make (input, &plan);
        const std::vector<physical_queue_endpoint_policy_t> policies (pair_,
                                                                     pair_ + 2);
        registry.plan_application_queues (&plan, policies);
    }

    void compare_extension (const physical_queue_endpoint_policy_t (&pair_)[2],
                            uint64_t first_hwm_, uint64_t second_hwm_,
                            uint64_t total_)
    {
        const uint64_t old_hwm = registry.planned_hwm (queues.front ());
        TEST_ASSERT_TRUE (registry.extend_application_plan (&plan, pair_, 2));
        TEST_ASSERT_EQUAL_UINT64 (old_hwm,
                                  registry.planned_hwm (queues.front ()));
        const auto_hwm_context_plan_t extended = plan;
        const uint64_t targets[] = {registry.planned_hwm (pair_[0].queue),
                                    registry.planned_hwm (pair_[1].queue)};
        TEST_ASSERT_EQUAL_UINT64 (targets[0], registry.applied_hwm (pair_[0].queue));
        TEST_ASSERT_EQUAL_UINT64 (targets[1], registry.applied_hwm (pair_[1].queue));
        full_recalculation (pair_);
        TEST_ASSERT_EQUAL_UINT64 (plan.total_planned_hwm_bytes,
                                  extended.total_planned_hwm_bytes);
        TEST_ASSERT_EQUAL_UINT64 (plan.active_directional_queue_count,
                                  extended.active_directional_queue_count);
        TEST_ASSERT_EQUAL_UINT64 (plan.active_send_queue_count,
                                  extended.active_send_queue_count);
        TEST_ASSERT_EQUAL_UINT64 (plan.active_receive_queue_count,
                                  extended.active_receive_queue_count);
        TEST_ASSERT_EQUAL_UINT64 (plan.manual_reserved_hwm_bytes,
                                  extended.manual_reserved_hwm_bytes);
        TEST_ASSERT_EQUAL_UINT64 (plan.effective_core_budget_bytes,
                                  extended.effective_core_budget_bytes);
        TEST_ASSERT_EQUAL (plan.budget_insufficient, extended.budget_insufficient);
        TEST_ASSERT_EQUAL_UINT64 (targets[0], registry.planned_hwm (pair_[0].queue));
        TEST_ASSERT_EQUAL_UINT64 (targets[1], registry.planned_hwm (pair_[1].queue));
        TEST_ASSERT_EQUAL_UINT64 (first_hwm_, targets[0]);
        TEST_ASSERT_EQUAL_UINT64 (second_hwm_, targets[1]);
        TEST_ASSERT_EQUAL_UINT64 (total_, plan.total_planned_hwm_bytes);
    }

    ctx_physical_queue_registry_t registry;
    auto_hwm_budget_input_t input;
    auto_hwm_context_plan_t plan;
    std::vector<physical_queue_handle_t> queues;
};
}

//  With the role minimums alone above the budget, every automatic direction
//  sits at its minimum. One more pair raises the planned and applied totals by
//  its own two minimums, whether the shortfall was there before it or not.
void test_extension_adds_role_minimums_when_budget_is_insufficient ()
{
    struct layout_t
    {
        uint64_t budget;
        uint64_t manual;
        uint64_t existing_hwm;
        bool insufficient_before;
    };
    const layout_t layouts[] = {{3 * 64 * kib, 0, 96 * kib, false},
                                {64 * kib, 0, 64 * kib, true},
                                {128 * kib, 512 * kib, 64 * kib, true}};
    for (size_t i = 0; i != sizeof (layouts) / sizeof (layouts[0]); ++i) {
        const layout_t &layout = layouts[i];
        registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_BALANCED, layout.budget);
        physical_queue_endpoint_policy_t existing[2];
        fixture.create_pair (existing, auto_hwm_role_routed, auto_hwm_role_routed);
        existing[1].manual = layout.manual != 0;
        existing[1].hwm = layout.manual;
        fixture.full_recalculation (existing);
        TEST_ASSERT_EQUAL (layout.insufficient_before, fixture.plan.budget_insufficient);
        TEST_ASSERT_EQUAL_UINT64 (layout.existing_hwm,
                                  fixture.registry.planned_hwm (existing[0].queue));

        for (uint64_t pairs = 1; pairs != 4; ++pairs) {
            const uint64_t applied = fixture.plan.total_applied_hwm_bytes;
            physical_queue_endpoint_policy_t added[2];
            fixture.create_pair (added, auto_hwm_role_routed, auto_hwm_role_routed);
            const uint64_t automatic = 2 * pairs + (layout.manual != 0 ? 1 : 2);
            fixture.compare_extension (added, 64 * kib, 64 * kib,
                                       layout.manual + automatic * 64 * kib);
            TEST_ASSERT_TRUE (fixture.plan.budget_insufficient);
            //  Only the pair that starts the shortfall leaves older targets to
            //  lower; from then on the full pass just adds the same minimums.
            if (pairs != 1 || layout.insufficient_before)
                TEST_ASSERT_EQUAL_UINT64 (applied + 2 * 64 * kib,
                                          fixture.plan.total_applied_hwm_bytes);
        }
    }
}

//  An overflowed planned total is not a plan the extension can stand on. It
//  refuses before it touches the record or any target.
void test_extension_refuses_an_overflowed_planned_total ()
{
    registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_BALANCED, 1024 * kib);
    physical_queue_endpoint_policy_t existing[2];
    fixture.create_pair (existing, auto_hwm_role_routed, auto_hwm_role_routed);
    existing[1].manual = true;
    existing[1].hwm = UINT64_MAX - 2 * 64 * kib;
    fixture.full_recalculation (existing);
    TEST_ASSERT_TRUE (fixture.plan.budget_insufficient);
    TEST_ASSERT_FALSE (fixture.plan.aggregate_overflow);

    const uint64_t planned = fixture.plan.total_planned_hwm_bytes;
    physical_queue_endpoint_policy_t added[2];
    fixture.create_pair (added, auto_hwm_role_routed, auto_hwm_role_routed);
    const uint64_t target = fixture.registry.planned_hwm (added[0].queue);
    TEST_ASSERT_FALSE (fixture.registry.extend_application_plan (&fixture.plan, added, 2));
    TEST_ASSERT_EQUAL_UINT64 (planned, fixture.plan.total_planned_hwm_bytes);
    TEST_ASSERT_EQUAL_UINT64 (2, fixture.plan.active_directional_queue_count);
    TEST_ASSERT_EQUAL_UINT64 (target, fixture.registry.planned_hwm (added[0].queue));
}

void test_mixed_extension_crosses_stream_saturation_boundary ()
{
    for (uint64_t delta = 0; delta <= 4; delta += 4) {
        const uint64_t budget = 200 * kib - delta;
        registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_COMPACT, budget);
        physical_queue_endpoint_policy_t existing[2];
        fixture.create_pair (existing, auto_hwm_role_stream, auto_hwm_role_routed);
        fixture.full_recalculation (existing);
        TEST_ASSERT_EQUAL_UINT64 (32 * kib,
                                  fixture.registry.planned_hwm (existing[0].queue));

        physical_queue_endpoint_policy_t added[2];
        fixture.create_pair (added, auto_hwm_role_routed, auto_hwm_role_routed);
        fixture.compare_extension (added, 56 * kib - delta / 4,
                                   56 * kib - delta / 4, budget);
        TEST_ASSERT_EQUAL_UINT64 (
          32 * kib - delta / 4, fixture.registry.planned_hwm (existing[0].queue));
    }
}

void test_mixed_extension_leaves_unused_budget_when_all_saturated ()
{
    registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_BALANCED, 512 * 1024 * kib);
    physical_queue_endpoint_policy_t pair[2];
    fixture.create_pair (pair, auto_hwm_role_routed, auto_hwm_role_stream);
    fixture.full_recalculation (pair);

    fixture.create_pair (pair, auto_hwm_role_stream, auto_hwm_role_stream);
    fixture.compare_extension (pair, 128 * kib, 128 * kib, (1024 + 3 * 128) * kib);
}

void test_mixed_extension_uses_balanced_ingress_maximum ()
{
    const uint64_t budget = (4096 + 128) * kib;
    registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_BALANCED, budget);
    physical_queue_endpoint_policy_t pair[2];
    fixture.create_pair (pair, auto_hwm_role_routed, auto_hwm_role_stream);
    fixture.full_recalculation (pair);

    fixture.create_pair (pair, auto_hwm_role_recv_ingress, auto_hwm_role_recv_ingress);
    fixture.compare_extension (pair, 1536 * kib, 1536 * kib, budget);
}

void test_single_role_remainder_reaches_first_new_id ()
{
    const uint64_t manual = 64 * kib;
    const uint64_t budget = manual + 3 * 56 * kib + 2;
    registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_COMPACT, budget);
    physical_queue_endpoint_policy_t existing[2];
    fixture.create_pair (existing, auto_hwm_role_routed, auto_hwm_role_routed);
    existing[0].manual = true;
    existing[0].hwm = manual;
    fixture.full_recalculation (existing);
    TEST_ASSERT_EQUAL_UINT64 (manual, fixture.plan.manual_reserved_hwm_bytes);

    physical_queue_endpoint_policy_t added[2];
    fixture.create_pair (added, auto_hwm_role_routed, auto_hwm_role_routed);
    fixture.compare_extension (added, 56 * kib + 1, 56 * kib, budget);
}

void test_mixed_remainder_reaches_first_new_id_in_reverse_policy_order ()
{
    const uint64_t budget = 200 * kib + 2;
    registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_COMPACT, budget);
    physical_queue_endpoint_policy_t pair[2];
    fixture.create_pair (pair, auto_hwm_role_stream, auto_hwm_role_routed);
    fixture.full_recalculation (pair);

    fixture.create_pair (pair, auto_hwm_role_routed, auto_hwm_role_routed);
    std::swap (pair[0], pair[1]);
    fixture.compare_extension (pair, 56 * kib, 56 * kib + 1, budget);
}

//  Connections complete out of ID order. The remainder still goes out in that
//  order, so the attaching pair ranks after the directions below it and before
//  those above it. Saturated directions take no remainder and no rank.
void test_unplanned_older_id_extends_at_its_own_rank ()
{
    struct layout_t
    {
        auto_hwm_role_t below;
        auto_hwm_role_t above;
    };
    const layout_t layouts[] = {{auto_hwm_role_routed, auto_hwm_role_routed},
                                {auto_hwm_role_routed, auto_hwm_role_stream},
                                {auto_hwm_role_stream, auto_hwm_role_routed}};
    for (size_t i = 0; i != sizeof (layouts) / sizeof (layouts[0]); ++i) {
        //  A stream direction saturates at 32 KiB; a routed one does not.
        const uint64_t below = layouts[i].below == auto_hwm_role_routed ? 2 : 0;
        const uint64_t above = layouts[i].above == auto_hwm_role_routed ? 2 : 0;
        const uint64_t unsaturated = below + 2 + above;
        for (uint64_t remainder = 0; remainder != unsaturated; ++remainder) {
            const uint64_t saturated_bytes = (6 - unsaturated) * 32 * kib;
            const uint64_t budget = saturated_bytes + unsaturated * 56 * kib + remainder;
            registry_plan_fixture_t fixture (ZLINK_AUTO_HWM_PROFILE_COMPACT, budget);
            physical_queue_endpoint_policy_t oldest[2];
            fixture.create_pair (oldest, layouts[i].below, layouts[i].below);
            physical_queue_endpoint_policy_t older[2];
            fixture.create_pair (older, auto_hwm_role_routed, auto_hwm_role_routed);
            physical_queue_endpoint_policy_t newer[2];
            fixture.create_pair (newer, layouts[i].above, layouts[i].above);
            fixture.full_recalculation (oldest);
            fixture.full_recalculation (newer);
            TEST_ASSERT_EQUAL_UINT64 (4, fixture.plan.active_directional_queue_count);
            fixture.compare_extension (older, 56 * kib + (remainder > below ? 1 : 0),
                                       56 * kib + (remainder > below + 1 ? 1 : 0), budget);
            TEST_ASSERT_FALSE (fixture.registry.extend_application_plan (&fixture.plan, older, 2));
        }
    }
}

void test_weighted_remainder_skips_entry_that_cannot_take_one_byte_per_queue ()
{
    auto_hwm_budget_input_t input;
    input.enabled = true;
    input.configured_core_budget_bytes = 3 * 64 * kib + 1;
    auto_hwm_context_plan_t context;
    auto_hwm_context_plan_make (input, &context);
    auto_hwm_socket_plan_t plans[2];
    auto_hwm_socket_plan_prepare (auto_hwm_role_routed, 2, 0, false, 0,
                                  false, 0, true, &plans[0]);
    auto_hwm_socket_plan_prepare (auto_hwm_role_routed, 1, 0, false, 0,
                                  false, 0, true, &plans[1]);
    auto_hwm_context_finalize (&context, plans, 2);
    TEST_ASSERT_EQUAL_UINT64 (64 * kib, plans[0].sndhwm);
    TEST_ASSERT_EQUAL_UINT64 (64 * kib + 1, plans[1].sndhwm);
    TEST_ASSERT_EQUAL_UINT64 (input.configured_core_budget_bytes,
                              context.total_planned_hwm_bytes);

}

void test_mixed_attach_with_zero_debounce_converges_immediately ()
{
    void *ctx = get_test_context ();
    configure (ctx, 1024 * kib + 3, 0);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealer = test_context_socket (ZLINK_SOCKET_DEALER);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK, zlink_connect (router, "inproc://auto-hwm-zero-router"));
    settle (ctx);
    const uint64_t before =
      read_auto_hwm_budget_snapshot (ctx).budget_generation;
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK, zlink_connect (dealer, "inproc://auto-hwm-zero-dealer"));
    const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (ctx);
    TEST_ASSERT_EQUAL_UINT64 (before + 2, attached.budget_generation);
    TEST_ASSERT_EQUAL_UINT64 (4, attached.active_directional_queue_count);
    settle (ctx);
    assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx), false,
                       "zero debounce");
    test_context_socket_close_zero_linger (dealer);
    test_context_socket_close_zero_linger (router);
}

//  A completed inproc pair attaches its second endpoint to directions the plan
//  already counts, so it falls back — and the plan it records must be exact.
void test_completed_inproc_pair_falls_back_to_full_recalculation ()
{
    void *ctx = get_test_context ();
    configure (ctx, 2ull * 1024ull * 1024ull + 17ull, 3000);
    std::vector<void *> sockets;
    for (size_t i = 0; i != 4; ++i) {
        void *server = test_context_socket (ZLINK_SOCKET_PAIR);
        void *client = test_context_socket (ZLINK_SOCKET_PAIR);
        sockets.push_back (server);
        sockets.push_back (client);
        const std::string endpoint =
          endpoint_for ("auto-hwm-extension-pair", i);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, endpoint.c_str ()));
        settle (ctx);
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (client, endpoint.c_str ()));
        //  The bound peer attaches its own endpoint when it next runs its
        //  mailbox. Drive that here so the second attach — the one that has
        //  to fall back — is the last plan this iteration records.
        char drained[1];
        TEST_ASSERT_FAILURE_ERRNO (
          EAGAIN,
          zlink_recv (server, drained, sizeof (drained), ZLINK_DONTWAIT));
        const zlink_auto_hwm_budget_snapshot_t attached =
          read_auto_hwm_budget_snapshot (ctx);
        settle (ctx);
        assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx),
                           false, "completed inproc pair");
    }
    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}

//  The extension defers lowering the directions it did not visit to the same
//  debounce an option change uses. That replan must run on its own, with no
//  further API call to trigger it.
void test_extension_converges_on_the_debounce_without_further_calls ()
{
    void *ctx = get_test_context ();
    const int debounce_ms = 100;
    configure (ctx, 1024ull * 1024ull + 3ull, debounce_ms);
    std::vector<void *> sockets;
    for (size_t i = 0; i != 5; ++i)
        sockets.push_back (test_context_socket (ZLINK_SOCKET_DEALER));
    settle (ctx);
    const uint64_t before =
      read_auto_hwm_budget_snapshot (ctx).budget_generation;
    for (size_t i = 0; i != sockets.size (); ++i) {
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONNECT_OK,
          zlink_connect (sockets[i],
                         endpoint_for ("auto-hwm-extension-converge", i)
                           .c_str ()));
    }

    const zlink_auto_hwm_budget_snapshot_t deferred =
      read_auto_hwm_budget_snapshot (ctx);
    //  One recorded plan per attach and nothing else: the whole burst joined
    //  one wait, so it woke the recalculation task once.
    TEST_ASSERT_EQUAL_UINT64 (before + sockets.size (),
                              deferred.budget_generation);
    //  The extension ran and left the directions it did not visit above the
    //  plan. Without this the convergence below would be vacuous.
    TEST_ASSERT_GREATER_THAN_UINT64 (deferred.total_planned_hwm_bytes,
                                     deferred.total_applied_hwm_bytes);

    //  Nothing below calls into planning: a snapshot neither replans nor
    //  schedules. Only the debounce those attaches armed can close the gap.
    zlink_auto_hwm_budget_snapshot_t settled = deferred;
    for (int waited_ms = 0;
         waited_ms < 5000
         && settled.total_applied_hwm_bytes != settled.total_planned_hwm_bytes;
         waited_ms += 20) {
        std::this_thread::sleep_for (std::chrono::milliseconds (20));
        settled = read_auto_hwm_budget_snapshot (ctx);
    }
    TEST_ASSERT_EQUAL_UINT64 (settled.total_planned_hwm_bytes,
                              settled.total_applied_hwm_bytes);
    TEST_ASSERT_EQUAL_UINT64 (10, settled.active_directional_queue_count);
    //  Exactly one convergence pass for the whole burst: five attaches armed
    //  the wait once between them.
    TEST_ASSERT_EQUAL_UINT64 (before + sockets.size () + 1,
                              settled.budget_generation);

    //  And it does not repeat: the pass released the wait, so no later tick
    //  records another plan.
    std::this_thread::sleep_for (std::chrono::milliseconds (5 * debounce_ms));
    TEST_ASSERT_EQUAL_UINT64 (
      settled.budget_generation,
      read_auto_hwm_budget_snapshot (ctx).budget_generation);

    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}

//  06-auto-hwm.ko.md §4 lets a queue that holds more than its new target keep
//  the higher published limit until it drains, so a plan can report an applied
//  total above its planned total with no planning work outstanding. That state
//  must not be read as an obligation to replan, or the pass would repeat for
//  as long as the queue stays full.
void test_deferred_shrink_does_not_keep_replanning ()
{
    void *ctx = get_test_context ();
    const int debounce_ms = 100;
    configure (ctx, 1024ull * 1024ull + 3ull, debounce_ms);
    void *receiver = test_context_socket (ZLINK_SOCKET_PAIR);
    void *sender = test_context_socket (ZLINK_SOCKET_PAIR);
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_bind (receiver, "inproc://auto-hwm-deferred-shrink"));
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (sender, "inproc://auto-hwm-deferred-shrink"));
    settle (ctx);

    //  Fill the queue past what the level will become once more directions
    //  divide the same budget.
    const size_t message_size = 4096;
    std::vector<char> payload (message_size, 'x');
    int queued = 0;
    while (queued < 4096
           && zlink_send (sender, payload.data (), payload.size (),
                          ZLINK_DONTWAIT)
                == static_cast<int> (payload.size ()))
        ++queued;
    TEST_ASSERT_GREATER_THAN_INT (0, queued);

    //  More directions lower every target; the full queue cannot follow.
    std::vector<void *> extra;
    for (size_t i = 0; i != 2; ++i) {
        void *socket = test_context_socket (ZLINK_SOCKET_PAIR);
        extra.push_back (socket);
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONNECT_OK,
          zlink_connect (socket,
                         endpoint_for ("auto-hwm-deferred-shrink-extra", i)
                           .c_str ()));
    }
    settle (ctx);

    const zlink_auto_hwm_budget_snapshot_t shrinking =
      read_auto_hwm_budget_snapshot (ctx);
    //  A full pass has just run and the gap is the queue's, not the planner's.
    TEST_ASSERT_GREATER_THAN_UINT64 (shrinking.total_planned_hwm_bytes,
                                     shrinking.total_applied_hwm_bytes);

    //  No further plan may be recorded: nothing is owed.
    std::this_thread::sleep_for (std::chrono::milliseconds (6 * debounce_ms));
    TEST_ASSERT_EQUAL_UINT64 (
      shrinking.budget_generation,
      read_auto_hwm_budget_snapshot (ctx).budget_generation);

    for (size_t i = 0; i != extra.size (); ++i)
        test_context_socket_close_zero_linger (extra[i]);
    test_context_socket_close_zero_linger (sender);
    test_context_socket_close_zero_linger (receiver);
}

//  A planning request made between two attaches — a socket created, an option
//  changed, a pipe detached — must put the next attach back on the full pass.
void test_planning_request_between_attaches_forces_full_recalculation ()
{
    void *ctx = get_test_context ();
    configure (ctx, 1024ull * 1024ull + 3ull, 3000);
    std::vector<void *> sockets;
    for (size_t i = 0; i != 3; ++i)
        sockets.push_back (test_context_socket (ZLINK_SOCKET_DEALER));
    settle (ctx);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (sockets[0],
                     endpoint_for ("auto-hwm-extension-request", 0).c_str ()));

    //  Creating a socket is a planning request; the attach that follows must
    //  replan in full and therefore leave applied equal to planned.
    void *created = test_context_socket (ZLINK_SOCKET_DEALER);
    const zlink_auto_hwm_budget_snapshot_t after_create =
      attach_pending_connect (
        ctx, sockets[1], endpoint_for ("auto-hwm-extension-request", 1));
    TEST_ASSERT_EQUAL_UINT64 (after_create.total_planned_hwm_bytes,
                              after_create.total_applied_hwm_bytes);

    //  A manual HWM is a planning request too.
    settle (ctx);
    const uint64_t manual_hwm = 96ull * 1024ull;
    TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
      created, ZLINK_OPT_SNDHWM, &manual_hwm, sizeof (manual_hwm)));
    const zlink_auto_hwm_budget_snapshot_t after_option =
      attach_pending_connect (
        ctx, sockets[2], endpoint_for ("auto-hwm-extension-request", 2));
    TEST_ASSERT_EQUAL_UINT64 (after_option.total_planned_hwm_bytes,
                              after_option.total_applied_hwm_bytes);

    test_context_socket_close_zero_linger (created);
    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}

//  Concurrent attaches serialise on the recalculation mutex. With every
//  creation request served first and both threads released from one barrier,
//  each attach records exactly one plan and none is lost.
void test_concurrent_attach_records_one_plan_per_attach ()
{
    void *ctx = get_test_context ();
    configure (ctx, 2ull * 1024ull * 1024ull + 19ull, 3000);
    const size_t per_thread = 4;
    std::vector<void *> sockets;
    for (size_t i = 0; i != per_thread * 2; ++i)
        sockets.push_back (test_context_socket (ZLINK_SOCKET_DEALER));
    settle (ctx);
    const uint64_t before =
      read_auto_hwm_budget_snapshot (ctx).budget_generation;

    std::atomic<int> ready (0);
    std::atomic<bool> go (false);
    const auto connect_range = [&] (size_t first_) {
        //  Both workers announce themselves and then wait for the same
        //  release, so neither can finish its attaches before the other has
        //  started its first.
        ready.fetch_add (1);
        while (!go.load ())
            std::this_thread::yield ();
        for (size_t i = first_; i != first_ + per_thread; ++i) {
            if (zlink_connect (
                  sockets[i],
                  endpoint_for ("auto-hwm-extension-concurrent", i).c_str ())
                != ZLINK_CONNECT_OK)
                return false;
        }
        return true;
    };
    std::future<bool> first =
      std::async (std::launch::async, connect_range, 0);
    std::future<bool> second =
      std::async (std::launch::async, connect_range, per_thread);
    while (ready.load () < 2)
        std::this_thread::yield ();
    go.store (true);
    TEST_ASSERT_TRUE (first.get ());
    TEST_ASSERT_TRUE (second.get ());

    const zlink_auto_hwm_budget_snapshot_t attached =
      read_auto_hwm_budget_snapshot (ctx);
    //  Exactly one recorded plan per attach: the debounce is 3 s and no other
    //  planning request was made, so nothing else could publish.
    TEST_ASSERT_EQUAL_UINT64 (before + per_thread * 2,
                              attached.budget_generation);
    TEST_ASSERT_EQUAL_UINT64 (per_thread * 2 * 2,
                              attached.active_directional_queue_count);
    settle (ctx);
    assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx), true,
                       "concurrent attach");

    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}

//  06-auto-hwm.ko.md §2: an attaching direction records its target at once.
//  Every test below sets a debounce far beyond its own duration, so only the
//  attach itself can replace the socket default the pipes start with.
namespace
{
const int long_debounce_ms = 60000;
const uint64_t ample_budget = 16 * 1024 * kib;

uint64_t routed_maximum ()
{
    return auto_hwm_profile_maximum_bytes (ZLINK_AUTO_HWM_PROFILE_BALANCED, auto_hwm_role_routed);
}

void assert_application_target_applied (const contract_socket_pair_t &pair_)
{
    TEST_ASSERT_TRUE (routed_maximum () < ZLINK_HWM_BYTES_DFLT);
    for (size_t i = 0; i != 2; ++i) {
        TEST_ASSERT_EQUAL_UINT64 (routed_maximum (), pair_.application[i]->applied_out_hwm ());
        TEST_ASSERT_EQUAL_UINT64 (routed_maximum (), pair_.application[i]->applied_in_hwm ());
        if (pair_.completion[i])
            TEST_ASSERT_EQUAL_UINT64 (0, pair_.completion[i]->applied_out_hwm ());
    }
}

//  One pair is two Application directions in the plan, whatever its lane count.
void assert_planned_directions (void *ctx_, uint64_t directions_)
{
    const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (ctx_);
    TEST_ASSERT_EQUAL_UINT64 (directions_, attached.active_directional_queue_count);
    TEST_ASSERT_EQUAL_UINT64 (directions_ * routed_maximum (), attached.total_planned_hwm_bytes);
    settle (ctx_);
    assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx_), false, "attached pair");
}

void check_pair_target (int second_type_, bool completion_first_)
{
    void *ctx = get_test_context ();
    configure (ctx, ample_budget, long_debounce_ms);
    void *first = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *second = test_context_socket (second_type_);
    contract_socket_pair_t pair (first, second, 1, 1, false, ZLINK_HWM_BYTES_DFLT);
    pair.attach (completion_first_);
    assert_application_target_applied (pair);
    assert_planned_directions (ctx, 2);
    test_context_socket_close_zero_linger (second);
    test_context_socket_close_zero_linger (first);
}
}

void test_router_pair_target_applied_when_completion_attaches_last ()
{
    check_pair_target (ZLINK_SOCKET_ROUTER, false);
}

void test_router_pair_target_applied_when_application_attaches_last ()
{
    check_pair_target (ZLINK_SOCKET_ROUTER, true);
}

void test_dealer_router_target_applied_at_attach ()
{
    check_pair_target (ZLINK_SOCKET_DEALER, false);
}

//  The same pair id comes back with a new generation after a reconnect. The
//  retired pipe's directions leave the plan and the new pipe's enter it.
void test_replacement_router_pair_is_planned_once ()
{
    void *ctx = get_test_context ();
    configure (ctx, ample_budget, long_debounce_ms);
    void *first = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *second = test_context_socket (ZLINK_SOCKET_ROUTER);
    contract_socket_pair_t pair (first, second, 1, 1, true, ZLINK_HWM_BYTES_DFLT);
    pair.application[0]->terminate (false);
    pair.pump ();
    contract_socket_pair_t replacement (first, second, 1, 2, true, ZLINK_HWM_BYTES_DFLT);
    assert_application_target_applied (replacement);
    assert_planned_directions (ctx, 2);
    test_context_socket_close_zero_linger (second);
    test_context_socket_close_zero_linger (first);
}

//  Bind-first inproc attaches Application then Completion; connect-first
//  stages the Application pipe and creates its Completion lane at bind. That
//  bind also rewrites the staged pipe's HWM with the socket option, so the
//  binder's own attach has to put the target back on both ends.
void test_inproc_router_pair_is_planned_by_connect_and_bind ()
{
    void *ctx = get_test_context ();
    configure (ctx, ample_budget, long_debounce_ms);
    std::vector<void *> sockets;
    for (size_t i = 0; i != 4; ++i) {
        const zlink_socket_type_t type = i < 2 ? ZLINK_SOCKET_ROUTER : ZLINK_SOCKET_PAIR;
        void *server = test_context_socket (type);
        void *client = test_context_socket (type);
        sockets.push_back (client);
        sockets.push_back (server);
        const std::string endpoint = endpoint_for ("auto-hwm-router-pair", i);
        const bool bind_first = i % 2 == 0;
        if (bind_first)
            TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, endpoint.c_str ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK, zlink_connect (client, endpoint.c_str ()));
        if (!bind_first)
            TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (server, endpoint.c_str ()));
        //  Each socket admits the lanes its peer sent when it runs its mailbox.
        void *const pair[] = {server, client};
        for (size_t side = 0; side != 2; ++side)
            contract_socket_pair_t::pump_owner (as_socket_handle (pair[side]).socket);
        for (size_t side = 0; side != 2; ++side)
            TEST_ASSERT_EQUAL_UINT64 (
              routed_maximum (), zlink::session_termination_test_access_t::application_send_window (
                                   as_socket_handle (pair[side]).socket));
        assert_planned_directions (ctx, 2 * (i + 1));
    }
    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}

//  Connect-before-bind must apply the same initial HWM rule as direct
//  connect-after-bind without overwriting the connector's manual limits with
//  the binder's defaults on the cross-shared physical queues.
void test_inproc_manual_hwm_preserved_across_connect_bind_order ()
{
    void *ctx = get_test_context ();
    configure (ctx, ample_budget, long_debounce_ms);
    const uint64_t manual_sndhwm = 192ull * kib;
    const uint64_t manual_rcvhwm = 160ull * kib;

    for (size_t order = 0; order != 2; ++order) {
        const bool connect_first = order == 0;
        void *binder = test_context_socket (ZLINK_SOCKET_PAIR);
        void *connector = test_context_socket (ZLINK_SOCKET_PAIR);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          connector, ZLINK_OPT_SNDHWM, &manual_sndhwm, sizeof (manual_sndhwm)));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          connector, ZLINK_OPT_RCVHWM, &manual_rcvhwm, sizeof (manual_rcvhwm)));

        const std::string endpoint = endpoint_for ("auto-hwm-manual-order", order);
        if (!connect_first)
            TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (binder, endpoint.c_str ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (connector, endpoint.c_str ()));
        if (connect_first) {
            TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (binder, endpoint.c_str ()));
            uint64_t conn_planned_in = 0;
            uint64_t conn_applied_in = 0;
            uint64_t conn_planned_out = 0;
            uint64_t conn_applied_out = 0;
            TEST_ASSERT_TRUE (
              zlink::session_termination_test_access_t::application_pipe_hwms (
                as_socket_handle (connector).socket, &conn_planned_in,
                &conn_applied_in, &conn_planned_out, &conn_applied_out));
            TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, conn_planned_in);
            TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, conn_applied_in);
            TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, conn_planned_out);
            TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, conn_applied_out);
        }

        contract_socket_pair_t::pump_owner (as_socket_handle (binder).socket);
        contract_socket_pair_t::pump_owner (as_socket_handle (connector).socket);

        uint64_t conn_planned_in = 0;
        uint64_t conn_applied_in = 0;
        uint64_t conn_planned_out = 0;
        uint64_t conn_applied_out = 0;
        uint64_t bind_planned_in = 0;
        uint64_t bind_applied_in = 0;
        uint64_t bind_planned_out = 0;
        uint64_t bind_applied_out = 0;
        TEST_ASSERT_TRUE (
          zlink::session_termination_test_access_t::application_pipe_hwms (
            as_socket_handle (connector).socket, &conn_planned_in,
            &conn_applied_in, &conn_planned_out, &conn_applied_out));
        TEST_ASSERT_TRUE (
          zlink::session_termination_test_access_t::application_pipe_hwms (
            as_socket_handle (binder).socket, &bind_planned_in,
            &bind_applied_in, &bind_planned_out, &bind_applied_out));

        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, conn_planned_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, conn_applied_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, conn_planned_out);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, conn_applied_out);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, bind_planned_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, bind_applied_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, bind_planned_out);
        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, bind_applied_out);

        test_context_socket_close_zero_linger (connector);
        test_context_socket_close_zero_linger (binder);
    }
}

//  When only the binder sets ZLINK_OPT_CONFLATE, both connect-before-bind and
//  direct connect-after-bind follow the connector's conflate rule
//  (socket_base_endpoint.cpp:306) so neither order zeros the connector's HWM.
//  Disable auto-HWM so the planner cannot mask an erroneous set_hwms(0, 0).
void test_inproc_binder_only_conflate_matches_connect_bind_order ()
{
    void *ctx = get_test_context ();
    TEST_ASSERT_SUCCESS_ERRNO (
      zlink_ctx_set (ctx, ZLINK_CTX_OPT_AUTO_HWM_ENABLE, 0));
    const uint64_t manual_sndhwm = 192ull * kib;
    const uint64_t manual_rcvhwm = 160ull * kib;
    const int conflate = 1;

    for (size_t order = 0; order != 2; ++order) {
        const bool connect_first = order == 0;
        void *binder = test_context_socket (ZLINK_SOCKET_PUB);
        void *connector = test_context_socket (ZLINK_SOCKET_SUB);
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          binder, ZLINK_OPT_CONFLATE, &conflate, sizeof (conflate)));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          connector, ZLINK_OPT_SNDHWM, &manual_sndhwm, sizeof (manual_sndhwm)));
        TEST_ASSERT_SUCCESS_ERRNO (zlink_set_option (
          connector, ZLINK_OPT_RCVHWM, &manual_rcvhwm, sizeof (manual_rcvhwm)));

        const std::string endpoint =
          endpoint_for ("auto-hwm-binder-conflate-order", order);
        if (!connect_first)
            TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (binder, endpoint.c_str ()));
        TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                               zlink_connect (connector, endpoint.c_str ()));
        if (connect_first)
            TEST_ASSERT_SUCCESS_ERRNO (zlink_bind (binder, endpoint.c_str ()));

        contract_socket_pair_t::pump_owner (as_socket_handle (binder).socket);
        contract_socket_pair_t::pump_owner (as_socket_handle (connector).socket);

        uint64_t conn_planned_in = 0;
        uint64_t conn_applied_in = 0;
        uint64_t conn_planned_out = 0;
        uint64_t conn_applied_out = 0;
        uint64_t bind_planned_in = 0;
        uint64_t bind_applied_in = 0;
        uint64_t bind_planned_out = 0;
        uint64_t bind_applied_out = 0;
        TEST_ASSERT_TRUE (
          zlink::session_termination_test_access_t::application_pipe_hwms (
            as_socket_handle (connector).socket, &conn_planned_in,
            &conn_applied_in, &conn_planned_out, &conn_applied_out));
        TEST_ASSERT_TRUE (
          zlink::session_termination_test_access_t::application_pipe_hwms (
            as_socket_handle (binder).socket, &bind_planned_in,
            &bind_applied_in, &bind_planned_out, &bind_applied_out));

        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, conn_planned_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, conn_applied_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, conn_planned_out);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, conn_applied_out);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, bind_planned_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_sndhwm, bind_applied_in);
        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, bind_planned_out);
        TEST_ASSERT_EQUAL_UINT64 (manual_rcvhwm, bind_applied_out);

        test_context_socket_close_zero_linger (connector);
        test_context_socket_close_zero_linger (binder);
    }
}

//  Only the Application lane records a plan, exactly one, at its own attach.
//  The gap between applied and planned totals is the proof that the plan was
//  extended: a Completion attach that made a planning request of its own would
//  push the Application attach after it onto the full pass, which closes it.
void test_router_pair_extends_the_plan_once_in_either_lane_order ()
{
    void *ctx = get_test_context ();
    configure (ctx, 1024 * kib + 3, long_debounce_ms);
    void *anchor = test_context_socket (ZLINK_SOCKET_ROUTER);
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (anchor, "inproc://auto-hwm-router-pair-anchor"));
    std::vector<void *> sockets (1, anchor);
    for (size_t order = 0; order != 2; ++order) {
        void *first = test_context_socket (ZLINK_SOCKET_ROUTER);
        void *second = test_context_socket (ZLINK_SOCKET_ROUTER);
        sockets.push_back (first);
        sockets.push_back (second);
        settle (ctx);
        contract_socket_pair_t pair (first, second, 1 + order, 1, false, ZLINK_HWM_BYTES_DFLT);
        const size_t application_step = order;
        for (size_t side = 0; side != 2; ++side) {
            const uint64_t before = read_auto_hwm_budget_snapshot (ctx).budget_generation;
            for (size_t step = 0; step != 2; ++step) {
                contract_socket_pair_t::bind_pipe (pair.cores[side], step == application_step
                                                                       ? pair.application[side]
                                                                       : pair.completion[side]);
                TEST_ASSERT_EQUAL_UINT64 (before + (step >= application_step ? 1 : 0),
                                          read_auto_hwm_budget_snapshot (ctx).budget_generation);
            }
            //  Both pipes of this local pair share their directions, so the
            //  second side finds them planned already and replans in full.
            const bool extended = side == 0;
            const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (ctx);
            if (extended)
                TEST_ASSERT_GREATER_THAN_UINT64 (attached.total_planned_hwm_bytes,
                                                 attached.total_applied_hwm_bytes);
            TEST_ASSERT_EQUAL_UINT64 (4 + 2 * order, attached.active_directional_queue_count);
            settle (ctx);
            assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx), extended,
                               "router pair lane order");
        }
        pair.pump ();
    }
    for (size_t i = 0; i != sockets.size (); ++i)
        test_context_socket_close_zero_linger (sockets[i]);
}

//  A network connector attaches the same Application pipe twice: staged at
//  connect and again once the handshake validated it. Another connection that
//  attached in between has lowered the plan; the staged pipe follows on the
//  debounce, not on its own re-entry.
namespace
{
void check_validated_reentry (int type_, bool request_pending_)
{
    void *ctx = get_test_context ();
    configure (ctx, 1024 * kib + 3, long_debounce_ms);
    void *first = test_context_socket (type_);
    void *second = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *other = test_context_socket (ZLINK_SOCKET_DEALER);
    settle (ctx);
    contract_socket_pair_t pair (first, second, 1, 1, false, ZLINK_HWM_BYTES_DFLT);
    zlink::pipe_t *const pipe = pair.application[0];
    zlink::session_termination_test_access_t::stage_application (pair.cores[0], pipe);
    const uint64_t target = pipe->planned_out_hwm ();
    TEST_ASSERT_LESS_THAN_UINT64 (ZLINK_HWM_BYTES_DFLT, target);
    TEST_ASSERT_EQUAL_UINT64 (target, pipe->applied_out_hwm ());
    attach_pending_connect (ctx, other, "inproc://auto-hwm-reentry-other");
    void *const requested = request_pending_ ? test_context_socket (ZLINK_SOCKET_DEALER) : NULL;

    const uint64_t before = read_auto_hwm_budget_snapshot (ctx).budget_generation;
    contract_socket_pair_t::bind_pipe (pair.cores[0], pipe);
    if (pair.completion[0])
        contract_socket_pair_t::bind_pipe (pair.cores[0], pair.completion[0]);
    const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (ctx);
    TEST_ASSERT_EQUAL_UINT64 (before + (request_pending_ ? 1 : 0), attached.budget_generation);
    if (!request_pending_)
        TEST_ASSERT_EQUAL_UINT64 (target, pipe->applied_out_hwm ());
    TEST_ASSERT_EQUAL_UINT64 (4, attached.active_directional_queue_count);
    settle (ctx);
    assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx), !request_pending_,
                       "validated re-entry");
    //  The full pass reaches the pipe that skipped its own re-entry.
    TEST_ASSERT_LESS_THAN_UINT64 (target, pipe->applied_out_hwm ());

    contract_socket_pair_t::bind_pipe (pair.cores[1], pair.application[1]);
    if (pair.completion[1])
        contract_socket_pair_t::bind_pipe (pair.cores[1], pair.completion[1]);
    pair.pump ();
    if (requested)
        test_context_socket_close_zero_linger (requested);
    test_context_socket_close_zero_linger (other);
    test_context_socket_close_zero_linger (second);
    test_context_socket_close_zero_linger (first);
}
}

void test_router_validated_reentry_records_no_plan ()
{
    check_validated_reentry (ZLINK_SOCKET_ROUTER, false);
}

void test_dealer_validated_reentry_records_no_plan ()
{
    check_validated_reentry (ZLINK_SOCKET_DEALER, false);
}

void test_validated_reentry_serves_a_pending_request ()
{
    check_validated_reentry (ZLINK_SOCKET_ROUTER, true);
}

//  A listener admits connections in the order their handshakes finish, not in
//  the order their pipes were created. The late one still extends the plan:
//  the gap the first attach left open stays open until the debounce.
void test_connections_attaching_out_of_id_order_extend_the_plan ()
{
    void *ctx = get_test_context ();
    configure (ctx, 1024 * kib + 3, long_debounce_ms);
    void *anchor = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *router = test_context_socket (ZLINK_SOCKET_ROUTER);
    void *dealers[] = {test_context_socket (ZLINK_SOCKET_DEALER),
                       test_context_socket (ZLINK_SOCKET_DEALER)};
    TEST_ASSERT_EQUAL_INT (ZLINK_CONNECT_OK,
                           zlink_connect (anchor, "inproc://auto-hwm-out-of-order-anchor"));
    settle (ctx);
    contract_socket_pair_t early (router, dealers[0], 1, 1, false, ZLINK_HWM_BYTES_DFLT);
    contract_socket_pair_t late (router, dealers[1], 2, 1, false, ZLINK_HWM_BYTES_DFLT);
    contract_socket_pair_t *const order[] = {&late, &early};
    const uint64_t before = read_auto_hwm_budget_snapshot (ctx).budget_generation;
    for (size_t i = 0; i != 2; ++i) {
        contract_socket_pair_t::bind_pipe (order[i]->cores[0], order[i]->application[0]);
        const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (ctx);
        TEST_ASSERT_EQUAL_UINT64 (before + i + 1, attached.budget_generation);
        TEST_ASSERT_GREATER_THAN_UINT64 (attached.total_planned_hwm_bytes,
                                         attached.total_applied_hwm_bytes);
    }
    const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (ctx);
    settle (ctx);
    assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx), true, "out of ID order");
    for (size_t i = 0; i != 2; ++i)
        contract_socket_pair_t::bind_pipe (order[i]->cores[1], order[i]->application[1]);
    early.pump ();
    late.pump ();
    test_context_socket_close_zero_linger (dealers[1]);
    test_context_socket_close_zero_linger (dealers[0]);
    test_context_socket_close_zero_linger (router);
    test_context_socket_close_zero_linger (anchor);
}

//  06-auto-hwm.ko.md §2: a budget below the automatic minimums raises the
//  insufficient flag and keeps every minimum. The tests below give each
//  automatic direction a 64 KiB minimum and the context room for five.
namespace
{
const uint64_t five_minimums = 5 * 64 * kib;

std::vector<void *> create_settled_dealers (void *ctx_, size_t count_)
{
    std::vector<void *> dealers;
    for (size_t i = 0; i != count_; ++i)
        dealers.push_back (test_context_socket (ZLINK_SOCKET_DEALER));
    settle (ctx_);
    return dealers;
}

bool budget_insufficient (const zlink_auto_hwm_budget_snapshot_t &snapshot_)
{
    return (snapshot_.flags & ZLINK_AUTO_HWM_BUDGET_FLAG_INSUFFICIENT) != 0;
}

void assert_pipe_hwms (void *socket_, uint64_t hwm_)
{
    uint64_t planned_in = 0, applied_in = 0, planned_out = 0, applied_out = 0;
    TEST_ASSERT_TRUE (session_termination_test_access_t::application_pipe_hwms (
      as_socket_handle (socket_).socket, &planned_in, &applied_in, &planned_out, &applied_out));
    TEST_ASSERT_EQUAL_UINT64 (hwm_, planned_in);
    TEST_ASSERT_EQUAL_UINT64 (hwm_, applied_in);
    TEST_ASSERT_EQUAL_UINT64 (hwm_, planned_out);
    TEST_ASSERT_EQUAL_UINT64 (hwm_, applied_out);
}
}

//  The attach records what a full recalculation of the same topology records,
//  both when it starts the shortfall and when it adds to one.
void test_extension_matches_full_recalculation_with_insufficient_budget ()
{
    void *ctx = get_test_context ();
    configure (ctx, five_minimums, long_debounce_ms);
    const std::vector<void *> dealers = create_settled_dealers (ctx, 6);
    for (size_t i = 0; i != dealers.size (); ++i) {
        const bool insufficient_before = budget_insufficient (read_auto_hwm_budget_snapshot (ctx));
        const uint64_t hwm = i < 2 ? five_minimums / (2 * (i + 1)) : 64 * kib;
        const zlink_auto_hwm_budget_snapshot_t attached = attach_pending_connect (
          ctx, dealers[i], endpoint_for ("auto-hwm-extension-insufficient", i));
        assert_pipe_hwms (dealers[i], hwm);
        settle (ctx);
        const zlink_auto_hwm_budget_snapshot_t replanned = read_auto_hwm_budget_snapshot (ctx);
        assert_pipe_hwms (dealers[i], hwm);

        TEST_ASSERT_EQUAL (i > 2, insufficient_before);
        TEST_ASSERT_EQUAL (i >= 2, budget_insufficient (attached));
        //  Lowering the older targets is the only work an attach may defer.
        const bool lowers_older_targets = i == 1 || i == 2;
        assert_plan_equal (attached, replanned, lowers_older_targets, "insufficient budget");
        if (lowers_older_targets)
            TEST_ASSERT_GREATER_THAN_UINT64 (replanned.total_applied_hwm_bytes,
                                             attached.total_applied_hwm_bytes);
    }
    for (size_t i = 0; i != dealers.size (); ++i)
        test_context_socket_close_zero_linger (dealers[i]);
}

//  A full pass would lower the first pipe to the minimum. It keeps the target
//  it attached with, so no attach after it replanned the context.
void test_attaches_with_insufficient_budget_do_not_replan_the_context ()
{
    void *ctx = get_test_context ();
    configure (ctx, five_minimums, long_debounce_ms);
    const std::vector<void *> dealers = create_settled_dealers (ctx, 16);
    uint64_t applied = 0;
    for (size_t i = 0; i != dealers.size (); ++i) {
        const zlink_auto_hwm_budget_snapshot_t attached = attach_pending_connect (
          ctx, dealers[i], endpoint_for ("auto-hwm-extension-shortfall", i));
        const uint64_t hwm = i < 2 ? five_minimums / (2 * (i + 1)) : 64 * kib;
        applied += 2 * hwm;
        TEST_ASSERT_EQUAL (i >= 2, budget_insufficient (attached));
        TEST_ASSERT_EQUAL_UINT64 (applied, attached.total_applied_hwm_bytes);
        assert_pipe_hwms (dealers[i], hwm);
        assert_pipe_hwms (dealers[0], five_minimums / 2);
    }

    const zlink_auto_hwm_budget_snapshot_t attached = read_auto_hwm_budget_snapshot (ctx);
    settle (ctx);
    assert_plan_equal (attached, read_auto_hwm_budget_snapshot (ctx), true, "attach burst");
    assert_pipe_hwms (dealers[0], 64 * kib);
    for (size_t i = 0; i != dealers.size (); ++i)
        test_context_socket_close_zero_linger (dealers[i]);
}

//  Detaching pipes gives the budget back. The recalculation the detach
//  schedules clears the flag and shares the budget out again, and the next
//  attach takes its share of that level.
void test_detach_clears_insufficient_budget_and_restores_the_level ()
{
    void *ctx = get_test_context ();
    configure (ctx, five_minimums, 100);
    const std::vector<void *> dealers = create_settled_dealers (ctx, 5);
    const size_t attached_count = 4;
    for (size_t i = 0; i != attached_count; ++i)
        TEST_ASSERT_EQUAL_INT (
          ZLINK_CONNECT_OK,
          zlink_connect (dealers[i], endpoint_for ("auto-hwm-extension-detach", i).c_str ()));
    settle (ctx);
    TEST_ASSERT_TRUE (budget_insufficient (read_auto_hwm_budget_snapshot (ctx)));
    assert_pipe_hwms (dealers[0], 64 * kib);

    for (size_t i = 1; i != attached_count; ++i)
        test_context_socket_close_zero_linger (dealers[i]);
    //  A snapshot neither replans nor schedules, so only the detach can.
    zlink_auto_hwm_budget_snapshot_t restored = read_auto_hwm_budget_snapshot (ctx);
    for (int waited_ms = 0;
         waited_ms < 5000
         && (budget_insufficient (restored) || restored.total_applied_hwm_bytes != five_minimums);
         waited_ms += 20) {
        std::this_thread::sleep_for (std::chrono::milliseconds (20));
        restored = read_auto_hwm_budget_snapshot (ctx);
    }
    TEST_ASSERT_FALSE (budget_insufficient (restored));
    TEST_ASSERT_EQUAL_UINT64 (2, restored.active_directional_queue_count);
    TEST_ASSERT_EQUAL_UINT64 (five_minimums, restored.total_planned_hwm_bytes);
    TEST_ASSERT_EQUAL_UINT64 (five_minimums, restored.total_applied_hwm_bytes);
    assert_pipe_hwms (dealers[0], five_minimums / 2);

    settle (ctx);
    TEST_ASSERT_EQUAL_INT (
      ZLINK_CONNECT_OK,
      zlink_connect (dealers[attached_count], "inproc://auto-hwm-extension-detach-next"));
    assert_pipe_hwms (dealers[attached_count], five_minimums / 4);
    test_context_socket_close_zero_linger (dealers[attached_count]);
    test_context_socket_close_zero_linger (dealers[0]);
}

void test_extension_overflow_fallback_still_wakes_blocked_writer ()
{
    struct wake_sink_t : zlink::i_pipe_events
    {
        wake_sink_t () : write_activated_count (0), terminated_count (0) {}
        void read_activated (zlink::pipe_t *) ZLINK_OVERRIDE {}
        void write_activated (zlink::pipe_t *) ZLINK_OVERRIDE { ++write_activated_count; }
        void hiccuped (zlink::pipe_t *) ZLINK_OVERRIDE {}
        void pipe_peer_terminated (zlink::pipe_t *, bool) ZLINK_OVERRIDE {}
        void pipe_terminated (zlink::pipe_t *) ZLINK_OVERRIDE { ++terminated_count; }
        int write_activated_count;
        int terminated_count;
    };

    void *writer_sock = test_context_socket (ZLINK_SOCKET_PAIR);
    void *reader_sock = test_context_socket (ZLINK_SOCKET_PAIR);
    zlink::socket_base_t *const writer_core = as_socket_handle (writer_sock).socket;
    zlink::socket_base_t *const reader_core = as_socket_handle (reader_sock).socket;
    zlink::ctx_physical_queue_registry_t &registry =
      zlink::ctx_termination_test_access_t::registry (writer_core->get_ctx ());

    zlink::object_t *parents[] = {writer_core, reader_core};
    const uint64_t initial_hwm = 64 * kib;
    const uint64_t hwms[] = {initial_hwm, initial_hwm};
    const bool conflates[] = {false, false};
    zlink::pipe_t *pipes[2];
    TEST_ASSERT_SUCCESS_ERRNO (zlink::pipepair (parents, pipes, hwms, conflates));

    wake_sink_t sink;
    pipes[0]->set_event_sink (&sink);
    pipes[1]->set_event_sink (&sink);

    int queued = 0;
    for (;;) {
        zlink::msg_t frame;
        TEST_ASSERT_SUCCESS_ERRNO (frame.init_size (16 * kib));
        if (!pipes[0]->write_and_flush (&frame)) {
            TEST_ASSERT_EQUAL_INT (EAGAIN, errno);
            TEST_ASSERT_SUCCESS_ERRNO (frame.close ());
            break;
        }
        ++queued;
    }
    TEST_ASSERT_GREATER_THAN_INT (0, queued);
    TEST_ASSERT_FALSE (pipes[0]->check_hwm ());

    auto_hwm_budget_input_t input;
    input.enabled = true;
    input.profile = ZLINK_AUTO_HWM_PROFILE_BALANCED;
    input.configured_core_budget_bytes = 16 * 1024 * kib;
    input.configured_memory_limit_bytes = 64 * 1024 * kib;
    auto_hwm_context_plan_t plan;
    auto_hwm_context_plan_make (input, &plan);
    plan.application_auto_counts[auto_hwm_role_routed] = 1;
    plan.active_directional_queue_count = 1;
    plan.active_send_queue_count = 1;
    plan.total_planned_hwm_bytes = 1024 * kib;
    plan.total_applied_hwm_bytes = UINT64_MAX - 1;

    physical_queue_endpoint_policy_t policies[2];
    policies[0].queue = pipes[0]->out_physical_queue ();
    policies[0].role = auto_hwm_role_routed;
    policies[0].writer = true;
    policies[0].planning_enabled = true;
    policies[1].queue = pipes[0]->in_physical_queue ();
    policies[1].role = auto_hwm_role_routed;
    policies[1].writer = false;
    policies[1].planning_enabled = true;

    //  Adding the new targets overflows total_applied_hwm_bytes, forcing a
    //  fallback to plan_application_queues(). The already-updated targets must
    //  still dispatch their wakes after releasing _sync, because the full pass
    //  sees the updated target as unchanged.
    TEST_ASSERT_FALSE (registry.extend_application_plan (&plan, policies, 2));
    TEST_ASSERT_EQUAL_UINT64 (1024 * kib, pipes[0]->planned_out_hwm ());

    auto_hwm_context_plan_t full_plan;
    auto_hwm_context_plan_make (input, &full_plan);
    const std::vector<physical_queue_endpoint_policy_t> full_policies (policies, policies + 2);
    registry.plan_application_queues (&full_plan, full_policies);

    contract_socket_pair_t::pump_owner (writer_core);
    const int wakes = sink.write_activated_count;
    const bool writable = pipes[0]->check_hwm ();

    pipes[0]->terminate (false);
    pipes[1]->terminate (false);
    while (sink.terminated_count < 2) {
        contract_socket_pair_t::pump_owner (reader_core);
        contract_socket_pair_t::pump_owner (writer_core);
    }
    test_context_socket_close_zero_linger (reader_sock);
    test_context_socket_close_zero_linger (writer_sock);

    TEST_ASSERT_EQUAL_INT (1, wakes);
    TEST_ASSERT_TRUE (writable);
}

int main ()
{
    setup_test_environment ();
    UNITY_BEGIN ();
    RUN_TEST (test_extension_runs_and_matches_full_recalculation_unsaturated);
    RUN_TEST (test_extension_matches_full_recalculation_across_saturation);
    RUN_TEST (test_extension_matches_full_recalculation_with_finite_manual);
    RUN_TEST (test_unlimited_manual_falls_back_to_full_recalculation);
    RUN_TEST (test_mixed_roles_extend_through_attach);
    RUN_TEST (test_extension_adds_role_minimums_when_budget_is_insufficient);
    RUN_TEST (test_extension_refuses_an_overflowed_planned_total);
    RUN_TEST (test_mixed_extension_crosses_stream_saturation_boundary);
    RUN_TEST (test_mixed_extension_leaves_unused_budget_when_all_saturated);
    RUN_TEST (test_mixed_extension_uses_balanced_ingress_maximum);
    RUN_TEST (test_single_role_remainder_reaches_first_new_id);
    RUN_TEST (test_mixed_remainder_reaches_first_new_id_in_reverse_policy_order);
    RUN_TEST (test_unplanned_older_id_extends_at_its_own_rank);
    RUN_TEST (test_weighted_remainder_skips_entry_that_cannot_take_one_byte_per_queue);
    RUN_TEST (test_mixed_attach_with_zero_debounce_converges_immediately);
    RUN_TEST (test_completed_inproc_pair_falls_back_to_full_recalculation);
    RUN_TEST (test_extension_converges_on_the_debounce_without_further_calls);
    RUN_TEST (test_deferred_shrink_does_not_keep_replanning);
    RUN_TEST (test_planning_request_between_attaches_forces_full_recalculation);
    RUN_TEST (test_concurrent_attach_records_one_plan_per_attach);
    RUN_TEST (test_router_pair_target_applied_when_completion_attaches_last);
    RUN_TEST (test_router_pair_target_applied_when_application_attaches_last);
    RUN_TEST (test_dealer_router_target_applied_at_attach);
    RUN_TEST (test_replacement_router_pair_is_planned_once);
    RUN_TEST (test_inproc_router_pair_is_planned_by_connect_and_bind);
    RUN_TEST (test_inproc_manual_hwm_preserved_across_connect_bind_order);
    RUN_TEST (test_inproc_binder_only_conflate_matches_connect_bind_order);
    RUN_TEST (test_router_pair_extends_the_plan_once_in_either_lane_order);
    RUN_TEST (test_router_validated_reentry_records_no_plan);
    RUN_TEST (test_dealer_validated_reentry_records_no_plan);
    RUN_TEST (test_validated_reentry_serves_a_pending_request);
    RUN_TEST (test_connections_attaching_out_of_id_order_extend_the_plan);
    RUN_TEST (test_extension_matches_full_recalculation_with_insufficient_budget);
    RUN_TEST (test_attaches_with_insufficient_budget_do_not_replan_the_context);
    RUN_TEST (test_detach_clears_insufficient_budget_and_restores_the_level);
    RUN_TEST (test_extension_overflow_fallback_still_wakes_blocked_writer);
    return UNITY_END ();
}
