/* SPDX-License-Identifier: MPL-2.0 */

#include "utils/precompiled.hpp"

#include "core/auto_hwm_policy.hpp"
#include "zlink.h"

#include <algorithm>

namespace
{
const uint64_t kib = 1024ull;
const uint64_t mib = 1024ull * kib;

struct profile_budget_t
{
    uint32_t percent;
    //  Absolute ceiling of the context budget. The percent share of resolved
    //  memory is only ever spent up to this cap, so a large host does not turn
    //  a small deployment into a multi-gigabyte queue reservation.
    uint64_t fixed_cap;
    uint64_t data_minimum;
    uint64_t data_maximum;
    uint64_t stream_minimum;
    uint64_t stream_maximum;
};

zlink_auto_hwm_profile_t normalize_profile (zlink_auto_hwm_profile_t profile_)
{
    switch (profile_) {
        case ZLINK_AUTO_HWM_PROFILE_COMPACT:
        case ZLINK_AUTO_HWM_PROFILE_LOW_LATENCY:
        case ZLINK_AUTO_HWM_PROFILE_BALANCED:
        case ZLINK_AUTO_HWM_PROFILE_THROUGHPUT:
            return profile_;
        default:
            return ZLINK_AUTO_HWM_PROFILE_BALANCED;
    }
}

profile_budget_t profile_budget (zlink_auto_hwm_profile_t profile_)
{
    switch (normalize_profile (profile_)) {
        case ZLINK_AUTO_HWM_PROFILE_COMPACT:
            return profile_budget_t{2,        64 * mib, 32 * kib,
                                    512 * kib, 8 * kib, 32 * kib};
        case ZLINK_AUTO_HWM_PROFILE_LOW_LATENCY:
            return profile_budget_t{3,      256 * mib, 32 * kib,
                                    2 * mib, 16 * kib, 64 * kib};
        case ZLINK_AUTO_HWM_PROFILE_THROUGHPUT:
            return profile_budget_t{8,       1024 * mib, 128 * kib,
                                    8 * mib, 256 * kib,  512 * kib};
        case ZLINK_AUTO_HWM_PROFILE_BALANCED:
        default:
            return profile_budget_t{5,      512 * mib, 64 * kib,
                                    1 * mib, 64 * kib, 128 * kib};
    }
}

bool stream_role (zlink::auto_hwm_role_t role_)
{
    return role_ == zlink::auto_hwm_role_stream;
}

uint64_t saturating_add (uint64_t left_, uint64_t right_, bool *overflow_)
{
    if (UINT64_MAX - left_ < right_) {
        if (overflow_)
            *overflow_ = true;
        return UINT64_MAX;
    }
    return left_ + right_;
}

uint64_t saturating_multiply (uint64_t left_, uint64_t right_, bool *overflow_)
{
    if (left_ != 0 && right_ > UINT64_MAX / left_) {
        if (overflow_)
            *overflow_ = true;
        return UINT64_MAX;
    }
    return left_ * right_;
}

uint64_t apply_profile_percent (uint64_t memory_bytes_, uint32_t percent_)
{
    return (memory_bytes_ / 100u) * percent_
           + ((memory_bytes_ % 100u) * percent_) / 100u;
}

//  Budget = min (percent share of resolved memory, effective cap), where the
//  effective cap is the profile's fixed cap raised to the floor every active
//  directional queue needs to reach its role minimum. Without the queue-count
//  term a large deployment would be pushed under its own minima by the fixed
//  cap; without the fixed cap a large host would reserve gigabytes for a
//  handful of queues.
uint64_t profile_effective_budget (zlink_auto_hwm_profile_t profile_,
                                   uint64_t resolved_memory_bytes_,
                                   uint64_t queue_count_)
{
    const profile_budget_t budget = profile_budget (profile_);
    bool overflow = false;
    const uint64_t queue_floor =
      saturating_multiply (queue_count_, budget.data_minimum, &overflow);
    const uint64_t effective_cap = std::max (budget.fixed_cap, queue_floor);
    const uint64_t percent_share =
      apply_profile_percent (resolved_memory_bytes_, budget.percent);
    return std::min (percent_share, effective_cap);
}

uint64_t resolved_memory_limit (const zlink::auto_hwm_budget_input_t &input_)
{
    if (input_.configured_memory_limit_bytes > 0)
        return input_.configured_memory_limit_bytes;

    if (input_.detected_hard_limit_bytes > 0)
        return input_.detected_hard_limit_bytes;
    return input_.detected_physical_memory_bytes;
}

}

zlink::auto_hwm_budget_input_t::auto_hwm_budget_input_t () :
    enabled (false),
    profile (ZLINK_AUTO_HWM_PROFILE_BALANCED),
    configured_memory_limit_bytes (0),
    configured_core_budget_bytes (0),
    detected_hard_limit_bytes (0),
    detected_physical_memory_bytes (0)
{
}

zlink::auto_hwm_context_plan_t::auto_hwm_context_plan_t () :
    enabled (false),
    profile (ZLINK_AUTO_HWM_PROFILE_BALANCED),
    configured_memory_limit_bytes (0),
    resolved_memory_limit_bytes (0),
    configured_core_budget_bytes (0),
    effective_core_budget_bytes (0),
    total_planned_hwm_bytes (0),
    total_applied_hwm_bytes (0),
    manual_reserved_hwm_bytes (0),
    active_directional_queue_count (0),
    active_send_queue_count (0),
    active_receive_queue_count (0),
    unlimited_manual_queue_count (0),
    application_auto_counts (),
    max_planned_queue_id (0),
    budget_insufficient (false),
    aggregate_hwm_valid (true),
    aggregate_overflow (false)
{
}

zlink::auto_hwm_socket_plan_t::auto_hwm_socket_plan_t () :
    role (auto_hwm_role_none),
    policy_class (auto_hwm_policy_none),
    planning_enabled (false),
    send_queue_count (0),
    receive_queue_count (0),
    minimum_hwm_bytes (0),
    maximum_hwm_bytes (0),
    pending_bytes (0),
    manual_sndhwm (false),
    manual_rcvhwm (false),
    sndhwm (0),
    rcvhwm (0)
{
}

bool zlink::auto_hwm_valid_profile (int profile_)
{
    return profile_ == ZLINK_AUTO_HWM_PROFILE_COMPACT
           || profile_ == ZLINK_AUTO_HWM_PROFILE_LOW_LATENCY
           || profile_ == ZLINK_AUTO_HWM_PROFILE_BALANCED
           || profile_ == ZLINK_AUTO_HWM_PROFILE_THROUGHPUT;
}

uint64_t zlink::auto_hwm_profile_minimum_bytes (zlink_auto_hwm_profile_t profile_,
                                                auto_hwm_role_t role_)
{
    if (role_ == auto_hwm_role_none)
        return 0;
    const profile_budget_t budget = profile_budget (profile_);
    return stream_role (role_) ? budget.stream_minimum : budget.data_minimum;
}

uint64_t zlink::auto_hwm_profile_maximum_bytes (zlink_auto_hwm_profile_t profile_,
                                                auto_hwm_role_t role_)
{
    if (role_ == auto_hwm_role_none)
        return 0;
    const profile_budget_t budget = profile_budget (profile_);
    if (normalize_profile (profile_) == ZLINK_AUTO_HWM_PROFILE_BALANCED
        && role_ == auto_hwm_role_recv_ingress)
        return 2 * mib;
    return stream_role (role_) ? budget.stream_maximum : budget.data_maximum;
}

uint64_t zlink::auto_hwm_profile_percent (zlink_auto_hwm_profile_t profile_)
{
    return profile_budget (profile_).percent;
}

uint64_t zlink::auto_hwm_profile_fixed_cap_bytes (
  zlink_auto_hwm_profile_t profile_)
{
    return profile_budget (profile_).fixed_cap;
}

uint64_t zlink::auto_hwm_effective_budget_bytes (
  zlink_auto_hwm_profile_t profile_, uint64_t resolved_memory_bytes_,
  uint64_t active_directional_queue_count_)
{
    return profile_effective_budget (profile_, resolved_memory_bytes_,
                                     active_directional_queue_count_);
}

zlink::auto_hwm_role_t zlink::auto_hwm_default_role_for_socket_type (int socket_type_)
{
    switch (socket_type_) {
        case ZLINK_CORE_SOCKET_PAIR:
        case ZLINK_CORE_SOCKET_DEALER:
            return auto_hwm_role_peer_queue;
        case ZLINK_CORE_SOCKET_ROUTER:
            return auto_hwm_role_routed;
        case ZLINK_CORE_SOCKET_STREAM:
            return auto_hwm_role_stream;
        case ZLINK_CORE_SOCKET_PUB:
        case ZLINK_CORE_SOCKET_XPUB:
            return auto_hwm_role_fanout;
        case ZLINK_CORE_SOCKET_SUB:
        case ZLINK_CORE_SOCKET_XSUB:
            return auto_hwm_role_recv_ingress;
        default:
            return auto_hwm_role_none;
    }
}

zlink::auto_hwm_policy_class_t zlink::auto_hwm_policy_class_for_role (
  auto_hwm_role_t role_, int socket_type_)
{
    switch (role_) {
        case auto_hwm_role_control:
            return auto_hwm_policy_control;
        case auto_hwm_role_routed:
            return auto_hwm_policy_routed;
        case auto_hwm_role_fanout:
            return auto_hwm_policy_fanout;
        case auto_hwm_role_connection_data:
            return auto_hwm_policy_connection_data;
        case auto_hwm_role_recv_ingress:
            return auto_hwm_policy_recv_ingress;
        case auto_hwm_role_peer_queue:
            return auto_hwm_policy_peer_queue;
        case auto_hwm_role_stream:
            return auto_hwm_policy_stream;
        case auto_hwm_role_none:
        default:
            break;
    }

    const auto_hwm_role_t default_role =
      auto_hwm_default_role_for_socket_type (socket_type_);
    if (default_role == auto_hwm_role_none)
        return auto_hwm_policy_none;
    return auto_hwm_policy_class_for_role (default_role, 0);
}

void zlink::auto_hwm_context_plan_make (const auto_hwm_budget_input_t &input_,
                                        auto_hwm_context_plan_t *out_)
{
    if (!out_)
        return;

    *out_ = auto_hwm_context_plan_t ();
    out_->enabled = input_.enabled;
    out_->profile = normalize_profile (input_.profile);
    out_->configured_memory_limit_bytes = input_.configured_memory_limit_bytes;
    out_->configured_core_budget_bytes = input_.configured_core_budget_bytes;
    out_->resolved_memory_limit_bytes = resolved_memory_limit (input_);
    //  The active directional queue count is only known once the physical
    //  queue registry has resolved every plannable direction, which happens in
    //  auto_hwm_context_finalize(). Seed the budget here with the queue-count
    //  term at zero (= the profile's fixed cap) so a plan that is never
    //  finalized still carries a sane value, and let finalize() recompute it
    //  with the real count.
    out_->effective_core_budget_bytes =
      input_.configured_core_budget_bytes > 0
        ? input_.configured_core_budget_bytes
        : profile_effective_budget (out_->profile,
                                    out_->resolved_memory_limit_bytes, 0);
}

void zlink::auto_hwm_socket_plan_prepare (auto_hwm_role_t role_,
                                          uint64_t send_queue_count_,
                                          uint64_t receive_queue_count_,
                                          bool manual_sndhwm_,
                                          uint64_t sndhwm_,
                                          bool manual_rcvhwm_,
                                          uint64_t rcvhwm_,
                                          bool planning_enabled_,
                                          auto_hwm_socket_plan_t *out_)
{
    if (!out_)
        return;

    *out_ = auto_hwm_socket_plan_t ();
    out_->role = role_;
    out_->policy_class = auto_hwm_policy_class_for_role (role_, 0);
    out_->planning_enabled = planning_enabled_ && role_ != auto_hwm_role_none;
    out_->send_queue_count = send_queue_count_;
    out_->receive_queue_count = receive_queue_count_;
    out_->manual_sndhwm = manual_sndhwm_;
    out_->manual_rcvhwm = manual_rcvhwm_;
    out_->sndhwm = sndhwm_;
    out_->rcvhwm = rcvhwm_;
}

zlink::auto_hwm_distribution_t zlink::auto_hwm_distribute (
  auto_hwm_context_plan_t *context_)
{
    auto_hwm_context_plan_t &context = *context_;
    auto_hwm_distribution_t distribution = {};
    std::array<uint64_t, auto_hwm_role_count> headroom = {};

    context.effective_core_budget_bytes =
      context.configured_core_budget_bytes > 0
        ? context.configured_core_budget_bytes
        : profile_effective_budget (context.profile, context.resolved_memory_limit_bytes,
                                    context.active_directional_queue_count);

    context.total_planned_hwm_bytes = context.manual_reserved_hwm_bytes;
    for (size_t i = 0; i != context.application_auto_counts.size (); ++i) {
        if (context.application_auto_counts[i] == 0)
            continue;
        const auto_hwm_role_t role = static_cast<auto_hwm_role_t> (i);
        distribution.base_hwm[i] = auto_hwm_profile_minimum_bytes (context.profile, role);
        distribution.maximum_hwm[i] = auto_hwm_profile_maximum_bytes (context.profile, role);
        headroom[i] = distribution.maximum_hwm[i] - distribution.base_hwm[i];
        context.total_planned_hwm_bytes = saturating_add (
          context.total_planned_hwm_bytes,
          saturating_multiply (distribution.base_hwm[i], context.application_auto_counts[i],
                               &context.aggregate_overflow),
          &context.aggregate_overflow);
    }
    context.budget_insufficient =
      context.aggregate_overflow
      || context.total_planned_hwm_bytes > context.effective_core_budget_bytes;
    if (context.budget_insufficient || !context.enabled)
        return distribution;

    uint64_t remaining = context.effective_core_budget_bytes - context.total_planned_hwm_bytes;
    uint64_t increase = 0;
    while (remaining > 0) {
        uint64_t unsaturated = 0;
        uint64_t next_boundary = UINT64_MAX;
        for (size_t i = 0; i != headroom.size (); ++i) {
            if (headroom[i] > increase) {
                unsaturated += context.application_auto_counts[i];
                next_boundary = std::min (next_boundary, headroom[i]);
            }
        }
        if (unsaturated == 0)
            break;

        //  Each round either reaches a role's cap or exhausts the affordable
        //  whole-byte increases. The division bounds the multiplication.
        const uint64_t share = remaining / unsaturated;
        const uint64_t step = std::min (share, next_boundary - increase);
        increase += step;
        remaining -= step * unsaturated;
        if (increase < next_boundary) {
            distribution.remainder = remaining;
            break;
        }
    }

    for (size_t i = 0; i != headroom.size (); ++i)
        distribution.base_hwm[i] += std::min (increase, headroom[i]);
    context.total_planned_hwm_bytes = context.effective_core_budget_bytes - remaining;
    return distribution;
}

void zlink::auto_hwm_take_remainder (uint64_t maximum_, uint64_t count_,
                                    uint64_t *target_, uint64_t *remaining_)
{
    if (count_ == 0 || *target_ >= maximum_ || count_ > *remaining_)
        return;
    ++*target_;
    *remaining_ -= count_;
}

void zlink::auto_hwm_context_finalize (auto_hwm_context_plan_t *context_,
                                       auto_hwm_socket_plan_t *plans_,
                                       size_t plan_count_)
{
    if (!context_ || (!plans_ && plan_count_ != 0))
        return;

    context_->total_planned_hwm_bytes = 0;
    context_->total_applied_hwm_bytes = 0;
    context_->manual_reserved_hwm_bytes = 0;
    context_->active_directional_queue_count = 0;
    context_->active_send_queue_count = 0;
    context_->active_receive_queue_count = 0;
    context_->unlimited_manual_queue_count = 0;
    context_->application_auto_counts.fill (0);
    context_->max_planned_queue_id = 0;
    context_->budget_insufficient = false;
    context_->aggregate_hwm_valid = true;
    context_->aggregate_overflow = false;

    for (size_t i = 0; i != plan_count_; ++i) {
        auto_hwm_socket_plan_t &plan = plans_[i];
        plan.minimum_hwm_bytes =
          auto_hwm_profile_minimum_bytes (context_->profile, plan.role);
        plan.maximum_hwm_bytes =
          auto_hwm_profile_maximum_bytes (context_->profile, plan.role);

        if (!plan.planning_enabled)
            continue;

        context_->active_send_queue_count = saturating_add (
          context_->active_send_queue_count, plan.send_queue_count,
          &context_->aggregate_overflow);
        context_->active_receive_queue_count = saturating_add (
          context_->active_receive_queue_count, plan.receive_queue_count,
          &context_->aggregate_overflow);
        context_->active_directional_queue_count = saturating_add (
          context_->active_directional_queue_count,
          saturating_add (plan.send_queue_count, plan.receive_queue_count,
                          &context_->aggregate_overflow),
          &context_->aggregate_overflow);

        if (!plan.manual_sndhwm) {
            plan.sndhwm = plan.minimum_hwm_bytes;
            uint64_t &count = context_->application_auto_counts[plan.role];
            count = saturating_add (count, plan.send_queue_count,
                                    &context_->aggregate_overflow);
        } else if (plan.send_queue_count > 0) {
            const uint64_t reservation =
              plan.sndhwm == 0 ? plan.maximum_hwm_bytes : plan.sndhwm;
            context_->manual_reserved_hwm_bytes = saturating_add (
              context_->manual_reserved_hwm_bytes,
              saturating_multiply (reservation, plan.send_queue_count,
                                   &context_->aggregate_overflow),
              &context_->aggregate_overflow);
            if (plan.sndhwm == 0) {
                context_->aggregate_hwm_valid = false;
                context_->unlimited_manual_queue_count = saturating_add (
                  context_->unlimited_manual_queue_count, plan.send_queue_count,
                  &context_->aggregate_overflow);
            }
        }

        if (!plan.manual_rcvhwm) {
            plan.rcvhwm = plan.minimum_hwm_bytes;
            uint64_t &count = context_->application_auto_counts[plan.role];
            count = saturating_add (count, plan.receive_queue_count,
                                    &context_->aggregate_overflow);
        } else if (plan.receive_queue_count > 0) {
            const uint64_t reservation =
              plan.rcvhwm == 0 ? plan.maximum_hwm_bytes : plan.rcvhwm;
            context_->manual_reserved_hwm_bytes = saturating_add (
              context_->manual_reserved_hwm_bytes,
              saturating_multiply (reservation, plan.receive_queue_count,
                                   &context_->aggregate_overflow),
              &context_->aggregate_overflow);
            if (plan.rcvhwm == 0) {
                context_->aggregate_hwm_valid = false;
                context_->unlimited_manual_queue_count = saturating_add (
                  context_->unlimited_manual_queue_count, plan.receive_queue_count,
                  &context_->aggregate_overflow);
            }
        }
    }

    const auto_hwm_distribution_t distribution = auto_hwm_distribute (context_);
    if (!context_->budget_insufficient && context_->enabled) {
        for (size_t i = 0; i != plan_count_; ++i) {
            auto_hwm_socket_plan_t &plan = plans_[i];
            if (!plan.planning_enabled)
                continue;
            if (!plan.manual_sndhwm && plan.send_queue_count > 0)
                plan.sndhwm = distribution.base_hwm[plan.role];
            if (!plan.manual_rcvhwm && plan.receive_queue_count > 0)
                plan.rcvhwm = distribution.base_hwm[plan.role];
        }

        //  Full planning accepts weighted entries. Repeat the stable pass if
        //  a lighter entry can still use bytes skipped by a heavier entry.
        uint64_t remaining = distribution.remainder;
        while (remaining > 0) {
            const uint64_t before = remaining;
            for (size_t i = 0; i != plan_count_ && remaining > 0; ++i) {
                auto_hwm_socket_plan_t &plan = plans_[i];
                if (!plan.planning_enabled)
                    continue;
                if (!plan.manual_sndhwm)
                    auto_hwm_take_remainder (plan.maximum_hwm_bytes, plan.send_queue_count,
                                             &plan.sndhwm, &remaining);
                if (!plan.manual_rcvhwm)
                    auto_hwm_take_remainder (plan.maximum_hwm_bytes, plan.receive_queue_count,
                                             &plan.rcvhwm, &remaining);
            }
            if (before == remaining)
                break;
        }
        context_->total_planned_hwm_bytes += distribution.remainder - remaining;
    }
    context_->total_applied_hwm_bytes = context_->total_planned_hwm_bytes;
}
