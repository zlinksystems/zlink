/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace zlink::framework::runtime::client_server
{

inline constexpr std::size_t max_precomputed_steps = 4096;
inline constexpr auto max_precompute_time = std::chrono::milliseconds (5);

template <typename Select, typename Apply>
bool precompute_weighted_schedule (const std::vector<std::int64_t> &initial,
                                   std::vector<std::size_t> &schedule,
                                   std::size_t &cycle_start,
                                   Select select,
                                   Apply apply)
{
    auto simulated = initial;
    std::map<std::vector<std::int64_t>, std::size_t> seen;
    schedule.reserve (max_precomputed_steps);
    const auto started = std::chrono::steady_clock::now ();
    for (std::size_t step = 0; step < max_precomputed_steps; ++step) {
        if (std::chrono::steady_clock::now () - started >= max_precompute_time)
            return false;
        const auto [found, inserted] = seen.emplace (simulated, step);
        if (!inserted) {
            cycle_start = found->second;
            return true;
        }
        const auto selected = select (simulated);
        if (!selected)
            return false;
        schedule.push_back (*selected);
        apply (simulated, *selected);
    }
    return false;
}

struct weighted_candidate_t
{
    std::string key;
    std::uint32_t weight = 0;
    // Candidate identity used for the contract-defined deterministic tiebreak.
    // key remains the connection lookup key and may include a generation.
    std::string tie_break_key;

    friend bool operator== (const weighted_candidate_t &, const weighted_candidate_t &) = default;
};

class smooth_weighted_selector_t
{
  public:
    smooth_weighted_selector_t () = default;

    // Only the lane replaces a plan. Carry over credit up to the observed
    // cursor without mutating the plan that callers can still be reading.
    explicit smooth_weighted_selector_t (const smooth_weighted_selector_t &previous) :
        _credits (previous.current_credits ())
    {
    }

    void set_candidates (std::span<const weighted_candidate_t> candidates)
    {
        std::map<std::string, weighted_candidate_t> normalized;
        for (const auto &candidate : candidates) {
            if (candidate.weight == 0)
                continue;
            auto value = candidate;
            if (value.tie_break_key.empty ())
                value.tie_break_key = value.key;
            normalized.insert_or_assign (value.key, std::move (value));
        }
        std::vector<weighted_candidate_t> next;
        next.reserve (normalized.size ());
        for (auto &[_, candidate] : normalized)
            next.push_back (std::move (candidate));
        if (next == _candidates && (!next.empty () || _credits.empty ()))
            return;

        std::int64_t total = 0;
        for (const auto &candidate : next) {
            if (total > std::numeric_limits<std::int64_t>::max () - candidate.weight) {
                throw std::overflow_error ("ClientServer selection weight total exceeds int64");
            }
            total += candidate.weight;
        }

        _credits = current_credits ();
        _candidates = std::move (next);
        _total = total;
        for (auto it = _credits.begin (); it != _credits.end ();) {
            const auto active =
              std::find_if (_candidates.begin (), _candidates.end (),
                            [&] (const auto &candidate) { return candidate.key == it->first; });
            if (active == _candidates.end ())
                it = _credits.erase (it);
            else
                ++it;
        }
        for (auto &[_, credit] : _credits)
            credit = std::clamp (credit, -_total, _total);
        rebuild_precomputed_schedule ();
    }

    std::optional<std::size_t> next_precomputed () const noexcept
    {
        if (_precomputed_schedule.empty ())
            return std::nullopt;
        const auto ticket = _cursor.fetch_add (1, std::memory_order_relaxed);
        return _precomputed_schedule[position (ticket)];
    }

    std::optional<std::size_t> select_owned ()
    {
        if (_candidates.empty ())
            return std::nullopt;
        if (auto index = next_precomputed ())
            return index;

        const weighted_candidate_t *selected = nullptr;
        for (const auto &candidate : _candidates) {
            auto &credit = _credits[candidate.key];
            if (credit > std::numeric_limits<std::int64_t>::max ()
                           - static_cast<std::int64_t> (candidate.weight)) {
                throw std::overflow_error ("ClientServer selection cumulative value is exhausted");
            }
            credit += static_cast<std::int64_t> (candidate.weight);
            if (selected == nullptr || credit > _credits[selected->key]
                || (credit == _credits[selected->key]
                    && candidate.tie_break_key < selected->tie_break_key))
                selected = &candidate;
        }

        _credits[selected->key] -= _total;
        return static_cast<std::size_t> (selected - _candidates.data ());
    }

    std::optional<std::string> select ()
    {
        const auto selected = select_owned ();
        if (!selected)
            return std::nullopt;
        return _candidates[*selected].key;
    }

    std::optional<std::string> select (std::span<const weighted_candidate_t> candidates)
    {
        set_candidates (candidates);
        return select ();
    }

    std::size_t state_size () const noexcept { return _credits.size (); }

    std::int64_t maximum_absolute_credit () const
    {
        std::int64_t maximum = 0;
        for (const auto &[_, credit] : current_credits ())
            maximum = std::max (maximum, credit < 0 ? -credit : credit);
        return maximum;
    }

  private:
    using credit_vector_t = std::vector<std::int64_t>;

    std::optional<std::size_t> select_index (const credit_vector_t &credits) const noexcept
    {
        if (_candidates.empty () || _total == 0)
            return std::nullopt;
        std::optional<std::size_t> selected;
        for (std::size_t index = 0; index < _candidates.size (); ++index) {
            const auto candidate_credit =
              credits[index] + static_cast<std::int64_t> (_candidates[index].weight);
            if (!selected
                || candidate_credit > credits[*selected]
                                        + static_cast<std::int64_t> (_candidates[*selected].weight)
                || (candidate_credit
                      == credits[*selected]
                           + static_cast<std::int64_t> (_candidates[*selected].weight)
                    && _candidates[index].tie_break_key < _candidates[*selected].tie_break_key)) {
                selected = index;
            }
        }
        return selected;
    }

    void apply_selection (credit_vector_t &credits, std::size_t selected) const noexcept
    {
        for (std::size_t index = 0; index < _candidates.size (); ++index)
            credits[index] += static_cast<std::int64_t> (_candidates[index].weight);
        credits[selected] -= _total;
    }

    std::size_t position (std::size_t ticket) const noexcept
    {
        if (ticket < _precomputed_schedule.size ())
            return ticket;
        return _cycle_start
               + (ticket - _cycle_start) % (_precomputed_schedule.size () - _cycle_start);
    }

    std::map<std::string, std::int64_t> current_credits () const
    {
        auto credits = _credits;
        if (_precomputed_schedule.empty ())
            return credits;
        // Full cycles return to the same credit vector. Reconstruct only
        // the residual prefix, and only when the owner needs a new plan.
        const auto steps = position (_cursor.load (std::memory_order_relaxed));
        for (const auto &candidate : _candidates)
            credits[candidate.key] += static_cast<std::int64_t> (steps) * candidate.weight;
        for (std::size_t i = 0; i < steps; ++i)
            credits[_candidates[_precomputed_schedule[i]].key] -= _total;
        return credits;
    }

    void rebuild_precomputed_schedule ()
    {
        _precomputed_schedule.clear ();
        _cursor.store (0, std::memory_order_relaxed);
        _cycle_start = 0;
        if (_candidates.empty ())
            return;
        credit_vector_t initial;
        initial.reserve (_candidates.size ());
        for (const auto &candidate : _candidates)
            initial.push_back (_credits[candidate.key]);
        std::vector<std::size_t> schedule;
        if (precompute_weighted_schedule (
              initial, schedule, _cycle_start,
              [this] (const credit_vector_t &credits) { return select_index (credits); },
              [this] (credit_vector_t &credits, std::size_t selected) {
                  apply_selection (credits, selected);
              })) {
            _precomputed_schedule.assign (schedule.begin (), schedule.end ());
        }
    }

    std::vector<weighted_candidate_t> _candidates;
    std::int64_t _total = 0;
    std::map<std::string, std::int64_t> _credits;
    std::vector<std::size_t> _precomputed_schedule;
    std::size_t _cycle_start = 0;
    mutable std::atomic_size_t _cursor{0};
};

} // namespace zlink::framework::runtime::client_server
