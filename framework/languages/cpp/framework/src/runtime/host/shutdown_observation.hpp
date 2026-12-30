/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>

namespace zlink::framework::detail
{

// The deadline clock must never run a collector or wait for an application lane.
class shutdown_observation_t
{
  public:
    template <typename Sample, typename Wait> static void observe (Sample sample, Wait wait)
    {
        do {
            sample ();
        } while (wait (std::chrono::seconds (30)));
    }

    shutdown_observation_t (std::stop_token deadline, std::function<void ()> sample)
    {
        _deadline.emplace (deadline, [this, sample = std::move (sample)] {
            try {
                _worker = std::jthread ([sample] (std::stop_token stop) {
                    std::condition_variable_any wake;
                    std::mutex mutex;
                    observe (
                      [&] {
                          try {
                              sample ();
                          }
                          catch (...) {
                              // A diagnostic failure cannot change the shutdown result.
                          }
                      },
                      [&] (auto interval) {
                          std::unique_lock lock (mutex);
                          wake.wait_for (lock, stop, interval, [] { return false; });
                          return !stop.stop_requested ();
                      });
                });
            }
            catch (...) {
                // Shutdown also has to work when thread creation is unavailable.
            }
        });
    }

    void stop ()
    {
        _deadline.reset ();
        _worker = {};
    }

  private:
    std::jthread _worker;
    std::optional<std::stop_callback<std::function<void ()>>> _deadline;
};

} // namespace zlink::framework::detail
