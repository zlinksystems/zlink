/* SPDX-License-Identifier: Elastic-2.0 */

#include <zlink/framework.hpp>

#include <future>
#include <memory>

namespace fw = zlink::framework;

namespace
{

class started_service_t final : public fw::hosted_service_t
{
  public:
    explicit started_service_t (std::promise<void> &started) : _started (started) {}

    fw::task_t<void> start (fw::service_provider_t &) override
    {
        _started.set_value ();
        co_return;
    }

    void stop () noexcept override {}

  private:
    std::promise<void> &_started;
};

} // namespace

std::unique_ptr<fw::hosted_service_t> make_started_service (std::promise<void> &started)
{
    return std::make_unique<started_service_t> (started);
}
