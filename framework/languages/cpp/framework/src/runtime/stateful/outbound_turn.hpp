/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once
#include <cstdint>
#include <functional>
#include <memory>
#include <utility>

namespace zlink::framework::runtime::stateful
{
struct stream_outbound_order_state_t;
class outbound_turn_t
{
  public:
    outbound_turn_t () = default;
    outbound_turn_t (std::weak_ptr<stream_outbound_order_state_t> state, std::uint64_t token) :
        _state (std::move (state)), _token (token)
    {
    }
    outbound_turn_t (outbound_turn_t &&other) noexcept :
        _state (std::move (other._state)), _token (std::exchange (other._token, 0))
    {
    }
    outbound_turn_t &operator= (outbound_turn_t &&other) noexcept
    {
        if (this != &other) {
            reset ();
            _state = std::move (other._state);
            _token = std::exchange (other._token, 0);
        }
        return *this;
    }
    outbound_turn_t (const outbound_turn_t &) = delete;
    ~outbound_turn_t () { reset (); }
    explicit operator bool () const noexcept { return _token != 0; }
    void reset () noexcept;

  private:
    std::weak_ptr<stream_outbound_order_state_t> _state;
    std::uint64_t _token = 0;
};

using deferred_reply_t = std::function<std::function<void ()> (
  std::weak_ptr<stream_outbound_order_state_t>, std::uint64_t)>;

} // namespace zlink::framework::runtime::stateful
