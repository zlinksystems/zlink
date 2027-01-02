/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "runtime/locations/execution_clock.hpp"
#include "runtime/locations/location_repository_values.hpp"
#include "runtime/locations/store_time.hpp"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <vector>

namespace zlink::framework::runtime
{

// One RouteMesh connection of this host. A reconnected peer has another connection ID.
struct peer_connection_t
{
    std::string mesh_name;
    std::vector<std::uint8_t> node_routing_id;
    std::vector<std::uint8_t> connection_id;

    bool operator== (const peer_connection_t &other) const
    {
        return std::tie (mesh_name, node_routing_id, connection_id)
               == std::tie (other.mesh_name, other.node_routing_id, other.connection_id);
    }

    bool operator< (const peer_connection_t &other) const
    {
        return std::tie (mesh_name, node_routing_id, connection_id)
               < std::tie (other.mesh_name, other.node_routing_id, other.connection_id);
    }
};

// Decides whether this host may run its objects (Location runtime §5.1). Nothing else decides it.
//
// It knows no Store, socket, thread or timer: events come in as calls and the decision goes out as
// a value. One mutex guards all state and only calculations run while it is held.
//
// Discarding is not a state but an increase of the term. An object keeps the term it was created
// in, and a different current term means that the object is discarded. One write therefore discards
// every object, and opening again never revives an old one. The term is not the LeaseGeneration:
// rule 3 discards while the lease stays the same.
class execution_right_t
{
    friend struct execution_right_test_access_t;

  public:
    using clock_t = execution_clock_t;

    // Fixed by Location runtime §5.1; none of them is a setting.
    static constexpr std::chrono::seconds unresolved_renewal_window{10};
    static constexpr std::chrono::seconds isolated_discard_delay{15};
    static constexpr std::chrono::seconds stall_confirmation_limit{15};

    // The confirmation number of a probe that no stall asked for.
    static constexpr std::uint64_t no_confirmation = 0;

    struct options_t
    {
        std::chrono::milliseconds renew_interval;
        std::chrono::milliseconds renew_timeout;
        std::chrono::milliseconds isolation_timeout;
        // Rule 3 applies only to a host that can create objects (Object Server).
        bool creates_objects;
    };

    enum class admission_t
    {
        allowed,
        paused,
        discarded
    };

    enum class state_t
    {
        open,
        closed
    };

    struct decision_t
    {
        state_t state;
        std::uint64_t term;
        // The earliest time at which the clock alone can change the decision; max() if it cannot.
        clock_t::time_point valid_until;
        std::chrono::steady_clock::time_point last_opened_at{};

        bool operator== (const decision_t &) const = default;
    };

    // One claim or renewal request.
    struct lease_attempt_t
    {
        std::uint64_t number;
        clock_t::time_point started_at;
    };

    // What rule 4 still needs from the caller.
    struct confirmation_t
    {
        // Goes out with each probe and comes back with its ACK.
        std::uint64_t number;
        // No renewal has started since the stall was noticed.
        bool renewal_needed;
        // The connections that need a probe with a new ID.
        std::vector<peer_connection_t> unanswered;
    };

    // changed runs outside the mutex, on the thread of the event or of the check, after the
    // decision or the confirmation changed. It carries no value: read the current one. It must
    // not throw.
    explicit execution_right_t (options_t options,
                                std::function<void ()> changed = {},
                                std::function<clock_t::time_point ()> now = &clock_t::now,
                                std::function<std::chrono::steady_clock::time_point ()>
                                  request_now = &std::chrono::steady_clock::now);

    execution_right_t (const execution_right_t &) = delete;
    execution_right_t &operator= (const execution_right_t &) = delete;

    // Asked before each new turn of an object created in the given term. Normally it only loads
    // atomics and reads the clock. Once valid_until is reached it judges the rules again first.
    admission_t check (std::uint64_t created_in,
                       std::chrono::steady_clock::time_point *last_opened_at = nullptr);

    // The clock that every time point here refers to.
    clock_t::time_point now () const { return _now (); }

    // The host may learn only after construction whether it can create objects.
    void creates_objects (bool value);

    // The decision now, judged again if valid_until has been reached.
    decision_t decision ();

    // Present while rule 4 keeps the host closed.
    std::optional<confirmation_t> confirmation ();

    // The largest time this host received from the Store itself: the content of its ACKs.
    std::optional<store_time_t> direct_store_time () const;

    // The largest Store time known from the Store or from a peer that uses the same Store. It
    // never goes back; a replaced Store drops it.
    std::optional<std::chrono::system_clock::time_point> confirmed_store_time () const noexcept;

    // This host read or created the Store ID. Another ID than the remembered one means that the
    // Store was replaced.
    void store_identified (const store_id_t &store_id);
    // The Store was replaced, its Store ID is missing, or it went back. Every value read from it
    // is dropped, and answers to attempts started before are ignored.
    void store_replaced ();
    // A response of the Store itself, other than the lease results below.
    void store_answered (const store_time_t &answer);

    // Starts a claim or a renewal. Rule 4 is judged before the new start time replaces the one
    // that shows the stall; that is why reading the time and recording it are one call.
    lease_attempt_t start_lease_attempt ();
    // The Store granted this token. Its host stays closed until the descriptor is published.
    // Returns true when this attempt was accepted and the right now holds the token.
    bool lease_claimed (const lease_attempt_t &attempt,
                        const location_owner_token_t &token,
                        std::chrono::system_clock::time_point expires_at,
                        std::chrono::system_clock::time_point store_now);
    bool lease_renewed (const lease_attempt_t &attempt,
                        const location_owner_token_t &token,
                        std::chrono::system_clock::time_point expires_at,
                        std::chrono::system_clock::time_point store_now);
    // The attempt ended without an answer that settles the lease. An unread Conflict is one of
    // these: a renewal is conditional on the record version, so an earlier renewal of this host
    // can cause it.
    void lease_attempt_unresolved (const lease_attempt_t &attempt);
    // An exact read after the attempt showed that the lease is missing or has another token.
    void lease_attempt_found_other_owner (const lease_attempt_t &attempt,
                                          const location_owner_token_t &token);
    // Any other exact read showed the same. Only the named token is given up.
    void lease_lost (const location_owner_token_t &token);
    // The Store holds the descriptors that record this token.
    void descriptor_published (const location_owner_token_t &token);

    // A complete MeshNode descriptor list was read. present tells whether it names another host
    // that can create objects. Until the first list there may be one.
    void other_object_hosts_listed (bool present);

    void peer_ready (const peer_connection_t &connection);
    void peer_closed (const peer_connection_t &connection);
    // A peer acknowledged a probe. The Store time in it and the acknowledgment are one event, so
    // the host cannot open between them. confirmation is the number kept with the acknowledged
    // probe, or no_confirmation.
    void probe_acknowledged (const peer_connection_t &connection,
                             std::uint64_t confirmation,
                             const std::optional<store_time_t> &news);

  private:
    struct lease_t
    {
        location_owner_token_t token;
        std::chrono::system_clock::time_point expires_at;
        clock_t::time_point renewed_from;
        // The latest attempt without a result that rule 2 lets postpone the expiry.
        std::optional<clock_t::time_point> unresolved_from;
        bool expired = false;
        bool published = false;
    };

    struct isolation_t
    {
        clock_t::time_point closed_at;
        bool discarded = false;
    };

    struct stall_t
    {
        std::uint64_t number;
        clock_t::time_point first_closed_at;
        clock_t::time_point noticed_at;
        std::set<peer_connection_t> unanswered;
        // The first attempt started since the stall was noticed.
        std::optional<std::uint64_t> renewal;
        bool renewal_ended = false;
    };

    template <typename Event> decision_t apply (Event event);
    void judge (clock_t::time_point now);
    void judge_expiry ();
    void judge_isolation (clock_t::time_point now);
    void judge_stall (clock_t::time_point now);
    bool holds_live_lease () const noexcept;
    bool holds (const location_owner_token_t &token) const noexcept;
    // A companion is a ready peer whose connection has given news of the Store this host uses.
    bool is_companion (const std::optional<store_time_t> &news) const noexcept;
    bool alone () const noexcept;
    clock_t::time_point stall_reference () const noexcept;
    decision_t judged () const noexcept;
    void renew (const lease_attempt_t &attempt,
                std::chrono::system_clock::time_point expires_at,
                std::chrono::system_clock::time_point store_now);
    void postpone_expiry (clock_t::time_point attempt_started_at) noexcept;
    void end_attempt (const lease_attempt_t &attempt) noexcept;
    void lose_lease () noexcept;
    void forget_store () noexcept;
    void receive_direct (const store_time_t &answer) noexcept;
    void confirm_store_time (const store_time_t &news) noexcept;

    void publish (const decision_t &decision) noexcept;
    std::optional<decision_t> published () const noexcept;

    options_t _options;
    const std::function<void ()> _changed;
    std::function<clock_t::time_point ()> _now;
    std::function<std::chrono::steady_clock::time_point ()> _request_now;

    mutable std::mutex _mutex;
    std::uint64_t _term = 1;
    std::optional<store_id_t> _store_id;
    std::optional<std::chrono::system_clock::time_point> _direct_store_time;
    std::optional<lease_t> _lease;
    std::uint64_t _attempts = 0;
    // Answers to attempts up to this number no longer count: a newer one settled the lease, or
    // the Store was replaced after they started.
    std::uint64_t _settled_attempt = 0;
    std::optional<clock_t::time_point> _last_attempt_at;
    bool _other_object_hosts = true;
    // The ready connections and the latest news on each of them.
    std::map<peer_connection_t, std::optional<store_time_t>> _peers;
    std::optional<isolation_t> _isolation;
    std::uint64_t _confirmations = no_confirmation;
    std::optional<stall_t> _stall;
    decision_t _decision{state_t::closed, _term, clock_t::time_point::max ()};

    // The published decision. The version is odd while the decision fields are being written, and a
    // reader that saw it change does not use what it read (see published ()).
    std::atomic<std::uint64_t> _version{0};
    std::atomic<std::chrono::steady_clock::rep> _published_last_opened_at{0};
    std::atomic<state_t> _published_state{_decision.state};
    std::atomic<std::uint64_t> _published_term{_decision.term};
    std::atomic<clock_t::rep> _published_valid_until{
      _decision.valid_until.time_since_epoch ().count ()};
    static constexpr auto unknown_store_time =
      std::numeric_limits<std::chrono::system_clock::rep>::min ();
    std::atomic<std::chrono::system_clock::rep> _confirmed_store_time{unknown_store_time};
};

} // namespace zlink::framework::runtime
