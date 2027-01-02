/* SPDX-License-Identifier: Elastic-2.0 */

#include "runtime/mesh/service_mailbox.hpp"
#include "runtime/mesh/receive_path_probe.hpp"
#include "runtime/messaging/request_deadline.hpp"
#include "runtime/protocol/service_record_codec.hpp"
#include "service_wire_validator.generated.hpp"
#include "runtime/protocol/instance_spot_service_record.hpp"
#include "runtime/streams/stream_runtime.hpp"

#include "runtime/dispatch/dispatch_limits.hpp"
#include "runtime/spots/activation_admission.hpp"

#include <algorithm>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <utility>

namespace zlink::framework::runtime::mesh
{
namespace
{
bool has_original (const service_mailbox_record_t &record) noexcept
{
    return record.has_received_parts () || record.application;
}

zlink::message_t *bound_session_body_part (service_mailbox_record_t &record)
{
    const auto body = record.body_parts ();
    return body.size () == 1 ? &body.front () : nullptr;
}
} // namespace

bool service_mailbox_record_t::decode_bound_session_push (const service::v1::BoundSessionSend &send,
                                                          bool capture_flow)
{
    const auto *part = bound_session_body_part (*this);
    if (!part)
        return false;
    const auto wire = protocol::message_bytes (*part);
    const auto &descriptor = send.payload_descriptor ();
    const auto frame = protocol::decode_application_frame (descriptor.packet_name (),
                                                           descriptor.content_type (), wire);
    if (!frame)
        return false;
    try {
        auto [header, payload] = detail::stream_runtime_t::decode_frame_view (*frame, capture_flow);
        using detail::stream_header_flags_t;
        if (send.has_channel ()
            && (header.flags () & stream_header_flags_t::payload_compressed)
                 != stream_header_flags_t::none)
            return false;
        application.emplace_bound_session_push (
          {std::move (header), static_cast<std::size_t> (payload.data () - wire.data ()),
           payload.size ()});
        return true;
    }
    catch (const framework_exception_t &error) {
        if (error.kind () != framework_error_kind_t::protocol_error)
            throw;
        return false;
    }
}

std::pair<detail::stream_header_t, zlink::message_t>
service_mailbox_record_t::take_bound_session_frame ()
{
    auto &push = *application.bound_session_push ();
    if (push.payload_size == 0)
        return {std::move (push.header), zlink::message_t{}};

    auto owner = std::make_unique<zlink::message_t> (std::move (*bound_session_body_part (*this)));
    auto payload = zlink::advanced::external_message_t::from (
      owner->bytes ().subspan (push.payload_offset, push.payload_size),
      [] (void *, void *hint) { delete static_cast<zlink::message_t *> (hint); }, owner.get ());
    if (!payload.valid ())
        throw std::bad_alloc ();
    owner.release ();
    return {std::move (push.header), std::move (payload)};
}

service_application_route_t
service_application_route_t::read (const service::v1::ServiceRecord &record)
{
    if (record.has_actor_send () || record.has_actor_request ()) {
        const auto &payload = record.has_actor_send ()
                                ? record.actor_send ().payload_descriptor ()
                                : record.actor_request ().payload_descriptor ();
        auto header = protocol::read_route_mesh_actor (record);
        const auto received_deadline =
          record.has_actor_request ()
              && payload.packet_name () != protocol::session_disconnected_packet_name
            ? messaging::capture_wire_request_deadline (header.deadline_unix_ms)
            : std::nullopt;
        return {std::move (header), payload.packet_name (), payload.content_type (),
                received_deadline};
    }
    const auto &payload = record.has_spot_send () ? record.spot_send ().payload_descriptor ()
                                                  : record.spot_request ().payload_descriptor ();
    return {protocol::read_route_mesh_spot (record), payload.packet_name (),
            payload.content_type ()};
}

const protocol::service_wire_header_t &service_mailbox_record_t::service_header () const
{
    if (!_service_header) {
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
        if (receive_path_probe)
            ++receive_path_probe->classifications;
#endif
        if (parts ().empty ())
            throw protocol::service_wire_error_t ("mailbox record is missing its head");
        const auto bytes = protocol::message_bytes (parts ().front ());
        auto parsed = std::make_shared<protocol::service_control_record_t> ();
        if (!protocol::parse_service_record_head (bytes, parsed->record))
            throw protocol::service_wire_error_t ("mailbox record has an invalid ServiceRecord");
        protocol::validate_service_record (
          parsed->record, parts ().size () > 1 ? std::optional{parts ()[1].size ()} : std::nullopt);
        if (parsed->record.has_instance_spot () || parsed->record.has_instance_spot_follow ())
            instance_spot = std::make_unique<protocol::instance_spot_service_record_t> (
              protocol::read_instance_spot_service_record (parsed->record));
        if (parsed->record.has_actor_send () || parsed->record.has_actor_request ()
            || parsed->record.has_spot_send () || parsed->record.has_spot_request ())
            application_route = std::make_shared<const service_application_route_t> (
              service_application_route_t::read (parsed->record));
        classify ({parsed->record.command_case (), 0});
        service_control = std::move (parsed);
    }
    return *_service_header;
}

void service_mailbox_record_t::classify (protocol::service_wire_header_t header) const
{
    switch (header.kind) {
        case protocol::service_command_t::kNodeSend:
            _application_kind = host::record_kind_t::node_send;
            break;
        case protocol::service_command_t::kNodeRequest:
            _application_kind = host::record_kind_t::node_request;
            break;
        case protocol::service_command_t::kChannelSend:
            _application_kind = host::record_kind_t::channel_send;
            break;
        case protocol::service_command_t::kChannelRequest:
            _application_kind = host::record_kind_t::channel_request;
            break;
        case protocol::service_command_t::kSpotSend:
            _application_kind = host::record_kind_t::spot_send;
            break;
        case protocol::service_command_t::kSpotRequest:
            _application_kind = host::record_kind_t::spot_request;
            break;
        case protocol::service_command_t::kActorSend:
            _application_kind = host::record_kind_t::actor_send;
            break;
        case protocol::service_command_t::kActorRequest:
            _application_kind = host::record_kind_t::actor_request;
            break;
        default:
            break;
    }
    _service_header = header;
}

std::optional<host::record_kind_t> service_mailbox_record_t::application_kind () const
{
    (void) service_header ();
    return _application_kind;
}

service_mailbox_reply_target_t::service_mailbox_reply_target_t (
  const service_mailbox_record_t &record) :
    source_routing_id (record.source_routing_id),
    correlation (record.correlation),
    request_command (record.classified_command ()),
    _routing_id (record.routing_id ()),
    _token (record.reply_token ()),
    _route_generation (record.route_generation ())
{
}

std::shared_ptr<const service_mailbox_reply_target_t>
service_mailbox_record_t::reply_source () const
{
    return std::make_shared<service_mailbox_reply_target_t> (*this);
}

bool service_mailbox_settlement_t::operator() () const
{
    return _claim && service_mailbox_t::settle (*this);
}

void service_mailbox_t::start_source_lookup (const request_source_lookup_t &lookup) const
{
    request_source_lookup_state_t::start_t start;
    {
        std::lock_guard lock (_state->mutex);
        start = std::exchange (lookup->start, {});
    }
    if (start)
        start (lookup);
}


std::string service_mailbox_t::application_owner (host::owner_kind_t kind, std::string_view id)
{
    switch (kind) {
        case host::owner_kind_t::node:
            return "node";
        case host::owner_kind_t::channel:
            return "channel:" + std::string (id);
        case host::owner_kind_t::spot:
            return std::string (detail::activation_admission_t::spot_key_prefix) + std::string (id);
        case host::owner_kind_t::actor:
            return std::string (detail::activation_admission_t::actor_key_prefix)
                   + std::string (id);
    }
    throw std::invalid_argument ("unknown application owner kind");
}

service_mailbox_t::service_mailbox_t (std::string channel_owner)
{
    _state->application.owners.try_emplace (std::move (channel_owner), host::owner_kind_t::channel);
}

std::optional<host::owner_kind_t> service_mailbox_t::application_owner_kind (std::string_view owner)
{
    if (owner == "node")
        return host::owner_kind_t::node;
    if (owner.starts_with ("channel:"))
        return host::owner_kind_t::channel;
    if (owner.starts_with (detail::activation_admission_t::actor_key_prefix))
        return host::owner_kind_t::actor;
    if (owner.starts_with (detail::activation_admission_t::spot_key_prefix))
        return host::owner_kind_t::spot;
    return std::nullopt;
}

bool service_mailbox_t::eligible (const owner_queue_t &queue)
{
    return queue.unclaimed != queue.records.end ()
           && (queue.independent () || queue.records.begin () == queue.unclaimed);
}

bool service_mailbox_t::refresh_ready_locked (state_t &state,
                                              domain_t &domain,
                                              const std::string &owner,
                                              ready_step_t step)
{
    const auto found = domain.owners.find (owner);
    if (found == domain.owners.end ())
        return false;
    auto &queue = found->second;
    if (step == ready_step_t::begin) {
        if (queue.phase != owner_phase_t::ready)
            return false;
        domain.ready.remove (owner);
        queue.phase = owner_phase_t::draining;
        return true;
    }
    if (step == ready_step_t::queued_claim || step == ready_step_t::direct_claim) {
        if (queue.phase != owner_phase_t::draining
            && (step == ready_step_t::queued_claim || &domain != &state.application
                || !state.application_ready)) {
            domain.ready.remove (owner);
            queue.phase = owner_phase_t::idle;
        }
        return true;
    }
    if (step == ready_step_t::end) {
        // An independent drain owns only its take; its end cannot revoke a successor.
        if (queue.independent () || queue.phase != owner_phase_t::draining)
            return false;
        queue.phase = owner_phase_t::idle;
    }
    if (!queue.independent () && queue.phase == owner_phase_t::draining)
        return false;
    const auto next = eligible (queue)         ? owner_phase_t::ready
                      : queue.records.empty () ? owner_phase_t::idle
                                               : owner_phase_t::retained;
    if (queue.phase == owner_phase_t::ready && next != owner_phase_t::ready)
        domain.ready.remove (owner);
    if (queue.phase != owner_phase_t::ready && next == owner_phase_t::ready)
        domain.ready.push_back (owner);
    queue.phase = next;
    // Explicit raw Channel registrations survive an empty queue. Canonical Mesh
    // owners can be reconstructed by this same registration owner on their next enqueue.
    if (queue.records.empty () && (!queue.kind || queue.kind == application_owner_kind (owner)))
        domain.owners.erase (found);
    return next == owner_phase_t::ready;
}

service_mailbox_t::domain_t &service_mailbox_t::domain (service_mailbox_domain_t value)
{
    return value == service_mailbox_domain_t::application ? _state->application
                                                          : _state->infrastructure;
}

const service_mailbox_t::domain_t &service_mailbox_t::domain (service_mailbox_domain_t value) const
{
    return value == service_mailbox_domain_t::application ? _state->application
                                                          : _state->infrastructure;
}

bool service_mailbox_t::try_enqueue (service_mailbox_record_t &&record,
                                     const std::function<void ()> &admitted)
{
    const std::string owner = record.owner;
    return try_enqueue_for_owner (owner, std::move (record), admitted);
}

bool service_mailbox_t::try_enqueue (std::unique_ptr<service_mailbox_record_node_t> &node,
                                     const std::function<void ()> &admitted)
{
    if (!node) {
        throw std::invalid_argument (
          "service mailbox record requires an owner and retained payload");
    }
    const std::string owner = node->value.owner;
    return try_enqueue_for_owner (owner, node, admitted);
}

void service_mailbox_t::prepare_enqueue_record_locked (
  service_mailbox_record_t &record,
  std::optional<std::chrono::system_clock::time_point> &cached_app_now) const
{
    if (std::holds_alternative<std::monostate> (record.received_at)) {
        if (record.domain == service_mailbox_domain_t::infrastructure) {
            record.received_at = std::chrono::steady_clock::now ();
        } else {
            if (!cached_app_now)
                cached_app_now = _utc_clock ();
            record.received_at = *cached_app_now;
        }
    }
    if (record.domain == service_mailbox_domain_t::application && _state->application_prepare)
        _state->application_prepare (record);
}

service_mailbox_t::application_ready_batch_t
service_mailbox_t::commit_enqueued_locked (domain_t &target,
                                           owner_queue_t &queue,
                                           const std::string &owner,
                                           records_t::iterator inserted,
                                           std::size_t count,
                                           std::size_t bytes)
{
    if (queue.unclaimed == queue.records.end ())
        queue.unclaimed = inserted;
    target.messages += count;
    target.bytes += bytes;
    refresh_ready_locked (*_state, target, owner);
    return &target == &_state->application ? take_application_ready_locked (*_state)
                                           : application_ready_batch_t{};
}

bool service_mailbox_t::try_enqueue_for_owner (const std::string &owner,
                                               service_mailbox_record_t &&record,
                                               const std::function<void ()> &admitted)
{
    if (owner.empty () || !has_original (record)) {
        throw std::invalid_argument (
          "service mailbox record requires an owner and retained payload");
    }
    // A queued original carries no claim credit; take mints it.
    record.transferred = {};
    const auto retained = retained_bytes (record);
    // Allocate one list node directly before locking, avoiding a temporary
    // std::list (and its sentinel allocation on STLs whose std::list allocates
    // a heap sentinel) with zero extra locks. Admission and publication still
    // share the mailbox lock, and a rejected caller keeps its original while
    // node frees itself off-lock on unwind.
    auto node = std::make_unique<service_mailbox_record_node_t> ();
    node->bytes = retained;
    std::unique_lock lock (_state->mutex);
    auto &target = domain (record.domain);
    if (_state->closed) {
        return false;
    }
    auto &queue = target.owners
                    .try_emplace (owner, record.domain == service_mailbox_domain_t::application
                                           ? application_owner_kind (owner)
                                           : std::nullopt)
                    .first->second;
    std::optional<std::chrono::system_clock::time_point> cached_app_now;
    prepare_enqueue_record_locked (record, cached_app_now);
    if (admitted)
        admitted ();
    node->value = std::move (record);
    const auto inserted = queue.records.push_back (std::move (node));
    auto ready = commit_enqueued_locked (target, queue, owner, inserted, 1, retained);
    lock.unlock ();
    dispatch_application_ready (_state, ready);
    return true;
}

bool service_mailbox_t::try_enqueue_for_owner (const std::string &owner,
                                               std::unique_ptr<service_mailbox_record_node_t> &node,
                                               const std::function<void ()> &admitted)
{
    if (owner.empty () || !node || !has_original (node->value)) {
        throw std::invalid_argument (
          "service mailbox record requires an owner and retained payload");
    }
    auto &record = node->value;
    // A queued original carries no claim credit; take mints it.
    record.transferred = {};
    const auto retained = retained_bytes (record);
    node->bytes = retained;
    std::unique_lock lock (_state->mutex);
    auto &target = domain (record.domain);
    if (_state->closed) {
        return false;
    }
    auto &queue = target.owners
                    .try_emplace (owner, record.domain == service_mailbox_domain_t::application
                                           ? application_owner_kind (owner)
                                           : std::nullopt)
                    .first->second;
    std::optional<std::chrono::system_clock::time_point> cached_app_now;
    prepare_enqueue_record_locked (record, cached_app_now);
    if (admitted)
        admitted ();
    const auto inserted = queue.records.push_back (std::move (node));
    auto ready = commit_enqueued_locked (target, queue, owner, inserted, 1, retained);
    lock.unlock ();
    dispatch_application_ready (_state, ready);
    return true;
}

bool service_mailbox_t::try_enqueue_batch_for_owner (
  const std::string &owner,
  service_mailbox_record_list_t &records,
  const std::function<void (service_mailbox_record_t &, std::size_t)> &admitted)
{
    if (owner.empty ()) {
        throw std::invalid_argument ("service mailbox record requires an owner");
    }
    if (records.empty ())
        return true;
    std::size_t total_bytes = 0;
    for (auto it = records.begin (); it != records.end (); ++it) {
        auto &record = *it;
        if (!has_original (record)) {
            throw std::invalid_argument (
              "service mailbox record requires an owner and retained payload");
        }
        if (record.domain != service_mailbox_domain_t::application) {
            throw std::invalid_argument (
              "service mailbox batch enqueue supports application domain only");
        }
        // A queued original carries no claim credit; take mints it.
        record.transferred = {};
        const auto retained = retained_bytes (record);
        if (retained > std::numeric_limits<std::size_t>::max () - total_bytes)
            throw std::overflow_error ("service mailbox batch byte count overflow");
        it._node->bytes = retained;
        total_bytes += retained;
    }
    std::unique_lock lock (_state->mutex);
    auto &target = _state->application;
    if (_state->closed) {
        return false;
    }
    auto &queue = target.owners.try_emplace (owner, application_owner_kind (owner)).first->second;
    std::optional<std::chrono::system_clock::time_point> cached_app_now;
    std::size_t index = 0;
    for (auto &record : records) {
        prepare_enqueue_record_locked (record, cached_app_now);
        if (admitted)
            admitted (record, index);
        ++index;
    }
    const auto count = records.size ();
    // Splice only after every prepare/admitted succeeds so intermediate failure preserves
    // records in its exact original order. Once spliced, records is immediately empty.
    const auto inserted = queue.records.splice_back (records);
    auto ready = commit_enqueued_locked (target, queue, owner, inserted, count, total_bytes);
    lock.unlock ();
    dispatch_application_ready (_state, ready);
    return true;
}

std::shared_ptr<service_mailbox_claim_t>
service_mailbox_t::try_claim (service_mailbox_domain_t domain_value,
                              std::size_t message_budget,
                              std::size_t byte_budget,
                              const claimed_t &claimed,
                              std::unique_ptr<service_mailbox_record_node_t> *independent_node)
{
    if (message_budget == 0 || byte_budget == 0) {
        throw std::invalid_argument ("service mailbox claim budgets must be positive");
    }
    std::unique_lock lock (_state->mutex);
    auto &source = domain (domain_value);
    while (!source.ready.empty ()) {
        const auto owner = source.ready.front ();
        // A ready callback that throws splices its owners back after the lock was released;
        // such an entry can name an owner that has since left or can no longer be claimed.
        const auto found = source.owners.find (owner);
        if (found == source.owners.end () || !eligible (found->second)) {
            source.ready.pop_front ();
            if (found != source.owners.end ())
                refresh_ready_locked (*_state, source, owner);
            continue;
        }
        return claim_owner_locked (source, domain_value, owner, message_budget, byte_budget,
                                   claimed, independent_node, true, lock);
    }
    return nullptr;
}

std::shared_ptr<service_mailbox_claim_t> service_mailbox_t::try_claim_owner (
  service_mailbox_domain_t domain_value,
  const std::string &owner,
  std::size_t message_budget,
  std::size_t byte_budget,
  const claimed_t &claimed,
  std::unique_ptr<service_mailbox_record_node_t> *independent_node)
{
    if (owner.empty () || message_budget == 0 || byte_budget == 0) {
        throw std::invalid_argument ("service mailbox owner claim arguments are invalid");
    }
    // Build the claim outside the lock so shared_ptr, owner copy, and initial slot storage do
    // not run while other threads contend on the mailbox mutex.
    std::shared_ptr<service_mailbox_claim_t> fresh;
    try {
        fresh = std::make_shared<service_mailbox_claim_t> ();
        fresh->owner = owner;
        fresh->records.reserve (1);
    }
    catch (...) {
        std::unique_lock lock (_state->mutex);
        auto &source = domain (domain_value);
        refresh_ready_locked (*_state, source, owner);
        auto ready = domain_value == service_mailbox_domain_t::application
                       ? take_application_ready_locked (*_state)
                       : application_ready_batch_t{};
        lock.unlock ();
        dispatch_application_ready (_state, ready);
        throw;
    }
    std::unique_lock lock (_state->mutex);
    auto &source = domain (domain_value);
    return claim_owner_locked (source, domain_value, owner, message_budget, byte_budget, claimed,
                               independent_node, false, lock, std::move (fresh));
}

std::shared_ptr<service_mailbox_claim_t> service_mailbox_t::claim_owner_locked (
  domain_t &source,
  service_mailbox_domain_t domain_value,
  const std::string &owner,
  std::size_t message_budget,
  std::size_t byte_budget,
  const claimed_t &claimed,
  std::unique_ptr<service_mailbox_record_node_t> *independent_node,
  bool queued,
  std::unique_lock<std::mutex> &lock,
  std::shared_ptr<service_mailbox_claim_t> fresh)
{
    const auto found = source.owners.find (owner);
    if (found == source.owners.end () || !eligible (found->second)) {
        return nullptr;
    }
    try {
        auto &queue = found->second;
        const bool is_independent = queue.independent ();
        if (is_independent && !independent_node)
            throw std::invalid_argument ("independent mailbox claim requires node transfer");
        auto claim = fresh ? std::move (fresh) : std::make_shared<service_mailbox_claim_t> ();
        if (claim->owner.empty ())
            claim->owner = owner;
        claim->domain = domain_value;
        const auto limit = is_independent ? 1 : std::min (message_budget, queue.records.size ());
        if (claim->records.capacity () < limit)
            claim->records.reserve (limit);
        // Claims append to the claimed prefix; list iterators survive enqueue and other claims.
        auto unclaimed = queue.unclaimed;
        for (; unclaimed != queue.records.end (); ++unclaimed) {
            auto &slot = *unclaimed;
            if (claim->records.size () == limit)
                break;
            const auto next_bytes =
              unclaimed._node->bytes ? unclaimed._node->bytes : retained_bytes (slot);
            if (!claim->records.empty ()
                && (claim->claimed_bytes >= byte_budget
                    || next_bytes > byte_budget - claim->claimed_bytes)) {
                break;
            }
            if (next_bytes > std::numeric_limits<std::size_t>::max () - claim->claimed_bytes) {
                break;
            }
            claim->claimed_bytes += next_bytes;
            claim->records.emplace_back (unclaimed, next_bytes);
        }
        claim->claimed_messages = claim->records.size ();
        claim->_mailbox = _state;
        claim->_remaining.store (claim->claimed_messages, std::memory_order_relaxed);
        // Each slot holds its own credit; whichever take moves the original out holds it.
        for (std::size_t index = 0; index != claim->claimed_messages; ++index)
            claim->records[index]->transferred = service_mailbox_settlement_t (claim, index);
        queue.unclaimed = unclaimed;
        source.bytes -= claim->claimed_bytes;
        source.messages -= claim->claimed_messages;
        // A bound application drain may already have published a successor. Keep that
        // reservation while the current worker consumes fast records within its W5 budget.
        refresh_ready_locked (*_state, source, owner,
                              queued ? ready_step_t::queued_claim : ready_step_t::direct_claim);
        // A consumer allocation or ready transition may fail after claiming. Return every
        // outstanding credit through the same release owner, and destroy any unlinked
        // independent node off-lock.
        std::unique_ptr<service_mailbox_record_node_t> unlinked;
        const auto rollback = [this, &lock, &claim, &unlinked] (service_mailbox_claim_t *failed) {
            std::vector<service_mailbox_record_t> discarded;
            if (!unlinked) {
                discarded.reserve (failed->claimed_messages);
                for (std::size_t index = 0; index != failed->claimed_messages; ++index)
                    if (auto *slot = slot_locked ({claim, index}))
                        discarded.push_back (std::move (*slot));
            }
            lock.unlock ();
            release (*failed);
            unlinked.reset ();
        };
        std::unique_ptr<service_mailbox_claim_t, decltype (rollback)> pending (claim.get (),
                                                                               rollback);
        if (is_independent) {
            // Unlink the node directly from the intrusive list and hand sole ownership to
            // the caller; claim retains no pointer to the node (no cyclic ownership).
            unlinked = queue.records.unlink (claim->records.front ()._position);
            claim->records.front ()._position = {};
            claim->_mailbox.reset ();
            refresh_ready_locked (*_state, source, owner);
            if (claimed)
                claimed (claim);
        } else {
            if (claimed)
                claimed (claim);
            refresh_ready_locked (*_state, source, owner);
        }
        auto ready = domain_value == service_mailbox_domain_t::application
                       ? take_application_ready_locked (*_state)
                       : application_ready_batch_t{};
        pending.release ();
        lock.unlock ();
        if (ready) {
            try {
                dispatch_application_ready (_state, ready);
            }
            catch (...) {
                release (*claim);
                unlinked.reset ();
                throw;
            }
        }
        if (is_independent)
            *independent_node = std::move (unlinked);
        return claim;
    }
    catch (...) {
        // Allocation can fail before a claim owns any credit. Republish through
        // the same transition before an independent drain relinquishes its take.
        if (lock.owns_lock ()) {
            refresh_ready_locked (*_state, source, owner);
            auto ready = domain_value == service_mailbox_domain_t::application
                           ? take_application_ready_locked (*_state)
                           : application_ready_batch_t{};
            lock.unlock ();
            dispatch_application_ready (_state, ready);
        }
        throw;
    }
}

service_mailbox_record_t *service_mailbox_t::slot_locked (const claim_handle_t &handle)
{
    // A claim whose credits all settled has left the FIFO; its view is not read.
    if (!handle.claim || handle.claim->_remaining.load (std::memory_order_acquire) == 0
        || handle.index >= handle.claim->records.size ())
        return nullptr;
    const auto &entry = handle.claim->records[handle.index];
    if (!entry._position._node)
        return nullptr;
    auto *slot = &*entry;
    return has_original (*slot) ? slot : nullptr;
}

bool service_mailbox_t::next_locked (const claim_handle_t &handle)
{
    // Transfers leave a claim in FIFO order: the previous slot is already empty.
    if (handle.index == 0)
        return true;
    const auto &previous = handle.claim->records[handle.index - 1];
    if (!previous._position._node)
        return true;
    return !has_original (*previous);
}

std::optional<std::vector<std::vector<service_mailbox_record_t>>>
service_mailbox_t::cut_owners (const std::vector<std::string> &owners,
                               const cut_admits_t &admits,
                               const std::function<void ()> &cut)
{
    std::vector<std::vector<service_mailbox_record_t>> taken (owners.size ());
    std::unique_lock lock (_state->mutex);
    auto &source = _state->application;
    for (const auto &owner : owners) {
        const auto found = source.owners.find (owner);
        if (found == source.owners.end ())
            continue;
        for (const auto &slot : found->second.records)
            if (has_original (slot) && admits && !admits (slot))
                return std::nullopt;
    }
    for (std::size_t index = 0; index != owners.size (); ++index) {
        const auto found = source.owners.find (owners[index]);
        if (found == source.owners.end ())
            continue;
        auto &queue = found->second;
        auto &records = taken[index];
        records.reserve (queue.records.size ());
        // The claimed prefix keeps its slots until the claim settles; the remaining
        // unclaimed records leave the FIFO now.
        for (auto slot = queue.records.begin (); slot != queue.unclaimed; ++slot)
            if (has_original (*slot))
                records.push_back (std::move (*slot));
        for (auto slot = queue.unclaimed; slot != queue.records.end (); ++slot) {
            const auto bytes = slot._node->bytes ? slot._node->bytes : retained_bytes (*slot);
            source.bytes -= bytes;
            --source.messages;
            records.push_back (std::move (*slot));
        }
        queue.records.erase (queue.unclaimed, queue.records.end ());
        queue.unclaimed = queue.records.end ();
        refresh_ready_locked (*_state, source, owners[index]);
    }
    if (cut)
        cut ();
    return taken;
}

std::optional<service_mailbox_record_t> service_mailbox_t::take (const claim_handle_t &handle)
{
    std::lock_guard lock (_state->mutex);
    auto *slot = slot_locked (handle);
    if (!slot || !next_locked (handle))
        return std::nullopt;
    return std::move (*slot);
}

std::size_t service_mailbox_t::retained_bytes (const service_mailbox_record_t &record)
{
    std::size_t result = dispatch_limits::fixed_work_byte_cost;
    const auto add = [&] (const auto &parts) {
        for (const auto &part : parts) {
            if (part.size () > std::numeric_limits<std::size_t>::max () - result)
                return false;
            result += part.size ();
        }
        return true;
    };
    if (const auto single = record.single_received_size ()) {
        if (*single > std::numeric_limits<std::size_t>::max () - result)
            return std::numeric_limits<std::size_t>::max ();
        result += *single;
    } else if (!add (record.parts ())) {
        return std::numeric_limits<std::size_t>::max ();
    }
    if (record.application && !add (record.application->parts))
        return std::numeric_limits<std::size_t>::max ();
    return result;
}

bool service_mailbox_t::release (service_mailbox_claim_t &claim)
{
    if (claim._remaining.load (std::memory_order_acquire) == 0)
        return false;
    if (claim._mailbox.expired ()) {
        std::size_t settled = 0;
        for (std::size_t index = 0; index < claim.claimed_messages; ++index)
            if (settle_once (claim, index))
                ++settled;
        if (settled != 0)
            (void) settles_last (claim, settled);
        return settled != 0;
    }
    std::vector<service_mailbox_record_t> discarded;
    std::unique_lock lock (_state->mutex);
    std::size_t settled = 0;
    for (std::size_t index = 0; index < claim.claimed_messages; ++index) {
        if (!settle_once (claim, index))
            continue;
        ++settled;
        if (!claim.records[index]._position._node)
            continue;
        auto &slot = *claim.records[index];
        if (has_original (slot))
            discarded.push_back (std::move (slot));
    }
    if (settled == 0)
        return false;
    application_ready_batch_t ready;
    if (settles_last (claim, settled) && finish_locked (*_state, claim))
        ready = take_application_ready_locked (*_state);
    lock.unlock ();
    // Supply delivery may reenter the mailbox, so return admission outside its lock.
    discarded.clear ();
    dispatch_application_ready (_state, ready);
    return true;
}

bool service_mailbox_t::settle_once (service_mailbox_claim_t &claim, std::size_t index) noexcept
{
    // The single settlement decision: each slot credit settles once.
    return !claim.records[index]._settled.exchange (true, std::memory_order_acq_rel);
}

bool service_mailbox_t::settles_last (service_mailbox_claim_t &claim, std::size_t count) noexcept
{
    return claim._remaining.fetch_sub (count, std::memory_order_acq_rel) == count;
}

bool service_mailbox_t::settle (const service_mailbox_settlement_t &settlement)
{
    // The last credit removes only this claim's slots under one lock.
    auto &claim = *settlement._claim;
    if (!settle_once (claim, settlement._index))
        return false;
    if (!settles_last (claim, 1))
        return true;
    const auto state = claim._mailbox.lock ();
    if (!state)
        return true;
    std::unique_lock lock (state->mutex);
    application_ready_batch_t ready;
    if (finish_locked (*state, claim))
        ready = take_application_ready_locked (*state);
    lock.unlock ();
    dispatch_application_ready (state, ready);
    return true;
}

bool service_mailbox_t::finish_locked (state_t &state, const service_mailbox_claim_t &claim)
{
    auto &target = claim.domain == service_mailbox_domain_t::application ? state.application
                                                                         : state.infrastructure;
    const auto found = target.owners.find (claim.owner);
    if (found == target.owners.end ())
        return false;
    auto &queue = found->second;
    // A younger claim may settle first. Only this claim's own slots leave the FIFO.
    for (const auto &slot : claim.records)
        if (slot._position._node)
            queue.records.erase (slot._position);
    refresh_ready_locked (state, target, claim.owner);
    return &target == &state.application && !state.application_receive_turn;
}

void service_mailbox_t::bind_application_dispatch (application_prepare_t prepare,
                                                   application_ready_t ready,
                                                   stateful_ready_t stateful_ready)
{
    std::lock_guard lock (_state->mutex);
    _state->application_prepare = std::move (prepare);
    _state->application_ready = std::move (ready);
    _state->stateful_ready = std::move (stateful_ready);
}

task_t<bool> service_mailbox_t::notify_stateful_ready (const std::string &owner,
                                                       stateful_take_t take)
{
    std::unique_lock lock (_state->mutex);
    auto ready = _state->stateful_ready;
    lock.unlock ();
    return ready ? ready (owner, std::move (take)) : task_t<bool> (result_t<bool>::success (false));
}

bool service_mailbox_t::has_application_dispatch () const
{
    std::lock_guard lock (_state->mutex);
    return static_cast<bool> (_state->application_ready);
}

bool service_mailbox_t::begin_application_drain (const std::string &owner)
{
    std::lock_guard lock (_state->mutex);
    return refresh_ready_locked (*_state, _state->application, owner, ready_step_t::begin);
}

void service_mailbox_t::end_application_drain (const std::string &owner)
{
    std::unique_lock lock (_state->mutex);
    refresh_ready_locked (*_state, _state->application, owner, ready_step_t::end);
    auto ready = take_application_ready_locked (*_state);
    lock.unlock ();
    dispatch_application_ready (_state, ready);
}

void service_mailbox_t::begin_application_receive_turn ()
{
    std::lock_guard lock (_state->mutex);
    _state->application_receive_turn = true;
}

void service_mailbox_t::end_application_receive_turn ()
{
    auto ready = take_application_receive_turn ();
    notify_application_ready (ready);
}

service_mailbox_t::application_ready_batch_t service_mailbox_t::take_application_receive_turn ()
{
    std::lock_guard lock (_state->mutex);
    _state->application_receive_turn = false;
    return take_application_ready_locked (*_state);
}

service_mailbox_t::application_ready_batch_t
service_mailbox_t::take_application_ready_locked (state_t &state)
{
    if (state.application_receive_turn || !state.application_ready
        || state.application.ready.empty ())
        return std::nullopt;
    application_ready_batch_t ready (std::in_place);
    ready->second = state.application_ready;
    ready->first.swap (state.application.ready);
    return ready;
}

void service_mailbox_t::notify_application_ready (application_ready_batch_t &ready)
{
    while (ready && !ready->first.empty ()) {
        ready->second (ready->first.front ());
        ready->first.pop_front ();
    }
}

void service_mailbox_t::dispatch_application_ready (const std::shared_ptr<state_t> &state,
                                                    application_ready_batch_t &ready)
{
    if (!ready)
        return;
    try {
        notify_application_ready (ready);
    }
    catch (...) {
        // Only accepted callbacks leave the existing reservation list.
        std::lock_guard lock (state->mutex);
        state->application.ready.splice (state->application.ready.begin (), ready->first);
        throw;
    }
}

void service_mailbox_t::close ()
{
    std::lock_guard lock (_state->mutex);
    _state->closed = true;
}

bool service_mailbox_t::is_closed () const noexcept
{
    std::lock_guard lock (_state->mutex);
    return _state->closed;
}

bool service_mailbox_t::any_pending_infrastructure (
  const std::function<bool (const service_mailbox_record_t &)> &matches) const
{
    std::lock_guard lock (_state->mutex);
    for (const auto &entry : _state->infrastructure.owners) {
        for (const auto &record : entry.second.records) {
            if (has_original (record) && matches (record))
                return true;
        }
    }
    return false;
}

std::size_t service_mailbox_t::pending_messages (service_mailbox_domain_t domain_value) const
{
    std::lock_guard lock (_state->mutex);
    return domain (domain_value).messages;
}

std::size_t service_mailbox_t::pending_bytes (service_mailbox_domain_t domain_value) const
{
    std::lock_guard lock (_state->mutex);
    return domain (domain_value).bytes;
}

} // namespace zlink::framework::runtime::mesh
