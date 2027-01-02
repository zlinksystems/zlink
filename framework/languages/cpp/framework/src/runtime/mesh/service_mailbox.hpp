/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <map>

#include <zlink/framework/contracts/dispatch/task.hpp>
#include <zlink/framework/contracts/streams/stream.hpp>
#include <atomic>
#include <cstddef>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iterator>
#include <memory>
#include <list>
#include <unordered_map>
#include <mutex>
#include <optional>
#include <span>
#include <type_traits>
#include <utility>
#include <string>
#include <variant>
#include <vector>

#include <zlink/Contracts/Messaging/received.hpp>
#include "runtime/dispatch/application_record.hpp"
#include "runtime/dispatch/application_job_queue.hpp"
#include "runtime/messaging/envelope_codec.hpp"
#include "runtime/mesh/receive_path_probe.hpp"
#include "runtime/messaging/request_receipt.hpp"

namespace zlink::framework
{
struct location_owner_token_t;
struct mesh_node_descriptor_t;
} // namespace zlink::framework

namespace zlink::framework::runtime::protocol
{
struct service_control_record_t;
}

namespace zlink::framework::service::v1
{
class BoundSessionSend;
class ServiceRecord;
}

namespace zlink::framework::runtime::mesh
{

struct service_node_descriptor_t;

struct local_request_source_t
{
    std::shared_ptr<const location_owner_token_t> lease;
    std::shared_ptr<const service_node_descriptor_t> node;
};

// Location runtime §9.3: the source original accepted with a record. A peer's is the
// live polling original read at acceptance; a local one is this node's lease observation.
struct request_source_lookup_state_t
{
    using descriptor_t = std::shared_ptr<const mesh_node_descriptor_t>;
    using start_t = std::function<void (const std::shared_ptr<request_source_lookup_state_t> &)>;
    task_completion_source_t<descriptor_t> completion;
    start_t start;
};
using request_source_lookup_t = std::shared_ptr<request_source_lookup_state_t>;
using request_source_t = std::variant<local_request_source_t,
                                      std::shared_ptr<const mesh_node_descriptor_t>,
                                      request_source_lookup_t>;

enum class service_mailbox_domain_t
{
    application,
    infrastructure
};

struct service_bound_session_source_t
{
    std::vector<std::uint8_t> session_routing_id;
    std::uint64_t binding_generation = 0;
    std::uint64_t session_sequence = 0;
};

struct service_mailbox_claim_t;
class service_mailbox_t;

// A local original stays inline until admission, authority lookup or relocation
// needs a stable retained view. Promotion moves that same original once.
class service_mailbox_application_t
{
  public:
    struct bound_session_push_t
    {
        detail::stream_header_t header;
        // Offsets survive moves of the received message.
        std::size_t payload_offset;
        std::size_t payload_size;
        std::optional<task_t<void>> outbound_ready;
        std::shared_ptr<void> outbound_ticket;
    };

    bound_session_push_t *bound_session_push () noexcept
    {
        return std::get_if<bound_session_push_t> (&_original);
    }

    void emplace_bound_session_push (bound_session_push_t push)
    {
        _original.emplace<bound_session_push_t> (std::move (push));
    }

    service_mailbox_application_t () = default;
    service_mailbox_application_t (host::local_application_dispatch_t &&original) :
        _original (std::move (original))
    {
    }
    service_mailbox_application_t (service_mailbox_application_t &&other) noexcept (
      std::is_nothrow_move_constructible_v<decltype (_original)>) :
        _original (std::move (other._original))
    {
        other.reset ();
    }
    service_mailbox_application_t &operator= (service_mailbox_application_t &&other) noexcept (
      std::is_nothrow_move_assignable_v<decltype (_original)>)
    {
        // The empty source is the mailbox's taken mark for an application original.
        _original = std::move (other._original);
        other.reset ();
        return *this;
    }
    service_mailbox_application_t (const service_mailbox_application_t &) = delete;
    service_mailbox_application_t &operator= (const service_mailbox_application_t &) = delete;

    explicit operator bool () const noexcept { return get () != nullptr; }
    host::local_application_dispatch_t *operator->() noexcept { return get (); }
    const host::local_application_dispatch_t *operator->() const noexcept { return get (); }
    host::local_application_dispatch_t &operator* () noexcept { return *get (); }
    const host::local_application_dispatch_t &operator* () const noexcept { return *get (); }

    template <typename... Args> host::local_application_dispatch_t &emplace (Args &&...args)
    {
        return _original.emplace<host::local_application_dispatch_t> (std::forward<Args> (args)...);
    }
    void reset () noexcept { _original.emplace<std::monostate> (); }
    void emplace (std::shared_ptr<host::local_application_dispatch_t> original)
    {
        _original = std::move (original);
    }
    std::shared_ptr<const host::local_application_dispatch_t> retain ()
    {
        return retain_mutable ();
    }

    std::shared_ptr<host::local_application_dispatch_t> retain_mutable ()
    {
        if (const auto shared =
              std::get_if<std::shared_ptr<host::local_application_dispatch_t>> (&_original))
            return *shared;
        // Allocation failure leaves the inline original and its callbacks untouched.
        auto shared = std::make_shared<host::local_application_dispatch_t> (
          std::move (std::get<host::local_application_dispatch_t> (_original)));
        _original = shared;
        return shared;
    }

  private:
    host::local_application_dispatch_t *get () noexcept
    {
        if (auto value = std::get_if<host::local_application_dispatch_t> (&_original))
            return value;
        if (auto shared =
              std::get_if<std::shared_ptr<host::local_application_dispatch_t>> (&_original))
            return shared->get ();
        return nullptr;
    }
    const host::local_application_dispatch_t *get () const noexcept
    {
        if (auto value = std::get_if<host::local_application_dispatch_t> (&_original))
            return value;
        if (auto shared =
              std::get_if<std::shared_ptr<host::local_application_dispatch_t>> (&_original))
            return shared->get ();
        return nullptr;
    }

    std::variant<std::monostate,
                 host::local_application_dispatch_t,
                 std::shared_ptr<host::local_application_dispatch_t>,
                 bound_session_push_t>
      _original;
};

struct service_mailbox_record_t;

// A deferred reply owns its target, never the received frames or mailbox state.
class service_mailbox_reply_target_t
{
  public:
    explicit service_mailbox_reply_target_t (const service_mailbox_record_t &record);
    const std::optional<zlink::routing_id_t> &routing_id () const noexcept { return _routing_id; }
    const std::optional<zlink::reply_token_t> &reply_token () const noexcept { return _token; }
    std::uint64_t route_generation () const noexcept { return _route_generation; }
    std::vector<std::uint8_t> source_routing_id;
    std::optional<std::uint64_t> correlation;

    std::optional<protocol::service_command_t> request_command;

  private:
    std::optional<zlink::routing_id_t> _routing_id;
    std::optional<zlink::reply_token_t> _token;
    std::uint64_t _route_generation;
};

struct service_application_route_t
{
    std::variant<protocol::spot_message_header_t, protocol::actor_message_header_t> route;
    std::string packet_name;
    std::string content_type;
    std::optional<std::chrono::steady_clock::time_point> received_request_deadline;

    static service_application_route_t read (const service::v1::ServiceRecord &record);
};

struct service_mailbox_record_t
{
    std::string owner;
    // Same value as value-initialisation, so default-constructed records are never indeterminate.
    service_mailbox_domain_t domain = service_mailbox_domain_t::application;
    // Logical peer identity used by topology and location lookups. Native reply routing
    // always uses routing_id() and reply_token().
    std::vector<std::uint8_t> source_routing_id{};
    std::optional<std::uint64_t> correlation = std::nullopt;
    std::uint64_t source_node_generation = 0;
    std::optional<std::pair<std::uint64_t, std::uint64_t>> operation;
    std::optional<service_bound_session_source_t> bound_session_source;
    std::function<void ()> before_application_handler;
    // Admission moves with the original until its handler or terminal takes it.
    std::optional<application_job_queue_t::permit_t> application_permit;
    service_mailbox_application_t application;
    std::unique_ptr<protocol::relocation_control_t> relocation_control;
    mutable std::unique_ptr<protocol::instance_spot_service_record_t> instance_spot;
    std::unique_ptr<protocol::actor_join_service_record_t> actor_join;
    mutable std::shared_ptr<const protocol::service_control_record_t> service_control;
    std::string service_channel;
    std::string multicast_topic;
    mutable std::shared_ptr<const service_application_route_t> application_route;
    std::shared_ptr<const std::map<std::string, std::string>> service_metadata;
    messaging::envelope_header_t envelope_header{.content_type = {}};
    service_mailbox_settlement_t transferred;
    // Read once by the publication owner before the mailbox accepts the record.
    std::optional<request_source_t> source_original = std::nullopt;
    // Application receive metadata is UTC. Infrastructure admission compares monotonic times.
    std::variant<std::monostate,
                 std::chrono::system_clock::time_point,
                 std::chrono::steady_clock::time_point>
      received_at;
    // Set for ClientServer requests, whose deadline is measured from the receipt.
    messaging::request_receipt_t receipt;
    // Wire-arrival outbound FIFO reservation for BoundSessionClose(54) and ReplyRelay(33).
    mutable std::optional<task_t<void>> outbound_ready;
    mutable std::shared_ptr<void> outbound_ticket;

    // UTC receive time for application handlers; now() when the record has none.
    [[nodiscard]] std::chrono::system_clock::time_point application_received_at () const
    {
        if (const auto *at = std::get_if<std::chrono::system_clock::time_point> (&received_at))
            return *at;
        return std::chrono::system_clock::now ();
    }

    static service_mailbox_record_t
    from_parts (std::string owner,
                service_mailbox_domain_t domain,
                std::vector<zlink::message_t> parts,
                std::vector<std::uint8_t> source = {},
                std::optional<std::uint64_t> correlation = {},
                std::uint64_t generation = 0,
                std::optional<std::pair<std::uint64_t, std::uint64_t>> operation = {},
                std::optional<service_bound_session_source_t> bound_session = {},
                std::function<void ()> before_application_handler = {})
    {
        service_mailbox_record_t record{};
        record.owner = std::move (owner);
        record.domain = domain;
        record.replace_parts (std::move (parts));
        record.source_routing_id = std::move (source);
        record.correlation = correlation;
        record.source_node_generation = generation;
        record.operation = operation;
        record.bound_session_source = std::move (bound_session);
        record.before_application_handler = std::move (before_application_handler);
        return record;
    }
    static service_mailbox_record_t
    from_received (std::string owner, service_mailbox_domain_t domain, zlink::received_t received)
    {
        service_mailbox_record_t record{};
        record.owner = std::move (owner);
        record.domain = domain;
        record._received = std::move (received);
        if (record._received.routing_id ())
            record.source_routing_id = record._received.routing_id ()->to_bytes ();
        return record;
    }
    zlink::received_t &receive_target () noexcept { return _received; }
    const std::vector<zlink::message_t> &parts () const { return _received.parts (); }
    // True when a retained wire frame exists, without materializing the parts vector. A record
    // whose lazy single frame was moved out keeps the optional engaged but its message invalid.
    bool has_received_parts () const
    {
        if (_received.is_single_part ())
            return _received.first_part ().valid ();
        return !_received.parts ().empty ();
    }
    // Size of the retained single wire frame, or nullopt when the frames are a vector.
    std::optional<std::size_t> single_received_size () const
    {
        if (_received.is_single_part ())
            return _received.first_part ().size ();
        return std::nullopt;
    }
    bool decode_bound_session_push (const service::v1::BoundSessionSend &send, bool capture_flow);
    std::pair<detail::stream_header_t, zlink::message_t> take_bound_session_frame ();
    // The service prefix stays immutable between whole-parts replacements.
    std::span<zlink::message_t> body_parts ()
    {
        auto &parts = _received.parts ();
        return parts.empty () ? std::span<zlink::message_t>{}
                              : std::span<zlink::message_t> (parts).subspan (1);
    }
    void replace_parts (std::vector<zlink::message_t> parts)
    {
        _received.parts () = std::move (parts);
        service_control.reset ();
        application_route.reset ();
        _service_header.reset ();
        _application_kind.reset ();
        if (application.bound_session_push ())
            application.reset ();
    }
    std::vector<zlink::message_t> take_parts () { return std::exchange (_received.parts (), {}); }
    const std::optional<zlink::routing_id_t> &routing_id () const noexcept
    {
        return _received.routing_id ();
    }
    std::uint64_t route_generation () const noexcept { return _received.route_generation (); }
    const std::optional<zlink::reply_token_t> &reply_token () const noexcept
    {
        return _received.reply_token ();
    }
    zlink::routing_id_t source_rid () const
    {
        return routing_id () ? *routing_id () : zlink::routing_id_t::from (source_routing_id);
    }
    const protocol::service_wire_header_t &service_header () const;
    std::optional<host::record_kind_t> application_kind () const;
    std::optional<protocol::service_command_t> classified_command () const noexcept
    {
        return _service_header ? std::optional{_service_header->kind} : std::nullopt;
    }

    std::shared_ptr<const service_mailbox_reply_target_t> reply_source () const;

    void classify (protocol::service_wire_header_t header) const;

  private:
    // Read-only accessors below may look at a lazy single part without materializing a vector.
    mutable zlink::received_t _received;
    // Only native ingress writes received storage, before classification or publication.
    friend class raw_mesh_node_owner_t;

    // Wire ingress fills these before publication. Local wire producers use the
    // same classifier on first consumption; application originals carry their own kind.
    mutable std::optional<protocol::service_wire_header_t> _service_header;
    mutable std::optional<host::record_kind_t> _application_kind;
#if defined(ZLINK_FRAMEWORK_TEST_CREATION_PROBE)
    [[no_unique_address]] service_mailbox_record_move_probe_t _move_probe{};
#endif
};

// Borrowed only for the duration of a reply; retaining a reply uses reply_source().
class service_mailbox_reply_view_t
{
  public:
    service_mailbox_reply_view_t (const service_mailbox_record_t &record) noexcept :
        source_routing_id (record.source_routing_id),
        correlation (record.correlation),
        request_command (record.classified_command ()),
        _routing_id (record.routing_id ()),
        _token (record.reply_token ())
    {
    }
    service_mailbox_reply_view_t (const service_mailbox_reply_target_t &target) noexcept :
        source_routing_id (target.source_routing_id),
        correlation (target.correlation),
        request_command (target.request_command),
        _routing_id (target.routing_id ()),
        _token (target.reply_token ())
    {
    }
    const std::optional<zlink::reply_token_t> &reply_token () const noexcept { return _token; }
    const zlink::routing_id_t &source_rid () const { return _routing_id.value (); }
    const std::vector<std::uint8_t> &source_routing_id;
    const std::optional<std::uint64_t> &correlation;

    std::optional<protocol::service_command_t> request_command;

  private:
    const std::optional<zlink::routing_id_t> &_routing_id;
    const std::optional<zlink::reply_token_t> &_token;
};

// Intrusive doubly-linked list node and list for queued mailbox records.
// Owning the node directly avoids per-list heap sentinel allocations on every
// STL, allows off-lock node allocation via std::unique_ptr without extra locks,
// and lets independent claims hold their retired node directly in a unique_ptr.
struct service_mailbox_record_node_t
{
    service_mailbox_record_t value;
    std::size_t bytes = 0;
    service_mailbox_record_node_t *prev = nullptr;
    service_mailbox_record_node_t *next = nullptr;
};

class service_mailbox_record_list_t
{
  public:
    using node_t = service_mailbox_record_node_t;

    class iterator
    {
      public:
        using value_type = service_mailbox_record_t;
        using difference_type = std::ptrdiff_t;
        using pointer = service_mailbox_record_t *;
        using reference = service_mailbox_record_t &;
        using iterator_category = std::forward_iterator_tag;

        iterator () noexcept = default;
        explicit iterator (node_t *node) noexcept : _node (node) {}

        reference operator* () const noexcept { return _node->value; }
        pointer operator->() const noexcept { return &_node->value; }
        iterator &operator++ () noexcept
        {
            _node = _node->next;
            return *this;
        }
        iterator operator++ (int) noexcept
        {
            iterator copy (*this);
            ++(*this);
            return copy;
        }
        bool operator== (const iterator &other) const noexcept = default;

      private:
        friend class service_mailbox_record_list_t;
        friend class service_mailbox_t;
        node_t *_node = nullptr;
    };

    class const_iterator
    {
      public:
        using value_type = const service_mailbox_record_t;
        using difference_type = std::ptrdiff_t;
        using pointer = const service_mailbox_record_t *;
        using reference = const service_mailbox_record_t &;
        using iterator_category = std::forward_iterator_tag;

        const_iterator () noexcept = default;
        explicit const_iterator (const node_t *node) noexcept : _node (node) {}
        const_iterator (iterator it) noexcept : _node (it._node) {}

        reference operator* () const noexcept { return _node->value; }
        pointer operator->() const noexcept { return &_node->value; }
        const_iterator &operator++ () noexcept
        {
            _node = _node->next;
            return *this;
        }
        const_iterator operator++ (int) noexcept
        {
            const_iterator copy (*this);
            ++(*this);
            return copy;
        }
        bool operator== (const const_iterator &other) const noexcept = default;

      private:
        const node_t *_node = nullptr;
    };

    service_mailbox_record_list_t () noexcept = default;
    service_mailbox_record_list_t (const service_mailbox_record_list_t &) = delete;
    service_mailbox_record_list_t &operator= (const service_mailbox_record_list_t &) = delete;
    service_mailbox_record_list_t (service_mailbox_record_list_t &&other) noexcept :
        _head (std::exchange (other._head, nullptr)),
        _tail (std::exchange (other._tail, nullptr)),
        _size (std::exchange (other._size, 0))
    {
    }
    service_mailbox_record_list_t &operator= (service_mailbox_record_list_t &&other) noexcept
    {
        if (this != &other) {
            clear ();
            _head = std::exchange (other._head, nullptr);
            _tail = std::exchange (other._tail, nullptr);
            _size = std::exchange (other._size, 0);
        }
        return *this;
    }
    ~service_mailbox_record_list_t () noexcept { clear (); }

    bool empty () const noexcept { return _size == 0; }
    std::size_t size () const noexcept { return _size; }
    iterator begin () noexcept { return iterator (_head); }
    iterator end () noexcept { return iterator (nullptr); }
    const_iterator begin () const noexcept { return const_iterator (_head); }
    const_iterator end () const noexcept { return const_iterator (nullptr); }

    iterator push_back (std::unique_ptr<node_t> node) noexcept
    {
        node_t *raw = node.release ();
        raw->prev = _tail;
        raw->next = nullptr;
        if (_tail)
            _tail->next = raw;
        else
            _head = raw;
        _tail = raw;
        ++_size;
        return iterator (raw);
    }

    iterator push_back (service_mailbox_record_t &&record)
    {
        auto node = std::make_unique<node_t> ();
        node->value = std::move (record);
        return push_back (std::move (node));
    }

    iterator splice_back (service_mailbox_record_list_t &other) noexcept
    {
        if (this == &other || other.empty ())
            return end ();
        node_t *first = other._head;
        node_t *last = other._tail;
        const std::size_t added = other._size;
        other._head = nullptr;
        other._tail = nullptr;
        other._size = 0;
        first->prev = _tail;
        if (_tail)
            _tail->next = first;
        else
            _head = first;
        _tail = last;
        _size += added;
        return iterator (first);
    }

    std::unique_ptr<node_t> unlink (iterator pos) noexcept
    {
        node_t *raw = pos._node;
        if (raw->prev)
            raw->prev->next = raw->next;
        else
            _head = raw->next;
        if (raw->next)
            raw->next->prev = raw->prev;
        else
            _tail = raw->prev;
        raw->prev = nullptr;
        raw->next = nullptr;
        --_size;
        return std::unique_ptr<node_t> (raw);
    }

    void erase (iterator pos) noexcept { (void) unlink (pos); }

    void erase (iterator first, iterator last) noexcept
    {
        while (first != last) {
            const auto current = first++;
            erase (current);
        }
    }

    void clear () noexcept { erase (begin (), end ()); }

  private:
    node_t *_head = nullptr;
    node_t *_tail = nullptr;
    std::size_t _size = 0;
};

// A claimed slot: the claim and the slot's position in the claimed prefix.
struct service_mailbox_slot_t
{
    std::shared_ptr<service_mailbox_claim_t> claim;
    std::size_t index = 0;
};

class service_mailbox_t
{
  public:
    using utc_clock_t = std::function<std::chrono::system_clock::time_point ()>;
    service_mailbox_t () = default;
    explicit service_mailbox_t (std::string channel_owner);
    explicit service_mailbox_t (utc_clock_t utc_clock) :
        _utc_clock (utc_clock ? std::move (utc_clock)
                              : utc_clock_t{[] { return std::chrono::system_clock::now (); }})
    {
    }
    service_mailbox_t (const service_mailbox_t &) = delete;
    service_mailbox_t &operator= (const service_mailbox_t &) = delete;

    static std::string application_owner (host::owner_kind_t kind, std::string_view id = {});
    static std::string application_owner (const host::ready_record_t &owner);
    static std::optional<host::owner_kind_t> application_owner_kind (std::string_view owner);

    using application_prepare_t = std::function<void (service_mailbox_record_t &)>;
    using application_ready_t = std::function<void (const std::string &)>;
    using application_dispatch_t = std::function<void (const host::ready_record_t &,
                                                       host::receive_record_t &,
                                                       std::vector<zlink::message_t>,
                                                       application_job_queue_t::permit_t)>;
    using stateful_take_t = std::function<bool (const application_dispatch_t &)>;
    using stateful_ready_t = std::function<task_t<bool> (const std::string &, stateful_take_t)>;
    void bind_application_dispatch (application_prepare_t prepare,
                                    application_ready_t ready,
                                    stateful_ready_t stateful_ready = {});
    task_t<bool> notify_stateful_ready (const std::string &owner, stateful_take_t take);
    bool has_application_dispatch () const;
    void begin_application_receive_turn ();
    void end_application_receive_turn ();
    using application_ready_batch_t =
      std::optional<std::pair<std::list<std::string>, application_ready_t>>;
    application_ready_batch_t take_application_receive_turn ();
    static void notify_application_ready (application_ready_batch_t &ready);
    bool begin_application_drain (const std::string &owner);
    void end_application_drain (const std::string &owner);

    // admitted runs under the mailbox lock once the record is accepted and before any
    // claim can see it.
    bool try_enqueue (service_mailbox_record_t &&record,
                      const std::function<void ()> &admitted = {});
    bool try_enqueue (std::unique_ptr<service_mailbox_record_node_t> &node,
                      const std::function<void ()> &admitted = {});
    // Same as try_enqueue for a record whose owner key travels beside it, so the queued record
    // carries no owner string that the draining thread would free.
    bool try_enqueue_for_owner (const std::string &owner,
                                service_mailbox_record_t &&record,
                                const std::function<void ()> &admitted = {});
    // Node-owning variant of try_enqueue_for_owner: transfers node ownership directly into the
    // intrusive list without moving service_mailbox_record_t. Leaves node intact on closed or throw.
    bool try_enqueue_for_owner (const std::string &owner,
                                std::unique_ptr<service_mailbox_record_node_t> &node,
                                const std::function<void ()> &admitted = {});
    // Batch variant of try_enqueue_for_owner for application records: takes pre-allocated nodes
    // in an intrusive list, enters the mailbox lock once for the whole batch, runs
    // admitted(record, index) for each record under that lock, and splices the nodes in O(1)
    // only after all prepare/admitted calls succeed. On closed or intermediate failure, records
    // retains every node in its original order; once spliced, records is immediately empty.
    bool try_enqueue_batch_for_owner (
      const std::string &owner,
      service_mailbox_record_list_t &records,
      const std::function<void (service_mailbox_record_t &, std::size_t)> &admitted = {});
    // The consumer may move non-independent ordinary originals into its batch before the claim
    // lock is released. Independent owners (node/channel) transfer their unlinked list node
    // directly through independent_node without moving service_mailbox_record_t.
    using claimed_t = std::function<void (const std::shared_ptr<service_mailbox_claim_t> &)>;
    std::shared_ptr<service_mailbox_claim_t>
    try_claim (service_mailbox_domain_t domain,
               std::size_t message_budget,
               std::size_t byte_budget,
               const claimed_t &claimed = {},
               std::unique_ptr<service_mailbox_record_node_t> *independent_node = nullptr);
    std::shared_ptr<service_mailbox_claim_t>
    try_claim_owner (service_mailbox_domain_t domain,
                     const std::string &owner,
                     std::size_t message_budget,
                     std::size_t byte_budget,
                     const claimed_t &claimed = {},
                     std::unique_ptr<service_mailbox_record_node_t> *independent_node = nullptr);
    using claim_handle_t = service_mailbox_slot_t;
    // A missing source belongs to its original. Claims and cut share one lookup; the
    // existing producer mutex transfers its starter, and Store work runs outside it.
    void start_source_lookup (const request_source_lookup_t &lookup) const;
    // Query preparation and original transfer share the existing producer boundary.
    template <class Prepare>
    auto prepare (const claim_handle_t &handle, Prepare prepare) const
      -> std::optional<std::invoke_result_t<Prepare, service_mailbox_record_t &>>
    {
        std::lock_guard lock (_state->mutex);
        auto *slot = slot_locked (handle);
        if (!slot)
            return std::nullopt;
        return prepare (*slot);
    }
    // One boundary step: a value from keep leaves the original in its slot for a later
    // take; otherwise the original transfers now. monostate means it is gone or not next.
    template <class Keep>
    auto take_unless (const claim_handle_t &handle, Keep keep)
      -> std::variant<std::monostate,
                      service_mailbox_record_t,
                      typename std::invoke_result_t<Keep, service_mailbox_record_t &>::value_type>
    {
        std::lock_guard lock (_state->mutex);
        auto *slot = slot_locked (handle);
        if (!slot)
            return std::monostate{};
        if (auto kept = keep (*slot))
            return std::move (*kept);
        if (!next_locked (handle))
            return std::monostate{};
        return std::move (*slot);
    }
    std::optional<service_mailbox_record_t> take (const claim_handle_t &handle);
    // Relocation flow §4.2: observe runs in the producer step that transfers the original,
    // so a seal cut of its owner is wholly before or after this take.
    template <class Observe>
    std::optional<service_mailbox_record_t> take (const claim_handle_t &handle, Observe observe)
    {
        std::lock_guard lock (_state->mutex);
        auto *slot = slot_locked (handle);
        if (!slot || !next_locked (handle))
            return std::nullopt;
        observe ();
        return std::move (*slot);
    }
    // Relocation flow §4.2 producer cut: in one producer step, takes every original of the
    // owners not taken yet, claimed or not, in FIFO order, then runs cut. A claimed original
    // carries its claim credit. A record enqueued afterwards stays for the ordinary claim.
    // Nothing is taken and cut does not run when admits refuses one of the originals.
    using cut_admits_t = std::function<bool (const service_mailbox_record_t &)>;
    std::optional<std::vector<std::vector<service_mailbox_record_t>>>
    cut_owners (const std::vector<std::string> &owners,
                const cut_admits_t &admits,
                const std::function<void ()> &cut);
    // Settles every credit of the claim still outstanding under one lock. Originals not
    // yet taken are discarded.
    bool release (service_mailbox_claim_t &claim);
    void close ();
    bool is_closed () const noexcept;

    // Includes originals in claimed slots that the infrastructure consumer has retained.
    bool any_pending_infrastructure (
      const std::function<bool (const service_mailbox_record_t &)> &matches) const;
    std::size_t pending_messages (service_mailbox_domain_t domain) const;
    std::size_t pending_bytes (service_mailbox_domain_t domain) const;

  private:
    friend class service_mailbox_settlement_t;
    friend struct service_mailbox_test_access_t;
    friend struct service_mailbox_claim_t;

    enum class owner_phase_t
    {
        idle,
        ready,
        draining,
        retained
    };

    using records_t = service_mailbox_record_list_t;
    struct owner_queue_t
    {
        explicit owner_queue_t (std::optional<host::owner_kind_t> kind) : kind (kind) {}
        const std::optional<host::owner_kind_t> kind;
        records_t records;
        records_t::iterator unclaimed = records.end ();
        owner_phase_t phase = owner_phase_t::idle;
        bool independent () const noexcept
        {
            return kind == host::owner_kind_t::node || kind == host::owner_kind_t::channel;
        }
    };

    struct domain_t
    {
        std::unordered_map<std::string, owner_queue_t> owners;
        std::list<std::string> ready;
        std::size_t messages = 0;
        std::size_t bytes = 0;
    };

    static bool eligible (const owner_queue_t &queue);
    // All reservation and drain state changes pass through this transition.
    struct state_t;
    enum class ready_step_t
    {
        changed,
        begin,
        queued_claim,
        direct_claim,
        end
    };
    static bool refresh_ready_locked (state_t &state,
                                      domain_t &domain,
                                      const std::string &owner,
                                      ready_step_t step = ready_step_t::changed);
    void prepare_enqueue_record_locked (
      service_mailbox_record_t &record,
      std::optional<std::chrono::system_clock::time_point> &cached_app_now) const;
    application_ready_batch_t commit_enqueued_locked (domain_t &target,
                                                      owner_queue_t &queue,
                                                      const std::string &owner,
                                                      records_t::iterator inserted,
                                                      std::size_t count,
                                                      std::size_t bytes);
    domain_t &domain (service_mailbox_domain_t value);
    const domain_t &domain (service_mailbox_domain_t value) const;
    std::shared_ptr<service_mailbox_claim_t>
    claim_owner_locked (domain_t &source,
                        service_mailbox_domain_t domain_value,
                        const std::string &owner,
                        std::size_t message_budget,
                        std::size_t byte_budget,
                        const claimed_t &claimed,
                        std::unique_ptr<service_mailbox_record_node_t> *independent_node,
                        bool queued,
                        std::unique_lock<std::mutex> &lock,
                        std::shared_ptr<service_mailbox_claim_t> fresh = nullptr);
    static std::size_t retained_bytes (const service_mailbox_record_t &record);
    static service_mailbox_record_t *slot_locked (const claim_handle_t &handle);
    static bool next_locked (const claim_handle_t &handle);

    struct state_t
    {
        mutable std::mutex mutex;
        domain_t application;
        domain_t infrastructure;
        bool closed = false;
        application_prepare_t application_prepare;
        application_ready_t application_ready;
        stateful_ready_t stateful_ready;
        bool application_receive_turn = false;
    };
    static bool settle (const service_mailbox_settlement_t &settlement);
    static bool settle_once (service_mailbox_claim_t &claim, std::size_t index) noexcept;
    static bool settles_last (service_mailbox_claim_t &claim, std::size_t count) noexcept;
    static bool finish_locked (state_t &state, const service_mailbox_claim_t &claim);
    static void dispatch_application_ready (const std::shared_ptr<state_t> &state,
                                            application_ready_batch_t &ready);
    static application_ready_batch_t take_application_ready_locked (state_t &state);
    std::shared_ptr<state_t> _state = std::make_shared<state_t> ();
    utc_clock_t _utc_clock = [] { return std::chrono::system_clock::now (); };
};

// One claim of an owner's FIFO records. records views the claimed slots until the
// claim settles; read them only before their take. Each slot credit settles once.
struct service_mailbox_claim_t
{
    class slot_t
    {
      public:
        slot_t (service_mailbox_record_list_t::iterator position, std::size_t bytes) noexcept :
            byte_cost (bytes), _position (position)
        {
        }
        // The vector is populated before publication; moving its storage
        // preserves each slot's original, byte cost and settlement state.
        slot_t (slot_t &&other) noexcept :
            byte_cost (other.byte_cost),
            _position (other._position),
            _settled (other._settled.load (std::memory_order_relaxed))
        {
        }
        slot_t (const slot_t &) = delete;
        slot_t &operator= (const slot_t &) = delete;

        service_mailbox_record_t &operator* () const noexcept { return *_position; }
        service_mailbox_record_t *operator->() const noexcept
        {
            return std::addressof (*_position);
        }

        const std::size_t byte_cost;

      private:
        friend class service_mailbox_t;
        service_mailbox_record_list_t::iterator _position;
        std::atomic_bool _settled{false};
    };

    std::string owner;
    service_mailbox_domain_t domain = service_mailbox_domain_t::application;
    std::vector<slot_t> records;
    std::size_t claimed_messages = 0;
    std::size_t claimed_bytes = 0;

    // Slot credits not yet settled.
    std::size_t outstanding () const noexcept
    {
        return _remaining.load (std::memory_order_acquire);
    }

  private:
    friend class service_mailbox_t;
    std::weak_ptr<service_mailbox_t::state_t> _mailbox;
    std::atomic_size_t _remaining{0};
};

inline std::string service_mailbox_t::application_owner (const host::ready_record_t &owner)
{
    switch (owner.owner_kind) {
        case host::owner_kind_t::node:
            return application_owner (owner.owner_kind);
        case host::owner_kind_t::channel:
            return application_owner (owner.owner_kind, owner.channel_name);
        case host::owner_kind_t::spot:
            return application_owner (owner.owner_kind, owner.spot_id);
        case host::owner_kind_t::actor:
            if (owner.actor)
                return application_owner (owner.owner_kind, owner.actor->actor_id ().value ());
            throw std::invalid_argument ("application actor owner requires its reference");
    }
    throw std::invalid_argument ("unknown application owner kind");
}

} // namespace zlink::framework::runtime::mesh
