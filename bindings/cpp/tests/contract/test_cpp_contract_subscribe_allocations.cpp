/* SPDX-License-Identifier: MPL-2.0 */
#include <zlink.h>
#include <zlink.hpp>

#include <cstdio>
#include <cstring>
#include <string_view>

#include "allocation_counter.hpp"

namespace
{
std::string_view next_topic;
size_t next_part_count;
size_t *released_parts;
unsigned char external_payload;

void release_part (void *, void *hint_)
{
    ++*static_cast<size_t *> (hint_);
}
}

extern "C" zlink_recv_result_t __wrap_zlink_subscribe (
  void *, const zlink_routing_id_t **, char *topic_, size_t topic_capacity_,
  size_t *topic_length_, zlink_msg_t *parts_, size_t parts_capacity_,
  size_t *part_count_, zlink_recv_flags_t)
{
    if (next_part_count == 0)
        return ZLINK_RECV_NO_DATA;
    *topic_length_ = next_topic.size ();
    *part_count_ = next_part_count;
    if (topic_capacity_ < next_topic.size () || parts_capacity_ < next_part_count)
        return ZLINK_RECV_BUFFER_TOO_SMALL;
    std::memcpy (topic_, next_topic.data (), next_topic.size ());
    for (size_t i = 0; i < next_part_count; ++i) {
        const auto rc = released_parts
                          ? zlink_msg_init_data (&parts_[i], &external_payload, 1,
                                                 release_part, released_parts)
                          : zlink_msg_init_size (&parts_[i], 1);
        if (rc != ZLINK_CONFIG_OK)
            std::abort ();
        if (!released_parts)
            *static_cast<unsigned char *> (zlink_msg_data (&parts_[i])) =
              static_cast<unsigned char> (i + 1);
    }
    return ZLINK_RECV_OK;
}

namespace
{
bool receive_matches (zlink::sub_socket_t &socket_, zlink::topic_message_t &out_)
{
    if (socket_.subscribe (out_, zlink::recv_flags_t::dontwait) != ZLINK_RECV_OK
        || out_.topic () != next_topic || out_.is_single_part () != (next_part_count == 1))
        return false;
    if (next_part_count == 1)
        return out_.first_part ().size () == 1
               && out_.first_part ().data ()[0] == std::byte{1};
    const auto &parts = out_.parts ();
    if (parts.size () != next_part_count)
        return false;
    for (size_t i = 0; i < parts.size (); ++i) {
        if (parts[i].size () != 1
            || std::to_integer<size_t> (parts[i].data ()[0]) != i + 1)
            return false;
    }
    return true;
}

bool check_allocations (zlink::sub_socket_t &socket_,
                        std::string_view topic_,
                        size_t part_count_,
                        size_t expected_per_receive_)
{
    zlink::topic_message_t out;
    next_topic = topic_;
    next_part_count = part_count_;
    if (!receive_matches (socket_, out))
        return false;

    constexpr size_t receive_count = 64;
    allocation_count = 0;
    count_allocations = true;
    bool valid = true;
    for (size_t i = 0; i < receive_count && valid; ++i)
        valid = receive_matches (socket_, out);
    count_allocations = false;
    const size_t measured = allocation_count.load ();
    const size_t expected = receive_count * expected_per_receive_;
    std::printf ("topic=%zu parts=%zu receives=%zu cpp_allocations=%zu expected=%zu\n",
                 topic_.size (), part_count_, receive_count, measured, expected);
    return valid && measured == expected;
}

bool check_allocation_failure (zlink::sub_socket_t &socket_,
                               std::string_view topic_,
                               size_t part_count_)
{
    zlink::topic_message_t out;
    size_t released = 0;
    released_parts = &released;
    next_topic = topic_;
    next_part_count = part_count_;
    on_allocation = [] (size_t) { throw std::bad_alloc (); };
    bool threw = false;
    try {
        (void) socket_.subscribe (out, zlink::recv_flags_t::dontwait);
    }
    catch (const std::bad_alloc &) {
        threw = true;
    }
    on_allocation = nullptr;
    released_parts = nullptr;
    const bool closed = released == part_count_ && out.parts ().empty ();
    out.close ();
    std::printf ("allocation_failure topic=%zu parts=%zu threw=%d released=%zu\n",
                 topic_.size (), part_count_, threw, released);
    return threw && closed && receive_matches (socket_, out);
}
}

int main ()
{
    zlink::context_t context;
    zlink::sub_socket_t socket (context);
    bool passed = check_allocations (socket, "short", 2, 0);
    passed = check_allocations (socket, "topic beyond string inline storage", 1, 0) && passed;
    passed = check_allocation_failure (socket, "topic beyond string inline storage", 1) && passed;
    passed = check_allocation_failure (socket, "short", 2) && passed;

    const std::string long_topic (4096, 't');
    next_topic = long_topic;
    next_part_count = 9;
    zlink::topic_message_t out;
    if (!receive_matches (socket, out))
        return 1;
    auto retained = std::move (out);
    next_topic = "short";
    next_part_count = 1;
    if (!receive_matches (socket, out) || retained.topic () != long_topic
        || retained.parts ().size () != 9 || retained.parts ().back ().size () != 1
        || retained.parts ().back ().data ()[0] != std::byte{9})
        return 1;
    next_part_count = 0;
    allocation_count = 0;
    count_allocations = true;
    for (size_t i = 0; i < 64; ++i)
        passed = (socket.subscribe (out, zlink::recv_flags_t::dontwait) == ZLINK_RECV_NO_DATA)
                 && passed;
    count_allocations = false;
    const size_t empty_allocations = allocation_count.load ();
    std::printf ("no_data=64 cpp_allocations=%zu expected=0\n", empty_allocations);
    return passed && empty_allocations == 0 ? 0 : 1;
}
