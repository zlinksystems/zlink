/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <zlink/framework/contracts/dispatch/task.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <variant>
#include <vector>

namespace zlink::framework
{

struct store_key_t
{
    std::string value;
};

struct store_version_t
{
    std::string value;
};

struct store_value_t
{
    std::vector<std::byte> bytes;
    store_version_t version;
    std::optional<std::chrono::system_clock::time_point> expires_at;
    std::chrono::system_clock::time_point store_now{};
};

struct store_missing_t
{
    std::chrono::system_clock::time_point store_now{};
};

struct store_found_t
{
    store_value_t value;
};

using store_read_result_t = std::variant<store_missing_t, store_found_t>;

struct store_missing_condition_t
{
    store_key_t key;
};

struct store_version_condition_t
{
    store_key_t key;
    store_version_t expected;
};

struct store_value_condition_t
{
    store_key_t key;
    std::vector<std::byte> expected;
};

struct store_sum_at_most_condition_t
{
    std::vector<store_key_t> keys;
    std::int64_t delta = 0;
    std::int64_t limit = 0;
};

using store_condition_t = std::variant<store_missing_condition_t,
                                       store_version_condition_t,
                                       store_value_condition_t,
                                       store_sum_at_most_condition_t>;

struct store_put_t
{
    store_key_t key;
    std::vector<std::byte> bytes;
    std::optional<std::chrono::milliseconds> retention;
};

struct store_delete_t
{
    store_key_t key;
};

struct store_add_t
{
    store_key_t key;
    std::int64_t delta = 0;
};

using store_mutation_t = std::variant<store_put_t, store_delete_t, store_add_t>;

struct store_write_request_t
{
    std::vector<store_condition_t> conditions;
    std::vector<store_mutation_t> mutations;
};

struct store_put_version_t
{
    store_key_t key;
    store_version_t version;
};

struct store_write_applied_t
{
    std::vector<store_put_version_t> put_versions;
    std::chrono::system_clock::time_point store_now{};
};

struct store_write_conflict_t
{
    std::chrono::system_clock::time_point store_now{};
};

struct store_write_corrupt_t
{
    std::chrono::system_clock::time_point store_now{};
};

using store_write_result_t =
  std::variant<store_write_applied_t, store_write_conflict_t, store_write_corrupt_t>;

struct store_scan_cursor_t
{
    std::string value;
};

struct store_scan_request_t
{
    std::string prefix;
    std::optional<store_scan_cursor_t> cursor;
    std::uint32_t limit = 100;
};

struct store_scan_item_t
{
    store_key_t key;
    store_value_t value;
};

struct store_scan_page_t
{
    std::vector<store_scan_item_t> items;
    std::optional<store_scan_cursor_t> next_cursor;
    std::chrono::system_clock::time_point store_now{};
};

struct store_scan_expired_t
{
};

using store_scan_result_t = std::variant<store_scan_page_t, store_scan_expired_t>;

class location_store_t
{
  public:
    virtual ~location_store_t () = default;

    virtual task_t<store_read_result_t> read (store_key_t key) = 0;
    virtual task_t<store_write_result_t> write (store_write_request_t request) = 0;
    virtual task_t<store_scan_result_t> scan (store_scan_request_t request) = 0;
};

} // namespace zlink::framework
