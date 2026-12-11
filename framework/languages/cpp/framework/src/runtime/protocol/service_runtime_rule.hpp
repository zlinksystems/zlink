/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include "service_wire_validator.generated.hpp"

namespace zlink::framework::runtime::protocol::service_wire
{

template <class T>
consteval T runtime_rule_value (std::string_view name, std::size_t field)
{
    for (const auto &rule : RUNTIME_RULES) {
        if (rule.name == name)
            return std::get<T> (rule.tuple[field]);
    }
    throw "Unknown service runtime rule";
}

} // namespace zlink::framework::runtime::protocol::service_wire
