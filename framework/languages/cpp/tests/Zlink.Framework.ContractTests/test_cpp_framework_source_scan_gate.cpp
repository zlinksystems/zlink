/* SPDX-License-Identifier: MPL-2.0 */

#include "../support/cpp_source_root.hpp"
#include "../support/read_text_file.hpp"
#include "../support/target_contract_gate.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <filesystem>
#include <iostream>
#include <map>
#include <regex>
#include <string>
#include <utility>
#include <vector>

namespace
{

using zlink::framework::tests::read_text_file;

// GCC 13 evaluates a co_await operand of ||, && or ?: even when the other
// operand already decides the result, so a guarded null dereference runs.
// Runtime sources split such awaits into if statements.
std::vector<std::string> short_circuit_awaits_in_text (const std::string &text,
                                                       const std::string &path)
{
    static const std::regex same_line (R"((\|\||&&|\?)[^;]*co_await)");
    static const std::regex continued (R"(^\s*(\|\||&&|\?|:)\s*[!(]*\s*co_await)");
    std::vector<std::string> found;
    std::size_t line_number = 0;
    std::size_t start = 0;
    bool open_operand = false;
    long operand_depth = 0;
    long parenthesis_depth = 0;
    while (start < text.size ()) {
        const auto end = text.find ('\n', start);
        const auto line = text.substr (start, end == std::string::npos ? end : end - start);
        ++line_number;
        bool awaited_operand = false;
        for (std::size_t index = 0; index < line.size (); ++index) {
            if (open_operand && line.compare (index, 8, "co_await") == 0)
                awaited_operand = true;
            if (open_operand
                && ((line[index] == ',' && parenthesis_depth == operand_depth)
                    || (line[index] == ':' && parenthesis_depth == operand_depth)
                    || line[index] == ';'
                    || (line[index] == ')' && parenthesis_depth <= operand_depth)))
                open_operand = false;
            if (line.compare (index, 2, "||") == 0 || line.compare (index, 2, "&&") == 0
                || line[index] == '?') {
                open_operand = true;
                operand_depth = parenthesis_depth;
                index += line[index] == '?' ? 0 : 1;
            }
            if (line[index] == '(')
                ++parenthesis_depth;
            else if (line[index] == ')')
                --parenthesis_depth;
        }
        if (std::regex_search (line, same_line) || std::regex_search (line, continued)
            || awaited_operand)
            found.push_back (path + ":" + std::to_string (line_number));
        if (end == std::string::npos)
            break;
        start = end + 1;
    }
    return found;
}

std::vector<std::string> short_circuit_awaits (const std::filesystem::path &root)
{
    std::vector<std::string> found;
    for (const auto &entry : std::filesystem::recursive_directory_iterator (root)) {
        const auto ext = entry.path ().extension ();
        if (!entry.is_regular_file () || (ext != ".hpp" && ext != ".cpp"))
            continue;
        auto sites =
          short_circuit_awaits_in_text (read_text_file (entry.path ()), entry.path ().string ());
        found.insert (found.end (), sites.begin (), sites.end ());
    }
    return found;
}

// Per-message success traces must not construct even a lazy builder while Off.
// Require an adjacent live guard; a mode snapshot at callback registration is
// insufficient because the level may change before the callback runs.
std::vector<std::string> ungated_message_flow_calls (const std::filesystem::path &root)
{
    const std::regex call (
      R"((?:^|\n)[ \t]*((?:(?:[a-zA-Z_]\w*::)*[a-zA-Z_]\w*(?:\s*\([^;\n]*\))?\s*\.(?:trace|trace_bound_session_send_stage)|(?:detail::)?(?:report_actor_dispatch_stage_trace_lazy|report_actor_handoff_request_trace|trace_detached_bound_session_send_stage|trace_bound_session_send_stage))\s*\())");
    const std::regex guard (
      R"(if\s*\([^;{}]*(?:\.enabled(?:_for)?|trace_bound_session_send_stage_enabled)\s*\([^;{}]*\)[^;{}]*\)\s*\{\s*$)");
    const auto guarded = [&guard] (const std::string &source, std::size_t start) {
        // Only the immediately enclosing statement can guard this builder.
        // Avoid rescanning the entire file prefix for every trace call.
        const auto open = source.rfind ('{', start);
        const auto boundary = open == std::string::npos || open == 0
                                ? std::string::npos
                                : source.find_last_of (";{}", open - 1);
        const auto begin = boundary == std::string::npos ? 0 : boundary + 1;
        return std::regex_search (source.substr (begin, start - begin), guard);
    };
    std::vector<std::string> found;
    for (const auto &entry : std::filesystem::recursive_directory_iterator (root)) {
        const auto ext = entry.path ().extension ();
        if (!entry.is_regular_file () || (ext != ".hpp" && ext != ".cpp"))
            continue;
        const auto source = read_text_file (entry.path ());
        for (auto it = std::sregex_iterator (source.begin (), source.end (), call);
             it != std::sregex_iterator (); ++it) {
            const auto start = static_cast<std::size_t> (it->position (1));
            const auto args = start + static_cast<std::size_t> (it->length (1));
            const auto builder = source.find ("[", args);
            const auto end = source.find (';', args);
            const auto arguments = source.substr (args, std::min (builder, end) - args);
            // Failure/drop transitions retain their lazy construction contract.
            if (arguments.find ("message_flow_outcome_t::dropped") != std::string::npos
                || arguments.find ("message_flow_outcome_t::backpressured") != std::string::npos
                || arguments.find ("message_flow_result_t::failed") != std::string::npos)
                continue;
            // Forwarding an existing builder constructs no event or lambda.
            if (arguments.find ("std::forward<BuildResult>") != std::string::npos)
                continue;
            // Actor transfer markers are rare lifecycle transitions; their
            // named builder is intentionally lazy, like failure transitions.
            if (arguments.find ("transfer_id, build_event") != std::string::npos)
                continue;
            // RouteMesh's shared builder is checked through its callers below.
            if (entry.path ().filename () == "route_packet_dispatcher.cpp")
                continue;
            if (!guarded (source, start)) {
                const auto line = 1 + std::count (source.begin (), source.begin () + start, '\n');
                found.push_back (entry.path ().string () + ":" + std::to_string (line));
            }
        }
        if (entry.path ().filename () == "route_packet_dispatcher.cpp") {
            const std::regex route_call (R"(\n[ \t]*trace_route_flow\s*\()");
            for (auto it = std::sregex_iterator (source.begin (), source.end (), route_call);
                 it != std::sregex_iterator (); ++it) {
                const auto start = static_cast<std::size_t> (it->position ());
                if (!guarded (source, start)) {
                    const auto line =
                      2 + std::count (source.begin (), source.begin () + start, '\n');
                    found.push_back (entry.path ().string () + ":" + std::to_string (line));
                }
            }
        }
    }
    return found;
}

// The product names each friend type that opens private state to tests, so two
// test sources that define the same name break the one definition rule as soon
// as one executable links both. The linker keeps either one without a warning.
using test_access_definitions_t = std::map<std::string, std::vector<std::string>>;

void collect_test_access_definitions (const std::string &text,
                                      const std::string &path,
                                      test_access_definitions_t &definitions)
{
    static const std::string suffix = "_test_access_t";
    // A friend or forward declaration ends in ';' and matches neither pattern.
    static const std::regex head (R"([ \t]*(?:struct|class)\s+(?:\w+::)*(\w+))");
    static const std::regex body (R"(\s*(?:final\b\s*)?(?:\{|:[^:]))");
    for (auto found = text.find (suffix); found != std::string::npos;
         found = text.find (suffix, found + suffix.size ())) {
        const auto name_end = found + suffix.size ();
        const auto newline = text.rfind ('\n', found);
        const auto line_start = newline == std::string::npos ? 0 : newline + 1;
        const auto declaration = text.substr (line_start, name_end - line_start);
        std::smatch name;
        if (!std::regex_match (declaration, name, head)
            || !std::regex_search (text.begin () + static_cast<std::ptrdiff_t> (name_end),
                                   text.end (), body, std::regex_constants::match_continuous))
            continue;
        const auto line =
          1 + std::count (text.begin (), text.begin () + static_cast<std::ptrdiff_t> (found), '\n');
        definitions[name[1].str ()].push_back (path + ":" + std::to_string (line));
    }
}

std::vector<std::string>
repeated_test_access_definitions (const test_access_definitions_t &definitions)
{
    std::vector<std::string> repeated;
    for (const auto &[name, sites] : definitions) {
        if (sites.size () < 2)
            continue;
        auto message = name + " is defined " + std::to_string (sites.size ()) + " times:";
        for (const auto &site : sites)
            message += "\n  " + site;
        repeated.push_back (std::move (message));
    }
    return repeated;
}

test_access_definitions_t test_access_definitions (const std::filesystem::path &root)
{
    test_access_definitions_t definitions;
    for (auto entry = std::filesystem::recursive_directory_iterator (root);
         entry != std::filesystem::recursive_directory_iterator (); ++entry) {
        if (entry->is_directory ()) {
            // Build trees and tool caches directly below the root hold no sources of ours.
            const auto name = entry->path ().filename ().string ();
            if (entry.depth () == 0 && (name.starts_with ("build") || name.starts_with (".")))
                entry.disable_recursion_pending ();
            continue;
        }
        const auto ext = entry->path ().extension ();
        if (!entry->is_regular_file () || (ext != ".hpp" && ext != ".h" && ext != ".cpp"))
            continue;
        collect_test_access_definitions (read_text_file (entry->path ()), entry->path ().string (),
                                         definitions);
    }
    return definitions;
}

using zlink::framework::tests::gate_t;

} // namespace

int main ()
{
    const std::filesystem::path root = zlink::framework::test::cpp_source_root ();
    const auto include_root = root / "framework/include";

    for (const auto &required : {include_root, root / "framework/src", root / "tests"}) {
        if (!std::filesystem::exists (required)) {
            std::cerr << "source scan root is missing: " << required << '\n';
            return 1;
        }
    }

    gate_t gate;

    const auto nested_argument = short_circuit_awaits_in_text ("if (f (a |"
                                                               "| b,\n    co_"
                                                               "await g ()));\n",
                                                               "nested-argument.cpp");
    gate.require (nested_argument.empty (), "GCC-COAWAIT-01",
                  "co_await in a later call argument is not the short-circuit operand");

    const auto awaited_operand = short_circuit_awaits_in_text ("if (a &"
                                                               "& f (\n    co_"
                                                               "await g ()));\n",
                                                               "awaited-operand.cpp");
    gate.require (awaited_operand == std::vector<std::string>{"awaited-operand.cpp:2"},
                  "GCC-COAWAIT-01", "co_await inside a continued operand must be reported");

    test_access_definitions_t access_sample;
    collect_test_access_definitions ("struct sample_test_access_t;\n"
                                     "    friend struct sample_test_access_t;\n"
                                     "// struct sample_test_access_t {\n"
                                     "sample_test_access_t::open (value);\n"
                                     "struct sample_test_access_t\n{\n};\n",
                                     "first.cpp", access_sample);
    gate.require (access_sample
                      == test_access_definitions_t{{"sample_test_access_t", {"first.cpp:5"}}}
                    && repeated_test_access_definitions (access_sample).empty (),
                  "CPP-TEST-ACCESS-01", "one definition among declarations must be accepted");
    collect_test_access_definitions ("class sample_test_access_t final : base_t {};\n",
                                     "second.hpp", access_sample);
    gate.require (repeated_test_access_definitions (access_sample)
                    == std::vector<std::string>{"sample_test_access_t is defined 2 times:"
                                                "\n  first.cpp:5\n  second.hpp:1"},
                  "CPP-TEST-ACCESS-01", "a second definition must be reported with both sites");

    const auto access_definitions = test_access_definitions (root);
    gate.require (!access_definitions.empty (), "CPP-TEST-ACCESS-01",
                  "no test access definition found below " + root.string ());
    for (const auto &repeated : repeated_test_access_definitions (access_definitions))
        gate.require (false, "CPP-TEST-ACCESS-01", repeated);

    /* CPP-OBS-004 — spec 26 §5: the live call-site gate precedes the
     * per-message event builder, including callbacks and shared RouteMesh calls. */
    const auto ungated_flow_calls = ungated_message_flow_calls (root / "framework/src");
    for (const auto &site : ungated_flow_calls)
        gate.require (false, "CPP-OBS-004", "ungated per-message trace: " + site);

    for (const auto &scanned : {root / "framework/src", include_root}) {
        for (const auto &site : short_circuit_awaits (scanned))
            gate.require (false, "GCC-COAWAIT-01",
                          "co_await inside a short-circuit or conditional operand: " + site);
    }

    if (gate.failures != 0) {
        std::cerr << "source scan gate failures: " << gate.failures << '\n';
        return 1;
    }
    std::cout << "source scan gate satisfied\n";
    return 0;
}
