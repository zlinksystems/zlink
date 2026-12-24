/* SPDX-License-Identifier: MPL-2.0 */

#include "../support/cpp_source_root.hpp"
#include "../support/read_text_file.hpp"
#include "../support/target_contract_gate.hpp"
#include "../support/test_type_scan.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <filesystem>
#include <iostream>
#include <regex>
#include <string>
#include <string_view>
#include <vector>

namespace
{

using zlink::framework::tests::read_text_file;
using zlink::framework::tests::type_scan::repeated_member_arguments;
using zlink::framework::tests::type_scan::repeated_types;
using zlink::framework::tests::type_scan::scan_types;
using zlink::framework::tests::type_scan::type_scan_t;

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

constexpr std::string_view access_suffix = "_test_access_t";

// Every type below tests/, and the access types that other directories define.
type_scan_t test_types (const std::filesystem::path &root)
{
    type_scan_t scan;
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
        const auto source = read_text_file (entry->path ());
        const auto path = entry->path ().string ();
        if (*entry->path ().lexically_relative (root).begin () == "tests") {
            scan_types (source, path, scan);
        } else if (source.find (access_suffix) != std::string::npos) {
            type_scan_t outside;
            scan_types (source, path, outside);
            std::erase_if (outside.definitions,
                           [] (const auto &type) { return !type.first.ends_with (access_suffix); });
            for (const auto &[name, sites] : outside.definitions)
                scan.definitions[name].insert (sites.begin (), sites.end ());
            scan.unreadable.insert (scan.unreadable.end (), outside.unreadable.begin (),
                                    outside.unreadable.end ());
        }
    }
    return scan;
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

    struct type_sample_t
    {
        const char *rule;
        const char *first;
        const char *second;
        std::vector<std::string> repeated; // names that two files define
    };
    const std::vector<type_sample_t> type_samples{
      {"struct, class, union and enum count",
       "struct a {}; class b {}; union c {}; enum d {};",
       "class a final : base<int> {}; struct b {}; union c {}; enum class d : int {};",
       {"a", "b", "c", "d"}},
      {"an access type counts",
       "struct sample_test_access_t {};",
       "class sample_test_access_t final : base_t {};",
       {"sample_test_access_t"}},
      {"the name includes its namespaces",
       "namespace a::b { struct x {}; } namespace c { struct y {}; }",
       "namespace a { inline namespace b { struct x {}; } struct y {}; } struct a::b::z {};",
       {"a::b::x"}},
      {"a qualified definition is in its namespace",
       "namespace a { template <> struct t<x> {}; }",
       "template <> struct a::t<x> {};",
       {"a::t<x>"}},
      {"extern \"C\" is no namespace", "extern \"C\" { struct x {}; }", "struct x {};", {"x"}},
      {"an unnamed namespace is private to its file",
       "namespace { struct x {}; } namespace a { namespace { struct y {}; } struct z {}; }",
       "namespace { struct x {}; namespace a { struct z {}; } } namespace a { struct y {}; }",
       {}},
      {"a declaration or a friend is no definition",
       "struct x; class y; enum class z : int; struct a { friend struct x; };",
       "struct x {}; class y {}; enum class z : int {};",
       {}},
      {"a type inside a type or a function is not counted",
       "struct a { struct x {}; enum y {}; }; void f () { struct z {}; }",
       "struct b { struct x {}; enum y {}; }; int g (options o = {}) { struct z {}; }",
       {}},
      {"a function or a variable of a type is not a type",
       "struct x f () { return {}; } struct y v = {1}; auto l = [] (struct z *) {};",
       "struct x {}; struct y {}; struct z {};",
       {}},
      {"comments, literals and directives are not code",
       "// struct x {\n/* struct x { */ auto a = \"struct x {\"; auto b = R\"q(\" struct x {)q\";\n"
       "#define X struct x { \\\n  struct x {\nauto c = '{'; auto d = 1'000'000;",
       "struct x {};",
       {}},
      {"a specialization is named with its arguments",
       "template <> struct t<x> {}; template <> struct t<y, 1> {}; template <class T> struct t<T "
       "*> {};",
       "template <> struct t<z> {}; template <> struct t<y,1> {};",
       {"t<y,1>"}},
      {"a specialization for an unnamed namespace's type is private",
       "namespace { struct x {}; } template <> struct a::t<x> {}; template <> struct a::t<b::x> "
       "{};",
       "namespace { struct x {}; } template <> struct a::t<x> {}; template <> struct a::t<b::x> "
       "{};",
       {"a::t<b::x>"}},
      {"a constrained template counts",
       "template <class T> requires requires (T t) { t.f (); } struct x {};",
       "template <class T> requires (sizeof (T) > 1) struct [[nodiscard]] x {};",
       {"x"}},
      {"two branches of one file are one definition",
       "#if A\nstruct x {};\n#elif B\nstruct x { int y; };\n#else\nstruct x {};\n#endif\n",
       "",
       {}}};
    for (const auto &sample : type_samples) {
        type_scan_t scan;
        scan_types (sample.first, "first.cpp", scan);
        scan_types (sample.second, "second.hpp", scan);
        std::vector<std::string> repeated;
        for (const auto &[name, sites] : scan.definitions) {
            if (sites.size () > 1)
                repeated.push_back (name);
        }
        gate.require (repeated == sample.repeated && scan.unreadable.empty (), "CPP-TEST-TYPE-01",
                      std::string ("sample: ") + sample.rule);
    }

    type_scan_t two_files;
    scan_types ("struct x;\n\nstruct x\n{\n};\n", "first.cpp", two_files);
    scan_types ("class x final : base_t {};\n", "second.hpp", two_files);
    gate.require (
      repeated_types (two_files)
        == std::vector<std::string>{"x is defined in 2 files:\n  first.cpp:3\n  second.hpp:1"},
      "CPP-TEST-TYPE-01", "a second definition must be reported with both sites");

    for (const auto *shape :
         {"MACRO (a) struct x {};", "struct MACRO x {};", "struct x {", "struct x {}; }",
          "#if A\nnamespace a {\n#endif\nstruct x {};\n}", "#if A\nstruct x {};",
          "#if A\nvoid f (\n#else\nvoid g (\n#endif\nint) {} struct x {};"}) {
        type_scan_t scan;
        scan_types (shape, "shape.cpp", scan);
        gate.require (scan.unreadable.size () == 1, "CPP-TEST-TYPE-01",
                      std::string ("a shape the scan cannot follow must be reported: ") + shape);
    }

    type_scan_t two_handlers;
    scan_types ("namespace {\nstruct room_t { void sent (); void left (); };\n}\n"
                "namespace a { struct hall_t { void sent (); }; }\n"
                "void f () { add<&room_t::sent> (); add<int, &room_t::left> (); }\n"
                "void g () { add<&a::hall_t::sent> (); call (&room_t::left); }\n",
                "first.cpp", two_handlers);
    scan_types ("namespace { struct room_t { void sent (); void left (); }; }\n"
                "void f () { add<&room_t::sent, 1> (); call (&room_t::left); }\n"
                "void g () { add<&a::hall_t::sent> (); }\n",
                "second.cpp", two_handlers);
    gate.require (repeated_member_arguments (two_handlers)
                    == std::vector<std::string>{
                      "room_t::sent is a template argument in 2 files:\n  first.cpp:5\n"
                      "  second.cpp:2"},
                  "CPP-TEST-TYPE-02",
                  "only a member of an unnamed namespace's type in two files must be reported");
    gate.require (two_handlers.unnamed_member_arguments.contains ("room_t::left")
                    && !two_handlers.unnamed_member_arguments.contains ("a::hall_t::sent"),
                  "CPP-TEST-TYPE-02", "every template argument position of such a member counts");

    const auto types = test_types (root);
    gate.require (
      std::any_of (types.definitions.begin (), types.definitions.end (),
                   [] (const auto &type) { return type.first.ends_with (access_suffix); }),
      "CPP-TEST-TYPE-01", "no test access type found below " + root.string ());
    for (const auto &site : types.unreadable)
        gate.require (false, "CPP-TEST-TYPE-01", site);
    for (const auto &repeated : repeated_types (types))
        gate.require (false, "CPP-TEST-TYPE-01", repeated);
    gate.require (!types.unnamed_member_arguments.empty (), "CPP-TEST-TYPE-02",
                  "no member of an unnamed namespace's type is a template argument below "
                    + root.string ());
    for (const auto &repeated : repeated_member_arguments (types))
        gate.require (false, "CPP-TEST-TYPE-02", repeated);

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
    std::cout << "source scan gate satisfied; test types: " << types.definitions.size () << '\n';
    return 0;
}
