/* SPDX-License-Identifier: Elastic-2.0 */
#pragma once

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <map>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace zlink::framework::tests::type_scan
{
// CPP-TEST-TYPE-01: a test type outside an unnamed namespace is defined in one file only.
// Two different definitions of one name break the one definition rule as soon as one
// executable links both. The linker keeps one copy of their inline and template code
// without a warning. The friend types that the product names (*_test_access_t) can never
// be in an unnamed namespace, so they are where this happens most easily.
//
// CPP-TEST-TYPE-02: a member of a type in an unnamed namespace is a template argument
// (add_handler<&room_t::sent>) in one file only. GCC gives such an instantiation external
// linkage under a name that is the same in every file, so the linker keeps one copy and
// the other file runs a member of a type it does not have.

// An identifier, a number, "::", "\"\"" for any literal, "#if", "#else" or "#endif" for a
// conditional, or one other character. Comments and other directives leave no token.
struct token_t
{
    std::string_view text;
    std::size_t line;
};

inline bool is_word (std::string_view text)
{
    return !text.empty ()
           && (std::isalnum (static_cast<unsigned char> (text[0])) || text[0] == '_');
}

inline std::vector<token_t> cpp_tokens (std::string_view text)
{
    static constexpr std::array raw_prefixes{std::string_view ("R"), std::string_view ("LR"),
                                             std::string_view ("uR"), std::string_view ("UR"),
                                             std::string_view ("u8R")};
    std::vector<token_t> tokens;
    std::size_t line = 1;
    std::size_t at = 0;
    bool line_is_blank = true;
    const auto skip_to = [&] (std::size_t end) {
        end = std::min (end, text.size ());
        line += static_cast<std::size_t> (std::count (
          text.begin () + static_cast<long> (at), text.begin () + static_cast<long> (end), '\n'));
        at = end;
    };
    const auto after = [&] (std::string_view closing, std::size_t from) {
        const auto found = text.find (closing, from);
        return found == std::string_view::npos ? text.size () : found + closing.size ();
    };
    const auto word_end = [&] (std::size_t from) {
        while (from < text.size () && is_word (text.substr (from, 1)))
            ++from;
        return from;
    };
    while (at < text.size ()) {
        const char next = text[at];
        const auto rest = text.substr (at);
        if (next == '\n' || next == ' ' || next == '\t' || next == '\f' || next == '\v') {
            line_is_blank = line_is_blank || next == '\n';
            skip_to (at + 1);
        } else if (rest.starts_with ("//")) {
            at = std::min (text.find ('\n', at), text.size ());
        } else if (rest.starts_with ("/*")) {
            skip_to (after ("*/", at + 2));
        } else if (next == '#' && line_is_blank) {
            const auto name = std::min (text.find_first_not_of (" \t", at + 1), text.size ());
            const auto directive = text.substr (name, word_end (name) - name);
            if (directive.starts_with ("if"))
                tokens.push_back ({"#if", line});
            else if (directive.starts_with ("el"))
                tokens.push_back ({"#else", line});
            else if (directive == "endif")
                tokens.push_back ({"#endif", line});
            while (at < text.size () && text[at] != '\n') {
                if (text.substr (at).starts_with ("/*"))
                    skip_to (after ("*/", at + 2));
                else
                    skip_to (at + (text[at] == '\\' ? 2 : 1));
            }
        } else {
            line_is_blank = false;
            const auto start_line = line;
            if (next == '"' || next == '\'') {
                auto end = at + 1;
                while (end < text.size () && text[end] != next)
                    end += text[end] == '\\' ? 2 : 1;
                skip_to (end + 1);
                tokens.push_back ({"\"\"", start_line});
            } else if (is_word (rest)) {
                auto end = word_end (at);
                // 1'000 is one number.
                while (std::isdigit (static_cast<unsigned char> (next)) && end + 1 < text.size ()
                       && text[end] == '\'' && is_word (text.substr (end + 1, 1)))
                    end = word_end (end + 1);
                const auto word = text.substr (at, end - at);
                if (end < text.size () && text[end] == '"'
                    && std::find (raw_prefixes.begin (), raw_prefixes.end (), word)
                         != raw_prefixes.end ()) {
                    const auto open = std::min (text.find ('(', end), text.size ());
                    const auto closing =
                      ")" + std::string (text.substr (end + 1, open - end - 1)) + "\"";
                    skip_to (after (closing, open));
                    tokens.push_back ({"\"\"", start_line});
                } else {
                    tokens.push_back ({word, start_line});
                    at = end;
                }
            } else {
                const std::size_t length = rest.starts_with ("::") ? 2 : 1;
                tokens.push_back ({text.substr (at, length), start_line});
                at += length;
            }
        }
    }
    return tokens;
}

// The index after the bracket that closes the one at `open`, or the end without one.
inline std::size_t after_group (const std::vector<token_t> &tokens, std::size_t open)
{
    const auto opening = tokens[open].text;
    const std::string_view closing = opening == "(" ? ")" : opening == "[" ? "]" : ">";
    for (auto at = open + 1; at < tokens.size ();) {
        const auto text = tokens[at].text;
        if (text == closing)
            return at + 1;
        at = text == "(" || text == "[" || text == opening ? after_group (tokens, at) : at + 1;
    }
    return tokens.size ();
}

// Skips [[...]], alignas (...), __declspec (...) and __attribute__ ((...)).
inline std::size_t after_attributes (const std::vector<token_t> &tokens, std::size_t at)
{
    while (at < tokens.size ()) {
        const auto text = tokens[at].text;
        const bool named = text == "alignas" || text == "__declspec" || text == "__attribute__";
        if (named && at + 1 < tokens.size () && tokens[at + 1].text == "(")
            at = after_group (tokens, at + 1);
        else if (text == "[")
            at = after_group (tokens, at);
        else
            break;
    }
    return at;
}

// What the tokens in front of a '{' at namespace scope open.
struct opened_t
{
    enum class kind_t
    {
        named_namespace, // `name` is empty for extern "C"
        unnamed_namespace,
        type,
        other,
        unreadable
    };
    kind_t kind = kind_t::other;
    std::vector<std::string_view> name;
};

inline opened_t opened_by (const std::vector<token_t> &head)
{
    using kind_t = opened_t::kind_t;
    const auto text = [&] (std::size_t at) {
        return at < head.size () ? head[at].text : std::string_view ();
    };
    if (head.size () == 2 && text (0) == "extern" && text (1) == "\"\"")
        return {kind_t::named_namespace, {}};
    if (const std::size_t first = text (0) == "inline" ? 1 : 0; text (first) == "namespace") {
        opened_t result{kind_t::unnamed_namespace, {}};
        for (auto at = after_attributes (head, first + 1); at < head.size (); ++at) {
            if (!is_word (text (at)) && text (at) != "::")
                return {kind_t::unreadable, {}};
            result.kind = kind_t::named_namespace;
            if (text (at) != "inline")
                result.name.push_back (text (at));
        }
        return result;
    }

    // Find the type keyword outside brackets. Only specifiers may stand before it.
    static constexpr std::array specifiers{
      std::string_view ("typedef"),   std::string_view ("static"),   std::string_view ("const"),
      std::string_view ("constexpr"), std::string_view ("inline"),   std::string_view ("extern"),
      std::string_view ("volatile"),  std::string_view ("constinit")};
    std::size_t at = 0;
    bool only_specifiers = true;
    bool constrained = false;
    while (at < head.size () && text (at) != "struct" && text (at) != "class"
           && text (at) != "union" && text (at) != "enum") {
        if (text (at) == "template") {
            at = text (at + 1) == "<" ? after_group (head, at + 1) : at + 1;
            continue;
        }
        if (const auto next = after_attributes (head, at); next != at) {
            at = next;
            continue;
        }
        constrained = constrained || text (at) == "requires";
        only_specifiers = only_specifiers
                          && (constrained
                              || std::find (specifiers.begin (), specifiers.end (), text (at))
                                   != specifiers.end ());
        if (text (at) == "(") {
            at = after_group (head, at);
        } else if (text (at) == "<") {
            // An unmatched '<' is the name of an operator.
            const auto next = after_group (head, at);
            at = next < head.size () ? next : at + 1;
        } else {
            ++at;
        }
    }
    if (at >= head.size ())
        return {};
    if (!only_specifiers)
        return {kind_t::unreadable, {}};

    const bool is_enum = text (at) == "enum";
    ++at;
    if (is_enum && (text (at) == "class" || text (at) == "struct"))
        ++at;
    at = after_attributes (head, at);
    opened_t result{kind_t::type, {}};
    if (text (at) == "::")
        ++at;
    while (is_word (text (at))) {
        auto end = at + 1;
        if (text (end) == "<")
            end = after_group (head, end);
        for (; at < end; ++at)
            result.name.push_back (text (at));
        if (text (at) != "::")
            break;
        result.name.push_back (text (at++));
    }
    if (text (at) == "final")
        ++at;
    if (at >= head.size () || text (at) == ":")
        return result.name.empty () ? opened_t{} : result;
    // `struct x function (...) {` and `struct x value = {` define no type.
    for (; at < head.size () && text (at) != ":"; ++at) {
        if (text (at) == "(" || text (at) == "=")
            return {};
    }
    return {kind_t::unreadable, {}};
}

inline std::string joined (const std::vector<std::string_view> &tokens)
{
    std::string result;
    for (const auto token : tokens) {
        if (!result.empty () && is_word (token) && is_word (result.substr (result.size () - 1)))
            result += ' ';
        result += token;
    }
    return result;
}

// Whether the name of a type depends on a type of an unnamed namespace: a specialization
// for one (dto_traits<dto>) or a member of one (fixture_t::state_t) is as local as that type.
inline bool names_unnamed_type (const std::vector<std::string_view> &name,
                                const std::vector<std::string> &unnamed_types)
{
    std::string chain;
    bool in_arguments = false;
    for (std::size_t at = 0; at < name.size (); ++at) {
        if (!is_word (name[at]) && name[at] != "::") {
            in_arguments = true;
            chain.clear ();
            continue;
        }
        chain += name[at];
        const bool followed = at + 1 < name.size () && name[at + 1] == "::";
        if (!is_word (name[at]) || (!in_arguments && !followed))
            continue;
        for (const auto &type : unnamed_types) {
            if (type == chain || type.ends_with ("::" + chain))
                return true;
        }
    }
    return false;
}

struct type_scan_t
{
    // Name with its namespaces -> file -> line of the first definition in that file.
    std::map<std::string, std::map<std::string, std::size_t>> definitions;
    // The same for each member of an unnamed namespace's type that is a template argument.
    std::map<std::string, std::map<std::string, std::size_t>> unnamed_member_arguments;
    std::vector<std::string> unreadable;
};

// Records every `<&type::member` and `&type::member>` whose type is in `unnamed_types`.
inline void scan_member_arguments (const std::vector<token_t> &tokens,
                                   const std::vector<std::string> &unnamed_types,
                                   const std::string &path,
                                   type_scan_t &scan)
{
    for (std::size_t at = 1; at < tokens.size (); ++at) {
        if (tokens[at].text != "&")
            continue;
        auto end = at + 1;
        std::string type;
        std::string member;
        while (end < tokens.size () && is_word (tokens[end].text)) {
            if (!member.empty ())
                type += (type.empty () ? "" : "::") + member;
            member = tokens[end++].text;
            if (end >= tokens.size () || tokens[end].text != "::")
                break;
            ++end;
        }
        if (type.empty () || end >= tokens.size ()
            || (tokens[at - 1].text != "<" && tokens[end].text != ">"))
            continue;
        for (const auto &unnamed : unnamed_types) {
            if (unnamed == type || unnamed.ends_with ("::" + type)) {
                scan.unnamed_member_arguments[unnamed + "::" + member].emplace (path,
                                                                                tokens[at].line);
                break;
            }
        }
    }
}

// Follows braces only. A shape it cannot follow is reported, not skipped.
inline void scan_types (const std::string &source, const std::string &path, type_scan_t &scan)
{
    struct nesting_t
    {
        std::vector<std::string> namespaces; // "" for extern "C"
        std::size_t unnamed_depth = 0;       // namespaces.size () at the outermost unnamed one
        std::size_t body_depth = 0;

        bool same_depth (const nesting_t &other) const
        {
            return namespaces.size () == other.namespaces.size () && body_depth == other.body_depth;
        }
    };
    struct conditional_t
    {
        nesting_t before;
        std::vector<nesting_t> branches;
    };
    nesting_t nesting;
    std::vector<conditional_t> conditionals;
    std::vector<token_t> head;
    std::vector<std::string> unnamed_types;
    std::size_t open_parentheses = 0;

    const auto unreadable = [&] (std::size_t line, const char *reason) {
        scan.unreadable.push_back (path + ":" + std::to_string (line) + ": " + reason);
    };
    const auto tokens = cpp_tokens (source);
    for (const auto &token : tokens) {
        const auto text = token.text;
        if (text == "#if") {
            conditionals.push_back ({nesting, {}});
        } else if (text == "#else" || text == "#endif") {
            if (conditionals.empty ())
                return unreadable (token.line, "a conditional ends that never started");
            // Each branch starts at the same braces and has to end at the same braces.
            auto &conditional = conditionals.back ();
            conditional.branches.push_back (nesting);
            if (text == "#else") {
                nesting = conditional.before;
                continue;
            }
            if (conditional.branches.size () == 1)
                conditional.branches.push_back (conditional.before);
            for (const auto &branch : conditional.branches) {
                if (!branch.same_depth (nesting))
                    return unreadable (token.line,
                                       "the branches of a conditional differ in braces");
            }
            conditionals.pop_back ();
        } else if (nesting.body_depth != 0) {
            if (text == "{") {
                ++nesting.body_depth;
            } else if (text == "}" && --nesting.body_depth == 0 && open_parentheses == 0) {
                head.clear ();
            }
        } else if (text == "{" && open_parentheses != 0) {
            ++nesting.body_depth; // a default argument; the declaration goes on
        } else if (text == "{") {
            using kind_t = opened_t::kind_t;
            const auto opened = opened_by (head);
            const auto line = head.empty () ? token.line : head.front ().line;
            if (opened.kind == kind_t::unreadable)
                return unreadable (line, "the declaration in front of a brace is not understood");
            if (opened.kind == kind_t::named_namespace
                || opened.kind == kind_t::unnamed_namespace) {
                nesting.namespaces.push_back (joined (opened.name));
                if (opened.kind == kind_t::unnamed_namespace && nesting.unnamed_depth == 0)
                    nesting.unnamed_depth = nesting.namespaces.size ();
                head.clear ();
                continue;
            }
            if (opened.kind == kind_t::type) {
                std::string name;
                for (const auto &outer : nesting.namespaces)
                    name += outer.empty () ? "" : outer + "::";
                name += joined (opened.name);
                if (nesting.unnamed_depth != 0)
                    unnamed_types.push_back (std::move (name));
                else if (!names_unnamed_type (opened.name, unnamed_types))
                    scan.definitions[name].emplace (path, line);
            }
            ++nesting.body_depth;
        } else if (text == "}") {
            if (nesting.namespaces.empty () || open_parentheses != 0)
                return unreadable (token.line, "a brace closes that never opened here");
            if (nesting.unnamed_depth == nesting.namespaces.size ())
                nesting.unnamed_depth = 0;
            nesting.namespaces.pop_back ();
            head.clear ();
        } else if (text == ";" && open_parentheses == 0) {
            head.clear ();
        } else {
            if (text == "(")
                ++open_parentheses;
            else if (text == ")" && open_parentheses != 0)
                --open_parentheses;
            head.push_back (token);
        }
    }
    if (nesting.body_depth != 0 || !nesting.namespaces.empty () || !conditionals.empty ()
        || open_parentheses != 0)
        unreadable (1, "a bracket or a conditional is still open at the end of the file");
    scan_member_arguments (tokens, unnamed_types, path, scan);
}

inline std::vector<std::string>
repeated_names (const std::map<std::string, std::map<std::string, std::size_t>> &names,
                std::string_view what)
{
    std::vector<std::string> repeated;
    for (const auto &[name, sites] : names) {
        if (sites.size () < 2)
            continue;
        auto message =
          name + " is " + std::string (what) + " in " + std::to_string (sites.size ()) + " files:";
        for (const auto &[path, line] : sites)
            message += "\n  " + path + ":" + std::to_string (line);
        repeated.push_back (std::move (message));
    }
    return repeated;
}

inline std::vector<std::string> repeated_types (const type_scan_t &scan)
{
    return repeated_names (scan.definitions, "defined");
}

inline std::vector<std::string> repeated_member_arguments (const type_scan_t &scan)
{
    return repeated_names (scan.unnamed_member_arguments, "a template argument");
}
} // namespace zlink::framework::tests::type_scan
