/* SPDX-License-Identifier: Elastic-2.0 */

// The main of an executable that holds many tests. One process runs one test:
//
//   zlink_cpp_framework_tests test_cpp_framework_<name> [arguments of that test]
//
// The table of tests comes from cmake/zlink-cpp-test-programs.cmake.

#include "zlink_gtest_runner.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <iostream>
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#define ZLINK_TEST_PROGRAM_ENTRY(name, main_function, ...) int name##_main (int, char **);
#include "test_programs.inc"
#undef ZLINK_TEST_PROGRAM_ENTRY

namespace
{
struct test_program_t
{
    std::string_view name;
    int (*main_function) (int, char **); // nullptr when the test is GoogleTest cases
    std::vector<std::string_view> case_files;
};

const std::vector<test_program_t> &test_programs ()
{
    static const std::vector<test_program_t> programs{
#define ZLINK_TEST_PROGRAM_ENTRY(name, main_function, ...) {#name, main_function, {__VA_ARGS__}},
#include "test_programs.inc"
#undef ZLINK_TEST_PROGRAM_ENTRY
    };
    return programs;
}

// Carries the selection to a process that a test starts from this executable without
// the name: async_task runs argv[0] with its own arguments, and a GoogleTest death test
// repeats the arguments that are left after the name is taken out.
constexpr const char *selection_variable = "ZLINK_TEST_PROGRAM";

const test_program_t *find_program (std::string_view name)
{
    const auto &programs = test_programs ();
    const auto found =
      std::find_if (programs.begin (), programs.end (),
                    [name] (const test_program_t &program) { return program.name == name; });
    return found == programs.end () ? nullptr : &*found;
}

const test_program_t *select_program (int &argc, char **argv)
{
    if (argc > 1) {
        if (const auto *named = find_program (argv[1])) {
            // The null pointer in argv[argc] moves with the arguments.
            std::copy (argv + 2, argv + argc + 1, argv + 1);
            --argc;
            return named;
        }
    }
    const char *const inherited = std::getenv (selection_variable);
    return inherited ? find_program (inherited) : nullptr;
}

void export_selection (const test_program_t &selected)
{
    const std::string name (selected.name);
#ifdef _WIN32
    _putenv_s (selection_variable, name.c_str ());
#else
    setenv (selection_variable, name.c_str (), 1);
#endif
}

// ccache rewrites the directory in __FILE__ (CCACHE_BASEDIR), so only the name identifies a file.
std::string_view file_name (std::string_view path)
{
    return path.substr (path.find_last_of ("/\\") + 1);
}

// Excludes the cases of every other test and keeps the filter the caller gave.
bool select_cases (const test_program_t &selected)
{
    std::map<std::string_view, const test_program_t *> owners;
    for (const auto &program : test_programs ()) {
        for (const auto file : program.case_files)
            owners.emplace (file, &program);
    }
    std::set<std::string_view> files_without_cases (selected.case_files.begin (),
                                                    selected.case_files.end ());

    bool complete = true;
    std::string excluded;
    const auto &registry = *testing::UnitTest::GetInstance ();
    for (int suite_index = 0; suite_index < registry.total_test_suite_count (); ++suite_index) {
        const auto &suite = *registry.GetTestSuite (suite_index);
        bool has_selected_case = false;
        std::string other_cases;
        for (int case_index = 0; case_index < suite.total_test_count (); ++case_index) {
            const auto &test = *suite.GetTestInfo (case_index);
            const auto file = file_name (test.file ());
            const auto owner = owners.find (file);
            if (owner == owners.end ()) {
                std::cerr << suite.name () << '.' << test.name () << " in " << file
                          << " belongs to no test of this program\n";
                complete = false;
            } else if (owner->second == &selected) {
                files_without_cases.erase (file);
                has_selected_case = true;
            } else {
                other_cases.append (":").append (suite.name ()).append (".").append (test.name ());
            }
        }
        if (has_selected_case)
            excluded += other_cases;
        else
            excluded.append (":").append (suite.name ()).append (".*");
    }
    for (const auto file : files_without_cases) {
        std::cerr << selected.name << " has no GoogleTest case registered from " << file << '\n';
        complete = false;
    }

    // An empty filter selects no case. A negative part would turn it into "every case".
    const std::string requested = GTEST_FLAG_GET (filter);
    if (!requested.empty () && !excluded.empty ()) {
        // ':' separates patterns, and the first '-' starts the negative ones.
        if (requested.find ('-') == std::string::npos)
            excluded.front () = '-';
        GTEST_FLAG_SET (filter, requested + excluded);
    }
    return complete;
}
} // namespace

int main (int argc, char **argv)
{
    const auto *const selected = select_program (argc, argv);
    if (!selected) {
        std::cerr << "Give the test to run as the first argument or in " << selection_variable
                  << ". This program holds:\n";
        for (const auto &program : test_programs ())
            std::cerr << "  " << program.name << '\n';
        return 2;
    }
    export_selection (*selected);
    if (selected->main_function)
        return selected->main_function (argc, argv);
    return zlink::framework::test::run_google_tests (
      argc, argv, [selected] { return select_cases (*selected); });
}
