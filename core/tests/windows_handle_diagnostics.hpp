/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include <windows.h>
#include <processsnapshot.h>
#include <winternl.h>

#include <cstdio>
#include <map>
#include <string>

struct windows_handle_snapshot
{
    size_t total;
    size_t events;
    bool complete;
};

inline std::wstring windows_handle_type (const PSS_HANDLE_ENTRY &entry_)
{
    if (entry_.TypeName && entry_.TypeNameLength) {
        const size_t length = entry_.TypeNameLength / sizeof (wchar_t);
        const bool terminated = length && entry_.TypeName[length - 1] == L'\0';
        return std::wstring (entry_.TypeName, length - terminated);
    }

    static const auto query = reinterpret_cast<decltype (&NtQueryObject)> (
      reinterpret_cast<void *> (GetProcAddress (GetModuleHandleW (L"ntdll.dll"), "NtQueryObject")));
    alignas (PUBLIC_OBJECT_TYPE_INFORMATION) unsigned char buffer[512] = {};
    if (query
        && query (entry_.Handle, ObjectTypeInformation, buffer, sizeof buffer, nullptr) >= 0) {
        const auto &name =
          reinterpret_cast<const PUBLIC_OBJECT_TYPE_INFORMATION *> (buffer)->TypeName;
        if (name.Buffer && name.Length)
            return std::wstring (name.Buffer, name.Length / sizeof (wchar_t));
    }
    return L"<unknown>";
}

inline windows_handle_snapshot print_windows_handle_types (const char *phase_, size_t total_)
{
    HPSS snapshot = nullptr;
    const auto process = GetCurrentProcess ();
    DWORD status = PssCaptureSnapshot (process, PSS_CAPTURE_HANDLES, 0, &snapshot);
    std::map<std::wstring, size_t> types;
    size_t captured = 0;
    if (status == ERROR_SUCCESS) {
        HPSSWALK marker = nullptr;
        status = PssWalkMarkerCreate (nullptr, &marker);
        if (status == ERROR_SUCCESS) {
            PSS_HANDLE_ENTRY entry = {};
            while (
              (status = PssWalkSnapshot (snapshot, PSS_WALK_HANDLES, marker, &entry, sizeof entry))
              == ERROR_SUCCESS) {
                ++types[windows_handle_type (entry)];
                ++captured;
            }
            PssWalkMarkerFree (marker);
            if (status == ERROR_NO_MORE_ITEMS)
                status = ERROR_SUCCESS;
        }
        PssFreeSnapshot (process, snapshot);
    }
    std::printf ("handle_snapshot,%s,%lu,%zu,%zu,%lu\n", phase_, GetCurrentProcessId (), total_,
                 captured, status);
    for (const auto &type : types)
        std::printf ("handle_type,%s,%lu,%ls,%zu\n", phase_, GetCurrentProcessId (),
                     type.first.c_str (), type.second);
    std::fflush (stdout);
    const auto events = types.find (L"Event");
    return {total_, events == types.end () ? 0 : events->second,
            status == ERROR_SUCCESS && captured == total_};
}
