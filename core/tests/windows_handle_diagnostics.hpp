/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include <windows.h>
#include <processsnapshot.h>
#include <winternl.h>

#include <cstdint>
#include <cstdio>
#include <map>
#include <string>
#include <tuple>
#include <utility>

struct windows_handle_snapshot
{
    size_t total;
    size_t events;
    bool complete;
};

inline std::wstring windows_handle_text (const wchar_t *text_, size_t bytes_)
{
    if (!text_ || !bytes_)
        return {};
    const size_t length = bytes_ / sizeof (wchar_t);
    const bool terminated = length && text_[length - 1] == L'\0';
    return std::wstring (text_, length - terminated);
}

inline std::wstring windows_query_handle_text (HANDLE handle_, OBJECT_INFORMATION_CLASS info_)
{
    static const auto query = reinterpret_cast<decltype (&NtQueryObject)> (
      reinterpret_cast<void *> (GetProcAddress (GetModuleHandleW (L"ntdll.dll"), "NtQueryObject")));
    // Both ObjectNameInformation and ObjectTypeInformation begin with UNICODE_STRING.
    alignas (void *) unsigned char buffer[4096] = {};
    if (query && query (handle_, info_, buffer, sizeof buffer, nullptr) >= 0) {
        const auto &name = *reinterpret_cast<const UNICODE_STRING *> (buffer);
        return windows_handle_text (name.Buffer, name.Length);
    }
    return {};
}

inline std::string windows_handle_csv_text (const std::wstring &text_)
{
    const auto length = static_cast<int> (text_.size ());
    const int bytes =
      WideCharToMultiByte (CP_UTF8, 0, text_.data (), length, nullptr, 0, nullptr, nullptr);
    std::string utf8 (bytes, '\0');
    if (bytes)
        WideCharToMultiByte (CP_UTF8, 0, text_.data (), length, &utf8[0], bytes, nullptr, nullptr);
    std::string quoted = "\"";
    for (const auto character : utf8) {
        if (character == '"')
            quoted += '"';
        quoted += character;
    }
    quoted += '"';
    return quoted;
}

// Same process handle tracing information as !htrace, without starting a debugger.
constexpr auto windows_handle_tracing_class = static_cast<PROCESSINFOCLASS> (32);

inline bool enable_windows_handle_tracing ()
{
    using set_fn = NTSTATUS (NTAPI *) (HANDLE, PROCESSINFOCLASS, PVOID, ULONG);
    const auto set = reinterpret_cast<set_fn> (reinterpret_cast<void *> (
      GetProcAddress (GetModuleHandleW (L"ntdll.dll"), "NtSetInformationProcess")));
    ULONG settings[] = {0, 0x20000}; // Flags and trace slots.
    const auto status =
      set ? set (GetCurrentProcess (), windows_handle_tracing_class, settings, sizeof settings)
          : static_cast<NTSTATUS> (0xc0000002);
    std::printf ("handle_trace_enable,%lu,0x%08lx\n", GetCurrentProcessId (),
                 static_cast<unsigned long> (status));
    return status >= 0;
}

inline void print_windows_handle_stack (size_t snapshot_, HANDLE handle_)
{
    struct trace_entry
    {
        HANDLE handle, pid, tid;
        ULONG type;
        void *frames[16];
    };
    struct trace_query
    {
        HANDLE handle;
        ULONG count;
        trace_entry entries[128];
    } traces = {};
    traces.handle = handle_;

    static const auto query =
      reinterpret_cast<decltype (&NtQueryInformationProcess)> (reinterpret_cast<void *> (
        GetProcAddress (GetModuleHandleW (L"ntdll.dll"), "NtQueryInformationProcess")));
    const auto status = query ? query (GetCurrentProcess (), windows_handle_tracing_class, &traces,
                                       sizeof traces, nullptr)
                              : static_cast<NTSTATUS> (0xc0000002);
    const auto pid = GetCurrentProcessId ();
    std::printf ("handle_trace,%lu,%zu,%p,0x%08lx,%lu\n", pid, snapshot_, handle_,
                 static_cast<unsigned long> (status), traces.count);
    if (status < 0 || traces.count > sizeof traces.entries / sizeof traces.entries[0])
        return;

    for (ULONG i = 0; i < traces.count; ++i) {
        const auto &record = traces.entries[i];
        size_t frame_count = 0;
        for (const auto frame : record.frames)
            frame_count += frame != nullptr;
        std::printf ("handle_trace_record,%lu,%zu,%p,%lu,%lu,%p,%zu\n", pid, snapshot_, handle_, i,
                     record.type, record.tid, frame_count);
        if (record.type != 1) // Open; record close/reuse separately above.
            continue;
        size_t index = 0;
        for (const auto frame : record.frames) {
            if (!frame)
                continue;
            MEMORY_BASIC_INFORMATION memory = {};
            wchar_t module[MAX_PATH] = {};
            uintptr_t offset = 0;
            if (VirtualQuery (frame, &memory, sizeof memory) && memory.Type == MEM_IMAGE) {
                GetModuleFileNameW (static_cast<HMODULE> (memory.AllocationBase), module, MAX_PATH);
                offset = reinterpret_cast<uintptr_t> (frame)
                         - reinterpret_cast<uintptr_t> (memory.AllocationBase);
            }
            std::printf ("handle_stack,%lu,%zu,%p,%lu,%zu,%p,%ls,0x%llx\n", pid, snapshot_, handle_,
                         i, index++, frame, module, static_cast<unsigned long long> (offset));
        }
    }
}

inline windows_handle_snapshot print_windows_handle_types (const char *phase_, size_t total_)
{
    // Creation time is available for some object types. Where it is absent,
    // identical unnamed objects reusing a handle can only be seen in its trace.
    using handle_details = std::tuple<std::wstring, std::wstring, uint64_t>;
    static std::map<HANDLE, handle_details> previous;
    static size_t sequence = 0;
    const auto capture = ++sequence;
    static const bool trace_enabled = enable_windows_handle_tracing ();
    HPSS snapshot = nullptr;
    const auto process = GetCurrentProcess ();
    const auto flags =
      static_cast<PSS_CAPTURE_FLAGS> (PSS_CAPTURE_HANDLES | PSS_CAPTURE_HANDLE_NAME_INFORMATION
                                      | PSS_CAPTURE_HANDLE_BASIC_INFORMATION);
    DWORD status = PssCaptureSnapshot (process, flags, 0, &snapshot);
    if (status != ERROR_SUCCESS)
        status = PssCaptureSnapshot (process, PSS_CAPTURE_HANDLES, 0, &snapshot);
    std::map<std::wstring, size_t> types;
    std::map<HANDLE, handle_details> handles;
    size_t captured = 0;
    if (status == ERROR_SUCCESS) {
        HPSSWALK marker = nullptr;
        status = PssWalkMarkerCreate (nullptr, &marker);
        if (status == ERROR_SUCCESS) {
            PSS_HANDLE_ENTRY entry = {};
            while (
              (status = PssWalkSnapshot (snapshot, PSS_WALK_HANDLES, marker, &entry, sizeof entry))
              == ERROR_SUCCESS) {
                auto type = windows_handle_text (entry.TypeName, entry.TypeNameLength);
                if (type.empty ())
                    type = windows_query_handle_text (entry.Handle, ObjectTypeInformation);
                if (type.empty ())
                    type = L"<unknown>";
                auto name = windows_handle_text (entry.ObjectName, entry.ObjectNameLength);
                // Do not directly query unclassified handles or File (which can be a pipe).
                if (name.empty () && type == L"Key")
                    name = windows_query_handle_text (entry.Handle,
                                                      static_cast<OBJECT_INFORMATION_CLASS> (1));
                const auto created = (entry.Flags & PSS_HANDLE_HAVE_BASIC_INFORMATION)
                                       ? (uint64_t (entry.CreationTime.dwHighDateTime) << 32)
                                           | entry.CreationTime.dwLowDateTime
                                       : 0;
                ++types[type];
                handles.emplace (entry.Handle,
                                 handle_details{std::move (type), std::move (name), created});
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
    LARGE_INTEGER timestamp = {};
    QueryPerformanceCounter (&timestamp);
    const auto pid = GetCurrentProcessId ();
    std::printf ("handle_boundary,%s,%lu,%zu,%lld,%lu\n", phase_, pid, capture, timestamp.QuadPart,
                 status);
    if (status == ERROR_SUCCESS) {
        for (const auto &handle : handles) {
            const auto old = previous.find (handle.first);
            if (old == previous.end () || old->second != handle.second) {
                std::printf ("handle_added,%lu,%zu,%p,%ls,%llu,%s\n", pid, capture, handle.first,
                             std::get<0> (handle.second).c_str (),
                             static_cast<unsigned long long> (std::get<2> (handle.second)),
                             windows_handle_csv_text (std::get<1> (handle.second)).c_str ());
                if (trace_enabled)
                    print_windows_handle_stack (capture, handle.first);
            }
        }
        for (const auto &handle : previous) {
            const auto current = handles.find (handle.first);
            if (current == handles.end () || current->second != handle.second)
                std::printf ("handle_removed,%lu,%zu,%p,%ls,%llu,%s\n", pid, capture, handle.first,
                             std::get<0> (handle.second).c_str (),
                             static_cast<unsigned long long> (std::get<2> (handle.second)),
                             windows_handle_csv_text (std::get<1> (handle.second)).c_str ());
        }
        previous.swap (handles);
    }
    std::fflush (stdout);
    const auto events = types.find (L"Event");
    return {total_, events == types.end () ? 0 : events->second,
            status == ERROR_SUCCESS && captured == total_};
}
