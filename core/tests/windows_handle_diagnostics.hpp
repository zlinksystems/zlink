/* SPDX-License-Identifier: MPL-2.0 */
#pragma once

#include <windows.h>
#include <processsnapshot.h>
#include <winternl.h>

#include <cstdint>
#include <cstdio>
#include <map>
#include <sstream>
#include <string>
#include <unordered_map>
#include <utility>

struct windows_handle_snapshot
{
    size_t total;
    size_t events;
    bool complete;
};

enum class windows_handle_detail
{
    none,
    baseline,
    retained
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

inline uintptr_t windows_handle_module_base (const void *frame_)
{
    // The diagnostic fixtures keep their image modules loaded throughout the run.
    static std::unordered_map<const void *, uintptr_t> bases;
    const auto found = bases.find (frame_);
    if (found != bases.end ())
        return found->second;
    MEMORY_BASIC_INFORMATION memory = {};
    const auto base = VirtualQuery (frame_, &memory, sizeof memory) && memory.Type == MEM_IMAGE
                        ? reinterpret_cast<uintptr_t> (memory.AllocationBase)
                        : 0;
    bases.emplace (frame_, base);
    return base;
}

inline void write_windows_handle_stack (
  std::ostringstream &out_, DWORD pid_, size_t snapshot_, HANDLE handle_, bool detailed_)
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
    out_ << "handle_trace," << pid_ << ',' << snapshot_ << ',' << handle_ << ",0x" << std::hex
         << static_cast<unsigned long> (status) << std::dec << ',' << traces.count << '\n';
    if (status < 0 || traces.count > sizeof traces.entries / sizeof traces.entries[0])
        return;

    for (ULONG i = 0; i < traces.count; ++i) {
        const auto &record = traces.entries[i];
        size_t frame_count = 0;
        for (const auto frame : record.frames)
            frame_count += frame != nullptr;
        out_ << "handle_trace_record," << pid_ << ',' << snapshot_ << ',' << handle_ << ',' << i
             << ',' << record.type << ',' << record.tid << ',' << frame_count;
        if (record.type != 1) { // Keep close/reuse metadata without their stacks.
            out_ << '\n';
            continue;
        }
        size_t index = 0;
        for (const auto frame : record.frames) {
            if (!frame)
                continue;
            const auto base = windows_handle_module_base (frame);
            const auto offset = reinterpret_cast<uintptr_t> (frame) - base;
            out_ << ",0x" << std::hex << base << "+0x" << offset << std::dec;
        }
        out_ << '\n';
        if (!detailed_)
            continue;
        for (const auto frame : record.frames) {
            if (!frame)
                continue;
            const auto base = windows_handle_module_base (frame);
            const auto offset = reinterpret_cast<uintptr_t> (frame) - base;
            static std::map<uintptr_t, std::string> modules;
            auto module = modules.find (base);
            if (module == modules.end ()) {
                wchar_t path[MAX_PATH] = {};
                const auto length =
                  base ? GetModuleFileNameW (reinterpret_cast<HMODULE> (base), path, MAX_PATH) : 0;
                module =
                  modules.emplace (base, windows_handle_csv_text (std::wstring (path, length)))
                    .first;
            }
            out_ << "handle_stack," << pid_ << ',' << snapshot_ << ',' << handle_ << ',' << i << ','
                 << index++ << ',' << frame << ',' << module->second << ",0x" << std::hex << offset
                 << std::dec << '\n';
        }
    }
}

inline windows_handle_snapshot print_windows_handle_types (
  const char *phase_, size_t total_, windows_handle_detail detail_ = windows_handle_detail::none)
{
    LARGE_INTEGER start = {};
    QueryPerformanceCounter (&start);
    // Creation time is available for some object types. Where it is absent,
    // identical unnamed objects reusing a handle can only be seen in its trace.
    using handle_map = std::map<HANDLE, std::pair<std::wstring, uint64_t>>;
    static handle_map previous, baseline;
    static size_t sequence = 0;
    const auto capture = ++sequence;
    const auto pid = GetCurrentProcessId ();
    std::printf ("handle_boundary_begin,%s,%lu,%zu,%lld\n", phase_, pid, capture, start.QuadPart);
    static const bool trace_enabled = enable_windows_handle_tracing ();
    HPSS snapshot = nullptr;
    const auto process = GetCurrentProcess ();
    // Querying every object name can stall on a File handle such as a pipe.
    const auto flags =
      static_cast<PSS_CAPTURE_FLAGS> (PSS_CAPTURE_HANDLES | PSS_CAPTURE_HANDLE_BASIC_INFORMATION);
    DWORD status = PssCaptureSnapshot (process, flags, 0, &snapshot);
    if (status != ERROR_SUCCESS)
        status = PssCaptureSnapshot (process, PSS_CAPTURE_HANDLES, 0, &snapshot);
    std::map<std::wstring, size_t> types;
    handle_map handles;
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
                const auto created = (entry.Flags & PSS_HANDLE_HAVE_BASIC_INFORMATION)
                                       ? (uint64_t (entry.CreationTime.dwHighDateTime) << 32)
                                           | entry.CreationTime.dwLowDateTime
                                       : 0;
                ++types[type];
                handles.emplace (entry.Handle, std::make_pair (std::move (type), created));
                ++captured;
            }
            PssWalkMarkerFree (marker);
            if (status == ERROR_NO_MORE_ITEMS)
                status = ERROR_SUCCESS;
        }
        PssFreeSnapshot (process, snapshot);
    }
    LARGE_INTEGER capture_end = {};
    QueryPerformanceCounter (&capture_end);
    std::ostringstream out;
    out << "handle_snapshot," << phase_ << ',' << pid << ',' << total_ << ',' << captured << ','
        << status << '\n';
    for (const auto &type : types)
        out << "handle_type," << phase_ << ',' << pid << ',' << windows_handle_csv_text (type.first)
            << ',' << type.second << '\n';
    if (status == ERROR_SUCCESS) {
        if (detail_ == windows_handle_detail::baseline && captured == total_)
            baseline = handles;
        for (const auto &handle : handles) {
            const auto old = previous.find (handle.first);
            const bool added = old == previous.end () || old->second != handle.second;
            const auto &type = handle.second.first;
            if (added) {
                out << "handle_added," << pid << ',' << capture << ',' << handle.first << ','
                    << windows_handle_csv_text (type) << '\n';
            }
            bool retained = false;
            if (detail_ == windows_handle_detail::retained && !baseline.empty ()
                && captured == total_) {
                const auto cold = baseline.find (handle.first);
                retained = cold == baseline.end () || cold->second != handle.second;
                if (retained) {
                    std::wstring name;
                    // Object name queries on File and unknown types may block.
                    if (type == L"Key" || type == L"Semaphore" || type == L"Event")
                        name = windows_query_handle_text (
                          handle.first, static_cast<OBJECT_INFORMATION_CLASS> (1));
                    out << "handle_retained," << pid << ',' << capture << ',' << handle.first << ','
                        << windows_handle_csv_text (type) << ',' << windows_handle_csv_text (name)
                        << '\n';
                }
            }
            if (trace_enabled && (added || retained))
                write_windows_handle_stack (out, pid, capture, handle.first, retained);
        }
        for (const auto &handle : previous) {
            const auto current = handles.find (handle.first);
            if (current == handles.end () || current->second != handle.second)
                out << "handle_removed," << pid << ',' << capture << ',' << handle.first << ','
                    << windows_handle_csv_text (handle.second.first) << '\n';
        }
        previous.swap (handles);
    }
    const auto rows = out.str ();
    LARGE_INTEGER collect_end = {};
    QueryPerformanceCounter (&collect_end);
    std::fwrite (rows.data (), 1, rows.size (), stdout);
    LARGE_INTEGER end = {};
    QueryPerformanceCounter (&end);
    LARGE_INTEGER frequency = {};
    QueryPerformanceFrequency (&frequency);
    std::printf ("handle_boundary,%s,%lu,%zu,%lld,%lu,%lld,%lld,%lld,%lld,%lld\n", phase_, pid,
                 capture, end.QuadPart, status, start.QuadPart, end.QuadPart - start.QuadPart,
                 capture_end.QuadPart, collect_end.QuadPart, frequency.QuadPart);
    const auto events = types.find (L"Event");
    return {total_, events == types.end () ? 0 : events->second,
            status == ERROR_SUCCESS && captured == total_};
}
