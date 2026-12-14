// SPDX-License-Identifier: MPL-2.0

using System;
using System.ComponentModel;
using System.Runtime.InteropServices;

// ETW keyword/level filters cannot distinguish API calls from other verbose
// events in the same category. Apply an event-ID filter at the provider session.
public static class QuicV8Etw
{
    private static readonly Guid Provider = new Guid("ff15e657-4f26-570e-88ab-0796b258d11c");

    [StructLayout(LayoutKind.Sequential)]
    private struct TraceProperties
    {
        // WNODE_HEADER followed by EVENT_TRACE_PROPERTIES fields.
        public uint Size, ProviderId;
        public ulong HistoricalContext, Timestamp;
        public Guid Guid;
        public uint ClientContext, Flags;
        public uint BufferSize, MinimumBuffers, MaximumBuffers, MaximumFileSize;
        public uint LogFileMode, FlushTimer, EnableFlags;
        public int AgeLimit;
        public uint NumberOfBuffers, FreeBuffers, EventsLost, BuffersWritten;
        public uint LogBuffersLost, RealTimeBuffersLost;
        public IntPtr LoggerThreadId;
        public uint LogFileNameOffset, LoggerNameOffset;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct EventFilterDescriptor
    {
        public ulong Pointer;
        public uint Size, Type;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct EnableTraceParameters
    {
        public uint Version, EnableProperty, ControlFlags;
        public Guid SourceId;
        public IntPtr EnableFilterDesc;
        public uint FilterDescCount;
    }

    [DllImport("advapi32.dll", ExactSpelling = true, CharSet = CharSet.Unicode)]
    private static extern uint StartTraceW(out ulong handle, string name, IntPtr properties);

    [DllImport("advapi32.dll", ExactSpelling = true)]
    private static extern uint EnableTraceEx2(ulong handle, in Guid provider, uint controlCode,
        byte level, ulong matchAnyKeyword, ulong matchAllKeyword, uint timeout,
        in EnableTraceParameters parameters);

    [DllImport("advapi32.dll", ExactSpelling = true, CharSet = CharSet.Unicode)]
    private static extern uint ControlTraceW(ulong handle, string name, IntPtr properties, uint code);

    public static ulong Start(string name, string path, short[] eventIds)
    {
        // EVENT_FILTER_EVENT_ID: FilterIn, reserved, count, variable event-ID array.
        int filterSize = 4 + sizeof(short) * eventIds.Length;
        IntPtr filter = Marshal.AllocHGlobal(filterSize);
        IntPtr descriptor = Marshal.AllocHGlobal(Marshal.SizeOf<EventFilterDescriptor>());
        IntPtr properties = AllocateProperties(name, path);
        try
        {
            Marshal.WriteInt16(filter, 0, 1);
            Marshal.WriteInt16(filter, 2, (short)eventIds.Length);
            Marshal.Copy(eventIds, 0, IntPtr.Add(filter, 4), eventIds.Length);
            Marshal.StructureToPtr(new EventFilterDescriptor
            {
                Pointer = unchecked((ulong)filter.ToInt64()),
                Size = (uint)filterSize,
                Type = 0x80000200 // EVENT_FILTER_TYPE_EVENT_ID
            }, descriptor, false);
            var parameters = new EnableTraceParameters
            {
                Version = 2,
                EnableFilterDesc = descriptor,
                FilterDescCount = 1
            };
            Check(StartTraceW(out ulong handle, name, properties), "StartTraceW");
            // Listener, Worker, Connection, API. Verbose is required for API and queue delay.
            uint status = EnableTraceEx2(handle, Provider, 1, 5, 0x082c, 0, 0, parameters);
            if (status != 0)
            {
                Stop(handle);
                Check(status, "EnableTraceEx2");
            }
            return handle;
        }
        finally
        {
            Marshal.FreeHGlobal(properties);
            Marshal.FreeHGlobal(descriptor);
            Marshal.FreeHGlobal(filter);
        }
    }

    public static string Stop(ulong handle)
    {
        IntPtr properties = AllocateProperties(new string(' ', 1024), new string(' ', 1024));
        try
        {
            // Leave room for the returned names while requesting no log-file change.
            var config = Marshal.PtrToStructure<TraceProperties>(properties);
            config.LogFileNameOffset = 0;
            Marshal.StructureToPtr(config, properties, false);
            Check(ControlTraceW(handle, null, properties, 1), "ControlTraceW stop");
            var result = Marshal.PtrToStructure<TraceProperties>(properties);
            return $"events_lost={result.EventsLost} log_buffers_lost={result.LogBuffersLost}";
        }
        finally
        {
            Marshal.FreeHGlobal(properties);
        }
    }

    private static IntPtr AllocateProperties(string name, string path)
    {
        int headerSize = Marshal.SizeOf<TraceProperties>();
        int pathOffset = headerSize + (name.Length + 1) * sizeof(char);
        int size = pathOffset + (path.Length + 1) * sizeof(char);
        IntPtr buffer = Marshal.AllocHGlobal(size);
        Marshal.StructureToPtr(new TraceProperties
        {
            Size = (uint)size,
            ClientContext = 1, // QPC
            Flags = 0x00020000, // WNODE_FLAG_TRACED_GUID
            BufferSize = 64,
            MinimumBuffers = 16,
            MaximumBuffers = 128,
            MaximumFileSize = 128,
            // Roll over without overwriting the opening or a blocked API call.
            LogFileMode = 8, // EVENT_TRACE_FILE_MODE_NEWFILE
            LoggerNameOffset = (uint)headerSize,
            LogFileNameOffset = (uint)pathOffset
        }, buffer, false);
        Marshal.Copy((name + '\0').ToCharArray(), 0, IntPtr.Add(buffer, headerSize), name.Length + 1);
        Marshal.Copy((path + '\0').ToCharArray(), 0, IntPtr.Add(buffer, pathOffset), path.Length + 1);
        return buffer;
    }

    private static void Check(uint status, string operation)
    {
        if (status != 0)
            throw new InvalidOperationException($"{operation} returned {status}",
                new Win32Exception((int)status));
    }
}
