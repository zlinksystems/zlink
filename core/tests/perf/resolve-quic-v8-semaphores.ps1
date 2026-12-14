# SPDX-License-Identifier: MPL-2.0

param(
    [Parameter(Mandatory)][string]$CoreBuild,
    [Parameter(Mandatory)][string]$ClientBuild,
    [Parameter(Mandatory)][string]$Artifact
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

Add-Type -TypeDefinition @'
using System;
using System.ComponentModel;
using System.Diagnostics;
using System.Runtime.InteropServices;

public static class QuicV8Symbols
{
    [StructLayout(LayoutKind.Sequential)]
    private struct SymbolInfo
    {
        public uint SizeOfStruct, TypeIndex;
        public ulong Reserved1, Reserved2;
        public uint Index, Size;
        public ulong ModBase;
        public uint Flags;
        public ulong Value, Address;
        public uint Register, Scope, Tag, NameLen, MaxNameLen;
        public byte Name;
    }

    [DllImport("dbghelp.dll", SetLastError = true, ExactSpelling = true, CharSet = CharSet.Unicode)]
    private static extern bool SymInitializeW(IntPtr process, string searchPath, bool invade);

    [DllImport("dbghelp.dll")]
    private static extern uint SymSetOptions(uint options);

    [DllImport("dbghelp.dll", SetLastError = true, ExactSpelling = true, CharSet = CharSet.Unicode)]
    private static extern ulong SymLoadModuleExW(IntPtr process, IntPtr file, string image,
        string name, ulong address, uint size, IntPtr data, uint flags);

    [DllImport("dbghelp.dll", SetLastError = true)]
    private static extern bool SymFromAddr(IntPtr process, ulong address, out ulong displacement,
        IntPtr symbol);

    [DllImport("dbghelp.dll")]
    private static extern bool SymCleanup(IntPtr process);

    public static string[] Resolve(string image, string searchPath, ulong[] offsets)
    {
        using (var process = Process.GetCurrentProcess())
        {
            var handle = process.Handle;
            const uint SymoptUndname = 0x2, SymoptExactSymbols = 0x400;
            SymSetOptions(SymoptUndname | SymoptExactSymbols);
            if (!SymInitializeW(handle, searchPath, false))
                throw new Win32Exception(Marshal.GetLastWin32Error(), "SymInitializeW failed");
            try
            {
                const uint MaxName = 1024;
                var info = new SymbolInfo {
                    SizeOfStruct = (uint)Marshal.SizeOf<SymbolInfo>(), MaxNameLen = MaxName
                };
                var buffer = Marshal.AllocHGlobal((int)(info.SizeOfStruct + MaxName - 1));
                try
                {
                    ulong baseAddress = SymLoadModuleExW(handle, IntPtr.Zero, image, null,
                        0x10000000, 0, IntPtr.Zero, 0);
                    if (baseAddress == 0)
                        throw new Win32Exception(Marshal.GetLastWin32Error(), "SymLoadModuleExW failed");

                    var results = new string[offsets.Length];
                    for (int i = 0; i < offsets.Length; ++i)
                    {
                        Marshal.StructureToPtr(info, buffer, false);
                        ulong displacement;
                        if (!SymFromAddr(handle, baseAddress + offsets[i], out displacement, buffer))
                        {
                            results[i] = $"unresolved win32_error={Marshal.GetLastWin32Error()}";
                            continue;
                        }
                        var result = Marshal.PtrToStructure<SymbolInfo>(buffer);
                        int nameOffset = Marshal.OffsetOf<SymbolInfo>(nameof(SymbolInfo.Name)).ToInt32();
                        var name = Marshal.PtrToStringAnsi(IntPtr.Add(buffer, nameOffset),
                            (int)result.NameLen);
                        results[i] = $"{name}+0x{displacement:x} size=0x{result.Size:x} tag={result.Tag}";
                    }
                    return results;
                }
                finally { Marshal.FreeHGlobal(buffer); }
            }
            finally { SymCleanup(handle); }
        }
    }
}
'@

$log = "$Artifact/handle-lifetime.log"
$retained = @{}
$frames = @()
if (Test-Path -LiteralPath $log) {
    $rows = @(Get-Content -LiteralPath $log | ForEach-Object {
        if ($_ -match '^(?:\d+:\s+)?(handle_(?:retained|stack),.*)$') { $Matches[1] }
    })
    $rows | Where-Object { $_ -like 'handle_retained,*' } |
        ConvertFrom-Csv -Header record, process_id, snapshot, handle, type, name | ForEach-Object {
            if ($_.type -eq 'Semaphore') { $retained["$($_.process_id),$($_.snapshot),$($_.handle)"] = $true }
        }
    $frames = @($rows | Where-Object { $_ -like 'handle_stack,*' } |
        ConvertFrom-Csv -Header record, process_id, snapshot, handle, trace, frame, address, image, rva |
        Where-Object { $retained.ContainsKey("$($_.process_id),$($_.snapshot),$($_.handle)") })
}

$report = "$Artifact/semaphore-symbols.txt"
"retained_semaphores=$($retained.Count)" | Set-Content -LiteralPath $report
$archive = New-Item -ItemType Directory -Force "$Artifact/semaphore-images"
$modules = @(
    @{ Build = $CoreBuild; Image = "$CoreBuild/bin/zlinkquic.dll"; Prior = @(0x193979, 0x1939a5) }
    @{ Build = $ClientBuild; Image = "$ClientBuild/zlink_quic_client.dll"; Prior = @(0x1cf379, 0x1cf3a5) }
)
foreach ($module in $modules) {
    $image = Split-Path -Leaf $module.Image
    $matchingFrames = @($frames | Where-Object { $_.image -and (Split-Path -Leaf $_.image) -eq $image })
    $offsets = @($module.Prior) + @($matchingFrames | ForEach-Object { [Convert]::ToUInt64($_.rva, 16) })
    $offsets = @($offsets | Sort-Object -Unique)
    try {
        $pdb = Join-Path "$($module.Build)/symbols" ([IO.Path]::ChangeExtension($image, '.pdb'))
        Copy-Item -LiteralPath $module.Image, $pdb -Destination $archive.FullName
        $resolved = [QuicV8Symbols]::Resolve($module.Image, $archive.FullName, [ulong[]]$offsets)
        for ($i = 0; $i -lt $offsets.Count; ++$i) {
            $rva = '0x{0:x}' -f $offsets[$i]
            $sources = @($matchingFrames | Where-Object rva -eq $rva | ForEach-Object {
                "$($_.process_id)/$($_.handle)/$($_.trace)/$($_.frame)"
            })
            $prior = $offsets[$i] -in $module.Prior
            "$image+$rva $($resolved[$i]) prior_run_rva=$prior current_pid/handle/trace/frame=$($sources -join ';')" |
                Tee-Object -FilePath $report -Append
        }
    } catch {
        "$image symbols_unavailable=$($_.Exception.Message)" | Tee-Object -FilePath $report -Append
        Write-Warning "$image Semaphore symbols are unavailable"
    }
}
