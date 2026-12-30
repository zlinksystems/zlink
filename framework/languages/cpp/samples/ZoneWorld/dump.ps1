param([System.Diagnostics.Process]$Target)
Add-Type @'
using System;
using System.Runtime.InteropServices;
public class SampleDiagnostic {
    [DllImport("Dbghelp.dll", SetLastError=true)]
    public static extern bool MiniDumpWriteDump(IntPtr process, uint id, IntPtr file, uint kind,
        IntPtr exception, IntPtr stream, IntPtr callback);
}
'@
$file = [IO.File]::Create((Join-Path $env:TEMP 'zone.dmp'))
try {
    if (![SampleDiagnostic]::MiniDumpWriteDump($Target.Handle, $Target.Id, $file.SafeFileHandle.DangerousGetHandle(), 0, [IntPtr]::Zero, [IntPtr]::Zero, [IntPtr]::Zero)) {
        throw [ComponentModel.Win32Exception]::new([Runtime.InteropServices.Marshal]::GetLastWin32Error())
    }
} finally {
    $file.Dispose()
}
