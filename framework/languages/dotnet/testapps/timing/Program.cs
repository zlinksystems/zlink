// Times every answer of one channel: TOGETHER callers ask for KIB, eight others for 1 KiB, all the time.
// Prints counts, the longest times, and every answer over 900 ms or failed. With STACKS=<n>, writes the stacks of all
// threads, at most n times, as soon as an answer is outstanding for WAIT ms after its handler returned.
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.InteropServices;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;

int Env(string name, int value) => int.TryParse(Environment.GetEnvironmentVariable(name), out var v) ? v : value;
var (kib, together, count) = (Env("KIB", 1400), Env("TOGETHER", 4), Env("COUNT", 10000));
var builder = WebApplication.CreateBuilder(args);
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Logging.AddSimpleConsole(o => { o.TimestampFormat = "HH:mm:ss.fff "; o.SingleLine = true; });
builder.WebHost.UseUrls("http://127.0.0.1:0");
builder.Services.AddZLinkFramework(options =>
{
    var free = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0); free.Start(); var port = ((System.Net.IPEndPoint)free.LocalEndpoint).Port; free.Stop();
    var big = options.AddClientServerChannel("big");
    big.Server().Listen(port).SetBindHost("127.0.0.1").SetAdvertiseHost("127.0.0.1").AddRequestHandler<GetBytesHandler, GetBytes, Bytes>();
    big.Client().Connect($"tcp://127.0.0.1:{port}");
});
await using var app = builder.Build();
await app.StartAsync();
if (OperatingSystem.IsLinux())
    foreach (var path in File.ReadLines("/proc/self/maps").Where(l => l.Contains("libzlink")).Select(l => l[l.IndexOf('/')..]).Distinct())
        Console.WriteLine($"LOADED {path} sha256 {Convert.ToHexString(System.Security.Cryptography.SHA256.HashData(File.ReadAllBytes(path)))[..12]}");
foreach (ProcessModule m in Process.GetCurrentProcess().Modules)
    if (m.ModuleName.Contains("zlink.dll", StringComparison.OrdinalIgnoreCase) && !m.ModuleName.Contains("Systems")) Console.WriteLine($"LOADED {m.FileName} {m.FileVersionInfo.FileVersion}");
var client = app.Services.GetRequiredService<IZLinkRouteClient>();
await Task.Delay(1500);
var clock = Stopwatch.StartNew();
new Thread(Watch) { IsBackground = true, Priority = ThreadPriority.Highest }.Start();
var times = new[] { new ConcurrentQueue<double>(), new ConcurrentQueue<double>() };
var after = new[] { new ConcurrentQueue<double>(), new ConcurrentQueue<double>() };
int asked = 0, ok = 0, bad = 0, small = 0, smallBad = 0; long id = 0; var done = false; var last = Stopwatch.GetTimestamp();
async Task One(int size, bool big)
{
    var n = Interlocked.Increment(ref id); var from = Stopwatch.GetTimestamp(); string? error = null;
    try
    {
        var answer = await client.RequestToChannel("big", new GetBytes(size, n)).Timeout(TimeSpan.FromSeconds(60)).Async<Bytes>(CancellationToken.None);
        if (answer.Text.Length != size) error = "wrong length";
    }
    catch (Exception e) { error = $"{e.GetType().Name} {e.Message}"; }
    var ms = Stopwatch.GetElapsedTime(from).TotalMilliseconds;
    var reply = GetBytesHandler.At.TryRemove(n, out var at) ? Stopwatch.GetElapsedTime(at).TotalMilliseconds : -1;
    var k = big ? 0 : 1; times[k].Enqueue(ms); after[k].Enqueue(reply);
    if (big) Interlocked.Increment(ref error is null ? ref ok : ref bad); else Interlocked.Increment(ref error is null ? ref small : ref smallBad);
    if (error is not null || ms > 900) Console.WriteLine($"{(error is null ? "SLOW" : "FAIL")} {DateTime.UtcNow:HH:mm:ss.fff} {(big ? "big" : "small")} #{n} {ms:F0} ms, after the handler {reply:F0} ms {error}");
    Volatile.Write(ref last, Stopwatch.GetTimestamp());
}
var others = Enumerable.Range(0, 8).Select(async _ => { while (!Volatile.Read(ref done)) await One(1024, false); }).ToArray();
var bigs = Task.WhenAll(Enumerable.Range(0, together).Select(async _ => { while (!Volatile.Read(ref done) && Interlocked.Increment(ref asked) <= count) await One(kib * 1024, true); }));
var hang = "";
while (!bigs.IsCompleted)
{
    await Task.WhenAny(bigs, Task.Delay(500));
    if (!bigs.IsCompleted && Stopwatch.GetElapsedTime(Volatile.Read(ref last)).TotalSeconds > 15) { hang = $" HANG {DateTime.UtcNow:HH:mm:ss} (nothing answered for 15 s)"; break; }
}
Volatile.Write(ref done, true);
if (hang != "") Stacks("no answer for 15 s");
string Of(ConcurrentQueue<double> q) { var a = q.Order().ToArray(); return a.Length == 0 ? "none" : $"p50 {a[a.Length / 2]:F1} p99.9 {a[(int)(a.Length * 0.999)]:F0} max {a[^1]:F0} >100ms {a.Count(x => x > 100)} >900ms {a.Count(x => x > 900)}"; }
Console.WriteLine($"RESULT {kib} KiB x{together} {clock.Elapsed.TotalSeconds:F0} s: big ok {ok} bad {bad} [{Of(times[0])}] ; small ok {small} bad {smallBad} [{Of(times[1])}] ; after-handler big [{Of(after[0])}] small [{Of(after[1])}]{hang}");
Environment.Exit(hang == "" ? 0 : 3);

void Watch()
{
    var (left, wait) = (Env("STACKS", 0), Env("WAIT", 300));
    while (left > 0)
    {
        Thread.Sleep(20);
        var late = GetBytesHandler.At.Where(a => Stopwatch.GetElapsedTime(a.Value).TotalMilliseconds > wait).Select(a => $"#{a.Key} {Stopwatch.GetElapsedTime(a.Value).TotalMilliseconds:F0} ms").ToArray();
        if (late.Length == 0) continue;
        left--; Stacks(string.Join(", ", late)); Thread.Sleep(2500);
    }
}
void Stacks(string why)
{
    if (Env("STACKS", 0) == 0) return;
    var file = Path.Combine(Path.GetTempPath(), $"stacks-{Environment.ProcessId}-{DateTime.UtcNow:HHmmssfff}");
    var start = OperatingSystem.IsWindows()
        ? new ProcessStartInfo(Path.Combine(RuntimeEnvironment.GetRuntimeDirectory(), "createdump.exe"), ["--full", "-f", file + ".dmp", $"{Environment.ProcessId}"])
        : new ProcessStartInfo("gdb", ["-p", $"{Environment.ProcessId}", "-batch", "-ex", "set pagination off", "-ex", "thread apply all bt 24"]) { RedirectStandardOutput = true, RedirectStandardError = true };
    if (!OperatingSystem.IsWindows()) Prctl.Allow();
    Console.WriteLine($"STACKS {DateTime.UtcNow:HH:mm:ss.fff} outstanding: {why} -> {file}");
    using var p = Process.Start(start)!;
    if (start.RedirectStandardOutput) { _ = p.StandardError.ReadToEndAsync(); File.WriteAllText(file + ".txt", p.StandardOutput.ReadToEnd()); }
    p.WaitForExit(60_000); Console.WriteLine($"STACKS written {DateTime.UtcNow:HH:mm:ss.fff}");
}
static class Prctl
{
    [DllImport("libc", EntryPoint = "prctl")] private static extern int Set(int option, long value, long a, long b, long c);
    internal static void Allow() => Set(0x59616d61, -1, 0, 0, 0);
}

public sealed record GetBytes(int Size, long Id);
public sealed record Bytes(string Text);
public sealed class GetBytesHandler : IZLinkRequestHandler<GetBytes, Bytes>
{
    internal static readonly ConcurrentDictionary<long, long> At = new();
    public ValueTask<Bytes> HandleAsync(GetBytes request, IZLinkMessageContext context, CancellationToken cancellationToken)
    {
        At[request.Id] = Stopwatch.GetTimestamp();
        return ValueTask.FromResult(new Bytes(new string('x', request.Size)));
    }
}
