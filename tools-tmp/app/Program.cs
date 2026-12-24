// args: seconds bigCount. One process, one channel: answers of 1400 KiB and 1 KiB. Prints every gap without an answer and every failure.
using System.Diagnostics;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;
var seconds = int.Parse(args[0]); var bigs = int.Parse(args[1]);
var builder = WebApplication.CreateBuilder(Array.Empty<string>());
builder.Logging.SetMinimumLevel(LogLevel.Error);
builder.WebHost.UseUrls("http://127.0.0.1:0");
builder.Services.AddZLinkFramework(options =>
{
    var free = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0); free.Start(); var port = ((System.Net.IPEndPoint)free.LocalEndpoint).Port; free.Stop();
    var channel = options.AddClientServerChannel("a");
    channel.Server().Listen(port).SetBindHost("127.0.0.1").SetAdvertiseHost("127.0.0.1").AddRequestHandler<Handler, Ask, Answer>();
    channel.Client().Connect($"tcp://127.0.0.1:{port}");
});
await using var app = builder.Build(); await app.StartAsync(); await Task.Delay(1500);
var client = app.Services.GetRequiredService<IZLinkRouteClient>();
// PROBE=<ms>: the client's own liveness probe (same method, same socket), sent every <ms> instead of every 5 s.
var probeMs = int.Parse(Environment.GetEnvironmentVariable("PROBE") ?? "0"); long probes = 0, slowProbes = 0; double longestProbe = 0;
var queues = new List<(string Name, Systems.Zlink.ISocketMonitor Monitor)>();
var probesOpen = 0; var open3 = Environment.GetEnvironmentVariable("OPEN") == "3";
if (probeMs > 0)
{
    const System.Reflection.BindingFlags all = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic;
    object? found = null; var seen = new HashSet<object>(ReferenceEqualityComparer.Instance); var todo = new Queue<object>(); todo.Enqueue(client);
    todo.Enqueue(app.Services); while (todo.TryDequeue(out var o) && (found is null || queues.Count < 2))
    {
        if (!seen.Add(o) || seen.Count > 200000) continue;
        if (found is null && o.GetType().GetMethod("RequestLivenessProbeAsync", all) is not null) found = o;
        // A socket has one monitor. The runtime already opened the client's; the server has none.
        if (o is Systems.Zlink.ISocketMonitor taken) { try { taken.Status(); if (queues.All(q => q.Name != "client")) queues.Add(("client", taken)); } catch { } continue; }
        if (o is Systems.Zlink.IRouterSocket router && queues.All(q => q.Name != "server")) { try { queues.Add(("server", router.MonitorOpen(Systems.Zlink.SocketEvent.Disconnected))); } catch (Exception e) { Console.WriteLine("monitor: " + e.Message); } continue; }
        if (o is System.Collections.IEnumerable many and not string) { try { foreach (var x in many) if (x is not null && !x.GetType().IsPrimitive) todo.Enqueue(x); } catch { } }
        for (var type = o.GetType(); type is not null && type != typeof(object); type = type.BaseType)
            foreach (var f in type.GetFields(all | System.Reflection.BindingFlags.DeclaredOnly))
                if (!f.FieldType.IsPrimitive && !f.FieldType.IsPointer && !f.FieldType.IsByRefLike && f.FieldType != typeof(string)) { object? v = null; try { v = f.GetValue(o); } catch { } if (v is not null && v is not System.Reflection.MemberInfo && v is not Thread) todo.Enqueue(v); }
    }
    if (found is null) { Console.WriteLine("RESULT no connection object found"); Environment.Exit(3); }
    var call = found.GetType().GetMethod("RequestLivenessProbeAsync", all)!; var generation = found.GetType().GetField("_physicalGeneration", all)!.GetValue(found)!; var liveness = found.GetType().GetField("_liveness", all)!.GetValue(found)!;
    Console.WriteLine($"queues watched: {string.Join(", ", queues.Select(q => q.Name))}");
    ulong id = 1_000_000;
    _ = Task.Run(async () => { while (true) { await Task.Delay(probeMs); if (open3 && Volatile.Read(ref probesOpen) >= 3) continue; Interlocked.Increment(ref probesOpen); _ = Task.Run(async () => { var from = Stopwatch.GetTimestamp(); await (Task)call.Invoke(found, [Interlocked.Increment(ref id), generation, liveness, CancellationToken.None])!; var ms = Stopwatch.GetElapsedTime(from).TotalMilliseconds; Interlocked.Increment(ref probes); if (ms > 300) Interlocked.Increment(ref slowProbes); lock (call) longestProbe = Math.Max(longestProbe, ms); Interlocked.Decrement(ref probesOpen); }); } });
}
var t0 = Stopwatch.GetTimestamp(); double Now() => Stopwatch.GetElapsedTime(t0).TotalMilliseconds;
var beats = 0L; new Thread(() => { var was = Now(); while (true) { Thread.Sleep(10); beats++; var n = Now(); if (n - was > 150) Console.WriteLine($"  timer thread stopped {n - was:F0} ms, from {was:F0} to {n:F0}"); was = n; } }) { IsBackground = true, Priority = ThreadPriority.Highest }.Start();
long last = 0, big = 0, small = 0, bad = 0; var done = false; var gate = new object(); var stacks = 0; var gaps = 0; var lines = 0;
void Seen() { lock (gate) { var now = (long)Now(); if (last > 0 && now - last > 300 && ++gaps <= 12) Console.WriteLine($"  gap {now - last} ms, from {last} to {now}"); last = now; } }
async Task One(int size)
{
    var from = Now();
    try { var a = await client.RequestToChannel("a", new Ask(size)).Timeout(TimeSpan.FromSeconds(30)).Async<Answer>(CancellationToken.None); if (a.Text.Length != size) throw new Exception("length"); if (size > 9999) Interlocked.Increment(ref big); else Interlocked.Increment(ref small); }
    catch (Exception e) { Interlocked.Increment(ref bad); if (Interlocked.Increment(ref lines) <= 20) Console.WriteLine($"  bad {(size > 9999 ? "big" : "small")} at {Now():F0} after {Now() - from:F0} ms: {e.Message}"); }
    Seen();
}
var load = Enumerable.Range(0, bigs).Select(_ => 1400 * 1024).Concat(Enumerable.Repeat(1024, 8)).Select(async size => { while (!Volatile.Read(ref done)) await One(size); }).ToArray();
var shown = 0; var shownAt = 0d; var kinds = new SortedDictionary<string, int>();
while (Now() < seconds * 1000)
{
    await Task.Delay(20);
    if (queues.Count == 2 && Volatile.Read(ref last) > 0 && Now() - Volatile.Read(ref last) > 150 && Now() - shownAt > 90)
    {
        shownAt = Now(); var line = $"at {shownAt:F0}: nothing for {shownAt - Volatile.Read(ref last):F0} ms"; var kind = "";
        foreach (var (name, monitor) in queues.OrderBy(q => q.Name == "client")) { var q = monitor.Status(); line += $" | {name} snd {q.SndPendingMsgs} msgs {q.SndPendingBytes} B, rcv {q.RcvPendingMsgs} msgs {q.RcvPendingBytes} B"; kind += name == "server" ? $"server snd {(q.SndPendingMsgs == 0 ? "empty" : "holds")}, " : $"client rcv {(q.RcvPendingMsgs == 0 ? "EMPTY" : "holds")}"; }
        kinds[kind] = kinds.GetValueOrDefault(kind) + 1; if (++shown <= 12 || kind.Contains("EMPTY") && shown < 200) Console.WriteLine("  " + line);
    }
    if (Volatile.Read(ref last) > 0 && Now() - Volatile.Read(ref last) > 80 && stacks < 6 && Environment.GetEnvironmentVariable("STACK") is { } tool)
    {
        stacks++; var at = Now();
        var p = Process.Start(new ProcessStartInfo(tool, $"report -p {Environment.ProcessId}") { RedirectStandardOutput = true })!;
        var text = await p.StandardOutput.ReadToEndAsync(); Console.WriteLine($"  STACKS asked at {at:F0}, had {Now():F0}");
        foreach (var t in text.Split("Thread (")) if (t.Contains("reply", StringComparison.OrdinalIgnoreCase) || t.Contains("ZLinkProcessExecutionPool.Receive")) Console.WriteLine("Thread (" + t);
    }
}
Volatile.Write(ref done, true);
foreach (var (k, n) in kinds) Console.WriteLine($"  QUEUES while nothing was answered: {n} x {k}");
Console.WriteLine($"RESULT x{bigs} probe {probeMs} ms: probes {probes}, over 300 ms {slowProbes}, longest {longestProbe:F0} ms; gaps {gaps}; big {big}, small {small}, bad {bad} in {seconds} s; timer turns {beats}");
Environment.Exit(0);
public sealed record Ask(int Size);
public sealed record Answer(string Text);
public sealed class Handler : IZLinkRequestHandler<Ask, Answer> { public ValueTask<Answer> HandleAsync(Ask r, IZLinkMessageContext c, CancellationToken t) => ValueTask.FromResult(new Answer(new string('x', r.Size))); }
