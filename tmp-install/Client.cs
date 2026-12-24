using System.Diagnostics;
using App.Shared;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Channels;

const int Count = 20;
var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://127.0.0.1:5182");
builder.Services.AddZLinkFramework(options =>
{
    var mesh = options.AddRouteMesh("check").Listen("tcp://127.0.0.1:7302");
    mesh.Channel("check").Client();
    mesh.PeerConnections.Connect("tcp://127.0.0.1:7301");
});
var app = builder.Build();
await app.StartAsync();
var ok = Versions.Check("client");
var route = app.Services.GetRequiredService<IZLinkRouteClient>();
var run = Guid.NewGuid().ToString("N");

async Task<T> Request<T>(object message)
{
    using var limit = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    return message switch
    {
        Ask ask => (T)(object)await route.RequestToChannel("check", ask).Async<Answer>(limit.Token),
        NotesQuery query => (T)(object)await route.RequestToChannel("check", query).Async<NotesReport>(limit.Token),
        _ => throw new ArgumentException("message"),
    };
}

try
{
    // The peer connection may still be opening: only this first call is retried.
    var clock = Stopwatch.StartNew();
    while (true)
    {
        try { await Request<NotesReport>(new NotesQuery(run)); break; }
        catch (Exception e) when (clock.Elapsed < TimeSpan.FromSeconds(60))
        {
            Console.WriteLine($"client waits for the server: {e.GetType().Name}");
            await Task.Delay(500);
        }
    }
    Console.WriteLine($"client connected after {clock.ElapsedMilliseconds} ms");

    for (var i = 1; i <= Count; i++)
    {
        var answer = await Request<Answer>(new Ask(i, run));
        if (answer != new Answer(i, $"answer {i} {run}")) throw new InvalidOperationException($"wrong answer: {answer}");
    }
    Console.WriteLine($"client request/reply OK {Count}/{Count}");

    for (var i = 1; i <= Count; i++)
        await route.SendToChannel("check", new Note(i, run)).Async().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
    var want = string.Join("|", Enumerable.Range(1, Count).Select(i => $"{i}:{run}"));
    clock.Restart();
    NotesReport report;
    do
    {
        report = await Request<NotesReport>(new NotesQuery(run));
        if (report.Count >= Count) break;
        await Task.Delay(100);
    } while (clock.Elapsed < TimeSpan.FromSeconds(30));
    if (report != new NotesReport(Count, want)) throw new InvalidOperationException($"one-way messages differ: {report}");
    Console.WriteLine($"client one-way OK {report.Count}/{Count}");
}
catch (Exception e)
{
    Console.WriteLine($"client failed: {e}");
    ok = false;
}
Console.WriteLine(ok ? "RESULT OK" : "RESULT FAIL");
Environment.Exit(ok ? 0 : 1);
