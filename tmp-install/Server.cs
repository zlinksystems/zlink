using System.Collections.Concurrent;
using App.Shared;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Handlers;

var builder = WebApplication.CreateBuilder(args);
builder.WebHost.UseUrls("http://127.0.0.1:5181");
builder.Services.AddZLinkFramework(options =>
{
    var mesh = options.AddRouteMesh("check").Listen("tcp://127.0.0.1:7301");
    mesh.Channel("check")
        .Server()
        .AddRequestHandler<AskHandler, Ask, Answer>()
        .AddRequestHandler<NotesHandler, NotesQuery, NotesReport>()
        .AddSendHandler<NoteHandler, Note>();
});
var app = builder.Build();
await app.StartAsync();
if (!Versions.Check("server")) return 1;
Console.WriteLine("server started");
await app.WaitForShutdownAsync();
return 0;

public static class Store
{
    public static readonly ConcurrentQueue<Note> Notes = new();
}

public sealed class AskHandler : IZLinkRequestHandler<Ask, Answer>
{
    public ValueTask<Answer> HandleAsync(Ask request, IZLinkMessageContext context, CancellationToken cancellationToken) =>
        ValueTask.FromResult(new Answer(request.Id, $"answer {request.Id} {request.Text}"));
}

public sealed class NoteHandler : IZLinkSendHandler<Note>
{
    public ValueTask HandleAsync(Note message, IZLinkMessageContext context, CancellationToken cancellationToken)
    {
        Store.Notes.Enqueue(message);
        Console.WriteLine($"server got one-way {message.Id} {message.Text}");
        return ValueTask.CompletedTask;
    }
}

public sealed class NotesHandler : IZLinkRequestHandler<NotesQuery, NotesReport>
{
    public ValueTask<NotesReport> HandleAsync(NotesQuery request, IZLinkMessageContext context, CancellationToken cancellationToken)
    {
        var notes = Store.Notes.OrderBy(n => n.Id).ToArray();
        return ValueTask.FromResult(new NotesReport(notes.Length, string.Join("|", notes.Select(n => $"{n.Id}:{n.Text}"))));
    }
}
