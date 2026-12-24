using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Contracts.Actors;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Contracts.Spots;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.UnitTests.CreationDeadline;

/// <summary>
/// Actor model §6.2: one deadline covers the whole creation, and a creation that it ends has the
/// result DeadlineExceeded in whichever step it was.
/// </summary>
public sealed class CreationDeadlineTests
{
    private const string Mesh = "deadline";
    private const int Creations = 200;

    [Theory]
    [InlineData("actor")]
    [InlineData("spot")]
    public async Task A_deadline_that_passes_on_the_owner_ends_with_DeadlineExceeded(string kind)
    {
        var store = new SilentStore(new ZLinkInMemoryProviderLocationStore());
        using var app = Build(store);
        await app.StartAsync();
        var results = new Exception?[Creations];

        await Parallel
            .ForEachAsync(
                Enumerable.Range(0, Creations),
                new ParallelOptions { MaxDegreeOfParallelism = 16 },
                async (index, _) =>
                {
                    var id = $"deadline-{index}";
                    store.StopAnsweringAfterReservation(
                        kind == "actor"
                            ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(id)
                            : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(id)
                    );
                    results[index] = await Record.ExceptionAsync(() => CreateAsync(app.Services, kind, id));
                }
            )
            .WaitAsync(TimeSpan.FromSeconds(60));
        await app.StopAsync();

        Assert.NotEqual(0, store.Unanswered);
        Assert.All(
            results,
            result =>
                Assert.True(
                    result
                        is ZLinkFrameworkException
                        {
                            Kind: ZLinkFrameworkErrorKind.DeadlineExceeded
                        },
                    $"Expected DeadlineExceeded, but was: {result}"
                )
        );
    }

    private static IHost Build(IZLinkLocationStore store)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddZLinkFramework(options =>
        {
            options.DisableImplicitHandlerAutoRegistration();
            options.AddLocationStore(store);
            var objects = options
                .AddRouteMesh(Mesh)
                .Listen("tcp://127.0.0.1:0")
                .Objects()
                .Server();
            objects.AddEntrySpot<DeadlineEntry>();
            objects.AddSpotFactory<DeadlineRoom>("room", factory => factory.DisableRelocation());
            objects.AddActorFactory<DeadlineActor, DeadlineActorFactory>(
                "actor",
                factory => factory.DisableRelocation()
            );
        });
        return builder.Build();
    }

    private static Task CreateAsync(IServiceProvider services, string kind, string id)
    {
        var timeout = TimeSpan.FromMilliseconds(200);
        return kind == "actor"
            ? services
                .GetRequiredService<IZLinkActorManager>()
                .Create(id, "actor")
                .InMesh(Mesh)
                .Timeout(timeout)
                .Async()
                .AsTask()
            : services
                .GetRequiredService<IZLinkSpotManager>()
                .GetOrCreate(id, "room")
                .InMesh(Mesh)
                .Timeout(timeout)
                .Async()
                .AsTask();
    }

    /// <summary>
    /// Answers the first read of an object's authority after its reservation only with the
    /// cancellation of that read. The owner sends it. A read without cancellation is cleanup.
    /// </summary>
    private sealed class SilentStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        // The value says whether the reservation is written.
        private readonly ConcurrentDictionary<ZLinkStoreKey, bool> _creations = new();
        private int _unanswered;

        internal int Unanswered => Volatile.Read(ref _unanswered);

        internal void StopAnsweringAfterReservation(ZLinkAuthorityKey key) =>
            _creations[ZLinkProviderLocationRepository.AuthorityMetaKey(key)] = false;

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (cancellationToken.CanBeCanceled && _creations.TryRemove(new(key, true)))
            {
                Interlocked.Increment(ref _unanswered);
                await Task.Delay(Timeout.Infinite, cancellationToken);
            }
            return await inner.ReadAsync(key, cancellationToken);
        }

        public async ValueTask<ZLinkStoreWriteResult> WriteAsync(
            ZLinkStoreWriteRequest request,
            CancellationToken cancellationToken = default
        )
        {
            var result = await inner.WriteAsync(request, cancellationToken);
            foreach (var put in request.Mutations.OfType<ZLinkStoreMutation.Put>())
                _creations.TryUpdate(put.Key, true, false);
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);
    }
}

public sealed class DeadlineActor(IZLinkActorContext context) : IZLinkActor
{
    public IZLinkActorContext Context { get; } = context;
}

public sealed class DeadlineActorFactory : IZLinkActorFactory<DeadlineActor>
{
    public ValueTask<DeadlineActor> CreateAsync(IZLinkActorContext context, CancellationToken ct) =>
        ValueTask.FromResult(new DeadlineActor(context));
}

public sealed class DeadlineEntry(IZLinkEntrySpotContext context) : IZLinkEntrySpot<DeadlineActor>
{
    public IZLinkEntrySpotContext Context { get; } = context;

    public void Configure() { }

    public ValueTask OnJoinedActorAsync(DeadlineActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(DeadlineActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(DeadlineActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}

public sealed class DeadlineRoom(IZLinkSpotContext context) : IZLinkSpot<DeadlineActor>
{
    public IZLinkSpotContext Context { get; } = context;

    public void Configure() { }

    public ValueTask<ZLinkSpotActorJoinResult> OnActorJoinAsync(
        string actorId,
        ZLinkMessage request,
        CancellationToken ct
    ) => ValueTask.FromResult(ZLinkSpotActorJoinResult.Accept());

    public ValueTask OnJoinedActorAsync(DeadlineActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnDisconnectActorAsync(DeadlineActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;

    public ValueTask OnLeaveActorAsync(DeadlineActor actor, CancellationToken ct) =>
        ValueTask.CompletedTask;
}
