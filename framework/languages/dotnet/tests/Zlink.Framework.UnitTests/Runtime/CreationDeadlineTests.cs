using System.Collections.Concurrent;
using Xunit;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Spots;
using Zlink.Framework.UnitTests.ActorDestroyAcceptance;

namespace Zlink.Framework.UnitTests.Runtime;

/// <summary>
/// Actor model §6.2: one deadline covers the whole creation, and a creation that it ends has the
/// result DeadlineExceeded in whichever step it was.
/// </summary>
public sealed class CreationDeadlineTests
{
    private const int Creations = 200;

    [Theory]
    [InlineData("actor")]
    [InlineData("spot")]
    public async Task A_deadline_that_passes_on_the_owner_ends_with_DeadlineExceeded(string kind)
    {
        var store = new SilentStore(new ZLinkInMemoryProviderLocationStore());
        await using var host = await DestroyHost.StartAsync(store);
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
                    results[index] = await Record.ExceptionAsync(() =>
                        CreateAsync(host, kind, id)
                    );
                }
            )
            .WaitAsync(TimeSpan.FromSeconds(60));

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

    private static Task CreateAsync(DestroyHost host, string kind, string id)
    {
        var timeout = TimeSpan.FromMilliseconds(200);
        return kind == "actor"
            ? host
                .Actors.Create(id, DestroyHost.ActorType)
                .InMesh(DestroyHost.Mesh)
                .Timeout(timeout)
                .Async()
                .AsTask()
            : host
                .Spots.GetOrCreate(id, DestroyHost.RoomType)
                .InMesh(DestroyHost.Mesh)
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
