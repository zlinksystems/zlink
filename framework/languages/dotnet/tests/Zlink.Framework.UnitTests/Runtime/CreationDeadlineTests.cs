using Xunit;
using Zlink.Framework.Contracts.Errors;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;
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
                    store.StopAnsweringAfterReservation();
                    results[index] = await Record.ExceptionAsync(() =>
                        CreateAsync(host, kind, $"deadline-{index}")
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

    private static Task CreateAsync(DestroyHost host, string kind, string actorId)
    {
        var timeout = TimeSpan.FromMilliseconds(200);
        return kind == "actor"
            ? host
                .Actors.Create(actorId, DestroyHost.ActorType)
                .InMesh(DestroyHost.Mesh)
                .Timeout(timeout)
                .Async()
                .AsTask()
            : host
                .Spots.Create(DestroyHost.RoomType)
                .InMesh(DestroyHost.Mesh)
                .Timeout(timeout)
                .Async()
                .AsTask();
    }

    /// <summary>
    /// Answers the first read after a creation's reservation only with its cancellation. The
    /// owner sends that read. A read that has no cancellation belongs to the cleanup.
    /// </summary>
    private sealed class SilentStore(IZLinkLocationStore inner) : IZLinkLocationStore
    {
        private readonly AsyncLocal<Creation?> _creation = new();
        private int _unanswered;

        internal int Unanswered => Volatile.Read(ref _unanswered);

        internal void StopAnsweringAfterReservation() => _creation.Value = new Creation();

        public async ValueTask<ZLinkStoreReadResult> ReadAsync(
            ZLinkStoreKey key,
            CancellationToken cancellationToken = default
        )
        {
            if (cancellationToken.CanBeCanceled && _creation.Value is { Reserved: true } creation)
            {
                creation.Reserved = false;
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
            if (_creation.Value is { Seen: false } creation)
                creation.Seen = creation.Reserved = true;
            return result;
        }

        public ValueTask<ZLinkStoreScanResult> ScanAsync(
            ZLinkStoreScanRequest request,
            CancellationToken cancellationToken = default
        ) => inner.ScanAsync(request, cancellationToken);

        private sealed class Creation
        {
            internal bool Seen { get; set; }
            internal bool Reserved { get; set; }
        }
    }
}
