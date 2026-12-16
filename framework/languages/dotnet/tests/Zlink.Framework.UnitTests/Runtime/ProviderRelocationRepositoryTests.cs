using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.UnitTests;

public sealed class ProviderRelocationRepositoryTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task LostPutResponse_ReconcilesTheFrameworkIssuedReference(bool providerTimeout)
    {
        var provider = new AmbiguousRelocationStore(
            commitBeforeFailure: true,
            providerTimeout: providerTimeout
        );
        var repository = new ZLinkProviderRelocationRepository(
            provider,
            new ZLinkStoreLifetime(provider)
        );
        var payload = new byte[] { 1, 2, 3, 4 };

        var first = await repository.PutRelocationAsync(payload, TimeSpan.FromMinutes(5));
        var second = await repository.PutRelocationAsync(payload, TimeSpan.FromMinutes(5));

        Assert.Equal(provider.PutReferences[0], first.Reference);
        Assert.Equal(provider.PutReferences[0], provider.ReadReferences.Single());
        Assert.NotEqual(first.Reference, second.Reference);
        Assert.Equal(first.ChecksumCrc32c, second.ChecksumCrc32c);
        Assert.Equal(2, provider.PutCalls);
        Assert.Equal(2, provider.StoredCount);
    }

    [Fact]
    public async Task FailedPutWithoutStoredBytes_StoresAgainAtTheSameReference()
    {
        var provider = new AmbiguousRelocationStore(commitBeforeFailure: false);
        var repository = new ZLinkProviderRelocationRepository(provider);

        var stored = await repository.PutRelocationAsync(new byte[] { 9 }, TimeSpan.FromMinutes(5));
        Assert.Equal(2, provider.PutCalls);
        Assert.Equal(provider.PutReferences[0], provider.PutReferences[1]);
        Assert.Equal(provider.PutReferences[0], stored.Reference);
        Assert.Equal(1, provider.StoredCount);
    }

    [Fact]
    public async Task LostPutResponse_WithDifferentBytes_AllocatesAnotherReference()
    {
        var provider = new AmbiguousRelocationStore(
            commitBeforeFailure: true,
            readBytes: new byte[] { 2 }
        );
        var repository = new ZLinkProviderRelocationRepository(provider);
        var stored = await repository.PutRelocationAsync(new byte[] { 1 }, TimeSpan.FromMinutes(5));
        Assert.Equal(2, provider.PutCalls);
        Assert.NotEqual(provider.PutReferences[0], stored.Reference);
        Assert.Equal(provider.PutReferences[1], stored.Reference);
    }

    [Fact]
    public async Task Cancellation_EndsPendingPutWaiter_WhenProviderDoesNotComplete()
    {
        using var cancellation = new CancellationTokenSource();
        var provider = new AmbiguousRelocationStore(commitBeforeFailure: false, hangPut: true);
        var repository = new ZLinkProviderRelocationRepository(provider);
        var operation = repository
            .PutRelocationAsync(new byte[] { 1 }, TimeSpan.FromMinutes(5), cancellation.Token)
            .AsTask();
        await provider.PutEntered.Task;
        cancellation.Cancel();
        try
        {
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                operation.WaitAsync(TimeSpan.FromSeconds(1))
            );
        }
        finally
        {
            provider.PutRelease.TrySetResult(
                new ZLinkBlobPutResult.Stored(
                    DateTimeOffset.UnixEpoch.AddMinutes(5),
                    DateTimeOffset.UnixEpoch
                )
            );
            try
            {
                await operation;
            }
            catch (OperationCanceledException) { }
        }
    }

    [Fact]
    public async Task LostPutResponse_ReadbackUsesOperationCancellation()
    {
        using var cancellation = new CancellationTokenSource();
        var provider = new AmbiguousRelocationStore(commitBeforeFailure: true, hangRead: true);
        var repository = new ZLinkProviderRelocationRepository(provider);
        var operation = repository
            .PutRelocationAsync(new byte[] { 7, 8 }, TimeSpan.FromMinutes(5), cancellation.Token)
            .AsTask();

        await provider.ReadEntered.Task;
        try
        {
            Assert.Equal(cancellation.Token, provider.ReadCancellation);
            cancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => operation);
        }
        finally
        {
            provider.ReadRelease.TrySetResult();
            if (!operation.IsCompleted)
                await operation;
        }
    }

    [Fact]
    public async Task SuppliedReference_AllowsExactRetryAndAllocatesNewReferenceOnConflict()
    {
        var provider = new AmbiguousRelocationStore(commitBeforeFailure: false, failNextPut: false);
        var repository = new ZLinkProviderRelocationRepository(provider);
        const string reference = "completion-receipt";

        var first = await repository.PutRelocationAtAsync(
            reference,
            new byte[] { 1, 2 },
            TimeSpan.FromHours(24)
        );
        var retry = await repository.PutRelocationAtAsync(
            reference,
            new byte[] { 1, 2 },
            TimeSpan.FromHours(24)
        );

        Assert.Equal(reference, first.Reference);
        Assert.Equal(reference, retry.Reference);
        var changed = await repository.PutRelocationAtAsync(
            reference,
            new byte[] { 2, 1 },
            TimeSpan.FromHours(24)
        );
        Assert.NotEqual(reference, changed.Reference);
        Assert.Equal(2, provider.StoredCount);
    }

    private sealed class AmbiguousRelocationStore(
        bool commitBeforeFailure,
        bool hangRead = false,
        bool failNextPut = true,
        byte[]? readBytes = null,
        bool hangPut = false,
        bool providerTimeout = false
    ) : IZLinkRelocationStore
    {
        private readonly Dictionary<string, StoredBlob> _stored = new(StringComparer.Ordinal);
        private readonly List<string> _putReferences = [];
        private readonly List<string> _readReferences = [];
        private bool _failNextPut = failNextPut;
        internal TaskCompletionSource PutEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource<ZLinkBlobPutResult> PutRelease { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource ReadEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource ReadRelease { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal CancellationToken ReadCancellation { get; private set; }
        internal int PutCalls { get; private set; }
        internal int StoredCount => _stored.Count;
        internal IReadOnlyList<string> PutReferences => _putReferences;
        internal IReadOnlyList<string> ReadReferences => _readReferences;

        public ValueTask<ZLinkBlobPutResult> PutAsync(
            ZLinkBlobReference reference,
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            PutCalls++;
            _putReferences.Add(reference.Value);
            if (hangPut)
            {
                PutEntered.TrySetResult();
                return new ValueTask<ZLinkBlobPutResult>(PutRelease.Task);
            }
            var now = DateTimeOffset.UtcNow;
            var expiresAt = now + retention;
            if (_failNextPut)
            {
                _failNextPut = false;
                if (commitBeforeFailure)
                {
                    _stored.Add(reference.Value, new StoredBlob(payload.ToArray(), expiresAt, now));
                }

                if (providerTimeout)
                    return ValueTask.FromCanceled<ZLinkBlobPutResult>(new CancellationToken(true));
                throw new IOException("put response lost");
            }

            if (_stored.TryGetValue(reference.Value, out var current))
            {
                return ValueTask.FromResult<ZLinkBlobPutResult>(
                    current.Bytes.AsSpan().SequenceEqual(payload.Span)
                        ? new ZLinkBlobPutResult.AlreadyStored(expiresAt, now)
                        : new ZLinkBlobPutResult.Conflict(now)
                );
            }

            _stored.Add(reference.Value, new StoredBlob(payload.ToArray(), expiresAt, now));
            return ValueTask.FromResult<ZLinkBlobPutResult>(
                new ZLinkBlobPutResult.Stored(expiresAt, now)
            );
        }

        public async ValueTask<ZLinkBlobReadResult> ReadAsync(
            ZLinkBlobReference reference,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            _readReferences.Add(reference.Value);
            if (hangRead)
            {
                ReadCancellation = cancellationToken;
                ReadEntered.TrySetResult();
                await ReadRelease.Task.WaitAsync(cancellationToken);
            }
            return _stored.TryGetValue(reference.Value, out var stored)
                ? new ZLinkBlobReadResult.Found(
                    readBytes ?? stored.Bytes,
                    stored.ExpiresAt,
                    stored.StoreNow
                )
                : new ZLinkBlobReadResult.Missing(DateTimeOffset.UtcNow);
        }

        public ValueTask<ZLinkBlobRenewResult> RenewAsync(
            ZLinkBlobReference reference,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        ) => throw new NotSupportedException();

        public ValueTask DeleteAsync(
            ZLinkBlobReference reference,
            CancellationToken cancellationToken = default
        ) => throw new NotSupportedException();

        private sealed record StoredBlob(
            byte[] Bytes,
            DateTimeOffset ExpiresAt,
            DateTimeOffset StoreNow
        );
    }
}
