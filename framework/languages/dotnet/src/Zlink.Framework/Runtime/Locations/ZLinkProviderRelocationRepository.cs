namespace Zlink.Framework.Runtime.Locations;

internal sealed class ZLinkProviderRelocationRepository(
    IZLinkRelocationStore provider,
    ZLinkStoreLifetime? lifetime = null
) : IZLinkRelocationRepository
{
    public async ValueTask<ZLinkRelocationStored> PutRelocationAsync(
        ReadOnlyMemory<byte> payload,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        // Reconcile an uncertain write at the same reference. Only a confirmed
        // conflict allocates another reference.
        var reference = new ZLinkBlobReference(Guid.NewGuid().ToString("N"));
        try
        {
            return await PutAtCoreAsync(reference, payload, retention, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception) when (IsProviderFailure(exception))
        {
            ZLinkRuntimeMetrics.RecordLocationStoreError("relocation_put");
            throw;
        }
    }

    public async ValueTask<ZLinkRelocationStored> PutRelocationAtAsync(
        string reference,
        ReadOnlyMemory<byte> payload,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(reference);
        try
        {
            return await PutAtCoreAsync(
                    new ZLinkBlobReference(reference),
                    payload,
                    retention,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception) when (IsProviderFailure(exception))
        {
            ZLinkRuntimeMetrics.RecordLocationStoreError("relocation_put");
            throw;
        }
    }

    private async ValueTask<ZLinkRelocationStored> PutAtCoreAsync(
        ZLinkBlobReference reference,
        ReadOnlyMemory<byte> payload,
        TimeSpan retention,
        CancellationToken cancellationToken
    )
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ZLinkBlobPutResult result;
            try
            {
                result = await (
                    lifetime is null
                        ? provider.PutAsync(reference, payload, retention, cancellationToken)
                        : lifetime.Submit<
                            IZLinkRelocationStore,
                            (ZLinkBlobReference, ReadOnlyMemory<byte>, TimeSpan),
                            ZLinkBlobPutResult
                        >(
                            (reference, payload, retention),
                            static (target, value, token) =>
                                target.PutAsync(value.Item1, value.Item2, value.Item3, token),
                            cancellationToken
                        )
                )
                    .AsTask()
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception failure)
                when (IsProviderFailure(failure)
                    && failure
                        is not OutOfMemoryException
                            and not StackOverflowException
                            and not AccessViolationException
                )
            {
                cancellationToken.ThrowIfCancellationRequested();
                var read = await ReadAsync(reference, cancellationToken)
                    .AsTask()
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (read is ZLinkBlobReadResult.Found found)
                {
                    if (found.Bytes.Span.SequenceEqual(payload.Span))
                        return Stored(reference, payload.Span, found.ExpiresAt, found.StoreNow);
                    result = new ZLinkBlobPutResult.Conflict(found.StoreNow);
                }
                else
                    continue;
            }

            if (result is ZLinkBlobPutResult.Conflict)
            {
                reference = new ZLinkBlobReference(Guid.NewGuid().ToString("N"));
                continue;
            }
            var (expiresAt, storeNow) = result switch
            {
                ZLinkBlobPutResult.Stored stored => (stored.ExpiresAt, stored.StoreNow),
                ZLinkBlobPutResult.AlreadyStored stored => (stored.ExpiresAt, stored.StoreNow),
                _ => throw new InvalidOperationException(),
            };
            return Stored(reference, payload.Span, expiresAt, storeNow);
        }
    }

    public async ValueTask<ZLinkRelocationReadResult> GetRelocationAsync(
        string reference,
        CancellationToken cancellationToken = default
    )
    {
        ZLinkBlobReadResult result;
        try
        {
            result = await ReadAsync(new ZLinkBlobReference(reference), cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception) when (IsProviderFailure(exception))
        {
            ZLinkRuntimeMetrics.RecordLocationStoreError("relocation_get");
            throw;
        }
        return result switch
        {
            ZLinkBlobReadResult.Found found => new ZLinkRelocationReadResult.Found(
                found.Bytes,
                found.ExpiresAt,
                found.StoreNow
            ),
            ZLinkBlobReadResult.Missing => new ZLinkRelocationReadResult.Missing(),
            _ => throw new InvalidOperationException(),
        };
    }

    public async ValueTask<ZLinkRelocationRenewResult> RenewRelocationAsync(
        string reference,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        ZLinkBlobRenewResult result;
        try
        {
            result = await (
                lifetime is null
                    ? provider.RenewAsync(new(reference), retention, cancellationToken)
                    : lifetime.Submit<
                        IZLinkRelocationStore,
                        (ZLinkBlobReference, TimeSpan),
                        ZLinkBlobRenewResult
                    >(
                        (new(reference), retention),
                        static (target, value, token) =>
                            target.RenewAsync(value.Item1, value.Item2, token),
                        cancellationToken
                    )
            ).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception) when (IsProviderFailure(exception))
        {
            ZLinkRuntimeMetrics.RecordLocationStoreError("relocation_put");
            throw;
        }
        return result switch
        {
            ZLinkBlobRenewResult.Renewed renewed => new ZLinkRelocationRenewResult.Renewed(
                renewed.ExpiresAt,
                renewed.StoreNow
            ),
            ZLinkBlobRenewResult.Missing => new ZLinkRelocationRenewResult.Missing(),
            _ => throw new InvalidOperationException(),
        };
    }

    public async ValueTask<ZLinkRelocationDeleteResult> DeleteRelocationAsync(
        string reference,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        try
        {
            var key = new ZLinkBlobReference(reference);
            if (lifetime is null)
                await provider.DeleteAsync(key, cancellationToken).ConfigureAwait(false);
            else
                await lifetime
                    .Submit<IZLinkRelocationStore, ZLinkBlobReference, bool>(
                        key,
                        static async (target, value, token) =>
                        {
                            await target.DeleteAsync(value, token).ConfigureAwait(false);
                            return true;
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception exception) when (IsProviderFailure(exception))
        {
            ZLinkRuntimeMetrics.RecordLocationStoreError("relocation_delete");
            throw;
        }
        return ZLinkRelocationDeleteResult.Deleted;
    }

    private ValueTask<ZLinkBlobReadResult> ReadAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken
    ) =>
        lifetime is null
            ? provider.ReadAsync(reference, cancellationToken)
            : lifetime.Submit<IZLinkRelocationStore, ZLinkBlobReference, ZLinkBlobReadResult>(
                reference,
                static (target, value, token) => target.ReadAsync(value, token),
                cancellationToken
            );

    private static bool IsProviderFailure(Exception exception) =>
        exception
            is not ArgumentException
                and not System.Text.Json.JsonException
                and not OperationCanceledException
        && exception
            is not ZLinkFrameworkException { Kind: not ZLinkFrameworkErrorKind.Unavailable };

    private static ZLinkRelocationStored Stored(
        ZLinkBlobReference reference,
        ReadOnlySpan<byte> payload,
        DateTimeOffset expiresAt,
        DateTimeOffset storeNow
    ) => new(reference.Value, ZLinkCrc32C.Compute(payload), expiresAt, storeNow);
}
