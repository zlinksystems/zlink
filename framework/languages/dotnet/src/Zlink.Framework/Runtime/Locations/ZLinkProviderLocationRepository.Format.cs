namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkProviderLocationRepository
{
    private static readonly ZLinkStoreKey FormatKey = Key("zlink:v12:format");
    private static readonly ZLinkStoreKey GenerationFloorKey = Key("zlink:v12:generation-floor");
    private static readonly byte[] SingleStoreFormat = "single-store"u8.ToArray();
    private static readonly byte[] EarlierVersionFormat = "converted"u8.ToArray();

    public async ValueTask<ZLinkStorePreparationResult> PrepareStoreAsync(
        CancellationToken cancellationToken
    )
    {
        try
        {
            var store = await PreparedStoreAsync(cancellationToken).ConfigureAwait(false);
            return new ZLinkStorePreparationResult.Ready(store.Id, store.Membership);
        }
        catch (StoreChangedException error)
        {
            return new ZLinkStorePreparationResult.StoreChanged(error.Store.Membership);
        }
    }

    internal async ValueTask EnsureStoreFormatAsync(CancellationToken cancellationToken) =>
        await RequirePreparedStoreAsync(cancellationToken).ConfigureAwait(false);

    private async ValueTask<JoinedStore> RequirePreparedStoreAsync(
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await PreparedStoreAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (StoreChangedException error)
        {
            NotifyStoreChanged(error.Store);
            throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.Unavailable, error.Message);
        }
    }

    private async ValueTask<JoinedStore> PreparedStoreAsync(CancellationToken cancellationToken)
    {
        if (_joinedStore is { GenerationFloor: not 0 } ready)
            return ready;

        // Store §8.1 / §8.2: the marker decides before this host writes any key, including store-id.
        var format = await _provider.ReadAsync(FormatKey, cancellationToken).ConfigureAwait(false);
        if (format is ZLinkStoreReadResult.Found foundFormat)
            RequireSingleStoreFormat(foundFormat.Value.Bytes);
        var store = await JoinStoreAsync(cancellationToken).ConfigureAwait(false);
        if (store.GenerationFloor != 0)
            return store;

        if (format is ZLinkStoreReadResult.Missing)
        {
            // The marker that is stored decides again, whoever wrote it.
            RequireSingleStoreFormat(
                await PutFormatMarkerAsync(store, cancellationToken).ConfigureAwait(false)
            );
        }

        var storedFloor = await _provider
            .ReadAsync(GenerationFloorKey, cancellationToken)
            .ConfigureAwait(false);
        store.GenerationFloor = DecodeGenerationFloor(storedFloor);
        return store;
    }

    private static void RequireSingleStoreFormat(ReadOnlyMemory<byte> marker)
    {
        if (marker.Span.SequenceEqual(SingleStoreFormat))
            return;
        throw new ZLinkConfigurationException(
            marker.Span.SequenceEqual(EarlierVersionFormat)
                ? "The Location Store was used by Framework 0.36 or earlier. Stop every server, empty the store, and start again."
                : "The Location Store format is unrecognized."
        );
    }

    private async ValueTask<ReadOnlyMemory<byte>> PutFormatMarkerAsync(
        JoinedStore store,
        CancellationToken cancellationToken
    )
    {
        var request = new ZLinkStoreWriteRequest(
            [new ZLinkStoreCondition.Missing(FormatKey), store.Condition],
            [new ZLinkStoreMutation.Put(FormatKey, SingleStoreFormat, null)]
        );
        var writeFailed = false;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                var result = await _provider
                    .WriteAsync(request, cancellationToken)
                    .ConfigureAwait(false);
                switch (result)
                {
                    case ZLinkStoreWriteResult.Applied:
                        return SingleStoreFormat;
                    case ZLinkStoreWriteResult.Conflict:
                        break;
                    default:
                        throw new ZLinkConfigurationException(
                            "The Location Store rejected the format marker."
                        );
                }
            }
            catch (ArgumentException error)
            {
                throw new ZLinkConfigurationException(
                    $"Invalid Location Store format marker batch. {error.Message}"
                );
            }
            catch (ZLinkFrameworkException error)
                when (error.Kind == ZLinkFrameworkErrorKind.Unavailable)
            {
                // A write may have committed before its response was lost. Confirm the Store ID
                // and format marker before deciding whether one retry is needed.
                if (writeFailed)
                    throw;
                writeFailed = true;
            }

            if (!await IsStillJoinedAsync(store, cancellationToken).ConfigureAwait(false))
                throw new StoreChangedException(store);
            var current = await _provider
                .ReadAsync(FormatKey, cancellationToken)
                .ConfigureAwait(false);
            if (current is ZLinkStoreReadResult.Found found)
                return found.Value.Bytes;
        }
    }

    private static ulong DecodeGenerationFloor(ZLinkStoreReadResult result)
    {
        if (result is not ZLinkStoreReadResult.Found found)
            return 1;
        try
        {
            return DecodeGenerationCounter(found.Value.Bytes);
        }
        catch (InvalidDataException error)
        {
            throw new ZLinkConfigurationException(error.Message);
        }
    }
}
