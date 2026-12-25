namespace Zlink.Framework.Runtime.Locations;

// Location runtime §6.1: a batch that creates a record without the version of a record it read
// holds the lease of the writing host. A host that does not know yet that the Store was emptied
// then cannot write its old generations again.
internal sealed partial class ZLinkProviderLocationRepository
{
    // The Store confirmed that the host of this repository holds this lease.
    private volatile StoredOwner? _writerLease;

    private void HoldWriterLease(ZLinkLocationOwnerToken token) =>
        _writerLease = new(token, Encode(new OwnerRecord(token.OwnerId, token.LeaseGeneration)));

    /// <summary>A refused batch must not be sent again after the writing host lost its lease.</summary>
    internal static async ValueTask RequireLiveWriterLeaseAsync(
        IZLinkLocationStore store,
        ZLinkStoreCondition.Value writerLease,
        CancellationToken cancellationToken
    )
    {
        if (
            await store.ReadAsync(writerLease.Key, cancellationToken).ConfigureAwait(false)
                is not ZLinkStoreReadResult.Found found
            || !found.Value.Bytes.Span.SequenceEqual(writerLease.Expected.Span)
        )
            throw WriterLeaseEnded();
    }

    private static ZLinkFrameworkException WriterLeaseEnded() =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            "This host does not hold the owner lease it writes with."
        );

    private ZLinkStoreCondition.Value WriterLeaseCondition() =>
        _writerLease is { } lease
            ? new(OwnerKey(lease.Token.OwnerId), lease.Value)
            : throw WriterLeaseEnded();
}
