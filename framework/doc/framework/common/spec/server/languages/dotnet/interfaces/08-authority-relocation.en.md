# .NET Location Store Provider Public Interface

[.NET per-language interface table of contents](README.en.md) · [Location Runtime](../../../05-location-relocation/01-location-runtime.en.md) ·
[Location Store SPI](../../../05-location-relocation/02-location-store.en.md)

## 1. Scope

This document fixes the C# declaration of the minimal Store SPI an
external provider author implements. The provider only implements
read, conditional atomic batch, and bounded snapshot scan on opaque
key/value.

Authority, owner lease, descriptor, reservation, capacity, aggregate, and
relocation phase are framework-private records. This document doesn't
declare a public method/result/DTO for those domains.

The primitive types and the Store interface are provided by a
separate `Zlink.Framework.Provider.Abstractions` package.

## 2. Location Store

```csharp
namespace Zlink.Framework.LocationProvider;

public readonly record struct ZLinkStoreKey(string Value);
public readonly record struct ZLinkStoreVersion(string Value);
public readonly record struct ZLinkStoreScanCursor(string Value);

public sealed record ZLinkStoreValue(
 ReadOnlyMemory<byte> Bytes,
 ZLinkStoreVersion Version,
 DateTimeOffset? ExpiresAt,
 DateTimeOffset StoreNow);

public abstract record ZLinkStoreReadResult
{
 private protected ZLinkStoreReadResult() { }

 public sealed record Missing(DateTimeOffset StoreNow)
 : ZLinkStoreReadResult;

 public sealed record Found(ZLinkStoreValue Value)
 : ZLinkStoreReadResult;
}

public abstract record ZLinkStoreCondition
{
 private protected ZLinkStoreCondition() { }

 public sealed record Missing(ZLinkStoreKey Key)
 : ZLinkStoreCondition;

 public sealed record Version(
 ZLinkStoreKey Key,
 ZLinkStoreVersion Expected)
 : ZLinkStoreCondition;

 public sealed record Value(
 ZLinkStoreKey Key,
 ReadOnlyMemory<byte> Expected)
 : ZLinkStoreCondition;

 public sealed record SumAtMost(
     IReadOnlyList<ZLinkStoreKey> Keys,
     long Delta,
     long Limit)
 : ZLinkStoreCondition;
}

public abstract record ZLinkStoreMutation
{
 private protected ZLinkStoreMutation() { }

 public sealed record Put(
 ZLinkStoreKey Key,
 ReadOnlyMemory<byte> Bytes,
 TimeSpan? Retention)
 : ZLinkStoreMutation;

 public sealed record Delete(ZLinkStoreKey Key)
 : ZLinkStoreMutation;

 public sealed record Add(
     ZLinkStoreKey Key,
     long Delta)
 : ZLinkStoreMutation;
}

public sealed record ZLinkStoreWriteRequest(
 IReadOnlyList<ZLinkStoreCondition> Conditions,
 IReadOnlyList<ZLinkStoreMutation> Mutations);

public abstract record ZLinkStoreWriteResult
{
 private protected ZLinkStoreWriteResult() { }

 public sealed record Applied(
 IReadOnlyDictionary<ZLinkStoreKey, ZLinkStoreVersion> PutVersions,
 DateTimeOffset StoreNow)
 : ZLinkStoreWriteResult;

 public sealed record Conflict(DateTimeOffset StoreNow)
 : ZLinkStoreWriteResult;

 public sealed record Corrupt(DateTimeOffset StoreNow)
 : ZLinkStoreWriteResult;
}

public sealed record ZLinkStoreScanRequest(
 string Prefix,
 ZLinkStoreScanCursor? Cursor,
 int Limit);

public sealed record ZLinkStoreScanPage(
 IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>> Items,
 ZLinkStoreScanCursor? NextCursor,
 DateTimeOffset StoreNow);

public abstract record ZLinkStoreScanResult
{
 private protected ZLinkStoreScanResult() { }

 public sealed record Page(ZLinkStoreScanPage Value)
 : ZLinkStoreScanResult;

 public sealed record Expired : ZLinkStoreScanResult;
}

/// <summary>
/// Stores opaque Framework records and applies a bounded conditional batch
/// as one atomic commit.
/// </summary>
public interface IZLinkLocationStore
{
 ValueTask<ZLinkStoreReadResult> ReadAsync(
 ZLinkStoreKey key,
 CancellationToken cancellationToken = default);

 ValueTask<ZLinkStoreWriteResult> WriteAsync(
 ZLinkStoreWriteRequest request,
 CancellationToken cancellationToken = default);

 ValueTask<ZLinkStoreScanResult> ScanAsync(
 ZLinkStoreScanRequest request,
 CancellationToken cancellationToken = default);
}
```

Key is opaque UTF-8 `1..1024` bytes, and version is provider-issued
opaque UTF-8 `1..4096` bytes. Value bytes are at most 1 MiB.
`ExpiresAt == null` is a durable value, and TTL is judged based on the
`StoreNow` included in the same result.

`WriteAsync(...)` checks every condition, and only if all are true does
it apply the whole mutation as one commit. The sum of unique keys across
conditions and mutations is at most 2,048, and the encoded request is at
most 4 MiB. A duplicate condition or duplicate mutation on the same key
is `ArgumentException`. If even one condition is false, it's `Conflict`,
and mutation and version increase are 0.

Scan limit is `1..1000`, and page encoded size is at most 4 MiB. A
subsequent page with the same cursor uses the snapshot created on the
first page. Cursor is opaque UTF-8 `1..4096` bytes. If the snapshot can't
be kept, it's `Expired`, and the framework discards the partial result
and reads from the beginning again.

## 3. Cancellation And Result Reconciliation

If the `CancellationToken` is cancelled before the call, the provider doesn't start I/O or commit. If it's cancelled or a
transport error occurs after the call has started, whether the commit was applied may be uncertain, and the framework
reconciles the result with a direct read and version
([Location runtime §10](../../../05-location-relocation/01-location-runtime.en.md#10-when-a-store-response-isnt-received)). .NET expresses a provider
exception as `ArgumentException`, `OperationCanceledException`, or a provider failure.

## 4. Lifetime

Once registration succeeds, the Store instance's lifetime is owned by the
framework. If the Store implements `IAsyncDisposable` or `IDisposable`,
the framework ends the dependent runtime first and then disposes it
exactly once.

The provider manages when the connection the Store uses is closed. After
registration, the application
doesn't call Store operations directly or replace/dispose the instance.
