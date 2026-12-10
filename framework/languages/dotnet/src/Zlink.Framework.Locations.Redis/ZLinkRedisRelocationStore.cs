using StackExchange.Redis;
using Zlink.Framework.Internal;
using static Zlink.Framework.Internal.ZLinkLocationStoreLimits;

#pragma warning disable CS1066

namespace Zlink.Framework.Locations.Redis;

/// <summary>
/// Official Redis store for immutable relocation roots and participant
/// payloads. Location authority remains in <see cref="ZLinkRedisLocationStore"/>.
/// </summary>
public sealed class ZLinkRedisRelocationStore : IZLinkRelocationStore, IAsyncDisposable
{
    private const int ResultOutcomeIndex = 0;
    private const int ResultStoreNowIndex = 1;
    private const int ReadPayloadIndex = 2;
    private const int ReadExpiryIndex = 3;
    private const int WriteExpiryIndex = 2;
    private const string BlobNamespace = "{zlink-relocation-v1}:blob:";
    private const string CollisionToken = "collision";
    private const string AlreadyToken = "already";
    private const string StoredToken = "stored";
    private const string MissingToken = "missing";
    private const string FoundToken = "found";
    private const string RenewedToken = "renewed";

    private const string ObserveExpiry =
        RedisStoreClock.ReadNow
        + """
            local expiresAt = redis.call('PEXPIRETIME', KEYS[1])
            if expiresAt <= nowMs then expiresAt = nil end

            """;

    private static readonly string PutScript =
        RedisStoreClock.RetentionExpiry
        + ObserveExpiry
        + $$"""
            local newExpiry = retentionExpiry(nowMs, tonumber(ARGV[2]))
            if not newExpiry then return { '{{RedisStoreClock.InvalidRetention}}' } end
            if expiresAt then
                local current = redis.call('GET', KEYS[1])
                if current ~= ARGV[1] then
                    return { '{{CollisionToken}}', nowMs }
                end
                redis.call('PEXPIREAT', KEYS[1], newExpiry)
                return { '{{AlreadyToken}}', nowMs, newExpiry }
            end
            redis.call('SET', KEYS[1], ARGV[1], 'PXAT', newExpiry)
            return { '{{StoredToken}}', nowMs, newExpiry }
            """;

    private static readonly string ReadScript =
        ObserveExpiry
        + $$"""
            if not expiresAt then return { '{{MissingToken}}', nowMs } end
            return { '{{FoundToken}}', nowMs, redis.call('GET', KEYS[1]), expiresAt }
            """;

    private static readonly string RenewScript =
        RedisStoreClock.RetentionExpiry
        + ObserveExpiry
        + $$"""
            local newExpiry = retentionExpiry(nowMs, tonumber(ARGV[1]))
            if not newExpiry then return { '{{RedisStoreClock.InvalidRetention}}' } end
            if not expiresAt then return { '{{MissingToken}}', nowMs } end
            redis.call('PEXPIREAT', KEYS[1], newExpiry)
            return { '{{RenewedToken}}', nowMs, newExpiry }
            """;

    private readonly ConfigurationOptions _configuration;
    private readonly TimeSpan _operationTimeout;
    private readonly string _keyPrefix;
    private readonly Func<ConfigurationOptions, ValueTask<IZLinkRedisConnection>> _connect;
    private readonly SemaphoreSlim _connectGate = new(1, 1);
    private readonly object _disposeGate = new();
    private IZLinkRedisConnection? _connection;
    private Task? _disposeTask;
    private TaskCompletionSource? _operationsDrained;
    private int _activeOperations;
    private int _disposed;

    public ZLinkRedisRelocationStore(ZLinkRedisRelocationOptions options)
        : this(options, connect: null, useSharedConnection: true) { }

    internal ZLinkRedisRelocationStore(
        ZLinkRedisRelocationOptions options,
        Func<ConfigurationOptions, ValueTask<IZLinkRedisConnection>> connect
    )
        : this(options, connect, useSharedConnection: false) { }

    private ZLinkRedisRelocationStore(
        ZLinkRedisRelocationOptions options,
        Func<ConfigurationOptions, ValueTask<IZLinkRedisConnection>>? connect,
        bool useSharedConnection
    )
    {
        ArgumentNullException.ThrowIfNull(options);
        options.Validate();
        _configuration = options.BuildConfiguration();
        _operationTimeout = options.OperationTimeout;
        _keyPrefix = options.KeyPrefix;
        _connect =
            connect
            ?? ZLinkRedisConnectionPool.CreateFactory(
                _configuration,
                useSharedConnection && options.ConfigurationOptions is null
            );
    }

    public ZLinkRedisRelocationStore(Action<ZLinkRedisRelocationOptions> configure)
        : this(Configure(configure)) { }

    public async ValueTask<ZLinkBlobPutResult> PutAsync(
        ZLinkBlobReference reference,
        ReadOnlyMemory<byte> payload,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        ValidateReference(reference.Value);
        ValidatePayload(payload);
        var retentionMs = ZLinkStoreRetention.Expiry(
            0,
            ZLinkStoreRetention.ToMilliseconds(retention)
        );
        var result = await ExecuteAsync(
                async database =>
                    (RedisResult[])
                        (
                            await database
                                .ScriptEvaluateAsync(
                                    PutScript,
                                    [PayloadKey(reference.Value)],
                                    [payload.ToArray(), retentionMs]
                                )
                                .ConfigureAwait(false)
                        )!,
                cancellationToken
            )
            .ConfigureAwait(false);
        var outcome = RedisStoreClock.ValidateOutcome(result[ResultOutcomeIndex]);
        var storeNow = DateTimeOffset.FromUnixTimeMilliseconds((long)result[ResultStoreNowIndex]);
        return outcome switch
        {
            StoredToken => new ZLinkBlobPutResult.Stored(
                DateTimeOffset.FromUnixTimeMilliseconds((long)result[WriteExpiryIndex]),
                storeNow
            ),
            AlreadyToken => new ZLinkBlobPutResult.AlreadyStored(
                DateTimeOffset.FromUnixTimeMilliseconds((long)result[WriteExpiryIndex]),
                storeNow
            ),
            CollisionToken => new ZLinkBlobPutResult.Conflict(storeNow),
            _ => throw new InvalidDataException("Redis returned an unknown relocation put result."),
        };
    }

    public async ValueTask<ZLinkBlobReadResult> ReadAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default
    )
    {
        ValidateReference(reference.Value);
        var result = await ExecuteAsync(
                async database =>
                    (RedisResult[])
                        (
                            await database
                                .ScriptEvaluateAsync(ReadScript, [PayloadKey(reference.Value)], [])
                                .ConfigureAwait(false)
                        )!,
                cancellationToken
            )
            .ConfigureAwait(false);
        var storeNow = DateTimeOffset.FromUnixTimeMilliseconds((long)result[ResultStoreNowIndex]);
        if ((string)result[ResultOutcomeIndex]! == MissingToken)
            return new ZLinkBlobReadResult.Missing(storeNow);
        return new ZLinkBlobReadResult.Found(
            (byte[])result[ReadPayloadIndex]!,
            DateTimeOffset.FromUnixTimeMilliseconds((long)result[ReadExpiryIndex]),
            storeNow
        );
    }

    public async ValueTask<ZLinkBlobRenewResult> RenewAsync(
        ZLinkBlobReference reference,
        TimeSpan retention,
        CancellationToken cancellationToken = default
    )
    {
        ValidateReference(reference.Value);
        var retentionMs = ZLinkStoreRetention.Expiry(
            0,
            ZLinkStoreRetention.ToMilliseconds(retention)
        );
        var result = await ExecuteAsync(
                async database =>
                    (RedisResult[])
                        (
                            await database
                                .ScriptEvaluateAsync(
                                    RenewScript,
                                    [PayloadKey(reference.Value)],
                                    [retentionMs]
                                )
                                .ConfigureAwait(false)
                        )!,
                cancellationToken
            )
            .ConfigureAwait(false);
        var outcome = RedisStoreClock.ValidateOutcome(result[ResultOutcomeIndex]);
        var storeNow = DateTimeOffset.FromUnixTimeMilliseconds((long)result[ResultStoreNowIndex]);
        return outcome switch
        {
            RenewedToken => new ZLinkBlobRenewResult.Renewed(
                DateTimeOffset.FromUnixTimeMilliseconds((long)result[WriteExpiryIndex]),
                storeNow
            ),
            MissingToken => new ZLinkBlobRenewResult.Missing(storeNow),
            _ => throw new InvalidDataException(
                "Redis returned an unknown relocation renew result."
            ),
        };
    }

    public async ValueTask DeleteAsync(
        ZLinkBlobReference reference,
        CancellationToken cancellationToken = default
    )
    {
        ValidateReference(reference.Value);
        _ = await ExecuteAsync(
                async database =>
                    await database
                        .KeyDeleteAsync(PayloadKey(reference.Value))
                        .ConfigureAwait(false),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    public ValueTask DisposeAsync()
    {
        Task disposeTask;
        TaskCompletionSource? startDispose = null;
        lock (_disposeGate)
        {
            if (_disposeTask is null)
            {
                Volatile.Write(ref _disposed, 1);
                startDispose = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _disposeTask = DisposeCoreAsync(startDispose.Task);
            }
            disposeTask = _disposeTask;
        }
        startDispose?.TrySetResult();
        return new ValueTask(disposeTask);
    }

    private async Task DisposeCoreAsync(Task started)
    {
        await started.ConfigureAwait(false);
        Task? operationsDrained;
        lock (_disposeGate)
        {
            operationsDrained =
                _activeOperations == 0
                    ? null
                    : (
                        _operationsDrained ??= new TaskCompletionSource(
                            TaskCreationOptions.RunContinuationsAsynchronously
                        )
                    ).Task;
        }
        if (operationsDrained is not null)
            await operationsDrained.ConfigureAwait(false);

        var connection = _connection;
        _connection = null;
        try
        {
            if (connection is not null)
                await connection.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            _connectGate.Dispose();
        }
    }

    // Public, separately versioned key-space contract
    // (23-relocation-store-redis.md#8): {prefix}:{zlink-relocation-v1}:blob:
    // {reference}. The braces are a Redis Cluster hashtag so a multi-key
    // Relocation Store request stays same-slot; the domain tag keeps this
    // key space from overlapping the Location Store's opaque record
    // namespace even when both share one Redis deployment.
    private RedisKey PayloadKey(string reference) => $"{_keyPrefix}:{BlobNamespace}{reference}";

    private async ValueTask<TResult> ExecuteAsync<TResult>(
        Func<IDatabase, ValueTask<TResult>> operation,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return await ExecuteCoreAsync(operation, cancellationToken)
            .AsTask()
            .WaitAsync(_operationTimeout, cancellationToken)
            .ConfigureAwait(false);
    }

    private async ValueTask<TResult> ExecuteCoreAsync<TResult>(
        Func<IDatabase, ValueTask<TResult>> operation,
        CancellationToken cancellationToken
    )
    {
        using var lease = EnterOperation();
        var database = await GetDatabaseAsync(cancellationToken).ConfigureAwait(false);
        return await operation(database).ConfigureAwait(false);
    }

    private async ValueTask<IDatabase> GetDatabaseAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _connection) is { } connected)
            return connected.GetDatabase();

        await _connectGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var connection = _connection ??= await _connect(_configuration.Clone())
                .ConfigureAwait(false);
            return connection.GetDatabase();
        }
        finally
        {
            _connectGate.Release();
        }
    }

    private OperationLease EnterOperation()
    {
        lock (_disposeGate)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _activeOperations++;
            return new OperationLease(this);
        }
    }

    private void ExitOperation()
    {
        TaskCompletionSource? drained = null;
        lock (_disposeGate)
        {
            _activeOperations--;
            if (_activeOperations == 0 && Volatile.Read(ref _disposed) != 0)
            {
                drained = _operationsDrained;
                _operationsDrained = null;
            }
        }
        drained?.TrySetResult();
    }

    private static ZLinkRedisRelocationOptions Configure(
        Action<ZLinkRedisRelocationOptions> configure
    )
    {
        ArgumentNullException.ThrowIfNull(configure);
        var options = new ZLinkRedisRelocationOptions();
        configure(options);
        return options;
    }

    private static void ValidatePayload(ReadOnlyMemory<byte> payload)
    {
        if (payload.Length > MaximumEncodedBlobBytes)
            throw new ArgumentOutOfRangeException(nameof(payload));
    }

    private sealed class OperationLease(ZLinkRedisRelocationStore owner) : IDisposable
    {
        private ZLinkRedisRelocationStore? _owner = owner;

        public void Dispose() => Interlocked.Exchange(ref _owner, null)?.ExitOperation();
    }
}

#pragma warning restore CS1066
