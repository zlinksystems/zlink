using System.Security.Cryptography;

namespace Zlink.Framework.Runtime.Streams;

internal enum ZLinkUdpTokenValidation
{
    InvalidOrExpired,
    Accepted,
    WrongClient,
    WrongServer,
    Spent,
}

internal sealed class ZLinkUdpConnectTokenRegistry
{
    private static readonly TimeSpan StartupClockAllowance = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan DefaultMaximumLifetime = TimeSpan.FromSeconds(
        ZLinkUdpConnectTokenIssuer.MaximumLifetimeSeconds
    );

    // The issuer and netcode each truncate their own clock to seconds.
    private static readonly TimeSpan IssuerClockDifference = TimeSpan.FromSeconds(1);

    private readonly string _spotAddress;
    private readonly DateTimeOffset _startedAt;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _maximumLifetime;
    private readonly object _sync = new();
    private readonly Dictionary<string, (Reservation Reservation, bool Committed)> _tokens = new(
        StringComparer.Ordinal
    );
    private readonly SortedSet<Reservation> _byExpiry = new(
        Comparer<Reservation>.Create(
            static (left, right) =>
            {
                var byExpiry = left.ExpiresAt.CompareTo(right.ExpiresAt);
                return byExpiry != 0
                    ? byExpiry
                    : StringComparer.Ordinal.Compare(left.Hash, right.Hash);
            }
        )
    );

    internal ZLinkUdpConnectTokenRegistry(
        string spotAddress,
        DateTimeOffset startedAt,
        TimeProvider? timeProvider = null,
        TimeSpan? maximumLifetime = null
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(spotAddress);
        _spotAddress = spotAddress;
        _startedAt = startedAt;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _maximumLifetime = maximumLifetime ?? DefaultMaximumLifetime;
    }

    internal int Count
    {
        get
        {
            lock (_sync)
            {
                return _tokens.Count;
            }
        }
    }

    // Use only the authenticated issued-at value from user data; never pass the netcode public-header create_timestamp.
    // The caller authenticates the claims and supplies the same digest and canonical Spot address on every path.
    internal ZLinkUdpTokenValidation TryReserve(
        ReadOnlySpan<byte> hash,
        ulong tokenClientId,
        string tokenSpotAddress,
        DateTimeOffset issuedAt,
        DateTimeOffset expiresAt,
        ulong clientId,
        out Reservation? reservation
    )
    {
        reservation = null;
        lock (_sync)
        {
            var now = _timeProvider.GetUtcNow();
            PruneExpired(now);

            var lifetime = expiresAt - issuedAt;
            var allowance = lifetime < StartupClockAllowance ? lifetime : StartupClockAllowance;
            if (allowance < IssuerClockDifference)
                allowance = IssuerClockDifference;
            if (
                hash.Length != SHA256.HashSizeInBytes
                || lifetime < TimeSpan.Zero
                || lifetime > _maximumLifetime + IssuerClockDifference
                || expiresAt <= now
                || issuedAt < _startedAt - allowance
                || issuedAt > now + allowance
            )
            {
                return ZLinkUdpTokenValidation.InvalidOrExpired;
            }

            if (tokenClientId != clientId)
            {
                return ZLinkUdpTokenValidation.WrongClient;
            }

            if (!StringComparer.Ordinal.Equals(tokenSpotAddress, _spotAddress))
            {
                return ZLinkUdpTokenValidation.WrongServer;
            }

            var digest = Convert.ToHexString(hash);
            if (_tokens.ContainsKey(digest))
            {
                // A pending join excludes other attempts until it commits or releases the reservation.
                return ZLinkUdpTokenValidation.Spent;
            }

            reservation = new Reservation(digest, expiresAt);
            _tokens.Add(digest, (reservation, false));
            _byExpiry.Add(reservation);
            return ZLinkUdpTokenValidation.Accepted;
        }
    }

    internal void Commit(Reservation reservation) => Complete(reservation, commit: true);

    internal void Release(Reservation reservation) => Complete(reservation, commit: false);

    internal int Prune()
    {
        lock (_sync)
        {
            return PruneExpired(_timeProvider.GetUtcNow());
        }
    }

    private void Complete(Reservation reservation, bool commit)
    {
        lock (_sync)
        {
            if (
                !_tokens.TryGetValue(reservation.Hash, out var entry)
                || !ReferenceEquals(entry.Reservation, reservation)
                || entry.Committed
            )
            {
                return;
            }

            if (commit)
            {
                _tokens[reservation.Hash] = (reservation, true);
                return;
            }

            _tokens.Remove(reservation.Hash);
            _byExpiry.Remove(reservation);
        }
    }

    private int PruneExpired(DateTimeOffset now)
    {
        var removed = 0;
        while (_byExpiry.Min is { } reservation && reservation.ExpiresAt <= now)
        {
            _tokens.Remove(reservation.Hash);
            _byExpiry.Remove(reservation);
            removed++;
        }

        return removed;
    }

    internal sealed class Reservation(string hash, DateTimeOffset expiresAt)
    {
        internal string Hash { get; } = hash;
        internal DateTimeOffset ExpiresAt { get; } = expiresAt;
    }
}
