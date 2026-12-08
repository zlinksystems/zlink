using System.Buffers.Binary;

namespace Zlink.Framework.Runtime.Streams;

// The Framework issuer (not the C ABI zlink_udp_issue_connect_token, which takes this finished 256-byte user data) fills the issued-at time and length prefix.
internal static class ZLinkUdpTokenUserData
{
    internal const int Length = 256;
    internal const int MaximumApplicationLength = 246;
    private const int IssuedAtOffset = 0;
    private const int ApplicationLengthOffset = sizeof(ulong);
    private const int ApplicationOffset = ApplicationLengthOffset + sizeof(ushort);

    internal static byte[] Build(DateTimeOffset issuedAt, ReadOnlySpan<byte> application)
    {
        if (application.Length > MaximumApplicationLength)
        {
            throw new ArgumentOutOfRangeException(
                nameof(application),
                application.Length,
                $"Application user data cannot exceed {MaximumApplicationLength} bytes."
            );
        }

        var userData = new byte[Length];
        BinaryPrimitives.WriteUInt64LittleEndian(
            userData.AsSpan(IssuedAtOffset),
            checked((ulong)issuedAt.ToUnixTimeSeconds())
        );
        BinaryPrimitives.WriteUInt16LittleEndian(
            userData.AsSpan(ApplicationLengthOffset),
            checked((ushort)application.Length)
        );
        application.CopyTo(userData.AsSpan(ApplicationOffset));
        return userData;
    }

    internal static bool TryParse(
        ReadOnlySpan<byte> userData,
        out DateTimeOffset issuedAt,
        out ReadOnlyMemory<byte> application
    )
    {
        issuedAt = default;
        application = ReadOnlyMemory<byte>.Empty;
        if (userData.Length != Length)
        {
            return false;
        }

        var applicationLength = BinaryPrimitives.ReadUInt16LittleEndian(
            userData[ApplicationLengthOffset..]
        );
        if (applicationLength > MaximumApplicationLength)
        {
            return false;
        }

        // Zero padding makes every byte sequence have one strict user-data encoding.
        if (userData[(ApplicationOffset + applicationLength)..].ContainsAnyExcept((byte)0))
        {
            return false;
        }

        var unixSeconds = BinaryPrimitives.ReadUInt64LittleEndian(userData[IssuedAtOffset..]);
        if (unixSeconds > long.MaxValue)
        {
            return false;
        }

        try
        {
            issuedAt = DateTimeOffset.FromUnixTimeSeconds((long)unixSeconds);
        }
        catch (ArgumentOutOfRangeException)
        {
            return false;
        }

        application = userData.Slice(ApplicationOffset, applicationLength).ToArray();
        return true;
    }
}
