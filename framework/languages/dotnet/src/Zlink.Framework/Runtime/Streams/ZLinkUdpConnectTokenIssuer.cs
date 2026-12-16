using System.Runtime.InteropServices;
using System.Security.Cryptography;

namespace Zlink.Framework.Runtime.Streams;

internal static class ZLinkUdpConnectTokenIssuer
{
    // ZLINK_UDP_TOKEN_LIFETIME_MAX_SECONDS in core/connect-token/include/zlink_udp_issuer.h:29 (#6772).
    internal const uint MaximumLifetimeSeconds = 60;

    private const string AddressError =
        "The Spot address must be a numeric IPv4:port or [IPv6]:port endpoint.";

    internal static byte[] Issue(
        ZLinkUdpConnectTokenKeys keys,
        ulong protocolId,
        ulong clientId,
        string spotAddress,
        ReadOnlySpan<byte> application,
        uint lifetimeSeconds,
        TimeProvider? timeProvider = null
    )
    {
        ArgumentNullException.ThrowIfNull(keys);
        ArgumentNullException.ThrowIfNull(spotAddress);
        if (spotAddress.Contains('\0'))
        {
            throw new ArgumentException(AddressError, nameof(spotAddress));
        }

        var issuedAt = (timeProvider ?? TimeProvider.System).GetUtcNow();
        byte[] userData;
        try
        {
            userData = ZLinkUdpTokenUserData.Build(issuedAt, application);
        }
        catch (OverflowException exception)
        {
            throw new InvalidOperationException(
                "Cannot issue a UDP connect token with a clock before the Unix epoch.",
                exception
            );
        }

        var address = IntPtr.Zero;
        try
        {
            address = Marshal.StringToCoTaskMemUTF8(spotAddress);
            var token = new byte[ZLinkUdpConnectTokenKeys.TokenSize];
            var issuanceKey = keys.IssuanceKey;
            Span<byte> key = stackalloc byte[issuanceKey.Length];
            IssueResult result;
            nuint tokenLength;
            try
            {
                issuanceKey.CopyTo(key);
                result = NativeIssue(
                    protocolId,
                    clientId,
                    in address,
                    1,
                    userData,
                    (nuint)userData.Length,
                    lifetimeSeconds,
                    in MemoryMarshal.GetReference(key),
                    (nuint)key.Length,
                    token,
                    ZLinkUdpConnectTokenKeys.TokenSize,
                    out tokenLength
                );
            }
            finally
            {
                CryptographicOperations.ZeroMemory(key);
            }

            switch (result)
            {
                case IssueResult.InvalidArgument:
                    throw new ArgumentOutOfRangeException(
                        nameof(lifetimeSeconds),
                        $"UDP connect token lifetime must be between 1 and {MaximumLifetimeSeconds} seconds."
                    );
                case IssueResult.BadAddress:
                    throw new ArgumentException(AddressError, nameof(spotAddress));
                case IssueResult.Success when tokenLength == ZLinkUdpConnectTokenKeys.TokenSize:
                    return token;
                default:
                    CryptographicOperations.ZeroMemory(token);
                    throw new InvalidOperationException(
                        $"UDP connect token issuance failed (native result {(int)result})."
                    );
            }
        }
        finally
        {
            CryptographicOperations.ZeroMemory(userData);
            Marshal.FreeCoTaskMem(address);
        }
    }

    private enum IssueResult : int
    {
        Success = 0,
        InvalidArgument = -1,
        BadAddress = -2,
    }

    [DllImport(
        "zlink_udp_issuer",
        EntryPoint = "zlink_udp_issue_connect_token",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern IssueResult NativeIssue(
        ulong protocolId,
        ulong clientId,
        in IntPtr spotAddresses,
        nuint spotAddressCount,
        byte[] userData,
        nuint userDataLength,
        uint lifetimeSeconds,
        in byte key,
        nuint keyLength,
        [Out] byte[] tokenOut,
        nuint tokenCapacity,
        out nuint tokenLength
    );
}
