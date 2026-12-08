using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;

namespace Zlink.Framework.Runtime.Streams;

internal static class ZLinkUdpConnectTokenOpener
{
    internal static bool TryOpen(
        ZLinkUdpConnectTokenKeys keys,
        ulong protocolId,
        ReadOnlySpan<byte> token,
        out ulong tokenClientId,
        out string spotAddress,
        out DateTimeOffset issuedAt,
        out DateTimeOffset expiresAt,
        out ReadOnlyMemory<byte> application
    )
    {
        tokenClientId = default;
        spotAddress = string.Empty;
        issuedAt = default;
        expiresAt = default;
        application = default;
        if (token.Length != ZLinkUdpConnectTokenKeys.TokenSize)
            return false;

        var tokenBytes = token.ToArray();
        NativeClaims opened = default;
        try
        {
            var valid = keys.Verify(key =>
            {
                Span<byte> localKey = stackalloc byte[key.Length];
                try
                {
                    key.CopyTo(localKey);
                    return NativeOpen(
                            protocolId,
                            tokenBytes,
                            (nuint)tokenBytes.Length,
                            in MemoryMarshal.GetReference(localKey),
                            (nuint)localKey.Length,
                            out opened
                        ) == 0;
                }
                finally
                {
                    CryptographicOperations.ZeroMemory(localKey);
                }
            });
            if (!valid || opened.SpotAddress is null || opened.UserData is null)
                return false;
            var addressEnd = Array.IndexOf(opened.SpotAddress, (byte)0);
            if (addressEnd <= 0 || addressEnd == opened.SpotAddress.Length)
                return false;
            if (!ZLinkUdpTokenUserData.TryParse(opened.UserData, out issuedAt, out application))
                return false;
            if (opened.ExpireTimestamp > long.MaxValue)
                return false;
            try
            {
                expiresAt = DateTimeOffset.FromUnixTimeSeconds((long)opened.ExpireTimestamp);
            }
            catch (ArgumentOutOfRangeException)
            {
                return false;
            }
            tokenClientId = opened.ClientId;
            spotAddress = Encoding.UTF8.GetString(opened.SpotAddress, 0, addressEnd);
            return true;
        }
        finally
        {
            if (opened.UserData is not null)
                CryptographicOperations.ZeroMemory(opened.UserData);
            CryptographicOperations.ZeroMemory(tokenBytes);
        }
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct NativeClaims
    {
        internal ulong ClientId;
        internal ulong CreateTimestamp;
        internal ulong ExpireTimestamp;

        [MarshalAs(UnmanagedType.ByValArray, SizeConst = 256)]
        internal byte[]? SpotAddress;

        [MarshalAs(UnmanagedType.ByValArray, SizeConst = 256)]
        internal byte[]? UserData;
    }

    [DllImport(
        "zlink_udp_issuer",
        EntryPoint = "zlink_udp_open_connect_token",
        CallingConvention = CallingConvention.Cdecl
    )]
    private static extern int NativeOpen(
        ulong protocolId,
        byte[] token,
        nuint tokenLength,
        in byte key,
        nuint keyLength,
        out NativeClaims claims
    );
}
