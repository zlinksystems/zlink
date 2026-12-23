using System.Net.Security;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Runtime.InteropServices;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;

namespace Systems.Zlink.Stream.Connector.Runtime;

internal static class ZlinkStreamTransportFactory
{
    public static void ValidateTransport(ZlinkStreamConnectorOptions options)
    {
        var transport = ResolveTransport(options);
        if (transport != ZlinkStreamTransport.Udp)
            return;

        if (options.Endpoint.Host.Length == 0 || options.Endpoint.Port <= 0)
            throw ConfigurationError("The UDP endpoint requires a host and port.");
        if (options.Udp is not { } udp)
            throw ConfigurationError("The UDP endpoint requires UDP options.");
        ValidateFallback(udp.TlsFallbackEndpoint, TlsScheme, nameof(udp.TlsFallbackEndpoint));
        ValidateFallback(
            udp.WssFallbackEndpoint,
            WebSocketSecureScheme,
            nameof(udp.WssFallbackEndpoint)
        );
        if (options.SkipServerCertificateValidation)
            throw ConfigurationError("The UDP endpoint requires server certificate validation.");
        if (string.IsNullOrWhiteSpace(udp.CaCertificatePath) && RequiresQuicCaFile())
            throw ConfigurationError("Supply a PEM CA file for UDP on Windows, Android, and iOS.");
    }

    public static ValueTask<IZlinkStreamConnection> ConnectAsync(
        ZlinkStreamConnectorOptions options,
        CancellationToken cancellationToken,
        Func<Uri, IZlinkUdpClient>? createUdpClient = null,
        TimeSpan? udpFallbackDelay = null
    )
    {
        var transport = ResolveTransport(options);
        if (transport != ZlinkStreamTransport.Udp)
            return ConnectStreamOrWebSocketAsync(
                options,
                options.Endpoint,
                transport,
                cancellationToken
            );

        var udp = options.Udp!;
        var candidates = new List<ZlinkStreamUdpFallback.Candidate>(2);
        if (udp.TlsFallbackEndpoint is { } tls)
            candidates.Add(
                new(tls, token => ConnectStreamAsync(options, tls, ZlinkStreamTransport.Tls, token))
            );
        if (udp.WssFallbackEndpoint is { } wss)
            candidates.Add(new(wss, token => ConnectWebSocketAsync(options, wss, token)));

        return ZlinkStreamUdpFallback.ConnectAsync(
            options.Endpoint,
            token =>
                UdpStreamConnection.ConnectAsync(
                    createUdpClient is null
                        ? ZlinkUdpNativeClient.Create(
                            options.Endpoint,
                            udp.CaCertificatePath,
                            udp.ServerName
                        )
                        : createUdpClient(options.Endpoint),
                    token
                ),
            candidates,
            cancellationToken,
            udpFallbackDelay
        );
    }

    private static void ValidateFallback(Uri? endpoint, string scheme, string option)
    {
        if (
            endpoint is not null
            && (
                !endpoint.IsAbsoluteUri
                || endpoint.Scheme != scheme
                || endpoint.Host.Length == 0
                || endpoint.Port <= 0
            )
        )
            throw ConfigurationError($"The UDP {option} must use {scheme}://.");
    }

    private static bool RequiresQuicCaFile()
    {
#if (UNITY_ANDROID || UNITY_IOS) && !UNITY_EDITOR
        return true;
#elif NET8_0_OR_GREATER
        return OperatingSystem.IsWindows()
            || OperatingSystem.IsAndroid()
            || OperatingSystem.IsIOS();
#else
        return RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
            || RuntimeInformation.IsOSPlatform(OSPlatform.Create("ANDROID"))
            || RuntimeInformation.IsOSPlatform(OSPlatform.Create("IOS"));
#endif
    }

    private static ValueTask<IZlinkStreamConnection> ConnectStreamOrWebSocketAsync(
        ZlinkStreamConnectorOptions options,
        Uri endpoint,
        ZlinkStreamTransport transport,
        CancellationToken cancellationToken
    ) =>
        transport is ZlinkStreamTransport.WebSocket or ZlinkStreamTransport.WebSocketSecure
            ? ConnectWebSocketAsync(options, endpoint, cancellationToken)
            : ConnectStreamAsync(options, endpoint, transport, cancellationToken);

    private static async ValueTask<IZlinkStreamConnection> ConnectWebSocketAsync(
        ZlinkStreamConnectorOptions options,
        Uri endpoint,
        CancellationToken cancellationToken
    )
    {
        var webSocket = new ClientWebSocket();
        try
        {
            webSocket.Options.Proxy = null;
            webSocket.Options.RemoteCertificateValidationCallback = CertificateValidationCallback(
                options.SkipServerCertificateValidation
            );

            await webSocket.ConnectAsync(endpoint, cancellationToken).ConfigureAwait(false);
            return new WebSocketConnection(webSocket);
        }
        catch
        {
            webSocket.Dispose();
            throw;
        }
    }

    private static async ValueTask<IZlinkStreamConnection> ConnectStreamAsync(
        ZlinkStreamConnectorOptions options,
        Uri endpoint,
        ZlinkStreamTransport transport,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var tcp = new TcpClient();
        try
        {
            tcp.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.KeepAlive, true);
            await tcp.ConnectAsync(endpoint.Host, endpoint.Port)
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            System.IO.Stream stream = tcp.GetStream();
            if (transport == ZlinkStreamTransport.Tls)
            {
                var ssl = new SslStream(
                    stream,
                    false,
                    CertificateValidationCallback(options.SkipServerCertificateValidation)
                );
                try
                {
                    await ssl.AuthenticateAsClientAsync(endpoint.Host)
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false);
                    stream = ssl;
                }
                catch
                {
                    await ssl.DisposeAsync().ConfigureAwait(false);
                    throw;
                }
            }

            return new StreamConnection(tcp, stream);
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    private static ZlinkStreamException ConfigurationError(string message) =>
        ZlinkStreamConnector.Error(ZlinkStreamErrorCode.ConfigurationError, message);

    private const string UdpScheme = "udp";
    private const string TcpScheme = "tcp";
    private const string TlsScheme = "tls";
    private const string WebSocketScheme = "ws";
    private const string WebSocketSecureScheme = "wss";

    private static RemoteCertificateValidationCallback CertificateValidationCallback(bool skip) =>
        skip ? static (_, _, _, _) => true : ValidateServerCertificate;

    private static bool ValidateServerCertificate(
        object sender,
        X509Certificate? certificate,
        X509Chain? chain,
        SslPolicyErrors errors
    )
    {
        if (errors != SslPolicyErrors.None)
            throw new CertificateValidationException(errors);
        return true;
    }

    internal sealed class CertificateValidationException(SslPolicyErrors errors)
        : AuthenticationException($"TLS server certificate validation failed ({errors}).");

    private static ZlinkStreamTransport ResolveTransport(ZlinkStreamConnectorOptions options)
    {
        if (!options.Endpoint.IsAbsoluteUri)
            throw ConfigurationError("Endpoint must be an absolute URI.");

        var inferred = options.Endpoint.Scheme.ToLowerInvariant() switch
        {
            UdpScheme => ZlinkStreamTransport.Udp,
            TcpScheme => ZlinkStreamTransport.Tcp,
            TlsScheme => ZlinkStreamTransport.Tls,
            WebSocketScheme => ZlinkStreamTransport.WebSocket,
            WebSocketSecureScheme => ZlinkStreamTransport.WebSocketSecure,
            _ => throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ConfigurationError,
                "Endpoint scheme is not supported."
            ),
        };

        if (options.Transport is { } configured && configured != inferred)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ConfigurationError,
                "Configured transport conflicts with endpoint scheme."
            );

        return inferred;
    }
}
