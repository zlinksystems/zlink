using System.Net.Security;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;

namespace Systems.Zlink.Stream.Connector.Runtime;

internal static class ZlinkStreamTransportFactory
{
    public static void ValidateTransport(ZlinkStreamConnectorOptions options) =>
        _ = ResolveAndValidateTransport(options);

    private static ZlinkStreamTransport ResolveAndValidateTransport(
        ZlinkStreamConnectorOptions options
    )
    {
        var transport = ResolveTransport(options);
        if (transport != ZlinkStreamTransport.Udp)
            return transport;

        if (options.Endpoint.Host.Length == 0 || options.Endpoint.Port is <= 0 or > ushort.MaxValue)
            throw ConfigurationError("The UDP endpoint requires a host and port.");
        if (options.Udp is not { ConnectTokenProvider: not null } udp)
            throw ConfigurationError("UDP connect options require a connect token provider.");
        if (
            udp.FallbackEndpoint is not { IsAbsoluteUri: true } fallback
            || fallback.Scheme is not (TlsScheme or WebSocketSecureScheme)
            || fallback.Host.Length == 0
            || fallback.Port <= 0
        )
            throw ConfigurationError("The UDP fallback endpoint must use tls:// or wss://.");
        return transport;
    }

    public static ValueTask<IZlinkStreamConnection> ConnectAsync(
        ZlinkStreamConnectorOptions options,
        CancellationToken cancellationToken,
        Func<Uri, IZlinkUdpClient>? createUdpClient = null,
        TimeSpan? udpFallbackDelay = null
    )
    {
        var transport = ResolveAndValidateTransport(options);
        if (transport != ZlinkStreamTransport.Udp)
            return ConnectStreamOrWebSocketAsync(
                options,
                options.Endpoint,
                transport,
                cancellationToken
            );

        var udp = options.Udp!;
        var fallback = udp.FallbackEndpoint;
        var fallbackTransport =
            fallback.Scheme == TlsScheme
                ? ZlinkStreamTransport.Tls
                : ZlinkStreamTransport.WebSocketSecure;

        return ConnectUdpAsync(
            udp,
            () => createUdpClient is null
                ? ZlinkUdpNativeClient.Create(options.Endpoint)
                : createUdpClient(options.Endpoint),
            token => ConnectStreamOrWebSocketAsync(options, fallback, fallbackTransport, token),
            udpFallbackDelay ?? UdpFallbackDelay,
            cancellationToken
        );
    }

    private static async ValueTask<IZlinkStreamConnection> ConnectUdpAsync(
        ZlinkStreamUdpOptions options,
        Func<IZlinkUdpClient> createClient,
        Func<CancellationToken, ValueTask<IZlinkStreamConnection>> connectSecure,
        TimeSpan fallbackDelay,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var token = await options
            .ConnectTokenProvider(cancellationToken)
            .AsTask()
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        if (token.Length != 2048)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                "The UDP connect token must contain 2048 bytes."
            );

        return await ZlinkStreamUdpFallback
            .ConnectAsync(createClient, connectSecure, fallbackDelay, cancellationToken)
            .ConfigureAwait(false);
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

    // UDP gets this head start before the tls:// or wss:// attempt joins (zlink-docs
    // 02-udp-transport.md §6, proposed 1.5 s). Both attempts share the one ConnectTimeout.
    private static readonly TimeSpan UdpFallbackDelay = TimeSpan.FromMilliseconds(1500);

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
