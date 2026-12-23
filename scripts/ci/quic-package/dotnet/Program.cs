// SPDX-License-Identifier: MPL-2.0
// Exchanges one message over udp:// between Zlink.Stream.Connector and a Core QUIC listener,
// using only the native libraries inside the NuGet packages.
using System.Buffers.Binary;
using System.Diagnostics;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Contracts;

const string PacketName = "PackageEcho";
var timeout = TimeSpan.FromSeconds(10);
var directory = Directory.CreateTempSubdirectory("zlink-quic-package-").FullName;
try
{
    var certPath = Path.Combine(directory, "server.crt");
    var keyPath = Path.Combine(directory, "server.key");
    using (var key = RSA.Create(2048))
    {
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        request.CertificateExtensions.Add(names.Build());
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        File.WriteAllText(certPath, certificate.ExportCertificatePem());
        File.WriteAllText(keyPath, key.ExportPkcs8PrivateKeyPem());
    }

    using var context = Zlink.CreateContext();
    using var server = context.CreateStreamSocket();
    server.Options.ReceiveMode = StreamReceiveMode.Packet;
    server.Options.ReceiveTimeout = timeout;
    server.SetTlsServer(certPath, keyPath);
    server.Bind("udp://127.0.0.1:*");
    Console.WriteLine($"Core QUIC listener: {server.Options.LastEndpoint}");

    await using var connector = ZlinkStreamConnectorFactory.Create(new ZlinkStreamConnectorOptions
    {
        Endpoint = new Uri(server.Options.LastEndpoint),
        Udp = new ZlinkStreamUdpOptions { CaCertificatePath = certPath, ServerName = "localhost" },
        ConnectTimeout = timeout,
        Heartbeat = new ZlinkStreamHeartbeatOptions { Enabled = false },
        Reconnect = new ZlinkStreamReconnectOptions { Enabled = false },
    });
    await connector.Connect.Async();

    var payload = "hello over QUIC"u8.ToArray();
    await connector.Send(new ZlinkStreamEncodedPayload(ZlinkStreamCodec.Raw, payload)).PacketName(PacketName).Async();
    using (var packet = StreamPacket.Create())
    {
        if (!server.RecvPacket(packet))
            throw new InvalidOperationException("The listener received no packet.");
        // A STREAM reply is the framed packet: u16 header size, u32 body size, header, body.
        var header = packet.Header!.ToArray();
        var body = packet.Body!.ToArray();
        var frame = new byte[6 + header.Length + body.Length];
        BinaryPrimitives.WriteUInt16BigEndian(frame, (ushort)header.Length);
        BinaryPrimitives.WriteUInt32BigEndian(frame.AsSpan(2), (uint)body.Length);
        header.CopyTo(frame, 6);
        body.CopyTo(frame, 6 + header.Length);
        using var reply = Message.From(frame);
        await server.Send(packet.RoutingId!.Value).Message(reply).Async().Admitted;
    }
    var echoed = await connector.WaitFor(PacketName).Timeout(timeout).Async();
    if (!echoed.Payload.Payload.Span.SequenceEqual(payload))
        throw new InvalidOperationException("The echoed payload differs.");

    var modules = Process.GetCurrentProcess().Modules.Cast<ProcessModule>().Select(module => module.FileName);
    var client = modules.First(name => Path.GetFileName(name).Contains("zlink_quic_client"));
    if (!client.StartsWith(AppContext.BaseDirectory, StringComparison.Ordinal))
        throw new InvalidOperationException($"The QUIC client was loaded from outside the app: {client}");
    Console.WriteLine($"QUIC client: {client}");
    Console.WriteLine($".NET connector exchanged {payload.Length} bytes over {connector.Options.Endpoint}");
}
finally
{
    Directory.Delete(directory, true);
}
