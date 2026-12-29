using System.Diagnostics;
using Zlink.Framework.Runtime.Messaging;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.UnitTests;

internal static class RawMeshPeerAdmission
{
    private static readonly TimeSpan ObservationTimeout = TimeSpan.FromSeconds(2);

    internal static Task<Received> CompleteAsync(
        IDealerSocket source,
        string meshName,
        string sourceEndpoint,
        ulong lifecycleGeneration = 1,
        ulong descriptorRevision = 1
    ) =>
        CompleteAsync(
            source,
            () =>
                SubmitAdmitAsync(
                    source,
                    meshName,
                    sourceEndpoint,
                    lifecycleGeneration,
                    descriptorRevision
                )
        );

    internal static async Task<Received> CompleteAsync(IDealerSocket source, Func<Task> answer)
    {
        Received? response = null;
        try
        {
            var sawHello = false;
            for (var record = 0; record < 2; record++)
            {
                var received = await ReceiveAsync(source);
                if (
                    !ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                        ServiceHead(received.Parts),
                        out var command,
                        out _,
                        out _
                    )
                )
                {
                    received.Dispose();
                    throw new Xunit.Sdk.XunitException("Expected a route admission record.");
                }
                if (command == WireCommand.Hello)
                {
                    received.Dispose();
                    Assert.False(sawHello);
                    sawHello = true;
                    await answer();
                }
                else
                {
                    if (command != WireCommand.Admit || response is not null)
                    {
                        received.Dispose();
                        throw new Xunit.Sdk.XunitException("Expected one HELLO and one ADMIT.");
                    }
                    response = received;
                }
            }
            Assert.True(sawHello);
            return Assert.IsType<Received>(response);
        }
        catch
        {
            response?.Dispose();
            throw;
        }
    }

    internal static async Task AnswerHelloAsync(
        IDealerSocket source,
        string meshName,
        string sourceEndpoint,
        ulong lifecycleGeneration = 1,
        ulong descriptorRevision = 1
    )
    {
        using var hello = await ReceiveAsync(source);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeRouteAdmission(
                ServiceHead(hello.Parts),
                out var command,
                out _,
                out _
            )
        );
        Assert.Equal(WireCommand.Hello, command);
        await SubmitAdmitAsync(
            source,
            meshName,
            sourceEndpoint,
            lifecycleGeneration,
            descriptorRevision
        );
    }

    private static async Task SubmitAdmitAsync(
        IDealerSocket source,
        string meshName,
        string sourceEndpoint,
        ulong lifecycleGeneration,
        ulong descriptorRevision
    )
    {
        using var admit = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            ZLinkServiceWireCodec.EncodeRouteAdmission(
                WireCommand.Admit,
                meshName,
                sourceEndpoint,
                lifecycleGeneration,
                descriptorRevision,
                new Dictionary<string, uint>(StringComparer.Ordinal),
                objectRole: (byte)ZLinkMeshNodeObjectRole.Server
            )
        );
        await source.Send().Message(admit).Async(CancellationToken.None).Admitted;
    }

    internal static ReadOnlySpan<byte> ServiceHead(IReadOnlyList<Message> parts)
    {
        Assert.True(ZLinkRecordCodec.TryRead(parts, ZLinkRecordKind.Service, out var record));
        return record.Head;
    }

    private static async Task<Received> ReceiveAsync(IDealerSocket source)
    {
        var started = Stopwatch.GetTimestamp();
        while (Stopwatch.GetElapsedTime(started) < ObservationTimeout)
        {
            var received = Received.Create();
            if (source.Recv(received, RecvFlags.DontWait))
                return received;
            received.Dispose();
            await Task.Delay(10);
        }
        throw new TimeoutException("The raw peer did not receive the route handshake record.");
    }
}
