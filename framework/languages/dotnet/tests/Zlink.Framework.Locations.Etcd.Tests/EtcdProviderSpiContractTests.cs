using System.Buffers.Binary;
using Etcdserverpb;
using Google.Protobuf;
using Grpc.Net.Client;
using Zlink.Framework.Tests;

namespace Zlink.Framework.Locations.Etcd.Tests;

public sealed class EtcdProviderSpiContractTests
{
    [Fact]
    public async Task LocationSpi()
    {
        await using var server = await FakeEtcdServer.StartAsync();
        server.Clock();
        await using var store = server.CreateStore();
        using var cancellation = new CancellationTokenSource();
        var clock = Task.Run(
            async () =>
            {
                ulong now = 1000;
                while (!cancellation.IsCancellationRequested)
                {
                    await Task.Delay(500, cancellation.Token);
                    server.Clock(now += 500);
                }
            },
            cancellation.Token
        );
        try
        {
            await ProviderSpiContract.LocationAsync(store);
        }
        finally
        {
            cancellation.Cancel();
            try
            {
                await clock;
            }
            catch (OperationCanceledException) { }
        }
    }

    public static TheoryData<string> LocationCases => new(ProviderSpiContract.LocationCases.Keys);

    [Theory]
    [MemberData(nameof(LocationCases))]
    public Task LocationSpiCase(string id) =>
        Run(id, test => ProviderSpiContract.LocationCases[id](test));

    [Fact]
    public Task LocationCloseDrainsAtDeadline() =>
        Run(ProviderSpiContract.CloseDrainsCase, ProviderSpiContract.CloseDrainsAtDeadline);

    internal static async Task Run(string id, Func<ProviderSpiContract.LocationCase, Task> test)
    {
        var endpoint = Environment.GetEnvironmentVariable("ZLINK_ETCD_SPI_ENDPOINT");
        await using var fake = endpoint is null ? await FakeEtcdServer.StartAsync() : null;
        var direct = new Uri(endpoint ?? fake!.Endpoint);
        await using var proxy = ProviderSpiContract.NeedsProxy(id)
            ? new ProviderResponseProxy(direct.Host, direct.Port)
            : null;
        var ns = $"spi-{Guid.NewGuid():N}";
        using var channel = fake is null ? GrpcChannel.ForAddress(direct) : null;
        var client = channel is null ? null : new KV.KVClient(channel);
        await AdvanceClock(DateTimeOffset.FromUnixTimeMilliseconds(1000));

        try
        {
            await using var observer = Create(direct.AbsoluteUri);
            await using var store = Create(
                proxy is null ? direct.AbsoluteUri : $"http://127.0.0.1:{proxy.Port}"
            );
            await test(new(store, observer, AdvanceClock, proxy));
        }
        finally
        {
            if (client is not null)
                await client.DeleteRangeAsync(
                    new DeleteRangeRequest
                    {
                        Key = ByteString.CopyFromUtf8(ns + "\0"),
                        RangeEnd = ByteString.CopyFromUtf8(ns + "\u0001"),
                    }
                );
        }

        ZLinkEtcdLocationStore Create(string address) =>
            new(options =>
            {
                options.Namespace = ns;
                options.Endpoints.Add(address);
                options.OperationTimeout = ProviderSpiContract.OperationTimeout;
            });

        async Task AdvanceClock(DateTimeOffset target)
        {
            var now = (ulong)target.ToUnixTimeMilliseconds();
            if (fake is not null)
            {
                fake.Clock(now, ns);
                return;
            }
            var bytes = new byte[sizeof(ulong)];
            BinaryPrimitives.WriteUInt64BigEndian(bytes, now);
            await client!.PutAsync(
                new PutRequest
                {
                    Key = ByteString.CopyFromUtf8(ns + "\0c"),
                    Value = ByteString.CopyFrom(bytes),
                }
            );
        }
    }
}
