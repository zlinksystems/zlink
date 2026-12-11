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
}
