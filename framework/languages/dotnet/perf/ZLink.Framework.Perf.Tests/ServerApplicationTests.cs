using Microsoft.Extensions.Configuration;
using Xunit;

namespace ZLink.Framework.Perf.Tests;

public sealed class ServerApplicationTests
{
    [Fact]
    public void BuilderDisablesConfigFileChangeWatching()
    {
        var config = new RoleConfig(
            runId: "test-run",
            cellId: "test-cell",
            configHash: "test-hash",
            role: "ChannelServer",
            roleInstance: 1,
            scenario: "channel-echo-only",
            topology: "clientserver",
            channelName: "perf-channel",
            meshName: null,
            transportEndpoints: new Dictionary<string, string>(),
            peerEndpoint: null,
            metricsUrl: "http://127.0.0.1:0",
            applicationTriggerUrl: "http://127.0.0.1:0",
            source: false,
            objectRole: "None",
            store: null,
            spotIds: [],
            actorIds: [],
            executionMode: "single",
            workload: TestWorkload.Create(),
            provenance: new Dictionary<string, object?>()
        );

        var builder = ServerApplication.Builder(config, _ => { });

        var fileSources = builder.Configuration.Sources.OfType<FileConfigurationSource>().ToList();
        Assert.All(fileSources, source => Assert.False(source.ReloadOnChange));
    }
}
