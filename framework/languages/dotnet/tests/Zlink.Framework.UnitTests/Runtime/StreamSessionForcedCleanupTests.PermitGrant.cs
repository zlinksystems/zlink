using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.UnitTests;

public sealed partial class StreamSessionForcedCleanupTests
{
    [Fact]
    public async Task PermitGrant_ResumesOnReceiveRole_Stream()
    {
        if (
            await IsolatedTestProcess.RunIsolatedAsync(
                typeof(StreamSessionForcedCleanupTests),
                nameof(PermitGrant_ResumesOnReceiveRole_Stream),
                processorCount: 4
            )
        )
            return;

        var registration = new ZLinkFrameworkRegistration();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(new SessionOrderingLifetime())
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var claims = new PermitGrantReceiveRoleTests.ClaimLog();
        var socket = new TestStreamSocket();
        var sent = 0;
        var recorded = 0;
        // Records the pull that takes each sent packet once.
        socket.BeforeRecvPacket = () =>
        {
            var next = socket.DequeuedPacketCount;
            if (next < Volatile.Read(ref sent) && next == recorded)
            {
                recorded++;
                claims.Record();
            }
            return true;
        };
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        var node = new ZLinkStreamNodeRuntime(
            "stream-permit-grant",
            provider,
            socket,
            new TestSocketMonitor(),
            typeof(SessionOrderingSession),
            runner,
            "test",
            applicationJobQueue: queue
        );
        try
        {
            node.Start();
            await PermitGrantReceiveRoleTests.RunOnOwnThreadAsync(() =>
                PermitGrantReceiveRoleTests.AssertGrantResumesOnReceiveRole(
                    queue,
                    claims,
                    () =>
                    {
                        // An unidentified packet returns its permit without a session.
                        Interlocked.Increment(ref sent);
                        socket.EnqueueUnidentifiedPacket([], []);
                    }
                )
            );
        }
        finally
        {
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }
}
