using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Backend.Contracts;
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

    // Sessions finish through the socket completions of the receive source, so the
    // source outlives them. A grant it did not take must not wait for that.
    [Fact]
    public async Task StoppedReader_ReturnsAnUntakenGrantBeforeItsSessionsFinish()
    {
        var registration = new ZLinkFrameworkRegistration();
        var lifetime = new SessionOrderingLifetime();
        ZLinkFrameworkRuntime runtime = null!;
        await using var provider = new ServiceCollection()
            .AddSingleton(registration)
            .AddSingleton(lifetime)
            .AddSingleton(_ => runtime)
            .BuildServiceProvider();
        runtime = CreateRuntime(provider, registration);
        var socket = new TestStreamSocket { BlockDisconnect = true };
        var monitor = new TestSocketMonitor();
        var runner = new ZLinkRuntimeTaskRunner(
            new ZLinkRuntimeErrorSink(),
            CancellationToken.None,
            runtime.ExecutionOwner
        );
        using var queue = new ZLinkApplicationJobQueue(
            new(ZLinkApplicationJobQueueProfile.Balanced, 1, 1, 1)
        );
        var node = new ZLinkStreamNodeRuntime(
            "stream-untaken-grant",
            provider,
            socket,
            monitor,
            typeof(SessionOrderingSession),
            runner,
            "test",
            applicationJobQueue: queue
        );
        // Holds the reader between the start of its permit wait and its next stop check.
        using var waitStarted = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        socket.PermitWaitStarted = () =>
        {
            waitStarted.Set();
            release.Wait();
        };
        var shutdown = Task.CompletedTask;
        try
        {
            var routingId = RoutingId.From("untaken-grant");
            node.Start();
            monitor.Emit(
                new ZLinkBackendSocketMonitorEvent(
                    ZLinkSocketNativeEventType.ConnectionReady,
                    routingId,
                    "tcp://local",
                    "remote",
                    1,
                    MonitorEventFlags.ConnectionReadyEdge
                )
            );
            await lifetime.WaitConnectedAsync(routingId).WaitAsync(TestTimeouts.Hang);
            var held = await queue.AcquireAsync(
                CancellationToken.None,
                ZLinkApplicationJobOrigin.Remote
            );
            socket.EnqueueUnidentifiedPacket([], []);
            Assert.True(waitStarted.Wait(TestTimeouts.Hang));
            held.Dispose();
            Assert.Equal(1UL, queue.GetStatus().ReservedSupplyPermits);

            shutdown = node.DisposeAsync().AsTask();
            await socket.DisconnectStarted.Task.WaitAsync(TestTimeouts.Hang);
            release.Set();
            Assert.True(
                SpinWait.SpinUntil(() => queue.GetStatus().PermitsInUse == 0, TestTimeouts.Hang)
            );
            Assert.False(shutdown.IsCompleted);
            Assert.Equal(0, socket.DequeuedPacketCount);
        }
        finally
        {
            release.Set();
            socket.AllowDisconnect.TrySetResult();
            await shutdown.WaitAsync(TestTimeouts.Hang);
            await node.DisposeAsync();
            await runner.StopAsync();
        }
    }
}
