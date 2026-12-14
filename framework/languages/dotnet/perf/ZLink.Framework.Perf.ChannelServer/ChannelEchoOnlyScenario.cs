using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Contracts.Configuration;
using Zlink.Framework.Contracts.Handlers;

namespace ZLink.Framework.Perf;

// §11.2: two Channel processes, manual RouteMesh or ClientServer, no Store/objects.
// Source public request -> typed identity/full-byte validation is one operation.
// JSON payloads: 1024/4096, request/ordinary. Connector/Actor/Spot/worker/fanout metrics do not apply.
public sealed class ChannelEchoOnlyScenario(
    IZLinkRouteClient client,
    Measurement measurement,
    IZLinkRouteMeshRuntime meshRuntime,
    IZLinkClientServerRuntime channelRuntime,
    ObjectsReadiness readiness
)
{
    private readonly RoleConfig config = measurement.Config;
    private long[] sequences = [];
    private long inflightArea;
    private long comparisonEnd;

    public async Task PrepareAsync(CancellationToken stopping)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(stopping);
        timeout.CancelAfter(config.workload.setupTimeoutMs);
        try
        {
            object? channelTargetStatus = null;
            // ObserveAsync is a change stream, not an initial snapshot (monitoring §6).
            // Query public status until setup evidence is ready; never retry the probe call.
            while (true)
            {
                timeout.Token.ThrowIfCancellationRequested();
                if (config.topology == "routemesh")
                {
                    var status = meshRuntime.GetStatus(config.meshName!);
                    var channel = status.Channels.FirstOrDefault(c =>
                        c.ChannelName == config.channelName
                    );
                    if (status.IsReady && channel is { IsReady: true, ReadyTargetCount: > 0 })
                    {
                        channelTargetStatus = channel;
                        break;
                    }
                }
                else
                {
                    var status = channelRuntime.GetStatus(config.channelName!);
                    if (status.IsReady && status.ReadyTargetCount > 0)
                    {
                        channelTargetStatus = status;
                        break;
                    }
                }
                await Task.Yield();
            }
            sequences = new long[config.workload.logicalStreams!.Value];
            if (config.scenario == "stream-clientserver-comparison")
            {
                measurement.OnReset = () => Interlocked.Exchange(ref inflightArea, 0);
                measurement.EnrichSnapshot = snapshot =>
                {
                    if (PerfClock.Now >= comparisonEnd
                        && snapshot.window.measuredSeconds is > 0 and var seconds)
                        snapshot.metrics["load.inflight.mean"] =
                            Interlocked.Read(ref inflightArea) / (seconds * 1e9);
                };
            }
            var request = measurement.Request(
                0,
                (ulong)Interlocked.Increment(ref sequences[0]),
                probe: true
            );
            if (config.scenario == "stream-clientserver-comparison" && config.mode == "send")
            {
                await client.SendToChannel(config.channelName!, request).Async().AsTask().WaitAsync(timeout.Token);
                measurement.SetupEvidence = [new { kind = "sendAdmission", source = "IZLinkRouteClient.SendToChannel.Async", observedValue = request.correlationId }];
            }
            else
            {
                var reply = await client
                    .RequestToChannel(config.channelName!, request)
                    .Timeout(measurement.CallTimeout())
                    .Async<PerfEchoReply>(timeout.Token);
                PayloadPattern.ValidateIdentity(request, reply);
                measurement.Pattern.Validate(reply.payload);
                measurement.SetupEvidence =
                [
                    new
                    {
                        kind = "typedProbeEcho",
                        source = "IZLinkRouteClient.RequestToChannel.Async<PerfEchoReply>",
                        observedValue = new { request.correlationId, reply.receivedTicks, reply.clockDomainId },
                    },
                ];
            }
            readiness.Set(
                true,
                "",
                [
                    new
                    {
                        kind = "channelTarget",
                        source = config.topology == "routemesh"
                            ? "IZLinkRouteMeshRuntime.GetStatus"
                            : "IZLinkClientServerRuntime.GetStatus",
                        observedValue = channelTargetStatus,
                    },
                ]
            );
        }
        catch (Exception error)
        {
            measurement.RecordDiagnostic(error);
        }
    }

    public Task RunAsync()
    {
        if (config.scenario == "stream-clientserver-comparison")
            comparisonEnd = measurement.EndTicks;
        return ServerDrivenStreams.RunRequestsAsync(
            measurement,
            config.workload.logicalStreams!.Value,
            Issue,
            waitForCompletion: config.scenario == "stream-clientserver-comparison" && config.mode == "request"
        );
    }

    private (ValueTask Admitted, Task Completed) Issue(int stream)
    {
        if (!measurement.BeginOperation(out var started, config.mode == "send" ? "send" : "request"))
            return (ValueTask.CompletedTask, Task.CompletedTask);
        if (comparisonEnd != 0)
            Interlocked.Add(ref inflightArea, comparisonEnd - started);
        var request = measurement.Request(
            stream,
            checked((ulong)Interlocked.Increment(ref sequences[stream]))
        ) with
        {
            sentTicks = DecimalText.Of(started),
        };
        try
        {
            if (config.scenario == "stream-clientserver-comparison" && config.mode == "send")
                return (new ValueTask(CompleteSendAsync(request, started)), Task.CompletedTask);
            var pending = client
                .RequestToChannel(config.channelName!, request)
                .Timeout(measurement.CallTimeout())
                .Async<PerfEchoReply>();
            return (pending.Admitted, CompleteRequestAsync(pending, request, started));
        }
        catch (Exception error)
        {
            CompleteOperation(started, error);
            return (ValueTask.CompletedTask, Task.CompletedTask);
        }
    }

    private async Task CompleteSendAsync(PerfEchoRequest request, long started)
    {
        try
        {
            await client.SendToChannel(config.channelName!, request).Async();
            CompleteOperation(started);
        }
        catch (Exception error)
        {
            CompleteOperation(started, error);
        }
    }

    private async Task CompleteRequestAsync(
        ZLinkRequest<PerfEchoReply> pending,
        PerfEchoRequest request,
        long started
    )
    {
        try
        {
            var reply = await pending.ConfigureAwait(false);
            PayloadPattern.ValidateIdentity(request, reply);
            measurement.Pattern.Validate(reply.payload);
            CompleteOperation(started);
        }
        catch (Exception error)
        {
            CompleteOperation(started, error);
        }
    }
    private void CompleteOperation(long started, Exception? error = null)
    {
        var terminal = PerfClock.Now;
        // Subtract the part of the window after this terminal, leaving the operation's occupancy.
        if (terminal < comparisonEnd)
            Interlocked.Add(ref inflightArea, terminal - comparisonEnd);
        measurement.CompleteOperation(started, error, terminal);
    }
}

public sealed class ChannelSendHandler(Measurement measurement) : IZLinkSendHandler<PerfEchoRequest>
{
    public ValueTask HandleAsync(PerfEchoRequest request, IZLinkMessageContext context, CancellationToken cancellationToken)
    {
        measurement.HandlerEnter();
        try
        {
            measurement.ValidateRequest(request);
            measurement.RecordFirstSendProbe(request.correlationId);
            return ValueTask.CompletedTask;
        }
        catch (Exception error)
        {
            measurement.RecordDiagnostic(error);
            throw;
        }
        finally { measurement.HandlerExit(); }
    }
}

public sealed class ChannelEchoHandler(Measurement measurement)
    : IZLinkRequestHandler<PerfEchoRequest, PerfEchoReply>
{
    public ValueTask<PerfEchoReply> HandleAsync(
        PerfEchoRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    )
    {
        var received = PerfClock.Now;
        measurement.HandlerEnter();
        try
        {
            measurement.ValidateRequest(request);
            var reply = PayloadPattern.Reply(request, received);
            measurement.RecordReply(request);
            if (measurement.Phase == "setup")
                measurement.SetupEvidence =
                [
                    new
                    {
                        kind = "typedProbeReply",
                        source = "IZLinkRequestHandler<PerfEchoRequest,PerfEchoReply>",
                        observedValue = request.correlationId,
                    },
                ];
            return ValueTask.FromResult(reply);
        }
        catch (Exception error)
        {
            measurement.RecordDiagnostic(error);
            throw;
        }
        finally
        {
            measurement.HandlerExit();
        }
    }
}
