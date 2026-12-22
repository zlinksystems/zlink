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
    private readonly bool comparison =
        measurement.Config.scenario == "stream-clientserver-comparison";
    private long[] sequences = [];
    private PerfEchoRequest[] comparisonRequests = [];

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
            if (comparison)
            {
                comparisonRequests = new PerfEchoRequest[sequences.Length];
                for (var stream = 0; stream < sequences.Length; stream++)
                    comparisonRequests[stream] = measurement.Request(stream, 0);
            }
            var request = measurement.Request(
                0,
                (ulong)Interlocked.Increment(ref sequences[0]),
                probe: true
            );
            if (comparison && config.mode == "send")
            {
                await client
                    .SendToChannel(config.channelName!, request)
                    .Async()
                    .AsTask()
                    .WaitAsync(timeout.Token);
                measurement.SetupEvidence =
                [
                    new
                    {
                        kind = "sendAdmission",
                        source = "IZLinkRouteClient.SendToChannel.Async",
                        observedValue = request.correlationId,
                    },
                ];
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
                        observedValue = new
                        {
                            request.correlationId,
                            reply.receivedTicks,
                            reply.clockDomainId,
                        },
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
        if (!comparison)
            return ServerDrivenStreams.RunRequestsAsync(
                measurement,
                config.workload.logicalStreams!.Value,
                IssueNonComparison
            );
        var phase = measurement.Phase;
        var resetSeq = measurement.ResetSeq;
        foreach (var request in comparisonRequests)
        {
            request.phase = phase;
            request.resetSeq = resetSeq;
        }
        var streams = config.workload.logicalStreams!.Value;
        return config.mode == "send"
            ? Task.WhenAll(
                Enumerable
                    .Range(0, streams)
                    .Select(stream => Task.Run(() => RunComparisonSendStreamAsync(stream)))
            )
            : Task.WhenAll(
                Enumerable
                    .Range(0, streams)
                    .Select(stream => Task.Run(() => RunComparisonRequestStreamAsync(stream)))
            );
    }

    private async Task IssueNonComparison(int stream)
    {
        if (
            !measurement.BeginOperation(out var started, config.mode == "send" ? "send" : "request")
        )
            return;
        var sequence = checked((ulong)Interlocked.Increment(ref sequences[stream]));
        var request = measurement.Request(stream, sequence);
        request.sentTicks = DecimalText.Of(started);
        var expectedSequence = request.sequence;
        var expectedCorrelationId = request.correlationId;
        try
        {
            var pending = client
                .RequestToChannel(config.channelName!, request)
                .Timeout(measurement.CallTimeout())
                .Async<PerfEchoReply>();
            var completion = CompleteRequestAsync(
                pending,
                request,
                expectedSequence,
                expectedCorrelationId,
                started
            );
            await ServerDrivenStreams.AwaitAdmissionAsync(pending.Admitted, completion);
        }
        catch (Exception error)
        {
            measurement.CompleteOperation(started, error);
        }
    }

    private async Task RunComparisonSendStreamAsync(int stream)
    {
        var request = comparisonRequests[stream];
        while (measurement.CanIssue)
        {
            var started = PerfClock.Now;
            if (!measurement.BeginOperation(started, "send"))
                return;
            var sequence = checked((ulong)++sequences[stream]);
            request.UpdateComparisonOperation(sequence, PerfClock.Now);
            bool admittedInline;
            try
            {
                var pending = client.SendToChannel(config.channelName!, request).Async();
                admittedInline = pending.IsCompleted;
                await pending.ConfigureAwait(false);
                measurement.CompleteOperation(started);
            }
            catch (Exception error)
            {
                measurement.CompleteOperation(started, error);
                return;
            }
            // Release the worker thread when admission finishes inline so completions and other streams run.
            if (admittedInline)
                await Task.Yield();
        }
    }

    private async Task RunComparisonRequestStreamAsync(int stream)
    {
        var request = comparisonRequests[stream];
        while (measurement.CanIssue)
        {
            var started = PerfClock.Now;
            if (!measurement.BeginOperation(started, "request"))
                return;
            var sequence = checked((ulong)++sequences[stream]);
            request.UpdateComparisonOperation(sequence, PerfClock.Now);
            // Capture per-operation identity before submit because reused requests advance at admission.
            var expectedSequence = request.sequence;
            var expectedCorrelationId = request.correlationId;
            bool admittedInline;
            bool replyStarted = false;
            try
            {
                var pending = client
                    .RequestToChannel(config.channelName!, request)
                    .Timeout(measurement.CallTimeoutFrom(started))
                    .Async<PerfEchoReply>();
                replyStarted = true;
                _ = CompleteRequestAsync(
                    pending,
                    request,
                    expectedSequence,
                    expectedCorrelationId,
                    started
                );
                admittedInline = pending.Admitted.IsCompleted;
                await pending.Admitted.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                if (!replyStarted)
                    measurement.CompleteOperation(started, error);
                return;
            }
            // Release the worker thread when admission finishes inline so completions and other streams run.
            if (admittedInline)
                await Task.Yield();
        }
    }

    private async Task CompleteRequestAsync(
        ZLinkRequest<PerfEchoReply> pending,
        PerfEchoRequest request,
        string expectedSequence,
        string expectedCorrelationId,
        long started
    )
    {
        try
        {
            var reply = await pending.ConfigureAwait(false);
            PayloadPattern.ValidateIdentity(
                request,
                reply,
                expectedSequence,
                expectedCorrelationId
            );
            measurement.Pattern.Validate(reply.payload);
            measurement.CompleteOperation(started);
        }
        catch (Exception error)
        {
            measurement.CompleteOperation(started, error);
        }
    }
}

public sealed class ChannelSendHandler(Measurement measurement) : IZLinkSendHandler<PerfEchoRequest>
{
    public ValueTask HandleAsync(
        PerfEchoRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    )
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
        finally
        {
            measurement.HandlerExit();
        }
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
            measurement.RecordReply(request, received);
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
