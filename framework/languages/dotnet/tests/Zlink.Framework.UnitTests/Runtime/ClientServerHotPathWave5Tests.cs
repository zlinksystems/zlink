// SPDX-License-Identifier: Elastic-2.0

using System.Buffers.Binary;
using System.Reflection;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Zlink.Framework.AspNetCore;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Codecs;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ClientServerHotPathWave5Tests
{
    private sealed record CommandPayload(int Value, string Text);

    private sealed record RequestPayload(int Value, string Text);

    private sealed record ResponsePayload(int Value, string Text);

    [Fact]
    public void ChannelDispatchPipelines_MultipartView_DispatchAsync_has_no_AsyncStateMachine()
    {
        var commandMethod = typeof(ZLinkChannelCommandDispatchPipeline)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(m =>
                m.Name == nameof(ZLinkChannelCommandDispatchPipeline.DispatchAsync)
                && m.GetParameters()[1].ParameterType == typeof(ZLinkMultipartPayloadView)
            );
        Assert.Null(commandMethod.GetCustomAttribute<AsyncStateMachineAttribute>());

        var requestMethod = typeof(ZLinkChannelRequestDispatchPipeline)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance)
            .Single(m =>
                m.Name == nameof(ZLinkChannelRequestDispatchPipeline.DispatchAsync)
                && m.GetParameters()[1].ParameterType == typeof(ZLinkMultipartPayloadView)
            );
        Assert.Null(requestMethod.GetCustomAttribute<AsyncStateMachineAttribute>());
    }

    [Fact]
    public async Task CommandDispatchPipeline_sync_success_completes_synchronously_and_disposes_raw_message()
    {
        var state = new CommandProbe();
        await using var host = CreateCommandHost(
            typeof(SyncCommandHandler),
            typeof(IZLinkSendHandler<CommandPayload>),
            "cmd-sync",
            sc => sc.AddSingleton(state),
            ZLinkDiagnosticsLevel.Detailed
        );

        using var record = EncodeCommand("cmd-sync", new CommandPayload(7, "ok"));
        var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
        var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);

        var vt = host.Pipeline.DispatchAsync("orders", view, header, CancellationToken.None);
        Assert.True(vt.IsCompletedSuccessfully);
        await vt;

        Assert.Equal(1, state.Calls);
        Assert.Equal(7, state.LastValue);
        Assert.True(
            await host.Logger.WaitForAsync("completed", TimeSpan.FromSeconds(2)),
            "Expected 'completed' flow trace to be logged."
        );

        await using var rawHost = CreateCommandHost(
            typeof(RawMessageCommandHandler),
            typeof(IZLinkSendHandler<Message>),
            "cmd-raw",
            sc => sc.AddSingleton(state)
        );
        using var rawBody = Message.From("raw-cmd"u8);
        using var rawRecord = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "orders",
                "cmd-raw",
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            ),
            rawBody,
            typeof(Message),
            null
        );
        var rawView = ZLinkEnvelopeCodec.DecodeChannelRecord(rawRecord);
        var rawHeader = ZLinkEnvelopeCodec.DecodeHeader(rawView.GetSpan(0), validateFlow: false);

        var rawVt = rawHost.Pipeline.DispatchAsync(
            "orders",
            rawView,
            rawHeader,
            CancellationToken.None
        );
        Assert.True(rawVt.IsCompletedSuccessfully);
        await rawVt;

        Assert.NotNull(state.LastRawMessage);
        Assert.Equal(0, state.LastRawMessage!.Size);
    }

    [Fact]
    public async Task CommandDispatchPipeline_sync_exception_drops_reports_error_and_disposes_raw_message()
    {
        var state = new CommandProbe();
        await using var host = CreateCommandHost(
            typeof(SyncThrowingRawCommandHandler),
            typeof(IZLinkSendHandler<Message>),
            "cmd-sync-throw",
            sc => sc.AddSingleton(state),
            ZLinkDiagnosticsLevel.Errors
        );

        using var rawBody = Message.From("boom"u8);
        using var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "orders",
                "cmd-sync-throw",
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            ),
            rawBody,
            typeof(Message),
            null
        );
        var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
        var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);

        var vt = host.Pipeline.DispatchAsync("orders", view, header, CancellationToken.None);
        Assert.True(vt.IsCompletedSuccessfully);
        await vt;

        Assert.NotNull(state.LastRawMessage);
        Assert.Equal(0, state.LastRawMessage!.Size);
        Assert.True(
            await host.Logger.WaitForAsync("HandlerException", TimeSpan.FromSeconds(2))
                || await host.Logger.WaitForAsync("sync command boom", TimeSpan.FromSeconds(2)),
            "Expected handler exception error to be logged."
        );
    }

    [Fact]
    public async Task CommandDispatchPipeline_async_success_and_async_exception_complete_and_dispose()
    {
        var state = new CommandProbe
        {
            Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
        };
        await using var okHost = CreateCommandHost(
            typeof(AsyncCommandHandler),
            typeof(IZLinkSendHandler<Message>),
            "cmd-async",
            sc => sc.AddSingleton(state),
            ZLinkDiagnosticsLevel.Detailed
        );
        using (var body = Message.From("async-ok"u8))
        using (
            var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Command,
                    "orders",
                    "cmd-async",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    null,
                    null,
                    null,
                    null,
                    null
                ),
                body,
                typeof(Message),
                null
            )
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
            var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);
            var vt = okHost.Pipeline.DispatchAsync("orders", view, header, CancellationToken.None);
            Assert.False(vt.IsCompletedSuccessfully);
            state.Gate!.SetResult();
            await vt;
        }
        Assert.Equal(1, state.Calls);
        Assert.NotNull(state.LastRawMessage);
        Assert.Equal(0, state.LastRawMessage!.Size);

        var errState = new CommandProbe
        {
            Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
        };
        await using var errHost = CreateCommandHost(
            typeof(AsyncThrowingCommandHandler),
            typeof(IZLinkSendHandler<Message>),
            "cmd-async-throw",
            sc => sc.AddSingleton(errState),
            ZLinkDiagnosticsLevel.Errors
        );
        using (var body = Message.From("async-boom"u8))
        using (
            var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Command,
                    "orders",
                    "cmd-async-throw",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    null,
                    null,
                    null,
                    null,
                    null
                ),
                body,
                typeof(Message),
                null
            )
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
            var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);
            var vt = errHost.Pipeline.DispatchAsync("orders", view, header, CancellationToken.None);
            Assert.False(vt.IsCompletedSuccessfully);
            errState.Gate!.SetResult();
            await vt;
        }
        Assert.NotNull(errState.LastRawMessage);
        Assert.Equal(0, errState.LastRawMessage!.Size);
        Assert.True(
            await errHost.Logger.WaitForAsync("HandlerException", TimeSpan.FromSeconds(2))
                || await errHost.Logger.WaitForAsync("async command boom", TimeSpan.FromSeconds(2)),
            "Expected async handler exception error to be logged."
        );
    }

    [Fact]
    public async Task RequestDispatchPipeline_sync_success_completes_synchronously_and_disposes_raw_message()
    {
        var state = new RequestProbe();
        await using var host = CreateRequestHost(
            typeof(SyncRequestHandler),
            typeof(IZLinkRequestHandler<RequestPayload, ResponsePayload>),
            "req-sync",
            sc => sc.AddSingleton(state),
            ZLinkDiagnosticsLevel.Detailed
        );

        var replyState = new ReplyCapture();
        using var record = EncodeRequest("req-sync", new RequestPayload(11, "ping"), "corr-1");
        var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
        var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);

        var vt = host.Pipeline.DispatchAsync(
            "orders",
            view,
            header,
            replyState,
            static (s, h, body, type) =>
            {
                s.ReplyCount++;
                s.LastHeader = h;
                s.LastBody = body;
                s.LastBodyType = type;
                return ValueTask.CompletedTask;
            },
            static (s, h) =>
            {
                s.ErrorCount++;
                s.LastErrorHeader = h;
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        Assert.True(vt.IsCompletedSuccessfully);
        await vt;
        Assert.Equal(1, replyState.ReplyCount);
        Assert.Equal(0, replyState.ErrorCount);
        Assert.Equal(new ResponsePayload(11, "ping"), replyState.LastBody);
        Assert.Equal(typeof(ResponsePayload), replyState.LastBodyType);
        Assert.True(
            await host.Logger.WaitForAsync("replied", TimeSpan.FromSeconds(2)),
            "Expected 'replied' flow trace to be logged."
        );

        await using var rawHost = CreateRequestHost(
            typeof(RawMessageRequestHandler),
            typeof(IZLinkRequestHandler<Message, ResponsePayload>),
            "req-raw",
            sc => sc.AddSingleton(state)
        );
        using var rawBody = Message.From("raw-req"u8);
        using var rawRecord = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "orders",
                "req-raw",
                ZLinkEnvelopeCodec.DefaultContentType,
                "corr-raw",
                null,
                null,
                null,
                null
            ),
            rawBody,
            typeof(Message),
            null
        );
        var rawView = ZLinkEnvelopeCodec.DecodeChannelRecord(rawRecord);
        var rawHeader = ZLinkEnvelopeCodec.DecodeHeader(rawView.GetSpan(0), validateFlow: false);
        var rawReply = new ReplyCapture();

        var rawVt = rawHost.Pipeline.DispatchAsync(
            "orders",
            rawView,
            rawHeader,
            rawReply,
            static (s, h, body, type) =>
            {
                s.ReplyCount++;
                return ValueTask.CompletedTask;
            },
            static (s, h) =>
            {
                s.ErrorCount++;
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );
        Assert.True(rawVt.IsCompletedSuccessfully);
        await rawVt;
        Assert.Equal(1, rawReply.ReplyCount);
        Assert.NotNull(state.LastRawMessage);
        Assert.Equal(0, state.LastRawMessage!.Size);
    }

    [Fact]
    public async Task RequestDispatchPipeline_sync_exception_calls_replyError_and_disposes_raw_message()
    {
        var state = new RequestProbe();
        await using var host = CreateRequestHost(
            typeof(SyncThrowingRawRequestHandler),
            typeof(IZLinkRequestHandler<Message, ResponsePayload>),
            "req-sync-throw",
            sc => sc.AddSingleton(state),
            ZLinkDiagnosticsLevel.Errors
        );

        using var rawBody = Message.From("boom"u8);
        using var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "orders",
                "req-sync-throw",
                ZLinkEnvelopeCodec.DefaultContentType,
                "corr-err",
                null,
                null,
                null,
                null
            ),
            rawBody,
            typeof(Message),
            null
        );
        var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
        var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);
        var replyState = new ReplyCapture();

        var vt = host.Pipeline.DispatchAsync(
            "orders",
            view,
            header,
            replyState,
            static (s, h, body, type) =>
            {
                s.ReplyCount++;
                return ValueTask.CompletedTask;
            },
            static (s, h) =>
            {
                s.ErrorCount++;
                s.LastErrorHeader = h;
                return ValueTask.CompletedTask;
            },
            CancellationToken.None
        );

        Assert.True(vt.IsCompletedSuccessfully);
        await vt;
        Assert.Equal(0, replyState.ReplyCount);
        Assert.Equal(1, replyState.ErrorCount);
        Assert.Equal(ZLinkMessageKind.Error, replyState.LastErrorHeader?.Kind);
        Assert.NotNull(state.LastRawMessage);
        Assert.Equal(0, state.LastRawMessage!.Size);
    }

    [Fact]
    public async Task RequestDispatchPipeline_async_handler_and_async_reply_and_errors()
    {
        var state = new RequestProbe
        {
            Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
        };
        await using var asyncHost = CreateRequestHost(
            typeof(AsyncRequestHandler),
            typeof(IZLinkRequestHandler<Message, ResponsePayload>),
            "req-async",
            sc => sc.AddSingleton(state),
            ZLinkDiagnosticsLevel.Detailed
        );

        // Async handler
        using (var body = Message.From("a"u8))
        using (
            var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "orders",
                    "req-async",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    "corr-async",
                    null,
                    null,
                    null,
                    null
                ),
                body,
                typeof(Message),
                null
            )
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
            var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);
            var replyState = new ReplyCapture();
            var vt = asyncHost.Pipeline.DispatchAsync(
                "orders",
                view,
                header,
                replyState,
                static (s, h, b, t) =>
                {
                    s.ReplyCount++;
                    return ValueTask.CompletedTask;
                },
                static (s, h) =>
                {
                    s.ErrorCount++;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            Assert.False(vt.IsCompletedSuccessfully);
            state.Gate!.SetResult();
            await vt;
            Assert.Equal(1, replyState.ReplyCount);
            Assert.Equal(0, replyState.ErrorCount);
            Assert.Equal(0, state.LastRawMessage!.Size);
        }

        // Sync handler + async reply
        await using var syncHost = CreateRequestHost(
            typeof(RawMessageRequestHandler),
            typeof(IZLinkRequestHandler<Message, ResponsePayload>),
            "req-async-reply",
            sc => sc.AddSingleton(state)
        );
        using (var body = Message.From("r"u8))
        using (
            var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "orders",
                    "req-async-reply",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    "corr-async-reply",
                    null,
                    null,
                    null,
                    null
                ),
                body,
                typeof(Message),
                null
            )
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
            var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);
            var replyGate = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            var replyState = new ReplyCapture { Gate = replyGate };
            var vt = syncHost.Pipeline.DispatchAsync(
                "orders",
                view,
                header,
                replyState,
                static async (s, h, b, t) =>
                {
                    await s.Gate!.Task.ConfigureAwait(false);
                    s.ReplyCount++;
                },
                static (s, h) =>
                {
                    s.ErrorCount++;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            Assert.False(vt.IsCompletedSuccessfully);
            replyGate.SetResult();
            await vt;
            Assert.Equal(1, replyState.ReplyCount);
            Assert.Equal(0, replyState.ErrorCount);
            Assert.Equal(0, state.LastRawMessage!.Size);
        }

        // Filter rejected
        var filterReg = new ZLinkFrameworkRegistration();
        filterReg.Filters.Add(typeof(RejectingFilter));
        await using var rejectedHost = CreateRequestHost(
            typeof(RawMessageRequestHandler),
            typeof(IZLinkRequestHandler<Message, ResponsePayload>),
            "req-reject",
            sc => sc.AddSingleton(state),
            registration: filterReg
        );
        using (var body = Message.From("x"u8))
        using (
            var record = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                new ZLinkEnvelopeHeader(
                    ZLinkMessageKind.Request,
                    "orders",
                    "req-reject",
                    ZLinkEnvelopeCodec.DefaultContentType,
                    "corr-reject",
                    null,
                    null,
                    null,
                    null
                ),
                body,
                typeof(Message),
                null
            )
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
            var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);
            var replyState = new ReplyCapture();
            await rejectedHost.Pipeline.DispatchAsync(
                "orders",
                view,
                header,
                replyState,
                static (s, h, b, t) =>
                {
                    s.ReplyCount++;
                    return ValueTask.CompletedTask;
                },
                static (s, h) =>
                {
                    s.ErrorCount++;
                    s.LastErrorHeader = h;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            Assert.Equal(0, replyState.ReplyCount);
            Assert.Equal(1, replyState.ErrorCount);
            Assert.Equal("rejected", replyState.LastErrorHeader?.ErrorCode);
            Assert.Equal(0, state.LastRawMessage!.Size);
        }

        // Handler not found
        using (
            var record = EncodeRequest("req-missing", new RequestPayload(1, "none"), "corr-miss")
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(record);
            var header = ZLinkEnvelopeCodec.DecodeHeader(view.GetSpan(0), validateFlow: false);
            var replyState = new ReplyCapture();
            var vt = syncHost.Pipeline.DispatchAsync(
                "orders",
                view,
                header,
                replyState,
                static (s, h, b, t) =>
                {
                    s.ReplyCount++;
                    return ValueTask.CompletedTask;
                },
                static (s, h) =>
                {
                    s.ErrorCount++;
                    s.LastErrorHeader = h;
                    return ValueTask.CompletedTask;
                },
                CancellationToken.None
            );
            Assert.True(vt.IsCompletedSuccessfully);
            await vt;
            Assert.Equal(0, replyState.ReplyCount);
            Assert.Equal(1, replyState.ErrorCount);
            Assert.Equal("not_found", replyState.LastErrorHeader?.ErrorCode);
        }
    }

    [Fact]
    public void EncodeChannelRecordMessage_roundtrips_empty_json_and_raw_message_bodies()
    {
        var baseHeader = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Command,
            "orders",
            "echo",
            ZLinkEnvelopeCodec.DefaultContentType,
            "corr-rt",
            null,
            null,
            null,
            null
        );

        // Empty body
        using (
            var empty = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(baseHeader, null, null, null)
        )
        {
            var raw = empty.AsReadOnlySpan();
            Assert.Equal((byte)ZLinkRecordKind.Channel, raw[0]);
            var headLen = (int)BinaryPrimitives.ReadUInt32BigEndian(raw[1..]);
            Assert.Equal(ZLinkRecordCodec.PrefixSize + headLen, raw.Length);
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(empty);
            var decodedHeader = ZLinkEnvelopeCodec.DecodeHeader(
                view.GetSpan(0),
                validateFlow: false
            );
            Assert.Equal("orders", decodedHeader.ChannelName);
            Assert.Equal("echo", decodedHeader.MessageName);
            Assert.Equal("corr-rt", decodedHeader.CorrelationId);
            Assert.True(view.GetSpan(1).IsEmpty);
        }

        // JSON body
        var payload = new CommandPayload(99, "wave5");
        using (
            var json = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                baseHeader,
                payload,
                typeof(CommandPayload),
                null
            )
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(json);
            var decodedHeader = ZLinkEnvelopeCodec.DecodeHeader(
                view.GetSpan(0),
                validateFlow: false
            );
            Assert.Equal("echo", decodedHeader.MessageName);
            var decodedBody = ZLinkEnvelopeCodec.DecodeBody(
                view,
                typeof(CommandPayload),
                decodedHeader.ContentType,
                new ZLinkCodecRegistryBuilder()
            );
            Assert.Equal(payload, decodedBody);
        }

        // Raw Message body
        var rawBytes = new byte[] { 0xDE, 0xAD, 0xBE, 0xEF, 0x01 };
        using (var body = Message.From(rawBytes))
        using (
            var rawRecord = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                baseHeader,
                body,
                typeof(Message),
                null
            )
        )
        {
            var view = ZLinkEnvelopeCodec.DecodeChannelRecord(rawRecord);
            Assert.True(view.GetSpan(1).SequenceEqual(rawBytes));
        }
    }

    private static Message EncodeCommand(string name, CommandPayload payload) =>
        ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Command,
                "orders",
                name,
                ZLinkEnvelopeCodec.DefaultContentType,
                null,
                null,
                null,
                null,
                null
            ),
            payload,
            typeof(CommandPayload),
            null
        );

    private static Message EncodeRequest(string name, RequestPayload payload, string corrId) =>
        ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
            new ZLinkEnvelopeHeader(
                ZLinkMessageKind.Request,
                "orders",
                name,
                ZLinkEnvelopeCodec.DefaultContentType,
                corrId,
                null,
                null,
                null,
                null
            ),
            payload,
            typeof(RequestPayload),
            null
        );

    private static CommandHost CreateCommandHost(
        Type handlerType,
        Type serviceInterface,
        string messageName,
        Action<IServiceCollection> configure,
        ZLinkDiagnosticsLevel level = ZLinkDiagnosticsLevel.Off
    )
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(level);
        var services = new ServiceCollection();
        configure(services);
        ZLinkFrameworkServiceRegistrar.AddFrameworkRuntime(services, registration);
        var provider = services.BuildServiceProvider();
        var logger = new CapturingLogger();
        var errors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, logger);
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var endpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            handlerType,
            serviceInterface,
            ZLinkMessageKind.Command,
            groups,
            "orders",
            messageName
        );
        var registry = new ZLinkHandlerRegistry([endpoint]);
        var dispatcher = new ZLinkHandlerDispatcher(
            provider.GetRequiredService<IServiceScopeFactory>(),
            registration,
            rootServices: provider,
            serviceDescriptors: services.ToArray()
        );
        var pipeline = new ZLinkChannelCommandDispatchPipeline(
            null,
            registry,
            dispatcher,
            _ => groups,
            errors,
            registration.Codecs
        );
        return new CommandHost(provider, pipeline, logger);
    }

    private static RequestHost CreateRequestHost(
        Type handlerType,
        Type serviceInterface,
        string messageName,
        Action<IServiceCollection> configure,
        ZLinkDiagnosticsLevel level = ZLinkDiagnosticsLevel.Off,
        ZLinkFrameworkRegistration? registration = null
    )
    {
        registration ??= new ZLinkFrameworkRegistration();
        registration.DispatchOptions.Diagnostics.SetLevel(level);
        var services = new ServiceCollection();
        configure(services);
        ZLinkFrameworkServiceRegistrar.AddFrameworkRuntime(services, registration);
        var provider = services.BuildServiceProvider();
        var logger = new CapturingLogger();
        var errors = new ZLinkDispatchErrorReporter(registration.DispatchOptions, logger);
        var groups = new HashSet<string>(StringComparer.Ordinal);
        var endpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            handlerType,
            serviceInterface,
            ZLinkMessageKind.Request,
            groups,
            "orders",
            messageName
        );
        var registry = new ZLinkHandlerRegistry([endpoint]);
        var dispatcher = new ZLinkHandlerDispatcher(
            provider.GetRequiredService<IServiceScopeFactory>(),
            registration,
            rootServices: provider,
            serviceDescriptors: services.ToArray()
        );
        var pipeline = new ZLinkChannelRequestDispatchPipeline(
            null,
            registry,
            dispatcher,
            _ => groups,
            registration.Codecs,
            errors
        );
        return new RequestHost(provider, pipeline, logger);
    }

    private sealed class CommandHost(
        ServiceProvider services,
        ZLinkChannelCommandDispatchPipeline pipeline,
        CapturingLogger logger
    ) : IAsyncDisposable
    {
        public ZLinkChannelCommandDispatchPipeline Pipeline { get; } = pipeline;
        public CapturingLogger Logger { get; } = logger;

        public ValueTask DisposeAsync() => services.DisposeAsync();
    }

    private sealed class RequestHost(
        ServiceProvider services,
        ZLinkChannelRequestDispatchPipeline pipeline,
        CapturingLogger logger
    ) : IAsyncDisposable
    {
        public ZLinkChannelRequestDispatchPipeline Pipeline { get; } = pipeline;
        public CapturingLogger Logger { get; } = logger;

        public ValueTask DisposeAsync() => services.DisposeAsync();
    }

    private sealed class ReplyCapture
    {
        public int ReplyCount;
        public int ErrorCount;
        public ZLinkEnvelopeHeader? LastHeader;
        public ZLinkEnvelopeHeader? LastErrorHeader;
        public object? LastBody;
        public Type? LastBodyType;
        public TaskCompletionSource? Gate;
    }

    private sealed class CommandProbe
    {
        public int Calls;
        public int LastValue;
        public Message? LastRawMessage;
        public TaskCompletionSource? Gate;
    }

    private sealed class RequestProbe
    {
        public int Calls;
        public Message? LastRawMessage;
        public TaskCompletionSource? Gate;
    }

    private sealed class CapturingLogger : ILogger
    {
        private readonly object _gate = new();
        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter
        )
        {
            var text = formatter(state, exception);
            if (exception is not null)
                text += " | " + exception.Message;
            lock (_gate)
                Messages.Add(text);
        }

        public async Task<bool> WaitForAsync(string substring, TimeSpan timeout)
        {
            var deadline = Environment.TickCount64 + (long)timeout.TotalMilliseconds;
            while (Environment.TickCount64 < deadline)
            {
                lock (_gate)
                {
                    if (
                        Messages.Exists(m =>
                            m.Contains(substring, StringComparison.OrdinalIgnoreCase)
                        )
                    )
                        return true;
                }
                await Task.Delay(10);
            }
            return false;
        }
    }

    private sealed class SyncCommandHandler(CommandProbe probe) : IZLinkSendHandler<CommandPayload>
    {
        public ValueTask HandleAsync(
            CommandPayload message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Calls++;
            probe.LastValue = message.Value;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class RawMessageCommandHandler(CommandProbe probe) : IZLinkSendHandler<Message>
    {
        public ValueTask HandleAsync(
            Message message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Calls++;
            probe.LastRawMessage = message;
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SyncThrowingRawCommandHandler(CommandProbe probe)
        : IZLinkSendHandler<Message>
    {
        public ValueTask HandleAsync(
            Message message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.LastRawMessage = message;
            throw new InvalidOperationException("sync command boom");
        }
    }

    private sealed class AsyncCommandHandler(CommandProbe probe) : IZLinkSendHandler<Message>
    {
        public async ValueTask HandleAsync(
            Message message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.LastRawMessage = message;
            await probe.Gate!.Task.ConfigureAwait(false);
            probe.Calls++;
        }
    }

    private sealed class AsyncThrowingCommandHandler(CommandProbe probe)
        : IZLinkSendHandler<Message>
    {
        public async ValueTask HandleAsync(
            Message message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.LastRawMessage = message;
            await probe.Gate!.Task.ConfigureAwait(false);
            throw new InvalidOperationException("async command boom");
        }
    }

    private sealed class SyncRequestHandler(RequestProbe probe)
        : IZLinkRequestHandler<RequestPayload, ResponsePayload>
    {
        public ValueTask<ResponsePayload> HandleAsync(
            RequestPayload message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Calls++;
            return ValueTask.FromResult(new ResponsePayload(message.Value, message.Text));
        }
    }

    private sealed class RawMessageRequestHandler(RequestProbe probe)
        : IZLinkRequestHandler<Message, ResponsePayload>
    {
        public ValueTask<ResponsePayload> HandleAsync(
            Message message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.Calls++;
            probe.LastRawMessage = message;
            return ValueTask.FromResult(new ResponsePayload(1, "raw"));
        }
    }

    private sealed class SyncThrowingRawRequestHandler(RequestProbe probe)
        : IZLinkRequestHandler<Message, ResponsePayload>
    {
        public ValueTask<ResponsePayload> HandleAsync(
            Message message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.LastRawMessage = message;
            throw new InvalidOperationException("sync request boom");
        }
    }

    private sealed class AsyncRequestHandler(RequestProbe probe)
        : IZLinkRequestHandler<Message, ResponsePayload>
    {
        public async ValueTask<ResponsePayload> HandleAsync(
            Message message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            probe.LastRawMessage = message;
            await probe.Gate!.Task.ConfigureAwait(false);
            probe.Calls++;
            return new ResponsePayload(2, "async");
        }
    }

    private sealed class RejectingFilter : IZLinkHandlerFilter
    {
        public ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }
}
