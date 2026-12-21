using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Zlink.Framework.AspNetCore;

namespace Zlink.Framework.UnitTests;

public sealed class HandlerHotPathDispatchTests
{
    private static readonly ZLinkMessageContext TestContext = new(
        "hotpath-node",
        "hotpath",
        "TestMessage",
        ZLinkEnvelopeCodec.DefaultContentType,
        metadata: null,
        "corr-1"
    );

    [Fact]
    public async Task ZeroArgAndSingletonOnlyHandlers_SkipScopeCreation()
    {
        var (services, dispatcher, scopeFactory) = CreateHost(sc =>
        {
            sc.AddSingleton<SingletonDep>();
        });
        await using var _ = services;

        var zeroArgEndpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(ZeroArgHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );
        var singletonEndpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(SingletonOnlyHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );

        var r1 = await dispatcher.DispatchAsync(
            zeroArgEndpoint,
            new TestMsg(1),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );
        var r2 = await dispatcher.DispatchAsync(
            singletonEndpoint,
            new TestMsg(2),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );

        Assert.True(r1.HandlerInvoked);
        Assert.True(r2.HandlerInvoked);
        Assert.Equal(0, scopeFactory.CreateScopeCount);
        Assert.Equal(0, scopeFactory.DisposeScopeCount);
    }

    [Fact]
    public async Task LastRegistrationLifetime_DeterminesScopeRequirement()
    {
        // Singleton registered first, overridden by Scoped last => MUST create scope.
        var (scopedServices, scopedDispatcher, scopedFactory) = CreateHost(sc =>
        {
            sc.AddSingleton<SingletonDep>();
            sc.AddScoped<SingletonDep>();
        });
        await using var _1 = scopedServices;
        var endpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(SingletonOnlyHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );

        await scopedDispatcher.DispatchAsync(
            endpoint,
            new TestMsg(1),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );
        Assert.Equal(1, scopedFactory.CreateScopeCount);
        Assert.Equal(1, scopedFactory.DisposeScopeCount);

        // Scoped registered first, overridden by Singleton last => MUST skip scope.
        var (singletonServices, singletonDispatcher, singletonFactory) = CreateHost(sc =>
        {
            sc.AddScoped<SingletonDep>();
            sc.AddSingleton<SingletonDep>();
        });
        await using var _2 = singletonServices;

        await singletonDispatcher.DispatchAsync(
            endpoint,
            new TestMsg(2),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );
        Assert.Equal(0, singletonFactory.CreateScopeCount);
        Assert.Equal(0, singletonFactory.DisposeScopeCount);
    }

    [Theory]
    [InlineData(typeof(ScopedDepHandler))]
    [InlineData(typeof(TransientDepHandler))]
    [InlineData(typeof(ServiceProviderDepHandler))]
    [InlineData(typeof(EnumerableDepHandler))]
    [InlineData(typeof(KeyedDepHandler))]
    public async Task ScopeDependentHandlers_AlwaysCreateAndDisposeScope(Type handlerType)
    {
        var (services, dispatcher, scopeFactory) = CreateHost(sc =>
        {
            sc.AddScoped<ScopedDep>();
            sc.AddTransient<TransientDep>();
            sc.AddSingleton<SingletonDep>();
            sc.AddKeyedSingleton<SingletonDep>("k");
        });
        await using var _ = services;
        var endpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            handlerType,
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );

        for (var i = 0; i < 2; i++)
        {
            var result = await dispatcher.DispatchAsync(
                endpoint,
                new TestMsg(i),
                TestContext,
                ZLinkHandlerDispatchKind.ChannelSend,
                CancellationToken.None
            );
            Assert.True(result.HandlerInvoked);
        }

        Assert.Equal(2, scopeFactory.CreateScopeCount);
        Assert.Equal(2, scopeFactory.DisposeScopeCount);
    }

    [Fact]
    public async Task FilteredDispatch_AlwaysCreatesScopeEvenForZeroArgHandler()
    {
        var registration = new ZLinkFrameworkRegistration();
        registration.Filters.Add(typeof(PassThroughFilter));
        var (services, dispatcher, scopeFactory) = CreateHost(static sc => { }, registration);
        await using var _ = services;
        var endpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(ZeroArgHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );

        await dispatcher.DispatchAsync(
            endpoint,
            new TestMsg(1),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );

        Assert.Equal(1, scopeFactory.CreateScopeCount);
        Assert.Equal(1, scopeFactory.DisposeScopeCount);
    }

    [Fact]
    public async Task SingletonOnlyDisposableHandlers_DisposeWithoutScope()
    {
        var probe = new DisposeProbe();
        var (services, dispatcher, scopeFactory) = CreateHost(sc =>
        {
            sc.AddSingleton(probe);
        });
        await using var _ = services;

        var syncEndpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(SyncDisposableSingletonHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );
        var asyncEndpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(AsyncDisposableSingletonHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );

        await dispatcher.DispatchAsync(
            syncEndpoint,
            new TestMsg(1),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );
        await dispatcher.DispatchAsync(
            asyncEndpoint,
            new TestMsg(2),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );

        Assert.Equal(0, scopeFactory.CreateScopeCount);
        Assert.Equal(1, probe.SyncDisposed);
        Assert.Equal(1, probe.AsyncDisposed);
    }

    [Fact]
    public async Task ResultAwaiter_CompletedTasks_CompleteSynchronously_AndPropagateFailures()
    {
        var vtOk = ZLinkHandlerResultAwaiter.AwaitValueTaskAsync(ValueTask.CompletedTask);
        Assert.True(vtOk.IsCompletedSuccessfully);
        Assert.Null(await vtOk);

        var tOk = ZLinkHandlerResultAwaiter.AwaitTaskAsync(Task.CompletedTask);
        Assert.True(tOk.IsCompletedSuccessfully);
        Assert.Null(await tOk);

        var tNull = ZLinkHandlerResultAwaiter.AwaitTaskAsync((Task?)null);
        Assert.True(tNull.IsCompletedSuccessfully);
        Assert.Null(await tNull);

        var error = new InvalidOperationException("boom");
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ZLinkHandlerResultAwaiter.AwaitTaskAsync(Task.FromException(error)).AsTask()
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ZLinkHandlerResultAwaiter.AwaitValueTaskAsync(ValueTask.FromException(error)).AsTask()
        );

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ZLinkHandlerResultAwaiter.AwaitTaskAsync(Task.FromCanceled(cts.Token)).AsTask()
        );
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ZLinkHandlerResultAwaiter
                .AwaitValueTaskAsync(ValueTask.FromCanceled(cts.Token))
                .AsTask()
        );
    }

    [Fact]
    public async Task NoScopeNonDisposableHandler_ReturnsSynchronouslyAndWrapsSyncException()
    {
        var (services, dispatcher, scopeFactory) = CreateHost(static sc => { });
        await using var _ = services;

        var syncEndpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(ZeroArgHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );
        var vt = dispatcher.DispatchAsync(
            syncEndpoint,
            new TestMsg(1),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );
        Assert.True(vt.IsCompletedSuccessfully);
        Assert.True((await vt).HandlerInvoked);
        Assert.Equal(0, scopeFactory.CreateScopeCount);

        var throwingEndpoint = ZLinkHandlerEndpointDescriptorFactory.CreateInterface(
            typeof(SyncThrowingHandler),
            typeof(IZLinkSendHandler<TestMsg>),
            ZLinkMessageKind.Command,
            new HashSet<string>(StringComparer.Ordinal),
            "hotpath",
            "TestMsg"
        );
        // Synchronous throw from handler must be returned as a faulted ValueTask, not thrown inline.
        var faulted = dispatcher.DispatchAsync(
            throwingEndpoint,
            new TestMsg(1),
            TestContext,
            ZLinkHandlerDispatchKind.ChannelSend,
            CancellationToken.None
        );
        Assert.True(faulted.IsFaulted);
        await Assert.ThrowsAsync<InvalidOperationException>(() => faulted.AsTask());
        Assert.Equal(0, scopeFactory.CreateScopeCount);
    }

    private static (
        ServiceProvider Services,
        ZLinkHandlerDispatcher Dispatcher,
        CountingScopeFactory ScopeFactory
    ) CreateHost(
        Action<IServiceCollection> configure,
        ZLinkFrameworkRegistration? registration = null
    )
    {
        registration ??= new ZLinkFrameworkRegistration();
        var services = new ServiceCollection();
        configure(services);
        ZLinkFrameworkServiceRegistrar.AddFrameworkRuntime(services, registration);
        var provider = services.BuildServiceProvider();
        var scopeFactory = new CountingScopeFactory(
            provider.GetRequiredService<IServiceScopeFactory>()
        );
        var dispatcher = new ZLinkHandlerDispatcher(
            scopeFactory,
            registration,
            rootServices: provider,
            serviceDescriptors: services.ToArray()
        );
        return (provider, dispatcher, scopeFactory);
    }

    [Fact]
    public async Task DirectInvoker_BindsArgumentOrdersDefaultsCancellationAndExceptions()
    {
        var target = new DirectInvokerTarget();
        using var cts = new CancellationTokenSource();
        var msg = new TestMsg(42);

        var mct = ZLinkHandlerMethodInvokerFactory.CreateDirect(
            typeof(DirectInvokerTarget).GetMethod(nameof(DirectInvokerTarget.MsgCtxToken))!,
            [
                ZLinkHandlerArgumentKind.Message,
                ZLinkHandlerArgumentKind.Context,
                ZLinkHandlerArgumentKind.CancellationToken,
            ]
        );
        var r1 = await ZLinkHandlerInvocationEngine.InvokeAsync(
            target,
            mct,
            msg,
            TestContext,
            cts.Token
        );
        Assert.Equal(42, r1);
        Assert.Same(TestContext, target.LastContext);
        Assert.Equal(cts.Token, target.LastToken);

        var mtc = ZLinkHandlerMethodInvokerFactory.CreateDirect(
            typeof(DirectInvokerTarget).GetMethod(nameof(DirectInvokerTarget.MsgTokenCtx))!,
            [
                ZLinkHandlerArgumentKind.Message,
                ZLinkHandlerArgumentKind.CancellationToken,
                ZLinkHandlerArgumentKind.Context,
            ]
        );
        var r2 = await ZLinkHandlerInvocationEngine.InvokeAsync(
            target,
            mtc,
            msg,
            TestContext,
            cts.Token
        );
        Assert.Equal(42, r2);
        Assert.Same(TestContext, target.LastContext);
        Assert.Equal(cts.Token, target.LastToken);

        var md = ZLinkHandlerMethodInvokerFactory.CreateDirect(
            typeof(DirectInvokerTarget).GetMethod(nameof(DirectInvokerTarget.MsgDefault))!,
            [ZLinkHandlerArgumentKind.Message, ZLinkHandlerArgumentKind.Default]
        );
        var r3 = await ZLinkHandlerInvocationEngine.InvokeAsync(
            target,
            md,
            msg,
            TestContext,
            cts.Token
        );
        Assert.Equal(42, r3);
        Assert.Equal(0, target.LastExtra);

        await cts.CancelAsync();
        Assert.True(target.LastToken.IsCancellationRequested);

        var syncThrow = ZLinkHandlerMethodInvokerFactory.CreateDirect(
            typeof(DirectInvokerTarget).GetMethod(nameof(DirectInvokerTarget.SyncThrow))!,
            [ZLinkHandlerArgumentKind.Message]
        );
        Assert.Throws<InvalidOperationException>(() =>
            ZLinkHandlerInvocationEngine.InvokeAsync(target, syncThrow, msg, TestContext, cts.Token)
        );

        var asyncThrow = ZLinkHandlerMethodInvokerFactory.CreateDirect(
            typeof(DirectInvokerTarget).GetMethod(nameof(DirectInvokerTarget.AsyncThrow))!,
            [ZLinkHandlerArgumentKind.Message]
        );
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ZLinkHandlerInvocationEngine
                .InvokeAsync(target, asyncThrow, msg, TestContext, cts.Token)
                .AsTask()
        );
    }

    internal sealed class DirectInvokerTarget
    {
        internal IZLinkMessageContext? LastContext;
        internal CancellationToken LastToken;
        internal int LastExtra = -1;

        public ValueTask<int> MsgCtxToken(
            TestMsg msg,
            IZLinkMessageContext ctx,
            CancellationToken ct
        )
        {
            LastContext = ctx;
            LastToken = ct;
            return ValueTask.FromResult(msg.Value);
        }

        public ValueTask<int> MsgTokenCtx(
            TestMsg msg,
            CancellationToken ct,
            IZLinkMessageContext ctx
        )
        {
            LastContext = ctx;
            LastToken = ct;
            return ValueTask.FromResult(msg.Value);
        }

        public ValueTask<int> MsgDefault(TestMsg msg, int extra = 7)
        {
            LastExtra = extra;
            return ValueTask.FromResult(msg.Value);
        }

        public ValueTask SyncThrow(TestMsg _) =>
            throw new InvalidOperationException("direct sync failure");

        public async ValueTask AsyncThrow(TestMsg _)
        {
            await Task.Yield();
            throw new InvalidOperationException("direct async failure");
        }
    }

    private sealed class CountingScopeFactory(IServiceScopeFactory inner) : IServiceScopeFactory
    {
        private int _created;
        private int _disposed;

        internal int CreateScopeCount => Volatile.Read(ref _created);
        internal int DisposeScopeCount => Volatile.Read(ref _disposed);

        public IServiceScope CreateScope()
        {
            Interlocked.Increment(ref _created);
            return new CountingScope(
                inner.CreateScope(),
                () => Interlocked.Increment(ref _disposed)
            );
        }

        private sealed class CountingScope(IServiceScope inner, Action onDispose)
            : IServiceScope,
                IAsyncDisposable
        {
            public IServiceProvider ServiceProvider => inner.ServiceProvider;

            public void Dispose()
            {
                onDispose();
                inner.Dispose();
            }

            public ValueTask DisposeAsync()
            {
                onDispose();
                if (inner is IAsyncDisposable asyncDisposable)
                    return asyncDisposable.DisposeAsync();
                inner.Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    internal sealed record TestMsg(int Value);

    internal sealed class SingletonDep;

    internal sealed class ScopedDep;

    internal sealed class TransientDep;

    internal sealed class DisposeProbe
    {
        internal int SyncDisposed;
        internal int AsyncDisposed;
    }

    internal sealed class PassThroughFilter : IZLinkHandlerFilter
    {
        public ValueTask InvokeAsync(
            IZLinkHandlerFilterContext context,
            ZLinkHandlerFilterNext next,
            CancellationToken cancellationToken
        ) => next();
    }

    internal sealed class ZeroArgHandler : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;
    }

    internal sealed class SingletonOnlyHandler(SingletonDep dep) : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = dep;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class ScopedDepHandler(ScopedDep dep) : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = dep;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class TransientDepHandler(TransientDep dep) : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = dep;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class ServiceProviderDepHandler(IServiceProvider sp)
        : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = sp;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class EnumerableDepHandler(IEnumerable<SingletonDep> deps)
        : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = deps;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class KeyedDepHandler([FromKeyedServices("k")] SingletonDep dep)
        : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        )
        {
            _ = dep;
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class SyncDisposableSingletonHandler(DisposeProbe probe)
        : IZLinkSendHandler<TestMsg>,
            IDisposable
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public void Dispose() => Interlocked.Increment(ref probe.SyncDisposed);
    }

    internal sealed class AsyncDisposableSingletonHandler(DisposeProbe probe)
        : IZLinkSendHandler<TestMsg>,
            IAsyncDisposable
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => ValueTask.CompletedTask;

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref probe.AsyncDisposed);
            return ValueTask.CompletedTask;
        }
    }

    internal sealed class SyncThrowingHandler : IZLinkSendHandler<TestMsg>
    {
        public ValueTask HandleAsync(
            TestMsg message,
            IZLinkMessageContext context,
            CancellationToken cancellationToken
        ) => throw new InvalidOperationException("sync handler failure");
    }
}
