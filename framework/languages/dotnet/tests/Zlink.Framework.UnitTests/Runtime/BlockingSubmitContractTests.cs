namespace Zlink.Framework.UnitTests;

public sealed class BlockingSubmitContractTests
{
    [Fact]
    public async Task AddedSubmitTerminals_WaitForAsyncCompletionOnApplicationThread()
    {
        var calls = new Calls();
        await Task.Run(() =>
        {
            Assert.Equal(calls.ActorCreateResult, calls.ActorCreate.Submit());
            Assert.Equal(calls.ActorCreateResult, calls.ActorGetOrCreate.Submit());
            calls.ActorSend.Submit();
            Assert.Equal(42, calls.ActorRequest.Submit<int>());
            calls.Publish.Submit();
            calls.FanoutPublish.Submit();
            Assert.Equal(calls.SpotCreateResult, calls.SpotCreate.Submit());
            Assert.Equal(calls.SpotCreateResult, calls.SpotGetOrCreate.Submit());
            calls.SpotSend.Submit();
            Assert.Equal(42, calls.SpotRequest.Submit<int>());
            calls.BoundSessionSend.Submit();
            calls.SessionSend.Submit();
            calls.SessionReply.Submit();
        });

        Assert.Equal(13, calls.Completed);
    }

    [Fact]
    public void AddedSubmitTerminals_RejectRuntimeExecutionBeforeAsyncSubmission()
    {
        var calls = new Calls();
        using var execution = ZLinkSpotAmbientContext.Push(new RuntimeSpotActivation());

        foreach (var submit in calls.Submits)
        {
            var failure = Assert.Throws<ZLinkFrameworkException>(submit);
            Assert.Equal(ZLinkFrameworkErrorKind.InvalidOperation, failure.Kind);
        }

        Assert.Equal(0, calls.Completed);
    }

    private sealed class Calls
        : IZLinkActorCreateCall,
            IZLinkActorGetOrCreateCall,
            IZLinkActorSendCall,
            IZLinkActorRequestCall,
            IZLinkPublishCall,
            IZLinkFanoutPublishCall,
            IZLinkSpotCreateCall,
            IZLinkSpotGetOrCreateCall,
            IZLinkSpotSendCall,
            IZLinkSpotRequestCall,
            IZLinkBoundSessionSendCall,
            IZLinkSessionSendCall,
            IZLinkSessionReplyCall
    {
        public int Completed { get; private set; }
        public ZLinkActorCreateResult ActorCreateResult { get; } =
            new ZLinkActorCreateResult.Rejected(null);
        public ZLinkSpotCreateResult SpotCreateResult { get; }

        public IZLinkActorCreateCall ActorCreate => this;
        public IZLinkActorGetOrCreateCall ActorGetOrCreate => this;
        public IZLinkActorSendCall ActorSend => this;
        public IZLinkActorRequestCall ActorRequest => this;
        public IZLinkPublishCall Publish => this;
        public IZLinkFanoutPublishCall FanoutPublish => this;
        public IZLinkSpotCreateCall SpotCreate => this;
        public IZLinkSpotGetOrCreateCall SpotGetOrCreate => this;
        public IZLinkSpotSendCall SpotSend => this;
        public IZLinkSpotRequestCall SpotRequest => this;
        public IZLinkBoundSessionSendCall BoundSessionSend => this;
        public IZLinkSessionSendCall SessionSend => this;
        public IZLinkSessionReplyCall SessionReply => this;

        public IEnumerable<Action> Submits =>
            [
                () => ActorCreate.Submit(),
                () => ActorGetOrCreate.Submit(),
                () => ActorSend.Submit(),
                () => ActorRequest.Submit<int>(),
                () => Publish.Submit(),
                () => FanoutPublish.Submit(),
                () => SpotCreate.Submit(),
                () => SpotGetOrCreate.Submit(),
                () => SpotSend.Submit(),
                () => SpotRequest.Submit<int>(),
                () => BoundSessionSend.Submit(),
                () => SessionSend.Submit(),
                () => SessionReply.Submit(),
            ];

        IZLinkActorCreateCall IZLinkActorCreateCall.InMesh(string meshName) => this;

        IZLinkActorCreateCall IZLinkActorCreateCall.Request(
            Zlink.Framework.Contracts.Messaging.ZLinkMessage request
        ) => this;

        IZLinkActorCreateCall IZLinkActorCreateCall.Request<TRequest>(TRequest request) => this;

        IZLinkActorCreateCall IZLinkActorCreateCall.Timeout(TimeSpan timeout) => this;

        ValueTask<ZLinkActorCreateResult> IZLinkActorCreateCall.Async(
            CancellationToken cancellationToken
        ) => CreateResult();

        ValueTask<ZLinkActorCreateResult> IZLinkActorCreateCall.Yield(
            CancellationToken cancellationToken
        ) => CreateResult();

        IZLinkActorGetOrCreateCall IZLinkActorGetOrCreateCall.InMesh(string meshName) => this;

        IZLinkActorGetOrCreateCall IZLinkActorGetOrCreateCall.Request(
            Zlink.Framework.Contracts.Messaging.ZLinkMessage request
        ) => this;

        IZLinkActorGetOrCreateCall IZLinkActorGetOrCreateCall.Request<TRequest>(TRequest request) =>
            this;

        IZLinkActorGetOrCreateCall IZLinkActorGetOrCreateCall.Timeout(TimeSpan timeout) => this;

        ValueTask<ZLinkActorCreateResult> IZLinkActorGetOrCreateCall.Async(
            CancellationToken cancellationToken
        ) => CreateResult();

        ValueTask<ZLinkActorCreateResult> IZLinkActorGetOrCreateCall.Yield(
            CancellationToken cancellationToken
        ) => CreateResult();

        ValueTask IZLinkActorSendCall.Async() => Complete();

        IZLinkActorSendCall IZLinkMetadataCall<IZLinkActorSendCall>.Metadata(
            string key,
            string value
        ) => this;

        IZLinkActorSendCall IZLinkMetadataCall<IZLinkActorSendCall>.Metadata(
            ZLinkMessageMetadata metadata
        ) => this;

        IZLinkActorRequestCall IZLinkActorRequestCall.Timeout(TimeSpan timeout) => this;

        ZLinkRequest<TReply> IZLinkActorRequestCall.Async<TReply>(
            CancellationToken cancellationToken
        ) => Request<TReply>();

        ValueTask<TReply> IZLinkActorRequestCall.Yield<TReply>(
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(default(TReply)!);

        IZLinkActorRequestCall IZLinkMetadataCall<IZLinkActorRequestCall>.Metadata(
            string key,
            string value
        ) => this;

        IZLinkActorRequestCall IZLinkMetadataCall<IZLinkActorRequestCall>.Metadata(
            ZLinkMessageMetadata metadata
        ) => this;

        ValueTask IZLinkPublishCall.Async(CancellationToken cancellationToken) => Complete();

        IZLinkPublishCall IZLinkMetadataCall<IZLinkPublishCall>.Metadata(
            string key,
            string value
        ) => this;

        IZLinkPublishCall IZLinkMetadataCall<IZLinkPublishCall>.Metadata(
            ZLinkMessageMetadata metadata
        ) => this;

        ValueTask IZLinkFanoutPublishCall.Async(CancellationToken cancellationToken) => Complete();

        IZLinkSpotCreateCall IZLinkSpotCreateCall.InMesh(string meshName) => this;

        IZLinkSpotCreateCall IZLinkSpotCreateCall.Request(
            Zlink.Framework.Contracts.Messaging.ZLinkMessage request
        ) => this;

        IZLinkSpotCreateCall IZLinkSpotCreateCall.Request<TRequest>(TRequest request) => this;

        IZLinkSpotCreateCall IZLinkSpotCreateCall.Timeout(TimeSpan timeout) => this;

        ValueTask<ZLinkSpotCreateResult> IZLinkSpotCreateCall.Async(
            CancellationToken cancellationToken
        ) => SpotResult();

        ValueTask<ZLinkSpotCreateResult> IZLinkSpotCreateCall.Yield(
            CancellationToken cancellationToken
        ) => SpotResult();

        IZLinkSpotGetOrCreateCall IZLinkSpotGetOrCreateCall.InMesh(string meshName) => this;

        IZLinkSpotGetOrCreateCall IZLinkSpotGetOrCreateCall.Request(
            Zlink.Framework.Contracts.Messaging.ZLinkMessage request
        ) => this;

        IZLinkSpotGetOrCreateCall IZLinkSpotGetOrCreateCall.Request<TRequest>(TRequest request) =>
            this;

        IZLinkSpotGetOrCreateCall IZLinkSpotGetOrCreateCall.Timeout(TimeSpan timeout) => this;

        ValueTask<ZLinkSpotCreateResult> IZLinkSpotGetOrCreateCall.Async(
            CancellationToken cancellationToken
        ) => SpotResult();

        ValueTask<ZLinkSpotCreateResult> IZLinkSpotGetOrCreateCall.Yield(
            CancellationToken cancellationToken
        ) => SpotResult();

        IZLinkSpotSendCall IZLinkSpotSendCall.InstanceSpot() => this;

        IZLinkSpotSendCall IZLinkSpotSendCall.InstanceSpot(string instanceSpotType) => this;

        IZLinkSpotSendCall IZLinkSpotSendCall.InMesh(string meshName) => this;

        ValueTask IZLinkSpotSendCall.Async() => Complete();

        IZLinkSpotSendCall IZLinkMetadataCall<IZLinkSpotSendCall>.Metadata(
            string key,
            string value
        ) => this;

        IZLinkSpotSendCall IZLinkMetadataCall<IZLinkSpotSendCall>.Metadata(
            ZLinkMessageMetadata metadata
        ) => this;

        IZLinkSpotRequestCall IZLinkSpotRequestCall.InstanceSpot() => this;

        IZLinkSpotRequestCall IZLinkSpotRequestCall.InstanceSpot(string instanceSpotType) => this;

        IZLinkSpotRequestCall IZLinkSpotRequestCall.InMesh(string meshName) => this;

        IZLinkSpotRequestCall IZLinkSpotRequestCall.Timeout(TimeSpan timeout) => this;

        ZLinkRequest<TReply> IZLinkSpotRequestCall.Async<TReply>(
            CancellationToken cancellationToken
        ) => Request<TReply>();

        ValueTask<TReply> IZLinkSpotRequestCall.Yield<TReply>(
            CancellationToken cancellationToken
        ) => ValueTask.FromResult(default(TReply)!);

        IZLinkSpotRequestCall IZLinkMetadataCall<IZLinkSpotRequestCall>.Metadata(
            string key,
            string value
        ) => this;

        IZLinkSpotRequestCall IZLinkMetadataCall<IZLinkSpotRequestCall>.Metadata(
            ZLinkMessageMetadata metadata
        ) => this;

        IZLinkBoundSessionSendCall IZLinkBoundSessionSendCall.Unreliable(byte channel) => this;

        ValueTask IZLinkBoundSessionSendCall.Async() => Complete();

        IZLinkBoundSessionSendCall IZLinkMetadataCall<IZLinkBoundSessionSendCall>.Metadata(
            string key,
            string value
        ) => this;

        IZLinkBoundSessionSendCall IZLinkMetadataCall<IZLinkBoundSessionSendCall>.Metadata(
            ZLinkMessageMetadata metadata
        ) => this;

        IZLinkSessionSendCall IZLinkSessionSendCall.Unreliable(byte channel) => this;

        IZLinkSessionSendCall IZLinkSessionSendCall.Compress() => this;

        ValueTask IZLinkSessionSendCall.Async() => Complete();

        IZLinkSessionSendCall IZLinkMetadataCall<IZLinkSessionSendCall>.Metadata(
            string key,
            string value
        ) => this;

        IZLinkSessionSendCall IZLinkMetadataCall<IZLinkSessionSendCall>.Metadata(
            ZLinkMessageMetadata metadata
        ) => this;

        IZLinkSessionReplyCall IZLinkSessionReplyCall.Compress() => this;

        ValueTask IZLinkSessionReplyCall.Async() => Complete();

        private ValueTask Complete()
        {
            Completed++;
            return ValueTask.CompletedTask;
        }

        private ValueTask<ZLinkActorCreateResult> CreateResult()
        {
            Completed++;
            return ValueTask.FromResult(ActorCreateResult);
        }

        private ValueTask<ZLinkSpotCreateResult> SpotResult()
        {
            Completed++;
            return ValueTask.FromResult(SpotCreateResult);
        }

        private ZLinkRequest<TReply> Request<TReply>()
        {
            Completed++;
            return new ZLinkRequest<TReply>(
                ValueTask.CompletedTask,
                ValueTask.FromResult(42 is TReply value ? value : default!)
            );
        }
    }

    private sealed class RuntimeSpotActivation : IZLinkCurrentSpotActivation
    {
        public string ChannelName => "test";
        public string SpotId => "spot";
        public ZLinkUserSpotExecutionMode ExecutionMode => ZLinkUserSpotExecutionMode.SpotWide;
        public TimeSpan DefaultRequestTimeout => TimeSpan.FromSeconds(1);
        public TimeProvider TimeProvider => TimeProvider.System;
        public Zlink.Framework.Runtime.Codecs.ZLinkCodecRegistryBuilder Codecs => null!;
        public ZLinkMessageFlowTracer Flow => null!;
        public IZLinkRuntimeFailureReporter ErrorSink => null!;
        public IZLinkSpotOutbound Outbound => null!;
        public ZLinkSpotOutboundEndpoint OutboundEndpoint => null!;

        public void EnsureOperationAllowed() { }
    }
}
