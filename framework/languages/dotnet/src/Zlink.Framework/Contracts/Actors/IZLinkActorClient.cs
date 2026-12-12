namespace Zlink.Framework.Contracts.Actors;

public interface IZLinkActorClient
{
    IZLinkActorSendCall SendToActor<TMessage>(string actorId, TMessage message);

    IZLinkActorRequestCall RequestToActor<TRequest>(string actorId, TRequest request);
}

public interface IZLinkActorSendCall : IZLinkMetadataCall<IZLinkActorSendCall>
{
    ValueTask Async();
    void Submit()
    {
        Zlink.Framework.Runtime.Execution.ZLinkApplicationExecutionContext.EnsureBlockingSubmitAllowed();
        Async().AsTask().GetAwaiter().GetResult();
    }
}

public interface IZLinkActorRequestCall : IZLinkMetadataCall<IZLinkActorRequestCall>
{
    IZLinkActorRequestCall Timeout(TimeSpan timeout);

    ZLinkRequest<TReply> Async<TReply>(CancellationToken cancellationToken = default);

    TReply Submit<TReply>()
    {
        Zlink.Framework.Runtime.Execution.ZLinkApplicationExecutionContext.EnsureBlockingSubmitAllowed();
        return Async<TReply>().AsTask().GetAwaiter().GetResult();
    }

    ValueTask<TReply> Yield<TReply>(CancellationToken cancellationToken = default);
}
