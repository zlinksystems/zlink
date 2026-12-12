namespace Zlink.Framework.Contracts.Streams;

public interface IZLinkBoundSession
{
    IZLinkBoundSessionSendCall Send<TMessage>(TMessage message);

    ValueTask DisconnectAsync(CancellationToken cancellationToken = default);
}

public interface IZLinkBoundSessionSendCall : IZLinkMetadataCall<IZLinkBoundSessionSendCall>
{
    /// <summary>Uses the logical unreliable channel when sending to a local UDP session.</summary>
    IZLinkBoundSessionSendCall Unreliable(byte channel);

    ValueTask Async();
    void Submit()
    {
        Zlink.Framework.Runtime.Execution.ZLinkApplicationExecutionContext.EnsureBlockingSubmitAllowed();
        Async().AsTask().GetAwaiter().GetResult();
    }
}
