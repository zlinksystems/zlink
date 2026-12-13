namespace Zlink.Framework.Contracts.Streams;

public interface IZLinkBoundSession
{
    IZLinkBoundSessionSendCall Send<TMessage>(TMessage message);

    ValueTask DisconnectAsync(CancellationToken cancellationToken = default);
}

public interface IZLinkBoundSessionSendCall : IZLinkMetadataCall<IZLinkBoundSessionSendCall>
{
    /// <summary>
    ///     Uses the logical unreliable channel when sending to a local session, on every STREAM
    ///     connection. A send relayed to a session on another node stays reliable.
    /// </summary>
    IZLinkBoundSessionSendCall Unreliable(byte channel);

    ValueTask Async();
    void Submit()
    {
        Zlink.Framework.Runtime.Execution.ZLinkApplicationExecutionContext.EnsureBlockingSubmitAllowed();
        Async().AsTask().GetAwaiter().GetResult();
    }
}
