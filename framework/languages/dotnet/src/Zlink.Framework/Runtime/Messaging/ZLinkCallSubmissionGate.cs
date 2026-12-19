namespace Zlink.Framework.Runtime.Messaging;

internal struct ZLinkCallSubmissionGate(string operationName)
{
    private int _submitted;

    public void ClaimRequest(ZLinkFrameworkRuntime runtime)
    {
        if (!runtime.IsStarted || runtime.IsShutdownSealedForExternalCall())
        {
            ThrowIfSubmitted();
            runtime.RequireStartedForCall();
        }

        Claim();
    }

    public void ThrowIfSubmitted()
    {
        if (Volatile.Read(ref _submitted) != 0)
            throw AlreadySubmitted();
    }

    public void Claim()
    {
        if (Interlocked.Exchange(ref _submitted, 1) == 0)
            return;

        throw AlreadySubmitted();
    }

    private readonly ZLinkFrameworkException AlreadySubmitted() =>
        new(ZLinkFrameworkErrorKind.InvalidOperation, $"{operationName} was already submitted.");
}
