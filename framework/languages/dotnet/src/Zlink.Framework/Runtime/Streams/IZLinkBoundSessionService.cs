using Zlink.Framework.Runtime.Actors;

namespace Zlink.Framework.Runtime.Streams;

internal interface IZLinkBoundSessionService
{
    IZLinkBoundSession Create(ZLinkActorRuntimeState? state);

    ValueTask ResetAsync();
}
